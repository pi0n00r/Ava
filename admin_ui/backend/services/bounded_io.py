"""Bounded off-loop filesystem work; cancellation never frees an occupied slot."""
import asyncio
from concurrent.futures import Future
import threading
import time

_slots = threading.BoundedSemaphore(4)
_inflight = set()
_guard = threading.Lock()


async def run(function, *args, deadline=None, abandon=None, submitted=None, settled=None, **kwargs):
    deadline = deadline if deadline is not None else time.monotonic() + 10.0
    while not _slots.acquire(blocking=False):
        if time.monotonic() >= deadline:
            raise TimeoutError("Filesystem worker capacity is occupied")
        await asyncio.sleep(min(0.01, max(0.001, deadline - time.monotonic())))
    if time.monotonic() >= deadline:
        _slots.release()
        raise TimeoutError("Filesystem operation deadline expired")
    future = Future()
    reserved = False

    def completed(done):
        try:
            if reserved and settled is not None:
                settled()
        finally:
            with _guard:
                _inflight.discard(done)
            _slots.release()

    # These four bounded workers are daemon threads rather than the executor's
    # interpreter-joined threads. A stuck filesystem cannot hold shutdown open.
    # Cancellation still retains capacity and owner fds until actual completion;
    # process exit closes them, leaving the durable journal for restart recovery.
    def work():
        if not future.set_running_or_notify_cancel():
            return
        try:
            result = function(*args, **kwargs)
        except BaseException as exc:
            future.set_exception(exc)
        else:
            future.set_result(result)

    future.add_done_callback(completed)
    try:
        if submitted is not None:
            submitted()
            reserved = True
        with _guard:
            _inflight.add(future)
        threading.Thread(target=work, name="ava-filesystem", daemon=True).start()
    except BaseException:
        future.cancel()  # Releases exactly the slot and reservation we acquired.
        raise
    wrapped = asyncio.wrap_future(future)
    # A late filesystem error remains observed after its requester times out.
    wrapped.add_done_callback(lambda done: None if done.cancelled() else done.exception())
    try:
        return await asyncio.wait_for(
            asyncio.shield(wrapped),
            timeout=max(0.001, deadline - time.monotonic()),
        )
    except BaseException:
        # The worker retains its slot until it really exits. Unclaimed recovered
        # owners must relinquish their fd locks, while their journals stay durable.
        if abandon is not None:
            def abandoned(done):
                if not done.cancelled() and done.exception() is None:
                    abandon(done.result())
            future.add_done_callback(abandoned)
        raise
