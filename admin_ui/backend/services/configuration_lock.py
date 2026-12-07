"""Coordinate live .env writes with the final campaign Start transaction."""
from contextlib import contextmanager
import os
from pathlib import Path
import threading
import time
import fcntl
import settings


def acquire(*, env_path=None, deadline=None):
    deadline = deadline if deadline is not None else time.monotonic() + 10.0
    path = Path(env_path) if env_path is not None else Path(
        os.getenv("PROJECT_ROOT") or settings.PROJECT_ROOT
    ) / ".env"
    fd = os.open(path.parent / ".aava-configuration.lock",
                 os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        while True:
            if time.monotonic() >= deadline:
                raise TimeoutError("Configuration mutation lock deadline expired")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                time.sleep(min(0.01, max(0.001, deadline - time.monotonic())))
    except BaseException:
        os.close(fd)
        raise
    guard = threading.Lock()
    closed = False
    def release():
        nonlocal closed
        with guard:
            if not closed:
                os.close(fd)
                closed = True
    return release


@contextmanager
def held(*, env_path=None, deadline=None):
    release = acquire(env_path=env_path, deadline=deadline)
    try:
        yield
    finally:
        release()
