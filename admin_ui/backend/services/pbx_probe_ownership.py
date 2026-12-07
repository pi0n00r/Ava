# P10 exceptions: async/durable lifecycle routines retain cohesive ownership;
# explicit runtime validation replaces removable assertions at effect boundaries.
"""Recoverable ownership of no-dial ARI probes, shared by Admin workers."""

from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
import re
from pathlib import Path
import uuid
import threading
import time

from services import bounded_io


MAX_OUTSTANDING_PROBES = 16
_io_deadline = threading.local()



class ProbeOwnershipBusy(RuntimeError):
    pass


def _root() -> Path:
    return Path(os.getenv("PROJECT_ROOT") or "/app/project") / "data" / "pbx-probes"


def _target(connection: dict) -> str:
    # Bind recovery to the same PBX and principal without persisting credentials.
    identity = [connection.get(key) for key in ("base_url", "username", "ssl_verify")]
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def _sync_directory(root: Path) -> None:
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def durable_makedirs(root: Path, *, mode: int = 0o700) -> None:
    """Publish each new directory entry durably before dependent remote effects."""
    # A previous mkdir may have succeeded before its parent fsync failed.
    # Repeat existing ancestor barriers too, including after worker restart.
    root = root.absolute()
    for directory in reversed((root, *root.parents)):
        if directory == directory.parent:
            continue
        directory.mkdir(mode=mode, exist_ok=True)
        _sync_directory(directory.parent)


@contextmanager
def _directory_lock(root: Path | None = None):
    root = root if root is not None else _root()
    durable_makedirs(root)
    fd = os.open(root / ".lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        deadline = getattr(_io_deadline, "value", time.monotonic() + 10.0)
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("PBX journal directory lock is busy")
                time.sleep(min(0.01, max(0.001, deadline - time.monotonic())))
        yield root
    finally:
        os.close(fd)


def _write(path: Path, data: dict) -> None:
    temporary = path.with_suffix(f".{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            os.chmod(temporary, 0o600)
            json.dump(data, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


class Ownership:
    def __init__(self, path: Path, fd: int, data: dict):
        self.path, self.fd, self.data = path, fd, data
        self._pending_settlements: dict[str, str] = {}
        self._io_lock = threading.RLock()
        self._state_lock = threading.Lock()
        self._io_pending = 0
        self._close_requested = False
        self._finished = False

    def save(self) -> None:
        _write(self.path, self.data)

    def creating(self, resource: str) -> None:
        self.data["uncertain"] = sorted(set(self.data["uncertain"]) | {resource})
        for key in ("delete_ack", "refused", "terminal"):
            self.data[key] = [r for r in self.data.get(key, []) if r != resource]
        self.save()

    def settled(self, resource: str, *, evidence: str) -> None:
        if evidence not in {"delete_ack", "refused", "terminal"}:
            raise ValueError("invalid probe settlement evidence")
        # Retain positive evidence even if the first fsync fails. The held owner
        # retries it before relinquishing custody; a crash still fails closed.
        self._pending_settlements[resource] = evidence
        self.flush_settlements()

    def flush_settlements(self) -> None:
        if not self._pending_settlements:
            return
        data = dict(self.data)
        for resource, evidence in self._pending_settlements.items():
            data[evidence] = sorted(set(data.get(evidence, [])) | {resource})
            data["uncertain"] = [r for r in data["uncertain"] if r != resource]
        _write(self.path, data)
        self.data = data
        self._pending_settlements.clear()

    def created(self, resource: str) -> None:
        self.data["uncertain"] = [r for r in self.data["uncertain"] if r != resource]
        self.save()

    def cleaning(self) -> None:
        self.data["phase"] = "cleanup"
        self.save()

    def finish(self, remaining: set[str], uncertain: set[str]) -> None:
        if self._finished:
            # A timeout may hide a completed fsync/close from the requester.
            # Only the identical retained completion is idempotent.
            settled = set().union(*(self.data.get(key, []) for key in ("delete_ack", "refused", "terminal")))
            if (sorted(remaining) != self.data["resources"]
                    or sorted((uncertain - settled) & remaining) != self.data["uncertain"]):
                raise OSError("Closed probe ownership cannot accept a different completion")
            return
        self.flush_settlements()
        settled = set().union(*(self.data.get(key, []) for key in ("delete_ack", "refused", "terminal")))
        data = dict(self.data)
        data["resources"] = sorted(remaining)
        data["uncertain"] = sorted((uncertain - settled) & remaining)
        for key in ("delete_ack", "refused", "terminal"):
            data[key] = sorted(set(self.data.get(key, [])) & remaining)
        data["phase"] = "cleanup"
        with _directory_lock(self.path.parent) as root:
            if remaining:
                _write(self.path, data)
            else:
                self.path.unlink(missing_ok=True)
                self.path.with_suffix(".lock").unlink(missing_ok=True)
                _sync_directory(root)
        # Publish in-memory pruning only after the durable operation succeeds.
        # A failed finish leaves a valid full record for queued settlements.
        self.data = data
        self._finished = True
        self.close()

    def close(self) -> None:
        with self._state_lock:
            if self._io_pending:
                self._close_requested = True
            elif self.fd is not None:
                os.close(self.fd)
                self.fd = None


def create(resources: tuple[str, ...], application: str | None, connection: dict) -> Ownership:
    with _directory_lock() as root:
        if len(list(root.glob("*.json"))) >= MAX_OUTSTANDING_PROBES:
            raise ProbeOwnershipBusy("Remote PBX probe ownership is at capacity")
        path = root / f"{uuid.uuid4().hex}.json"
        fd = os.open(path.with_suffix(".lock"), os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        owner = Ownership(path, fd, {
            "version": 1, "generation": uuid.uuid4().hex,
            "target": _target(connection), "application": application,
            "resources": list(resources), "uncertain": [], "phase": "active",
        })
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            owner.save()  # Must complete before any creation RPC.
            return owner
        except BaseException:
            # No RPC is permitted before create() returns. A failed initial
            # write can therefore be removed, even if replace() already ran.
            try:
                path.unlink(missing_ok=True)
                path.with_suffix(".lock").unlink(missing_ok=True)
                _sync_directory(root)
            finally:
                owner.close()
            raise


def _read_record(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ProbeOwnershipBusy("Retained PBX probe record is invalid")
    resources, uncertain = data.get("resources"), data.get("uncertain")
    application = data.get("application")
    valid = (
        data.get("version") == 1
        and isinstance(data.get("generation"), str)
        and re.fullmatch(r"[0-9a-f]{32}", data["generation"])
        and data.get("phase") in {"active", "cleanup"}
        and isinstance(resources, list) and 0 < len(resources) <= 2
        and all(isinstance(r, str) and re.fullmatch(
            r"(?:channels/aava-route-probe-[ab]-|(?:bridges|playbacks)/aava-media-probe-)[0-9a-f]{32}", r
        ) for r in resources)
        and len(set(resources)) == len(resources)
        and isinstance(uncertain, list) and all(isinstance(r, str) for r in uncertain)
        and set(uncertain) <= set(resources)
        and all(
            isinstance(data.get(key, []), list)
            and all(isinstance(r, str) for r in data.get(key, []))
            and set(data.get(key, [])) <= set(resources)
            and not set(data.get(key, [])).intersection(uncertain)
            for key in ("delete_ack", "refused", "terminal")
        )
    )
    if valid and application is not None:
        valid = isinstance(application, str) and re.fullmatch(r"aava-route-probe-[0-9a-f]{32}", application)
        if valid:
            nonce = application.removeprefix("aava-route-probe-")
            valid = set(resources) <= {f"channels/aava-route-probe-{side}-{nonce}" for side in ("a", "b")}
    elif valid:
        valid = all(not r.startswith("channels/") for r in resources)
    if not valid:
        raise ProbeOwnershipBusy("Retained PBX probe record is invalid")
    return data


def recover(connection: dict) -> list[Ownership]:
    owners = []
    try:
        with _directory_lock() as root:
            for path in sorted(root.glob("*.json")):
                fd = os.open(path.with_suffix(".lock"), os.O_CREAT | os.O_RDWR, 0o600)
                try:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        # Atomic record writes and the directory lock keep the
                        # path stable while the live owner retains its flock.
                        data = _read_record(path)
                        if data["phase"] == "cleanup":
                            raise ProbeOwnershipBusy("Another worker is reconciling a PBX probe")
                        continue  # Never reap a different active worker's probe.
                    data = _read_record(path)
                    if data["version"] != 1 or data["target"] != _target(connection):
                        raise ProbeOwnershipBusy("Retained probe requires its original PBX/principal")
                    owner = Ownership(path, fd, data)
                    owners.append(owner)
                    fd = None
                    owner.cleaning()
                finally:
                    if fd is not None:
                        os.close(fd)
        return owners
    except BaseException:
        for owner in owners:
            owner.close()
        raise


def _abandon_owners(value):
    for owner in value if isinstance(value, list) else [value]:
        owner.close()


async def run(function, *args, deadline=None, **kwargs):
    """Serialize each owner, retain its flock through timed-out worker writes."""
    deadline = deadline if deadline is not None else time.monotonic() + 10.0
    owner = getattr(function, "__self__", None)
    if not isinstance(owner, Ownership):
        owner = None

    def operation():
        _io_deadline.value = deadline
        if owner is None:
            return function(*args, **kwargs)
        acquired = False
        try:
            acquired = owner._io_lock.acquire(timeout=max(0.001, deadline - time.monotonic()))
            if not acquired or time.monotonic() >= deadline:
                raise TimeoutError("PBX journal owner is busy")
            if owner._finished and function.__name__ != "finish":
                raise OSError("PBX journal owner is finished")
            if owner.fd is None and not (function.__name__ == "finish" and owner._finished):
                raise OSError("PBX journal owner is closed")
            return function(*args, **kwargs)
        finally:
            if acquired:
                owner._io_lock.release()

    def reserve():
        if owner is not None:
            with owner._state_lock:
                owner._io_pending += 1

    def release():
        if owner is not None:
            with owner._state_lock:
                owner._io_pending -= 1
                close = owner._close_requested and not owner._io_pending
            if close:
                owner.close()

    return await bounded_io.run(
        operation, deadline=deadline, submitted=reserve, settled=release,
        abandon=_abandon_owners if function in (create, recover) else None,
    )


def provision(uid: int, gid: int) -> None:
    """Create the one private journal directory without rewriting retained records."""
    root = _root()
    if root.is_symlink() or root.parent.is_symlink():
        raise RuntimeError("PBX probe directory must not be a symbolic link")
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chown(root, uid, gid)
    os.chmod(root, 0o700)
    _sync_directory(root.parent)


if __name__ == "__main__":
    import pwd
    account = pwd.getpwnam("appuser")
    provision(account.pw_uid, account.pw_gid)
