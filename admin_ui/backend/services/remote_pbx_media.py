"""Remote-PBX delivery contract for uploaded outbound prompts."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import os
import re
import secrets
import stat
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import parse_qs, quote, unquote, urlencode, urlsplit, urlunsplit

from dotenv import dotenv_values


MEDIA_ROOT = Path("/mnt/asterisk_media/ai-generated")
_SAFE_FILENAME = re.compile(r"^[A-Za-z0-9_.-]+\.ulaw$", re.IGNORECASE)
_SHA256_HEX = re.compile(r"^[0-9a-f]{64}$")
_PROBE_NONCE = re.compile(r"^[0-9a-f]{16}$")
_LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost", "starter_asterisk"}
_PROBE_SCOPE = "probe"
_MAX_PROBE_LIFETIME_SECONDS = 300
_MAX_CONFIGURED_UPLOAD_BYTES = 1024 * 1024 * 1024
_MEDIA_READ_WORKER_LIMIT = 4
_MEDIA_READ_WORKER_TIMEOUT_SECONDS = 10.0
_media_read_worker_lock = threading.Lock()
_media_read_workers = 0
_media_read_reapers: set[asyncio.Task] = set()
# The Engine waits 30 seconds for voicemail playback completion. Leave ten
# seconds for the PBX to fetch and begin HTTP media before that live boundary.
REMOTE_PROMPT_MAX_SECONDS = 20
# Two enabled prompts, each with a <=20s recording, route check and cleanup.
# The bound is shared across serialization, final file checks and DB admission.
START_QUALIFICATION_TIMEOUT_SECONDS = 100
START_QUALIFICATION_CLEANUP_RESERVE_SECONDS = 10


class RemoteMediaConfigurationError(ValueError):
    """The selected remote-media mode is incomplete or inconsistent."""


class MediaFileTooLargeError(OSError):
    """The selected media file exceeds the caller's bounded read limit."""


class MediaReadWorkerBusyError(OSError):
    """All isolated media readers are occupied by earlier filesystem reads."""


@dataclass(frozen=True)
class MediaConfiguration:
    mode: str
    base_url: str | None
    signing_key: str | None
    upload_max_bytes: int
    revision: str


def _project_env() -> dict[str, str | None]:
    root = (os.getenv("PROJECT_ROOT") or "/app/project").strip() or "/app/project"
    env_path = Path(root) / ".env"
    if not env_path.exists():
        return {}
    try:
        with env_path.open("r", encoding="utf-8") as stream:
            return dict(dotenv_values(stream=stream))
    except (OSError, UnicodeDecodeError) as exc:
        raise RemoteMediaConfigurationError(
            f"Cannot read live project configuration at {env_path}."
        ) from exc


def setting(name: str, default: str = "", *, live: bool = True) -> str:
    """Read live project config first, unless a startup snapshot is required."""
    value = _project_env().get(name) if live else None
    if value is None:
        value = os.getenv(name)
    return str(value if value is not None else default).strip()


def asterisk_is_remote() -> bool:
    return _media_mode(_project_env()) != "local"


def remote_media_mode() -> str:
    """Return local, shared, http, or unconfigured for the current topology."""
    return _media_mode(_project_env())


def _media_mode(values: dict[str, str | None]) -> str:
    raw_mode = values.get("AAVA_REMOTE_MEDIA_MODE")
    if raw_mode is None:
        raw_mode = os.getenv("AAVA_REMOTE_MEDIA_MODE", "")
    mode = str(raw_mode or "").strip().lower()
    if mode not in {"", "local", "shared", "http"}:
        raise RemoteMediaConfigurationError(
            "AAVA_REMOTE_MEDIA_MODE must be 'local', 'shared', or 'http'."
        )
    if mode:
        return mode
    host = str(os.getenv("ASTERISK_HOST", "127.0.0.1")).strip().strip("[]").lower()
    return "unconfigured" if host not in _LOOPBACK_HOSTS else "local"


def validate_filename(filename: str) -> str:
    name = str(filename or "")
    if not _SAFE_FILENAME.fullmatch(name) or Path(name).name != name or ".." in name:
        raise ValueError("Invalid outbound media filename")
    return name


def media_path(filename: str) -> Path:
    return MEDIA_ROOT / validate_filename(filename)


def validate_revision(revision: str) -> str:
    candidate = str(revision or "")
    if not _SHA256_HEX.fullmatch(candidate):
        raise ValueError("Invalid outbound media revision")
    return candidate


def media_content_revision(filename: str, *, max_bytes: int) -> str:
    """Hash one direct regular media file without following or racing a link."""
    path = media_path(filename)
    descriptor: int | None = None
    try:
        descriptor = os.open(
            path,
            os.O_RDONLY
            | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0),
        )
        opened_before = os.fstat(descriptor)
        linked_before = os.stat(path, follow_symlinks=False)
        if (
            not stat.S_ISREG(opened_before.st_mode)
            or not stat.S_ISREG(linked_before.st_mode)
            or (opened_before.st_dev, opened_before.st_ino)
            != (linked_before.st_dev, linked_before.st_ino)
        ):
            raise OSError("media path is not the expected direct regular file")
        if opened_before.st_size > max_bytes:
            raise MediaFileTooLargeError("media file exceeds the revision limit")
        digest = hashlib.sha256()
        remaining = max_bytes + 1
        bytes_read = 0
        while remaining > 0:
            chunk = os.read(descriptor, min(64 * 1024, remaining))
            if not chunk:
                break
            digest.update(chunk)
            bytes_read += len(chunk)
            remaining -= len(chunk)
        if bytes_read > max_bytes:
            raise MediaFileTooLargeError("media file exceeds the revision limit")
        opened_after = os.fstat(descriptor)
        linked_after = os.stat(path, follow_symlinks=False)
        before_identity = (
            opened_before.st_dev,
            opened_before.st_ino,
            opened_before.st_size,
            opened_before.st_mtime_ns,
            opened_before.st_ctime_ns,
        )
        after_identity = (
            opened_after.st_dev,
            opened_after.st_ino,
            opened_after.st_size,
            opened_after.st_mtime_ns,
            opened_after.st_ctime_ns,
        )
        linked_identity = (
            linked_after.st_dev,
            linked_after.st_ino,
            linked_after.st_size,
            linked_after.st_mtime_ns,
            linked_after.st_ctime_ns,
        )
        if before_identity != after_identity or after_identity != linked_identity:
            raise OSError("media file changed while its revision was computed")
        return digest.hexdigest()
    finally:
        if descriptor is not None:
            os.close(descriptor)


def read_media_content(filename: str, *, max_bytes: int) -> bytes:
    """Read one direct regular media file while proving its identity stayed fixed."""
    if max_bytes < 1:
        raise ValueError("Media read limit must be positive")
    path = media_path(filename)
    descriptor: int | None = None
    try:
        descriptor = os.open(
            path,
            os.O_RDONLY
            | getattr(os, "O_CLOEXEC", 0)
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0),
        )
        opened_before = os.fstat(descriptor)
        linked_before = os.stat(path, follow_symlinks=False)
        if (
            not stat.S_ISREG(opened_before.st_mode)
            or not stat.S_ISREG(linked_before.st_mode)
            or (opened_before.st_dev, opened_before.st_ino)
            != (linked_before.st_dev, linked_before.st_ino)
        ):
            raise OSError("media path is not the expected direct regular file")
        if opened_before.st_size > max_bytes:
            raise MediaFileTooLargeError("media file exceeds the bounded read limit")
        chunks: list[bytes] = []
        remaining = max_bytes + 1
        bytes_read = 0
        while remaining > 0:
            chunk = os.read(descriptor, min(64 * 1024, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            bytes_read += len(chunk)
            remaining -= len(chunk)
        if bytes_read > max_bytes:
            raise MediaFileTooLargeError("media file exceeds the bounded read limit")
        opened_after = os.fstat(descriptor)
        linked_after = os.stat(path, follow_symlinks=False)
        before_identity = (
            opened_before.st_dev,
            opened_before.st_ino,
            opened_before.st_size,
            opened_before.st_mtime_ns,
            opened_before.st_ctime_ns,
        )
        after_identity = (
            opened_after.st_dev,
            opened_after.st_ino,
            opened_after.st_size,
            opened_after.st_mtime_ns,
            opened_after.st_ctime_ns,
        )
        linked_identity = (
            linked_after.st_dev,
            linked_after.st_ino,
            linked_after.st_size,
            linked_after.st_mtime_ns,
            linked_after.st_ctime_ns,
        )
        if before_identity != after_identity or after_identity != linked_identity:
            raise OSError("media file changed while it was being read")
        return b"".join(chunks)
    finally:
        if descriptor is not None:
            os.close(descriptor)


def _claim_media_read_worker() -> bool:
    global _media_read_workers
    with _media_read_worker_lock:
        if _media_read_workers >= _MEDIA_READ_WORKER_LIMIT:
            return False
        _media_read_workers += 1
        return True


def _release_media_read_worker() -> None:
    global _media_read_workers
    with _media_read_worker_lock:
        _media_read_workers = max(0, _media_read_workers - 1)


async def _reap_media_read_worker(process: asyncio.subprocess.Process) -> None:
    # A cancelled communicate() can leave stdout paused above the transport
    # high-water mark. Release capacity only after successful drain/reap; an
    # unexpected cleanup error must not advertise a still-owned slot as free.
    retry_delay = 0.25
    while True:
        try:
            await process.communicate()
            break
        except Exception:
            logging.getLogger(__name__).exception("Media reader drain failed; retaining cleanup ownership")
            try:
                if process.returncode is None:
                    process.kill()
                # A failed communicate may leave a readable pipe behind. Do
                # not publish capacity until both EOF and child exit are known.
                if process.stdout is not None:
                    await process.stdout.read()
                await process.wait()
                break
            except Exception:
                logging.getLogger(__name__).exception("Media reader reap retry required")
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 30.0)
    _release_media_read_worker()


def _retain_reader_reaper(coroutine) -> asyncio.Task:
    task = asyncio.create_task(coroutine)
    _media_read_reapers.add(task)
    def finished(result: asyncio.Task) -> None:
        _media_read_reapers.discard(result)
        if not result.cancelled():
            error = result.exception()
            if error is not None:
                logging.getLogger(__name__).error("Media reader cleanup failed", exc_info=(type(error), error, error.__traceback__))
    task.add_done_callback(finished)
    return task


async def _settle_reader_creation(creation: asyncio.Task) -> None:
    try:
        process = await creation
    except BaseException:
        _release_media_read_worker()
        raise
    try:
        if process.returncode is None:
            process.kill()
    except ProcessLookupError:
        pass
    finally:
        await _reap_media_read_worker(process)


async def _run_media_worker(
    arguments: list[str], *, input_data: bytes | None = None,
    output_limit: int, timeout_seconds: float = _MEDIA_READ_WORKER_TIMEOUT_SECONDS,
    slot_timeout_seconds: float = 1.0,
) -> bytes:
    """One bounded owner for process creation, communication and late cleanup."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.001, float(timeout_seconds))
    slot_deadline = min(deadline, loop.time() + max(0.01, float(slot_timeout_seconds)))
    while not _claim_media_read_worker():
        remaining = slot_deadline - loop.time()
        if remaining <= 0:
            raise MediaReadWorkerBusyError("Isolated media readers are busy")
        await asyncio.sleep(min(0.01, remaining))

    process: asyncio.subprocess.Process | None = None
    release_slot = True
    try:
        if loop.time() >= deadline:
            raise asyncio.TimeoutError
        creation = asyncio.create_task(asyncio.create_subprocess_exec(
            sys.executable,
            str(Path(__file__).with_name("remote_pbx_media_worker.py")),
            *arguments,
            stdin=asyncio.subprocess.PIPE if input_data is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        ))
        try:
            process = await asyncio.wait_for(asyncio.shield(creation), timeout=max(0.001, deadline - loop.time()))
        except BaseException:
            release_slot = False
            _retain_reader_reaper(_settle_reader_creation(creation))
            raise
        try:
            output, _stderr = await asyncio.wait_for(
                (process.communicate(input_data) if input_data is not None else process.communicate()), timeout=max(0.001, deadline - loop.time())
            )
        except BaseException:
            # Exit notification can precede stdout EOF. The reaper owns the
            # slot until pipes are drained, including an already-exited child.
            release_slot = False
            try:
                if process.returncode is None:
                    process.kill()
            except ProcessLookupError:
                pass
            finally:
                reaper = _retain_reader_reaper(_reap_media_read_worker(process))
            try:
                await asyncio.wait_for(asyncio.shield(reaper), timeout=0.5)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass
            raise

        if process.returncode == 3:
            raise MediaFileTooLargeError("media file exceeds the bounded read limit")
        if process.returncode in (4, 5):
            raise FileNotFoundError("isolated media read is missing, changed or invalid")
        if process.returncode != 0:
            raise OSError("isolated media worker failed")
        if len(output) > output_limit:
            raise OSError("isolated media worker exceeded its output bound")
        return output
    finally:
        if release_slot:
            _release_media_read_worker()


async def read_media_content_isolated(
    filename: str, revision: str, *, max_bytes: int,
    timeout_seconds: float = _MEDIA_READ_WORKER_TIMEOUT_SECONDS,
    slot_timeout_seconds: float = 1.0,
) -> bytes:
    name, content_revision = validate_filename(filename), validate_revision(revision)
    limit = int(max_bytes)
    if limit < 1:
        raise ValueError("Media read limit must be positive")
    output = await _run_media_worker(
        [str(MEDIA_ROOT), name, content_revision, str(limit)], output_limit=limit,
        timeout_seconds=timeout_seconds, slot_timeout_seconds=slot_timeout_seconds,
    )
    if hashlib.sha256(output).hexdigest() != content_revision:
        raise FileNotFoundError("isolated media read returned changed content")
    return output


async def media_fingerprints_isolated(payload: bytes, *, timeout_seconds: float) -> bytes:
    return await _run_media_worker(
        ["--fingerprints"], input_data=payload, output_limit=65536,
        timeout_seconds=min(_MEDIA_READ_WORKER_TIMEOUT_SECONDS, timeout_seconds),
        slot_timeout_seconds=min(1.0, max(0.01, timeout_seconds)),
    )


def upload_max_bytes() -> int:
    raw_value = setting("AAVA_VM_UPLOAD_MAX_BYTES", "12582912")
    try:
        value = int(raw_value)
    except (TypeError, ValueError) as exc:
        raise RemoteMediaConfigurationError(
            "AAVA_VM_UPLOAD_MAX_BYTES must be a positive integer."
        ) from exc
    if value < 1 or value > _MAX_CONFIGURED_UPLOAD_BYTES:
        raise RemoteMediaConfigurationError(
            "AAVA_VM_UPLOAD_MAX_BYTES must be between 1 and 1073741824 bytes."
        )
    return value


def remote_prompt_max_bytes() -> int:
    return REMOTE_PROMPT_MAX_SECONDS * 8000


def media_configuration_revision() -> str:
    """Return a non-secret revision for the live prompt-delivery contract."""
    return media_configuration_snapshot().revision


def media_configuration_snapshot() -> MediaConfiguration:
    """Read one coherent media-delivery contract from the live project config."""
    values = _project_env()
    mode = _media_mode(values)
    raw_limit = values.get("AAVA_VM_UPLOAD_MAX_BYTES")
    if raw_limit is None:
        raw_limit = os.getenv("AAVA_VM_UPLOAD_MAX_BYTES", "12582912")
    try:
        max_bytes = int(str(raw_limit).strip())
    except (TypeError, ValueError) as exc:
        raise RemoteMediaConfigurationError(
            "AAVA_VM_UPLOAD_MAX_BYTES must be a positive integer."
        ) from exc
    if max_bytes < 1 or max_bytes > _MAX_CONFIGURED_UPLOAD_BYTES:
        raise RemoteMediaConfigurationError(
            "AAVA_VM_UPLOAD_MAX_BYTES must be between 1 and 1073741824 bytes."
        )

    base: str | None = None
    key: str | None = None
    revision_values = [mode, str(REMOTE_PROMPT_MAX_SECONDS)]
    if mode == "http":
        raw_base = values.get("AAVA_PBX_MEDIA_BASE_URL")
        if raw_base is None:
            raw_base = os.getenv("AAVA_PBX_MEDIA_BASE_URL", "")
        raw_key = values.get("AAVA_PBX_MEDIA_SIGNING_KEY")
        if raw_key is None:
            raw_key = os.getenv("AAVA_PBX_MEDIA_SIGNING_KEY", "")
        base, key = _normalize_http_configuration(
            str(raw_base or "").strip(), str(raw_key or "").strip()
        )
        revision_values.extend(
            [
                base,
                hashlib.sha256(key.encode("utf-8")).hexdigest(),
                str(max_bytes),
            ]
        )
    revision = hashlib.sha256(
        "\n".join(revision_values).encode("utf-8")
    ).hexdigest()
    return MediaConfiguration(mode, base, key, max_bytes, revision)


def _normalize_http_configuration(raw_base: str, key: str) -> tuple[str, str]:
    if not raw_base:
        raise RemoteMediaConfigurationError(
            "AAVA_PBX_MEDIA_BASE_URL is required when AAVA_REMOTE_MEDIA_MODE=http."
        )
    if len(key) < 32:
        raise RemoteMediaConfigurationError(
            "AAVA_PBX_MEDIA_SIGNING_KEY must contain at least 32 characters."
        )
    if any(character in raw_base for character in ("\r", "\n")):
        raise RemoteMediaConfigurationError(
            "AAVA_PBX_MEDIA_BASE_URL contains characters unsupported by the PBX route check."
        )

    try:
        parsed = urlsplit(raw_base)
        # Accessing port performs urllib's numeric/range validation.
        parsed.port
    except ValueError as exc:
        raise RemoteMediaConfigurationError(
            "AAVA_PBX_MEDIA_BASE_URL must be a valid absolute http(s) URL."
        ) from exc
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise RemoteMediaConfigurationError(
            "AAVA_PBX_MEDIA_BASE_URL must be an absolute http(s) URL."
        )
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise RemoteMediaConfigurationError(
            "AAVA_PBX_MEDIA_BASE_URL must not contain credentials, query text, or a fragment."
        )
    if any(character in parsed.netloc for character in (",", "(", ")")):
        raise RemoteMediaConfigurationError(
            "AAVA_PBX_MEDIA_BASE_URL contains an invalid host."
        )
    path = parsed.path.rstrip("/")
    if not path:
        raise RemoteMediaConfigurationError(
            "AAVA_PBX_MEDIA_BASE_URL must include the media endpoint path."
        )
    base = urlunsplit((parsed.scheme, parsed.netloc, path, "", ""))
    return base, key


def _http_configuration(
    configuration: MediaConfiguration | None = None,
) -> tuple[str, str]:
    snapshot = configuration or media_configuration_snapshot()
    if snapshot.mode != "http" or not snapshot.base_url or not snapshot.signing_key:
        raise RemoteMediaConfigurationError(
            "HTTP remote media delivery is not configured."
        )
    return snapshot.base_url, snapshot.signing_key


def signature_for(
    filename: str,
    *,
    revision: str | None = None,
    configuration: MediaConfiguration | None = None,
) -> str:
    name = validate_filename(filename)
    snapshot = configuration or media_configuration_snapshot()
    _base, key = _http_configuration(snapshot)
    content_revision = validate_revision(
        revision
        or media_content_revision(filename, max_bytes=snapshot.upload_max_bytes)
    )
    payload = f"{name}\n{content_revision}"
    return hmac.new(
        key.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256
    ).hexdigest()


def signature_matches(
    filename: str,
    supplied: str,
    *,
    revision: str | None = None,
    configuration: MediaConfiguration | None = None,
) -> bool:
    candidate = str(supplied or "").removeprefix("aava1-")
    if not _SHA256_HEX.fullmatch(candidate):
        return False
    try:
        content_revision = validate_revision(str(revision or ""))
        expected = signature_for(
            filename,
            revision=content_revision,
            configuration=configuration,
        )
    except (OSError, RemoteMediaConfigurationError, TypeError, ValueError):
        return False
    return hmac.compare_digest(expected, candidate)


def pbx_route_probe(
    *,
    lifetime_seconds: int = 120,
    configuration: MediaConfiguration | None = None,
) -> tuple[str, str]:
    """Build a short-lived text probe that bypasses Asterisk's media cache."""
    snapshot = configuration or media_configuration_snapshot()
    base, key = _http_configuration(snapshot)
    lifetime = max(1, min(int(lifetime_seconds), _MAX_PROBE_LIFETIME_SECONDS))
    expires = int(time.time()) + lifetime
    nonce = secrets.token_hex(8)
    payload = f"{_PROBE_SCOPE}\n{expires}\n{nonce}"
    signature = hmac.new(
        key.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256
    ).hexdigest()
    parsed = urlsplit(base)
    probe_path = quote(
        f"{parsed.path.rstrip('/')}/{_PROBE_SCOPE}/{expires}/{nonce}",
        safe="/%:@!$&'*+-._~;=",
    )
    url = urlunsplit(
        (
            parsed.scheme,
            parsed.netloc,
            probe_path,
            urlencode({"signature": signature}),
            "",
        )
    )
    return url, pbx_route_probe_marker(nonce)


def pbx_route_probe_marker(nonce: str) -> str:
    candidate = str(nonce or "")
    if not _PROBE_NONCE.fullmatch(candidate):
        raise ValueError("Invalid PBX route probe nonce")
    # One key/value field survives both ordinary CURL output and Asterisk's
    # global hashcompat transformation without changing a PBX-wide option.
    return f"aava_pbx_route={candidate}"


def pbx_route_probe_matches(
    expires: int | str,
    nonce: str,
    supplied: str,
    *,
    configuration: MediaConfiguration | None = None,
) -> bool:
    candidate = str(supplied or "")
    nonce_value = str(nonce or "")
    if not _SHA256_HEX.fullmatch(candidate) or not _PROBE_NONCE.fullmatch(nonce_value):
        return False
    try:
        expiry = int(expires)
        now = int(time.time())
        if expiry < now or expiry > now + _MAX_PROBE_LIFETIME_SECONDS:
            return False
        snapshot = configuration or media_configuration_snapshot()
        _base, key = _http_configuration(snapshot)
        payload = f"{_PROBE_SCOPE}\n{expiry}\n{nonce_value}"
        expected = hmac.new(
            key.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256
        ).hexdigest()
    except (RemoteMediaConfigurationError, TypeError, ValueError):
        return False
    return hmac.compare_digest(expected, candidate)


def media_delivery_for_filename(
    filename: str,
    *,
    revision: str | None = None,
    configuration: MediaConfiguration | None = None,
) -> tuple[str, str]:
    """Build an Asterisk URI and return the mode used to build it."""
    name = validate_filename(filename)
    snapshot = configuration or media_configuration_snapshot()
    mode = snapshot.mode
    if mode in {"local", "shared"}:
        return f"sound:ai-generated/{name[:-5]}", mode
    if mode == "http":
        base, key = _http_configuration(snapshot)
        content_revision = validate_revision(
            revision
            or media_content_revision(name, max_bytes=snapshot.upload_max_bytes)
        )
        signature = hmac.new(
            key.encode("utf-8"),
            f"{name}\n{content_revision}".encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        query = urlencode({"signature": "aava1-" + signature})
        return (
            f"sound:{base}/{content_revision}/{quote(name, safe='')}?{query}",
            mode,
        )
    raise RemoteMediaConfigurationError(
        "Remote PBX media delivery is not configured. Set AAVA_REMOTE_MEDIA_MODE "
        "to 'shared' or 'http' before uploading or starting a campaign."
    )


def media_uri_for_filename(filename: str) -> str:
    """Build the Asterisk URI matching the configured delivery topology."""
    uri, _mode = media_delivery_for_filename(filename)
    return uri


def signed_media_from_uri(
    media_uri: str,
    *,
    configuration: MediaConfiguration | None = None,
) -> tuple[str, str] | None:
    """Return the filename and content revision for one signed Ava media URL."""
    uri = str(media_uri or "").strip()
    if not uri.startswith("sound:"):
        return None
    try:
        snapshot = configuration or media_configuration_snapshot()
        base, _key = _http_configuration(snapshot)
    except RemoteMediaConfigurationError:
        return None
    try:
        parsed = urlsplit(uri[6:])
    except ValueError:
        return None
    if not uri_targets_media_endpoint(uri, configuration=snapshot):
        return None
    configured = urlsplit(base)
    suffix = parsed.path[len(configured.path.rstrip("/") + "/") :]
    segments = suffix.split("/")
    if len(segments) == 2:
        revision = segments[0]
        name = unquote(segments[1])
    else:
        return None
    query = parse_qs(parsed.query, keep_blank_values=True)
    if set(query) != {"signature"} or len(query["signature"]) != 1:
        return None
    try:
        content_revision = validate_revision(revision)
        name = validate_filename(name)
    except ValueError:
        return None
    if not signature_matches(
        name,
        query["signature"][0],
        revision=content_revision,
        configuration=snapshot,
    ):
        return None
    return name, content_revision


def signed_filename_from_uri(
    media_uri: str,
    *,
    configuration: MediaConfiguration | None = None,
) -> str | None:
    """Return the local filename when *media_uri* is one of our signed URLs."""
    signed = signed_media_from_uri(
        media_uri, configuration=configuration
    )
    return signed[0] if signed else None


def uri_targets_media_endpoint(
    media_uri: str, *, configuration: MediaConfiguration | None = None
) -> bool:
    """Return whether a sound URI points at Ava's configured media endpoint."""
    uri = str(media_uri or "").strip()
    if not uri.startswith("sound:"):
        return False
    try:
        base, _key = _http_configuration(configuration)
    except RemoteMediaConfigurationError:
        return False
    try:
        parsed = urlsplit(uri[6:])
        configured = urlsplit(base)
    except ValueError:
        return False
    return (
        parsed.scheme == configured.scheme
        and parsed.netloc == configured.netloc
        and parsed.path.startswith(configured.path.rstrip("/") + "/")
    )


def looks_like_ava_media_uri(media_uri: str) -> bool:
    """Recognize an Ava-managed URI even when its saved origin is now stale."""
    uri = str(media_uri or "").strip()
    if not uri.startswith(("sound:http://", "sound:https://")):
        return False
    try:
        parsed = urlsplit(uri[6:])
    except ValueError:
        return False
    segments = parsed.path.rsplit("/", 2)
    # New issued URLs carry an explicit namespace, surviving origin/key
    # changes without mistaking vendor content-addressed URLs for Ava media.
    query = parse_qs(parsed.query, keep_blank_values=True)
    issued = query.get("signature", [""])[0]
    if "/api/pbx-media/" not in parsed.path and not (
        issued.startswith("aava1-") and _SHA256_HEX.fullmatch(issued[6:])
    ):
        return False
    name = unquote(segments[-1])
    try:
        validate_filename(name)
    except ValueError:
        return False
    query = parse_qs(parsed.query, keep_blank_values=True)
    return "signature" in query
