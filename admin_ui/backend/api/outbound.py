# P10 exceptions: async/durable lifecycle routines retain cohesive ownership;
# explicit runtime validation replaces removable assertions at effect boundaries.
"""
Outbound Campaign Dialer API endpoints (Milestone 22).

MVP scope:
- Campaign CRUD + status transitions (running/paused/stopped)
- CSV/XLSX lead import and manual lead entry (skip_existing default)
- Leads list + ignore/recycle/delete
- Attempts list + basic stats
- Voicemail drop media upload + WAV preview (for browser playback)
- Optional consent media upload + WAV preview (for browser playback)
"""

import audioop
import aiohttp
import asyncio
import csv
import hashlib
import io
import json
import logging
import os
import re
import stat
import sys
import threading
import time
import uuid
import wave
import zipfile
from dataclasses import asdict
from datetime import date, datetime, time as datetime_time, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlsplit, urlunsplit

from fastapi import APIRouter, File, HTTPException, Query, Request, UploadFile
from fastapi.responses import Response
from pydantic import BaseModel, Field

# Add the project root before importing shared engine modules. The resolved
# fallback keeps direct Admin-backend test runs working outside containers.
project_root = os.environ.get("PROJECT_ROOT") or str(Path(__file__).resolve().parents[3])
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from src.audio.resampler import resample_audio
from src.core.outbound_config import VOICEMAIL_RECORDING_REQUIRED, voicemail_drop_enabled, consent_gate_enabled
from services.credential_spans import credential_spans
from services import bounded_io, configuration_lock
from services import remote_pbx_media
from services import pbx_probe_ownership
from services.yaml_secrets import _fingerprint, _marker, has_markers
from services.private_inputs import PrivateInputRoute
from src.core.outbound_schedule import normalize_outbound_daily_window
from src.core.outbound_store import outbound_flag_enabled

try:
    import fcntl
except ImportError:  # pragma: no cover - production containers are Linux
    fcntl = None  # type: ignore

try:
    from zoneinfo import ZoneInfo, available_timezones
except Exception:  # pragma: no cover
    ZoneInfo = None  # type: ignore
    available_timezones = None  # type: ignore

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/outbound", tags=["outbound"], route_class=PrivateInputRoute)

_pending_probe_cleanup: set[str] = set()
_claimed_probe_cleanup: set[str] = set()
_active_probe_resources: set[str] = set()
_probe_channel_applications: dict[str, str] = {}
_uncertain_probe_creates: set[str] = set()
_probe_create_tasks: set[asyncio.Task] = set()
_probe_cleanup_tasks: set[asyncio.Task] = set()
_probe_owners: dict[str, pbx_probe_ownership.Ownership] = {}
_probe_journal_paths: dict[str, Path] = {}
_media_thread_lock = threading.Lock()
_LOCAL_MEDIA_FINGERPRINT_MAX_BYTES = 1024 * 1024 * 1024
_PBX_ROUTE_PROBE_ENDPOINT = "Local/aava-route-probe@aava-route-probe/n"
_PBX_ROUTE_PROBE_APP_ARG = "pbx-http-route-probe"
_PBX_ROUTE_CURL_TIMEOUT_SECONDS = 10.0
_PBX_ROUTE_CLEANUP_RESERVE_SECONDS = 2.0


def _acquire_media_mutation_lock(*, deadline: float | None = None):
    """Serialize media replacement; Start waits before taking any DB lock."""
    if deadline is None:
        _media_thread_lock.acquire()
    elif not _media_thread_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise ValueError("campaign Start media lock deadline expired")
    descriptor: int | None = None
    try:
        media_dir = _media_dir()
        pbx_probe_ownership.durable_makedirs(Path(media_dir), mode=0o755)
        descriptor = os.open(
            os.path.join(media_dir, ".aava-media.lock"),
            os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0),
            0o600,
        )
        if fcntl is not None:
            while True:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | (fcntl.LOCK_NB if deadline is not None else 0))
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise ValueError("campaign Start media lock deadline expired")
                    time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))
    except Exception:
        if descriptor is not None:
            os.close(descriptor)
        _media_thread_lock.release()
        raise

    def release() -> None:
        try:
            if fcntl is not None:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)
            _media_thread_lock.release()

    return release

def _dotenv_value(key: str) -> Optional[str]:
    """Read a key from the project's `.env` file (best-effort)."""
    try:
        env_path = os.path.join(project_root, ".env")
        if not os.path.exists(env_path):
            return None
        from dotenv import dotenv_values

        raw = dotenv_values(env_path)
        val = raw.get(key)
        if val is None:
            return None
        return str(val).strip()
    except Exception:
        return None


def _get_outbound_store():
    try:
        from src.core.outbound_store import get_outbound_store
        return get_outbound_store()
    except ImportError as e:
        logger.error("Failed to import outbound_store module: %s", e)
        raise HTTPException(status_code=500, detail="Outbound dialer module not available")


def _media_dir() -> str:
    return str(remote_pbx_media.MEDIA_ROOT)


def _delivery(
    filename: str,
    configuration: remote_pbx_media.MediaConfiguration | None = None,
    *,
    revision: str | None = None,
) -> tuple[str, str]:
    try:
        return remote_pbx_media.media_delivery_for_filename(
            filename, revision=revision, configuration=configuration
        )
    except remote_pbx_media.RemoteMediaConfigurationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


def _persist_ulaw(prefix: str, ulaw_data: bytes) -> tuple[str, str]:
    filename = f"{prefix}-{uuid.uuid4().hex[:10]}.ulaw"
    revision = hashlib.sha256(ulaw_data).hexdigest()
    media_uri, delivery_mode = _delivery(filename, revision=revision)
    if (
        delivery_mode in {"shared", "http"}
        and len(ulaw_data) > remote_pbx_media.remote_prompt_max_bytes()
    ):
        raise HTTPException(
            status_code=413,
            detail=(
                "Remote outbound prompts may not exceed "
                f"{remote_pbx_media.REMOTE_PROMPT_MAX_SECONDS} seconds."
            ),
        )
    if delivery_mode == "http" and len(ulaw_data) > _vm_upload_max_bytes():
        raise HTTPException(
            status_code=413,
            detail="Converted recording exceeds AAVA_VM_UPLOAD_MAX_BYTES.",
        )
    release_media_lock = _acquire_media_mutation_lock()
    temporary = ""
    try:
        media_dir = _media_dir()
        path = os.path.join(media_dir, filename)
        temporary = f"{path}.tmp-{uuid.uuid4().hex}"
        with open(temporary, "xb") as handle:
            handle.write(ulaw_data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        pbx_probe_ownership._sync_directory(Path(path).parent)
    finally:
        try:
            if temporary:
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass
        finally:
            release_media_lock()
    return media_uri, delivery_mode


def _ari_url(resource: str) -> str:
    host = remote_pbx_media.setting("ASTERISK_HOST", "127.0.0.1", live=False).strip()
    scheme = remote_pbx_media.setting("ASTERISK_ARI_SCHEME", "http", live=False).lower()
    if scheme not in {"http", "https"}:
        raise HTTPException(status_code=409, detail="ASTERISK_ARI_SCHEME must be http or https")
    try:
        port = int(remote_pbx_media.setting("ASTERISK_ARI_PORT", "8088", live=False))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail="ASTERISK_ARI_PORT is invalid") from exc
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"{scheme}://{host}:{port}/ari/{resource.lstrip('/')}"


def _ari_credentials() -> tuple[str, str]:
    username = os.getenv("ASTERISK_ARI_USERNAME") or os.getenv("ARI_USERNAME")
    password = os.getenv("ASTERISK_ARI_PASSWORD") or os.getenv("ARI_PASSWORD")
    if not username or not password:
        raise HTTPException(
            status_code=409,
            detail="ARI credentials are required to verify remote PBX media delivery.",
        )
    return username, password


def _ari_ssl_verify() -> bool:
    return remote_pbx_media.setting("ASTERISK_ARI_SSL_VERIFY", "true", live=False).lower() not in {
        "0", "false", "no",
    }


def _ari_events_url() -> str:
    parsed = urlsplit(_ari_url("events"))
    scheme = "wss" if parsed.scheme == "https" else "ws"
    return urlunsplit((scheme, parsed.netloc, parsed.path, "", ""))


def _ari_connection_snapshot() -> Dict[str, Any]:
    base = _ari_url("").rstrip("/")
    parsed = urlsplit(base)
    events_scheme = "wss" if parsed.scheme == "https" else "ws"
    events_url = urlunsplit(
        (events_scheme, parsed.netloc, f"{parsed.path}/events", "", "")
    )
    username, password = _ari_credentials()
    return {
        "base_url": base,
        "events_url": events_url,
        "username": username,
        "password": password,
        "ssl_verify": _ari_ssl_verify(),
    }


class _ARIResponseError(HTTPException):
    def __init__(self, status: int, message: str | None = None):
        super().__init__(409, f"Remote PBX media verification failed (ARI HTTP {status}).")
        self.ari_status = status
        self.ari_message = message


async def _ari_request_json(
    method: str,
    resource: str,
    *,
    params: Optional[Dict[str, Any]] = None,
    json_body: Optional[Dict[str, Any]] = None,
    expected_statuses: tuple[int, ...] = (200,),
    connection: Optional[Dict[str, Any]] = None,
    timeout_seconds: float = 5.0,
) -> Any:
    connection = connection or _ari_connection_snapshot()
    timeout = aiohttp.ClientTimeout(total=max(0.1, float(timeout_seconds)))
    try:
        async with aiohttp.ClientSession(
            timeout=timeout,
            auth=aiohttp.BasicAuth(connection["username"], connection["password"]),
        ) as session:
            async with session.request(
                method,
                f"{connection['base_url']}/{resource.lstrip('/')}",
                params=params,
                json=json_body,
                ssl=connection["ssl_verify"],
            ) as response:
                if response.status not in expected_statuses:
                    message = None
                    try:
                        body = await response.json(content_type=None)
                        if isinstance(body, dict):
                            message = body.get("message")
                    except (aiohttp.ClientError, ValueError):
                        pass
                    raise _ARIResponseError(response.status, message)
                if response.status in {204, 404}:
                    # DELETE must distinguish positive removal from absence.
                    return 404 if method == "DELETE" and response.status == 404 else None
                result = await response.json(content_type=None)
                if not isinstance(result, (dict, list)):
                    raise ValueError("ARI returned a malformed success body")
                return result
    except HTTPException:
        raise
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
        raise HTTPException(
            status_code=409,
            detail="Remote PBX media verification could not reach Asterisk ARI.",
        ) from exc


async def _ari_get_json(resource: str) -> Any:
    return await _ari_request_json("GET", resource)


async def _assert_http_media_module() -> None:
    module = await _ari_get_json("asterisk/modules/res_http_media_cache.so")
    if not isinstance(module, dict) or str(module.get("status") or "").lower() != "running":
        raise HTTPException(
            status_code=409,
            detail="Asterisk res_http_media_cache is not running for remote media delivery.",
        )


async def _assert_pbx_curl_module() -> None:
    module = await _ari_get_json("asterisk/modules/func_curl.so")
    if (
        not isinstance(module, dict)
        or str(module.get("status") or "").lower() != "running"
    ):
        raise HTTPException(
            status_code=409,
            detail=(
                "Asterisk func_curl is not running for the bounded live "
                "PBX route check."
            ),
        )


def _deadline_remaining(deadline: float) -> float:
    return max(0.0, deadline - asyncio.get_running_loop().time())


def _pbx_route_probe_matches(value: Any, expected_marker: str) -> bool:
    """Accept the complete marker in plain and Asterisk hash-compatible form.

    Headers are disabled on this channel only. With hashcompat disabled CURL
    returns ``name=value``; with it enabled CURL returns the field's value.
    The separate playback check can use cached media, not a fresh HTTP fetch.
    """
    name, separator, marker_value = expected_marker.partition("=")
    if separator != "=" or not name or not marker_value:
        return False
    candidate = str(value or "")
    return candidate == expected_marker or candidate == marker_value


async def _set_and_verify_pbx_curl_timeout(
    channel_resource: str,
    timeout_seconds: float,
    *,
    connection: Dict[str, Any],
    deadline: float,
) -> None:
    """Bound CURL on the temporary channel without changing PBX-wide options."""
    value = f"{max(0.1, float(timeout_seconds)):.3f}".rstrip("0").rstrip(".")
    remaining = _deadline_remaining(deadline)
    if remaining <= 0:
        raise asyncio.TimeoutError
    await _ari_request_json(
        "POST",
        f"{channel_resource}/variable",
        params={"variable": "CURLOPT(httptimeout)", "value": value},
        expected_statuses=(204,),
        connection=connection,
        timeout_seconds=min(2.0, remaining),
    )
    remaining = _deadline_remaining(deadline)
    if remaining <= 0:
        raise asyncio.TimeoutError
    result = await _ari_request_json(
        "GET",
        f"{channel_resource}/variable",
        params={"variable": "CURLOPT(httptimeout)"},
        connection=connection,
        timeout_seconds=min(2.0, remaining),
    )
    try:
        observed = float(result["value"])
    except (KeyError, TypeError, ValueError):
        observed = -1.0
    if abs(observed - float(value)) > 0.001:
        raise HTTPException(
            status_code=409,
            detail="The remote PBX did not retain the bounded HTTP transfer timeout.",
        )


async def _set_pbx_curl_body_only(
    channel_resource: str, *, connection: Dict[str, Any], deadline: float
) -> None:
    for method in ("POST", "GET"):
        remaining = _deadline_remaining(deadline)
        if remaining <= 0:
            raise asyncio.TimeoutError
        params = {"variable": "CURLOPT(header)"}
        if method == "POST":
            params["value"] = "no"
        result = await _ari_request_json(
            method, f"{channel_resource}/variable", params=params,
            expected_statuses=(204,) if method == "POST" else (200,),
            connection=connection, timeout_seconds=min(2.0, remaining),
        )
        if method == "GET" and (
            not isinstance(result, dict)
            or str(result.get("value", "")) != "0"
        ):
            raise HTTPException(
                status_code=409,
                detail="The remote PBX did not disable headers on the probe channel.",
            )


async def _read_signed_media_before_deadline(
    filename: str,
    expected_revision: str,
    *,
    max_bytes: int,
    deadline: float | None,
) -> bytes:
    remaining = (
        remote_pbx_media.START_QUALIFICATION_TIMEOUT_SECONDS
        if deadline is None
        else _deadline_remaining(deadline)
    )
    if remaining <= 0:
        raise HTTPException(
            status_code=409,
            detail="Remote PBX media qualification exceeded its request deadline.",
        )
    try:
        return await remote_pbx_media.read_media_content_isolated(
            filename,
            expected_revision,
            max_bytes=max_bytes,
            timeout_seconds=remaining,
        )
    except (asyncio.TimeoutError, TimeoutError) as exc:
        raise HTTPException(
            status_code=409,
            detail="Remote PBX media qualification exceeded its request deadline.",
        ) from exc


def _regular_media_revision(path: Path, *, max_bytes: int) -> str:
    """Hash one small prompt while proving the opened inode stayed unchanged."""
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
        linked = os.stat(path, follow_symlinks=False)
        if (
            not stat.S_ISREG(opened_before.st_mode)
            or not stat.S_ISREG(linked.st_mode)
            or (opened_before.st_dev, opened_before.st_ino)
            != (linked.st_dev, linked.st_ino)
        ):
            raise OSError("prompt is not the opened regular file")
        if opened_before.st_size > max_bytes:
            raise HTTPException(
                status_code=409,
                detail="The selected outbound recording exceeds the supported size limit.",
            )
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
                raise HTTPException(
                    status_code=409,
                    detail="The selected outbound recording exceeds the supported size limit.",
                )
        opened_after = os.fstat(descriptor)
        if (
            opened_before.st_size,
            opened_before.st_mtime_ns,
            opened_before.st_ctime_ns,
        ) != (
            opened_after.st_size,
            opened_after.st_mtime_ns,
            opened_after.st_ctime_ns,
        ):
            raise OSError("prompt changed while it was being verified")
        return hashlib.sha256(
            (
                f"{opened_after.st_dev}:{opened_after.st_ino}:"
                f"{opened_after.st_size}:{opened_after.st_mtime_ns}:"
                f"{digest.hexdigest()}"
            ).encode("ascii")
        ).hexdigest()
    except OSError as exc:
        raise HTTPException(
            status_code=409,
            detail="The selected outbound recording changed or is not a regular file.",
        ) from exc
    finally:
        if descriptor is not None:
            os.close(descriptor)


def _media_content_revisions(
    media_uris: List[str],
    configuration: remote_pbx_media.MediaConfiguration | None = None,
) -> Dict[str, str]:
    revisions: Dict[str, str] = {}
    snapshot = configuration or remote_pbx_media.media_configuration_snapshot()
    mode = snapshot.mode
    max_bytes = _LOCAL_MEDIA_FINGERPRINT_MAX_BYTES
    if mode == "shared":
        max_bytes = remote_pbx_media.remote_prompt_max_bytes()
    elif mode == "http":
        max_bytes = min(max_bytes, remote_pbx_media.remote_prompt_max_bytes())
    for raw_uri in media_uris:
        uri = str(raw_uri or "").strip()
        path: Path | None = None
        if mode == "http":
            signed = remote_pbx_media.signed_media_from_uri(
                uri, configuration=snapshot
            )
            if signed:
                name, expected_revision = signed
                path = remote_pbx_media.media_path(name)
                try:
                    actual_revision = remote_pbx_media.media_content_revision(
                        name, max_bytes=max_bytes
                    )
                except remote_pbx_media.MediaFileTooLargeError as exc:
                    raise HTTPException(
                        status_code=409,
                        detail="The selected outbound recording exceeds the supported size limit.",
                    ) from exc
                except OSError as exc:
                    raise HTTPException(
                        status_code=409,
                        detail="The selected outbound recording changed or is not a regular file.",
                    ) from exc
                if actual_revision != expected_revision:
                    raise HTTPException(
                        status_code=409,
                        detail="The selected outbound recording changed after its media URL was created.",
                    )
        elif uri.startswith("sound:ai-generated/"):
            base = _safe_ai_generated_basename(uri)
            resolved = _find_media_ulaw_path(base)
            if not resolved:
                raise HTTPException(409, "The selected generated outbound recording is missing.")
            path = Path(resolved)
        if path is not None:
            revisions[uri] = _regular_media_revision(path, max_bytes=max_bytes)
    return revisions


def _assert_media_content_revisions(
    media_uris: List[str],
    expected: Dict[str, str],
    configuration: remote_pbx_media.MediaConfiguration | None = None,
) -> None:
    if _media_content_revisions(media_uris, configuration) != expected:
        raise HTTPException(
            status_code=409,
            detail="An outbound recording changed during start verification.",
        )


async def _media_content_revisions_before_deadline(
    media_uris: List[str],
    deadline: float,
    configuration: remote_pbx_media.MediaConfiguration | None = None,
) -> Dict[str, str]:
    remaining = _deadline_remaining(deadline)
    if remaining <= 0:
        raise HTTPException(
            status_code=409,
            detail="Remote PBX media qualification exceeded its request deadline.",
        )
    try:
        snapshot = configuration or (await bounded_io.run(remote_pbx_media.media_configuration_snapshot))
        payload = json.dumps({"uris": media_uris, "configuration": asdict(snapshot),
                              "media_root": str(remote_pbx_media.MEDIA_ROOT),
                              "media_dir": _media_dir()}).encode()
        if len(payload) > 65536:
            raise HTTPException(409, "Outbound media qualification input exceeds its bound.")
        output = await remote_pbx_media.media_fingerprints_isolated(payload, timeout_seconds=remaining)
        result = json.loads(output)
        if not isinstance(result, dict) or any(not isinstance(k, str) or not isinstance(v, str) for k, v in result.items()):
            raise ValueError("invalid fingerprint worker result")
        return result
    except (asyncio.TimeoutError, OSError, ValueError) as exc:
        raise HTTPException(409, "Outbound recording verification failed or exceeded its request deadline.") from exc


async def _assert_media_content_revisions_before_deadline(
    media_uris: List[str],
    expected: Dict[str, str],
    deadline: float,
    configuration: remote_pbx_media.MediaConfiguration | None = None,
) -> None:
    current = await _media_content_revisions_before_deadline(
        media_uris, deadline, configuration
    )
    if current != expected:
        raise HTTPException(
            status_code=409,
            detail="An outbound recording changed during start verification.",
        )


async def _request_probe_resource_delete(
    resource: str,
    *,
    connection: Dict[str, Any],
    deadline: float,
) -> bool:
    """Make a bounded best effort to request deletion of one ARI resource."""
    for attempt in range(3):
        remaining = _deadline_remaining(deadline)
        if remaining <= 0:
            break
        try:
            deletion = await asyncio.wait_for(
                _ari_request_json(
                    "DELETE",
                    resource,
                    # A 404 cannot settle an ambiguous bridge/playback create:
                    # its effect may still arrive after the HTTP task timed out.
                    expected_statuses=(204,) if resource in _uncertain_probe_creates else (204, 404),
                    connection=connection,
                ),
                timeout=min(5.0, remaining),
            )
            if deletion != 404:
                owner = _probe_owners.get(resource)
                if owner is not None:
                    # Fsync positive evidence before any absence check. A crash
                    # before this write remains uncertain and fails closed.
                    try:
                        await pbx_probe_ownership.run(owner.settled, resource, evidence="delete_ack", deadline=deadline)
                    except OSError:
                        # Keep the observed ACK in this owner through absence
                        # confirmation; finish retries its durable write first.
                        logger.warning("PBX deletion ACK persistence will be retried")
                _uncertain_probe_creates.discard(resource)
            return True
        except (HTTPException, asyncio.TimeoutError):
            if attempt < 2 and _deadline_remaining(deadline) > 0.25:
                await asyncio.sleep(0.25)
    return False


async def _confirm_probe_resource_absent(
    resource: str,
    *,
    delete_acknowledged: bool,
    connection: Dict[str, Any],
    deadline: float,
) -> bool:
    """Retire channel ownership only after its unique application is gone."""
    if not resource.startswith("channels/") and (
        not delete_acknowledged or resource in _uncertain_probe_creates
    ):
        return False

    while _deadline_remaining(deadline) > 0:
        remaining = _deadline_remaining(deadline)
        try:
            application = _probe_channel_applications.get(resource)
            if application:
                state = await asyncio.wait_for(
                    _ari_request_json(
                        "GET", f"applications/{application}",
                        expected_statuses=(200, 404), connection=connection,
                    ),
                    timeout=min(2.0, remaining),
                )
                if state is not None:
                    # A delayed create can arrive after the first DELETE/404
                    # and keep this app alive. Continue deleting these exact
                    # owned IDs while awaiting server-side app disappearance.
                    await _request_probe_resource_delete(
                        resource, connection=connection, deadline=deadline
                    )
                    await asyncio.sleep(min(0.05, _deadline_remaining(deadline)))
                    continue
                # A late /channels/create cannot remain in this closed Stasis
                # app. Still confirm both generated channel IDs are absent.
                remaining = _deadline_remaining(deadline)
                if remaining <= 0:
                    break
            state = await asyncio.wait_for(
                _ari_request_json(
                    "GET",
                    resource,
                    expected_statuses=(200, 404),
                    connection=connection,
                ),
                timeout=min(2.0, remaining),
            )
            if state is None:
                _probe_channel_applications.pop(resource, None)
                _uncertain_probe_creates.discard(resource)
                return True
            if application:
                await _request_probe_resource_delete(
                    resource, connection=connection, deadline=deadline
                )
        except (HTTPException, asyncio.TimeoutError):
            pass
        if _deadline_remaining(deadline) > 0.05:
            await asyncio.sleep(0.05)
    return False


async def _cleanup_probe_resource(
    resource: str,
    *,
    connection: Dict[str, Any],
    deadline: float,
    register: bool = True,
) -> bool:
    """Retry a generated ARI resource until it is gone or the deadline expires."""
    delete_acknowledged = await _request_probe_resource_delete(
        resource, connection=connection, deadline=deadline
    )
    confirmed = await _confirm_probe_resource_absent(
        resource,
        delete_acknowledged=delete_acknowledged,
        connection=connection,
        deadline=deadline,
    )
    if confirmed:
        _pending_probe_cleanup.discard(resource)
        return True

    if register:
        _pending_probe_cleanup.add(resource)
    return False


async def _retry_pending_probe_cleanup(
    *, connection: Dict[str, Any], deadline: float
) -> None:
    for resource, path in tuple(_probe_journal_paths.items()):
        if not await bounded_io.run(path.exists, deadline=deadline):
            _pending_probe_cleanup.discard(resource)
            _uncertain_probe_creates.discard(resource)
            _probe_channel_applications.pop(resource, None)
            _probe_journal_paths.pop(resource, None)
    try:
        recovered = await pbx_probe_ownership.run(pbx_probe_ownership.recover, connection, deadline=deadline)
    except (OSError, ValueError, pbx_probe_ownership.ProbeOwnershipBusy) as exc:
        raise HTTPException(409, "Retained remote PBX probe ownership requires reconciliation.") from exc
    for owner in recovered:
        _register_probe_owner(owner)
        _pending_probe_cleanup.update(owner.data["resources"])
    # Cancellation of the request must not release the recovery flocks while
    # its cleanup is still running. The retained task owns both to completion.
    async def reconcile():
        try:
            await _reconcile_pending_probe_cleanup(connection=connection, deadline=deadline)
        finally:
            for owner in recovered:
                retained = getattr(owner, "finish_task", None)
                if retained is not None and not retained.done():
                    continue
                owner.close()
                for resource in tuple(_probe_owners):
                    if _probe_owners[resource] is owner:
                        _probe_owners.pop(resource)

    task = _retain_probe_task(asyncio.create_task(reconcile()), _probe_cleanup_tasks)
    await asyncio.shield(task)


def _register_probe_owner(owner: pbx_probe_ownership.Ownership) -> None:
    for resource in owner.data["resources"]:
        _probe_owners[resource] = owner
        _probe_journal_paths[resource] = owner.path
        if owner.data["application"] and resource.startswith("channels/"):
            _probe_channel_applications[resource] = owner.data["application"]
    _uncertain_probe_creates.difference_update(owner.data["resources"])
    _uncertain_probe_creates.update(owner.data["uncertain"])


async def _own_probe(resources: tuple[str, ...], application: str | None, connection: dict, *, deadline: float) -> None:
    try:
        _register_probe_owner(await pbx_probe_ownership.run(pbx_probe_ownership.create, resources, application, connection, deadline=deadline))
    except (OSError, ValueError, pbx_probe_ownership.ProbeOwnershipBusy) as exc:
        raise HTTPException(409, "Cannot retain remote PBX probe ownership before creation.") from exc


def _retain_probe_task(task: asyncio.Task, registry: set[asyncio.Task]) -> asyncio.Task:
    registry.add(task)
    def completed(result: asyncio.Task) -> None:
        registry.discard(result)
        if not result.cancelled():
            result.exception()
    task.add_done_callback(completed)
    return task


def _start_probe_cleanup(resources: tuple[str, ...], connection: dict, deadline: float) -> asyncio.Task:
    _pending_probe_cleanup.update(resources)

    async def cleanup():
        for owner in {_probe_owners[r] for r in resources if r in _probe_owners}:
            try:
                await pbx_probe_ownership.run(owner.cleaning, deadline=deadline)
            except OSError:
                # The pre-dispatch record still owns the resources. Failure to
                # update its phase must never prevent remote cleanup from running.
                logger.warning("Could not persist PBX probe cleanup phase", exc_info=True)
        return await _cleanup_probe_resources(resources, connection=connection, deadline=deadline)

    return _retain_probe_task(asyncio.create_task(cleanup()), _probe_cleanup_tasks)


async def _reconcile_pending_probe_cleanup(
    *, connection: Dict[str, Any], deadline: float
) -> None:
    if _pending_probe_cleanup.intersection(_active_probe_resources):
        raise HTTPException(
            status_code=409,
            detail="A previous remote PBX media probe still requires cleanup.",
        )
    candidates = tuple(
        resource
        for resource in sorted(_pending_probe_cleanup)
        if resource in _pending_probe_cleanup
        and resource not in _active_probe_resources
    )
    if any(resource in _claimed_probe_cleanup for resource in candidates):
        raise HTTPException(
            status_code=409,
            detail="A previous remote PBX media probe still requires cleanup.",
        )
    resources = tuple(
        resource for resource in candidates if resource not in _claimed_probe_cleanup
    )
    if candidates and not resources:
        raise HTTPException(
            status_code=409,
            detail="A previous remote PBX media probe still requires cleanup.",
        )
    _claimed_probe_cleanup.update(resources)
    try:
        if resources and not await _cleanup_probe_resources(
            resources,
            connection=connection,
            deadline=deadline,
            retry_pending=True,
        ):
            raise HTTPException(
                status_code=409,
                detail="A previous remote PBX media probe still requires cleanup.",
            )
    finally:
        _claimed_probe_cleanup.difference_update(resources)


def _retain_probe_finish(owner, owned: set[str], confirmed: set[str]) -> None:
    previous = getattr(owner, "finish_task", None)
    if previous is not None and not previous.done():
        return
    _claimed_probe_cleanup.update(owned)

    async def persist():
        delay = 0.1
        try:
            while True:
                await asyncio.sleep(delay)
                try:
                    await pbx_probe_ownership.run(owner.finish, owned - confirmed, set(_uncertain_probe_creates))
                    break
                except OSError:
                    delay = min(delay * 2, 10.0)
            for resource in owned:
                if _probe_owners.get(resource) is owner:
                    _probe_owners.pop(resource)
                if resource in confirmed:
                    _pending_probe_cleanup.discard(resource)
                    _probe_journal_paths.pop(resource, None)
        finally:
            _claimed_probe_cleanup.difference_update(owned)

    owner.finish_task = _retain_probe_task(asyncio.create_task(persist()), _probe_cleanup_tasks)


async def _cleanup_probe_resources(
    resources: tuple[str, ...],
    *,
    connection: Dict[str, Any],
    deadline: float,
    retry_pending: bool = False,
) -> bool:
    confirmed: set[str] = set()
    delete_tasks: dict[str, asyncio.Task[Any]] = {}
    confirm_tasks: dict[str, asyncio.Task[Any]] = {}
    non_channel_confirms: dict[str, asyncio.Task[Any]] = {}
    try:
        delete_tasks = {
            resource: asyncio.create_task(
                _request_probe_resource_delete(
                    resource, connection=connection, deadline=deadline
                )
            )
            for resource in resources
        }
        # Channel DELETE is a soft-hangup request. Poll channel absence in
        # parallel so a slow DELETE response cannot consume the whole cleanup
        # window after Asterisk has already removed the channel.
        confirm_tasks = {
            resource: asyncio.create_task(
                _confirm_probe_resource_absent(
                    resource,
                    delete_acknowledged=False,
                    connection=connection,
                    deadline=deadline,
                )
            )
            for resource in resources
            if resource.startswith("channels/")
        }
        channel_resources = tuple(confirm_tasks)
        if channel_resources:
            channel_results = await asyncio.gather(
                *(confirm_tasks[resource] for resource in channel_resources),
                return_exceptions=True,
            )
            for resource, result in zip(channel_resources, channel_results):
                if result is True:
                    confirmed.add(resource)
                    _pending_probe_cleanup.discard(resource)
                    delete_task = delete_tasks[resource]
                    if not delete_task.done():
                        delete_task.cancel()

        delete_results = await asyncio.gather(
            *delete_tasks.values(), return_exceptions=True
        )
        acknowledgements = {
            resource: result is True
            for resource, result in zip(delete_tasks, delete_results)
        }
        non_channels = tuple(
            resource for resource in resources if not resource.startswith("channels/")
        )
        non_channel_confirms = {
            resource: asyncio.create_task(
                _confirm_probe_resource_absent(
                    resource,
                    delete_acknowledged=acknowledgements[resource],
                    connection=connection,
                    deadline=deadline,
                )
            )
            for resource in non_channels
        }
        non_channel_results = await asyncio.gather(
            *non_channel_confirms.values(), return_exceptions=True
        )
        for resource, result in zip(non_channel_confirms, non_channel_results):
            if result is True:
                confirmed.add(resource)
                _pending_probe_cleanup.discard(resource)
    finally:
        outstanding = [
            task
            for task in (*delete_tasks.values(), *confirm_tasks.values(), *non_channel_confirms.values())
            if not task.done()
        ]
        for task in outstanding:
            task.cancel()
        if outstanding:
            await asyncio.gather(*outstanding, return_exceptions=True)
        unresolved = set(resources).difference(confirmed)
        if retry_pending:
            unresolved.intersection_update(_pending_probe_cleanup)
        else:
            _pending_probe_cleanup.update(unresolved)
        _active_probe_resources.difference_update(resources)
        persistence_error = None
        for owner in {_probe_owners[r] for r in resources if r in _probe_owners}:
            owned = set(owner.data["resources"])
            try:
                await pbx_probe_ownership.run(owner.finish, owned - confirmed, set(_uncertain_probe_creates), deadline=deadline)
            except OSError as exc:
                _pending_probe_cleanup.update(owned)
                _retain_probe_finish(owner, owned, owned & confirmed)
                persistence_error = exc
            else:
                for resource in owned:
                    if _probe_owners.get(resource) is owner:
                        _probe_owners.pop(resource)
                for resource in owned & confirmed:
                    _probe_journal_paths.pop(resource, None)
        if persistence_error is not None:
            raise persistence_error
    return len(confirmed) == len(resources)


async def _observe_probe_playback(events, playback_resource: str, *, deadline: float) -> bool:
    """Observe terminal proof even when the POST response is lost or late."""
    while _deadline_remaining(deadline) > 0:
        message = await asyncio.wait_for(events.receive(), timeout=_deadline_remaining(deadline))
        if message.type == aiohttp.WSMsgType.TEXT:
            event = json.loads(message.data)
            playback = event.get("playback") if isinstance(event, dict) else None
            if (isinstance(event, dict) and event.get("type") == "PlaybackFinished"
                    and isinstance(playback, dict)
                    and playback.get("id") == playback_resource.split("/", 1)[1]):
                owner = _probe_owners.get(playback_resource)
                if owner is not None:
                    try:
                        await pbx_probe_ownership.run(owner.settled, playback_resource, evidence="terminal", deadline=deadline)
                    except OSError:
                        logger.warning("Terminal playback evidence persistence will be retried")
                _uncertain_probe_creates.discard(playback_resource)
                return str(playback.get("state") or "").lower() == "done"
        elif message.type in {aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR}:
            return False
    return False


async def _probe_http_media_on_pbx(media_uri: str, *, timeout_seconds: float = 30.0,
                                    deadline: float | None = None) -> None:
    task = _retain_probe_task(asyncio.create_task(
        _probe_http_media_on_pbx_owned(media_uri, timeout_seconds=timeout_seconds, deadline=deadline)
    ), _probe_cleanup_tasks)
    # A caller disconnect must not discard a short playback's terminal event.
    # The owned operation retains its websocket through the existing deadline.
    await asyncio.shield(task)


async def _probe_http_media_on_pbx_owned(
    media_uri: str,
    *,
    timeout_seconds: float = 30.0,
    deadline: float | None = None,
) -> None:
    """Play the saved URI on a holding bridge; Asterisk may use its cache."""
    loop = asyncio.get_running_loop()
    hard_deadline = deadline or (
        loop.time() + remote_pbx_media.START_QUALIFICATION_TIMEOUT_SECONDS
    )
    operation_deadline = (
        hard_deadline
        - remote_pbx_media.START_QUALIFICATION_CLEANUP_RESERVE_SECONDS
    )
    if operation_deadline <= loop.time():
        raise HTTPException(status_code=409, detail="Remote PBX media qualification timed out.")
    bridge_id = f"aava-media-probe-{uuid.uuid4().hex}"
    playback_id = f"aava-media-probe-{uuid.uuid4().hex}"
    application = f"aava-media-probe-{uuid.uuid4().hex}"
    playback_resource = f"playbacks/{playback_id}"
    bridge_resource = f"bridges/{bridge_id}"
    succeeded = False
    cleanup_failed = False
    connection = _ari_connection_snapshot()
    resources = (playback_resource, bridge_resource)
    await _retry_pending_probe_cleanup(
        connection=connection, deadline=operation_deadline
    )
    await _own_probe(resources, None, connection, deadline=operation_deadline)
    _active_probe_resources.update(resources)
    try:
        session_timeout = max(1.0, _deadline_remaining(operation_deadline))
        timeout = aiohttp.ClientTimeout(total=session_timeout)
        async with asyncio.timeout_at(operation_deadline):
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.ws_connect(
                    connection["events_url"],
                    params={
                        "app": application,
                        "subscribeAll": "true",
                    },
                    auth=aiohttp.BasicAuth(connection["username"], connection["password"]),
                    ssl=connection["ssl_verify"],
                ) as events:
                    await pbx_probe_ownership.run(_probe_owners[bridge_resource].creating, bridge_resource, deadline=operation_deadline)
                    _uncertain_probe_creates.add(bridge_resource)
                    await _ari_request_json(
                        "POST",
                        bridge_resource,
                        params={"type": "holding", "name": bridge_id},
                        expected_statuses=(200, 201),
                        connection=connection,
                    )
                    _uncertain_probe_creates.discard(bridge_resource)
                    await pbx_probe_ownership.run(_probe_owners[bridge_resource].created, bridge_resource, deadline=operation_deadline)
                    await pbx_probe_ownership.run(_probe_owners[playback_resource].creating, playback_resource, deadline=operation_deadline)
                    _uncertain_probe_creates.add(playback_resource)
                    observer = asyncio.create_task(_observe_probe_playback(
                        events, playback_resource,
                        deadline=min(operation_deadline, loop.time() + float(timeout_seconds)),
                    ))
                    try:
                        try:
                            await _ari_request_json(
                                "POST", f"{bridge_resource}/play/{playback_id}",
                                json_body={"media": media_uri, "announcer_format": "ulaw"},
                                expected_statuses=(200, 201), connection=connection,
                            )
                        except _ARIResponseError as exc:
                            if exc.ari_status == 404 and exc.ari_message == "Bridge not found":
                                try:
                                    await pbx_probe_ownership.run(_probe_owners[playback_resource].settled, playback_resource, evidence="refused", deadline=hard_deadline)
                                except OSError:
                                    logger.warning("PBX refusal evidence awaits durable cleanup")
                                _uncertain_probe_creates.discard(playback_resource)
                            else:
                                try:
                                    await asyncio.shield(observer)
                                except (asyncio.TimeoutError, aiohttp.ClientError, ValueError):
                                    pass
                            raise
                        except HTTPException:
                            # Keep collecting an already-started playback. Its
                            # exact terminal event fences late creation; an early
                            # 404 alone never does. Qualification still fails.
                            try:
                                await asyncio.shield(observer)
                            except (asyncio.TimeoutError, aiohttp.ClientError, ValueError):
                                pass
                            raise
                        _uncertain_probe_creates.discard(playback_resource)
                        await pbx_probe_ownership.run(_probe_owners[playback_resource].created, playback_resource, deadline=operation_deadline)
                        succeeded = await asyncio.shield(observer)
                    finally:
                        if not observer.done():
                            observer.cancel()
                        await asyncio.gather(observer, return_exceptions=True)
    except HTTPException:
        raise
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
        raise HTTPException(
            status_code=409,
            detail="Remote PBX media verification could not observe terminal playback.",
        ) from exc
    finally:
        cleanup_task = _start_probe_cleanup(resources, connection, hard_deadline)
        try:
            cleanup_failed = not await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            remaining = _deadline_remaining(hard_deadline)
            if remaining > 0:
                try:
                    await asyncio.wait_for(
                        asyncio.shield(cleanup_task), timeout=remaining
                    )
                except (asyncio.TimeoutError, HTTPException):
                    pass
            raise
        if cleanup_failed:
            logger.warning(
                "Could not remove all remote media probe resources playback=%s bridge=%s",
                playback_id,
                bridge_id,
            )
    if cleanup_failed:
        raise HTTPException(
            status_code=409,
            detail="Remote PBX media probe cleanup could not be confirmed.",
        )
    if not succeeded:
        raise HTTPException(
            status_code=409,
            detail="The remote PBX could not retrieve the selected HTTP media.",
        )


async def _probe_pbx_http_route(
    *,
    deadline: float | None,
    configuration: remote_pbx_media.MediaConfiguration,
    playback_timeout_seconds: float,
) -> None:
    """Make Asterisk fetch an expiring marker on a temporary internal channel."""
    loop = asyncio.get_running_loop()
    hard_deadline = deadline or (
        loop.time() + remote_pbx_media.START_QUALIFICATION_TIMEOUT_SECONDS
    )
    playback_reserve = max(1.0, float(playback_timeout_seconds))
    operation_deadline = (
        hard_deadline
        - remote_pbx_media.START_QUALIFICATION_CLEANUP_RESERVE_SECONDS
        - playback_reserve
    )
    if operation_deadline <= loop.time():
        raise HTTPException(
            status_code=409,
            detail="Remote PBX route verification exceeded its request deadline.",
        )
    await _assert_pbx_curl_module()
    remaining = _deadline_remaining(operation_deadline)
    probe_url, expected_marker = remote_pbx_media.pbx_route_probe(
        lifetime_seconds=min(120, max(1, int(remaining))),
        configuration=configuration,
    )
    connection = _ari_connection_snapshot()
    token = uuid.uuid4().hex
    application = f"aava-route-probe-{token}"
    channel_id = f"aava-route-probe-a-{token}"
    other_channel_id = f"aava-route-probe-b-{token}"
    resources = (f"channels/{channel_id}", f"channels/{other_channel_id}")
    cleanup_failed = False
    create_task: asyncio.Task[Any] | None = None
    route_verified = False

    await _retry_pending_probe_cleanup(
        connection=connection, deadline=operation_deadline
    )
    await _own_probe(resources, application, connection, deadline=operation_deadline)
    _active_probe_resources.update(resources)
    _probe_channel_applications.update({resource: application for resource in resources})
    try:
        session_timeout = max(1.0, _deadline_remaining(operation_deadline))
        timeout = aiohttp.ClientTimeout(total=session_timeout)
        async with asyncio.timeout_at(operation_deadline):
            async with aiohttp.ClientSession(timeout=timeout) as session:
                # Register a dedicated Stasis application so the created Local
                # channel never enters Ava's call engine. /channels/create does
                # not dial the Local endpoint or execute its dialplan target.
                async with session.ws_connect(
                    connection["events_url"],
                    params={"app": application},
                    auth=aiohttp.BasicAuth(
                        connection["username"], connection["password"]
                    ),
                    ssl=connection["ssl_verify"],
                ) as events:
                    create_task = asyncio.create_task(
                        _ari_request_json(
                            "POST",
                            "channels/create",
                            params={
                                "endpoint": _PBX_ROUTE_PROBE_ENDPOINT,
                                "app": application,
                                "appArgs": _PBX_ROUTE_PROBE_APP_ARG,
                                "channelId": channel_id,
                                "otherChannelId": other_channel_id,
                                "formats": "ulaw",
                            },
                            expected_statuses=(200, 201),
                            connection=connection,
                        )
                    )
                    _retain_probe_task(create_task, _probe_create_tasks)
                    created = await asyncio.shield(create_task)
                    if (
                        not isinstance(created, dict)
                        or str(created.get("id") or "") != channel_id
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail="The remote PBX returned an unexpected route-probe channel.",
                        )

                    while True:
                        remaining = _deadline_remaining(operation_deadline)
                        if remaining <= 0:
                            raise asyncio.TimeoutError
                        message = await asyncio.wait_for(
                            events.receive(), timeout=remaining
                        )
                        if message.type == aiohttp.WSMsgType.TEXT:
                            event = json.loads(message.data)
                            channel = (
                                event.get("channel")
                                if isinstance(event, dict)
                                else None
                            )
                            if (
                                isinstance(event, dict)
                                and event.get("type") == "StasisStart"
                                and event.get("application") == application
                                and isinstance(channel, dict)
                                and str(channel.get("id") or "") == channel_id
                            ):
                                break
                        elif message.type in {
                            aiohttp.WSMsgType.CLOSE,
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        }:
                            raise ValueError(
                                "ARI event stream closed before StasisStart"
                            )

                    curl_deadline = (
                        operation_deadline - _PBX_ROUTE_CLEANUP_RESERVE_SECONDS
                    )
                    usable = _deadline_remaining(curl_deadline)
                    if usable <= 0:
                        raise asyncio.TimeoutError
                    transfer_timeout = 0.0
                    await _set_pbx_curl_body_only(
                        resources[0], connection=connection, deadline=curl_deadline
                    )
                    request_budget = usable
                    for _attempt in range(3):
                        if request_budget <= 1.0:
                            raise asyncio.TimeoutError
                        transfer_timeout = min(
                            _PBX_ROUTE_CURL_TIMEOUT_SECONDS,
                            max(0.1, request_budget - 1.0),
                        )
                        await _set_and_verify_pbx_curl_timeout(
                            resources[0],
                            transfer_timeout,
                            connection=connection,
                            deadline=curl_deadline,
                        )
                        request_budget = _deadline_remaining(curl_deadline)
                        if request_budget >= transfer_timeout + 0.5:
                            break
                    else:
                        raise asyncio.TimeoutError

                    result = await _ari_request_json(
                        "GET",
                        f"{resources[0]}/variable",
                        params={"variable": f"CURL({probe_url})"},
                        connection=connection,
                        timeout_seconds=min(transfer_timeout + 1.0, request_budget),
                    )
                    if (
                        not isinstance(result, dict)
                        or not _pbx_route_probe_matches(
                            result.get("value"), expected_marker
                        )
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail="The remote PBX could not verify the live HTTP route to Ava.",
                        )
                    route_verified = True
    except HTTPException:
        raise
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
        raise HTTPException(
            status_code=409,
            detail="The remote PBX could not complete the live HTTP route check.",
        ) from exc
    finally:
        # Local HTTP completion is not a server-effect fence. Closing the unique
        # Stasis app prevents a late no-dial channel from remaining in Stasis.
        # Cleanup requires application disappearance AND both channel absences.
        _pending_probe_cleanup.update(resources)
        cleanup_deadline = operation_deadline if route_verified else hard_deadline
        cleanup_task = _start_probe_cleanup(resources, connection, cleanup_deadline)
        try:
            cleanup_failed = not await asyncio.shield(cleanup_task)
        except asyncio.CancelledError:
            remaining = _deadline_remaining(cleanup_deadline)
            if remaining > 0:
                try:
                    await asyncio.wait_for(
                        asyncio.shield(cleanup_task), timeout=remaining
                    )
                except (asyncio.TimeoutError, HTTPException):
                    pass
            raise
        if cleanup_failed:
            logger.warning(
                "Could not remove both remote route-probe channels primary=%s secondary=%s",
                channel_id,
                other_channel_id,
            )
    if cleanup_failed:
        raise HTTPException(
            status_code=409,
            detail="Remote PBX route-probe cleanup could not be confirmed.",
        )


async def _assert_remote_media_available(
    media_uri: str,
    *,
    deadline: float | None = None,
    configuration: remote_pbx_media.MediaConfiguration | None = None,
) -> None:
    uri = str(media_uri or "").strip()
    try:
        snapshot = configuration or (await bounded_io.run(remote_pbx_media.media_configuration_snapshot))
        mode = snapshot.mode
    except remote_pbx_media.RemoteMediaConfigurationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if mode == "unconfigured":
        raise HTTPException(
            status_code=409,
            detail="Remote PBX media delivery is not configured.",
        )
    if mode == "local":
        if uri.startswith(("sound:http://", "sound:https://")):
            if remote_pbx_media.looks_like_ava_media_uri(uri):
                raise HTTPException(
                    status_code=409,
                    detail="The selected Ava HTTP recording is incompatible with local remote-media mode.",
                )
            await _assert_http_media_module()
            await _probe_http_media_on_pbx(
                uri,
                timeout_seconds=float(remote_pbx_media.REMOTE_PROMPT_MAX_SECONDS),
                deadline=deadline,
            )
        return

    if mode == "http":
        if (
            remote_pbx_media.looks_like_ava_media_uri(uri)
            and not remote_pbx_media.uri_targets_media_endpoint(
                uri, configuration=snapshot
            )
        ):
            raise HTTPException(
                status_code=409,
                detail="The selected Ava media URL does not match the active HTTP media endpoint.",
            )
        signed_media = remote_pbx_media.signed_media_from_uri(
            uri, configuration=snapshot
        )
        if (
            remote_pbx_media.uri_targets_media_endpoint(
                uri, configuration=snapshot
            )
            and not signed_media
        ):
            raise HTTPException(
                status_code=409,
                detail="The selected Ava media URL has an invalid signature.",
            )
        if signed_media:
            signed_filename, expected_revision = signed_media
            prompt_limit = remote_pbx_media.remote_prompt_max_bytes()
            read_limit = min(snapshot.upload_max_bytes, prompt_limit)
            try:
                content = await _read_signed_media_before_deadline(
                    signed_filename,
                    expected_revision,
                    max_bytes=read_limit,
                    deadline=deadline,
                )
            except remote_pbx_media.MediaFileTooLargeError as exc:
                if snapshot.upload_max_bytes <= prompt_limit:
                    detail = (
                        "The selected outbound recording exceeds "
                        "AAVA_VM_UPLOAD_MAX_BYTES."
                    )
                else:
                    detail = (
                        "The selected remote outbound prompt exceeds "
                        f"{remote_pbx_media.REMOTE_PROMPT_MAX_SECONDS} seconds."
                    )
                raise HTTPException(
                    status_code=409,
                    detail=detail,
                ) from exc
            except remote_pbx_media.MediaReadWorkerBusyError as exc:
                raise HTTPException(
                    status_code=503,
                    detail=(
                        "Remote media verification is temporarily at capacity; "
                        "retry Start."
                    ),
                    headers={"Retry-After": "1"},
                ) from exc
            except OSError as exc:
                raise HTTPException(
                    status_code=409,
                    detail="The selected outbound recording is missing from Ava or is not a direct regular file.",
                ) from exc
            media_size = len(content)
            probe_timeout = max(10.0, (media_size / 8000.0) + 5.0)
        elif not uri.startswith(("sound:http://", "sound:https://")):
            raise HTTPException(
                status_code=409,
                detail="HTTP remote-media mode requires a valid sound:http(s) URI.",
            )
        else:
            probe_timeout = float(remote_pbx_media.REMOTE_PROMPT_MAX_SECONDS)
        await _assert_http_media_module()
        if signed_media:
            await _probe_pbx_http_route(
                deadline=deadline,
                configuration=snapshot,
                playback_timeout_seconds=probe_timeout,
            )
            remaining = (
                remote_pbx_media.START_QUALIFICATION_TIMEOUT_SECONDS
                if deadline is None
                else _deadline_remaining(deadline)
            )
            if remaining <= 0:
                raise HTTPException(
                    status_code=409,
                    detail="Remote PBX media qualification exceeded its request deadline.",
                )
            # Replay the saved immutable URI; this may be a warm-cache hit.
        await _probe_http_media_on_pbx(
            uri, timeout_seconds=probe_timeout, deadline=deadline
        )
        return

    if mode == "shared" and uri.startswith("sound:") and not uri.startswith(
        ("sound:http://", "sound:https://")
    ):
        probe_timeout = float(remote_pbx_media.REMOTE_PROMPT_MAX_SECONDS)
        if uri.startswith("sound:ai-generated/"):
            # Discovery and validation belong in the bounded child too; shared
            # mounts can stall even on stat(). Playback finishes via its event.
            limit = deadline or (asyncio.get_running_loop().time()
                                 + remote_pbx_media.START_QUALIFICATION_TIMEOUT_SECONDS)
            revisions = await _media_content_revisions_before_deadline([uri], limit, snapshot)
            if uri not in revisions:
                raise HTTPException(409, "The selected outbound recording is missing from Ava.")
            probe_timeout += 5.0

        await _probe_http_media_on_pbx(
            uri, timeout_seconds=probe_timeout, deadline=deadline
        )
        return

    raise HTTPException(
        status_code=409,
        detail=f"The selected outbound recording is incompatible with {mode} remote-media mode.",
    )


async def _qualify_start_media(
    media_uris: List[str],
    http_request: Optional[Request],
    *,
    deadline: float | None = None,
    disconnected: threading.Event | None = None,
) -> tuple[remote_pbx_media.MediaConfiguration, Dict[str, str], float] | None:
    if not media_uris:
        return None

    media_uris = list(dict.fromkeys(media_uris))
    loop = asyncio.get_running_loop()
    deadline = deadline or (
        loop.time() + remote_pbx_media.START_QUALIFICATION_TIMEOUT_SECONDS
    )
    try:
        configuration = (await bounded_io.run(remote_pbx_media.media_configuration_snapshot))
    except remote_pbx_media.RemoteMediaConfigurationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    media_revisions = await _media_content_revisions_before_deadline(
        media_uris, deadline, configuration
    )

    async def run_checks() -> List[Any]:
        # Sibling prompts share one Start owner. Finish each probe's cleanup
        # before the next preflight examines the durable ownership journal.
        for uri in media_uris:
            await _assert_remote_media_available(
                uri, deadline=deadline, configuration=configuration
            )
        return []

    checks = asyncio.create_task(run_checks())
    try:
        while not checks.done():
            remaining = _deadline_remaining(deadline)
            if remaining <= 0:
                checks.cancel()
                try:
                    await checks
                except asyncio.CancelledError:
                    pass
                raise HTTPException(
                    status_code=409,
                    detail="Remote PBX media qualification exceeded its request deadline.",
                )
            done, _pending = await asyncio.wait(
                {checks}, timeout=min(0.25, remaining)
            )
            if done:
                break
            if disconnected is not None and disconnected.is_set():
                checks.cancel()
                try:
                    await checks
                except asyncio.CancelledError:
                    pass
                raise HTTPException(
                    status_code=409,
                    detail="Campaign start was canceled because the requester disconnected.",
                )
            if http_request is not None and await http_request.is_disconnected():
                checks.cancel()
                try:
                    await checks
                except asyncio.CancelledError:
                    pass
                raise HTTPException(
                    status_code=409,
                    detail="Campaign start was canceled because the requester disconnected.",
                )
        results = await checks
    finally:
        if not checks.done():
            checks.cancel()

    for result in results:
        if isinstance(result, BaseException):
            raise result
    if http_request is not None and await http_request.is_disconnected():
        raise HTTPException(
            status_code=409,
            detail="Campaign start was canceled because the requester disconnected.",
        )
    if disconnected is not None and disconnected.is_set():
        raise HTTPException(
            status_code=409,
            detail="Campaign start was canceled because the requester disconnected.",
        )
    try:
        if (
            (await bounded_io.run(remote_pbx_media.media_configuration_snapshot, deadline=deadline)).revision
            != configuration.revision
        ):
            raise HTTPException(
                status_code=409,
                detail="Remote PBX media configuration changed during start verification.",
            )
    except remote_pbx_media.RemoteMediaConfigurationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except TimeoutError as exc:
        raise HTTPException(409, "Campaign Start qualification deadline expired.") from exc
    await _assert_media_content_revisions_before_deadline(
        media_uris, media_revisions, deadline, configuration
    )
    return configuration, media_revisions, deadline


async def _watch_request_disconnect(
    request: Request, disconnected: threading.Event
) -> None:
    while not disconnected.is_set():
        if await request.is_disconnected():
            disconnected.set()
            return
        await asyncio.sleep(0.05)

def _vm_upload_max_bytes() -> int:
    try:
        return remote_pbx_media.upload_max_bytes()
    except remote_pbx_media.RemoteMediaConfigurationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


def _lead_import_max_bytes() -> int:
    try:
        return max(1, int(os.getenv("AAVA_OUTBOUND_LEAD_IMPORT_MAX_BYTES", "10485760")))
    except Exception:
        return 10485760


def _lead_import_max_rows() -> int:
    try:
        return max(1, min(100_000, int(os.getenv("AAVA_OUTBOUND_LEAD_IMPORT_MAX_ROWS", "10000"))))
    except Exception:
        return 10000


def _xlsx_cell_text(cell: Any) -> str:
    value = cell.value
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, (date, datetime_time)):
        return value.isoformat()
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        number_format = str(getattr(cell, "number_format", "") or "")
        if re.fullmatch(r"0+", number_format):
            return str(value).zfill(len(number_format))
        return str(value)
    if isinstance(value, float):
        return str(int(value)) if value.is_integer() else format(value, ".15g")
    return str(value)


def _xlsx_to_csv_bytes(data: bytes) -> bytes:
    """Convert the first XLSX worksheet into bounded UTF-8 CSV for one importer."""
    if not data:
        raise ValueError("Excel workbook is empty")
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            entries = archive.infolist()
            if len(entries) > 1000:
                raise ValueError("Excel workbook contains too many archive entries")
            if sum(int(entry.file_size or 0) for entry in entries) > 50 * 1024 * 1024:
                raise ValueError("Excel workbook expands beyond the 50 MB safety limit")
    except zipfile.BadZipFile as exc:
        raise ValueError("Invalid .xlsx workbook") from exc

    try:
        from openpyxl import load_workbook

        workbook = load_workbook(
            io.BytesIO(data),
            read_only=True,
            data_only=True,
            keep_links=False,
        )
    except Exception as exc:
        raise ValueError(f"Unable to read .xlsx workbook: {exc}") from exc

    try:
        if not workbook.worksheets:
            raise ValueError("Excel workbook has no worksheets")
        worksheet = workbook.worksheets[0]
        max_rows = _lead_import_max_rows() + 1  # include header
        max_columns = 64
        if int(worksheet.max_row or 0) > max_rows:
            raise ValueError(f"Excel worksheet exceeds the {max_rows - 1} lead row limit")
        if int(worksheet.max_column or 0) > max_columns:
            raise ValueError(f"Excel worksheet exceeds the {max_columns} column limit")

        rows: List[List[str]] = []
        for cells in worksheet.iter_rows(
            min_row=1,
            max_row=max_rows,
            max_col=max_columns,
        ):
            row = [_xlsx_cell_text(cell) for cell in cells]
            while row and row[-1] == "":
                row.pop()
            if row or rows:
                rows.append(row)
        while rows and not any(value.strip() for value in rows[-1]):
            rows.pop()
        if not rows or not any(value.strip() for value in rows[0]):
            raise ValueError("Excel worksheet is missing a header row")

        output = io.StringIO(newline="")
        writer = csv.writer(output, lineterminator="\n")
        writer.writerows(rows)
        return output.getvalue().encode("utf-8")
    finally:
        workbook.close()


DEFAULT_CONSENT_MEDIA_URI = "sound:ai-generated/aava-consent-default"
DEFAULT_VOICEMAIL_MEDIA_URI = "sound:ai-generated/aava-voicemail-default"

class RecordingRow(BaseModel):
    media_uri: str
    filename: str
    size_bytes: int = 0
    delivery_ready: bool = True
    delivery_error: Optional[str] = None


def _media_entry(directory: int, base: str) -> Optional[str]:
    """Select a regular media leaf relative to an already-open directory."""
    candidate = None
    for entry in os.listdir(directory):
        stem, suffix = os.path.splitext(entry)
        if stem != base or suffix.lower() != ".ulaw":
            continue
        try:
            mode = os.stat(entry, dir_fd=directory, follow_symlinks=False).st_mode
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(mode):
            continue
        if suffix == ".ulaw":
            return entry
        if candidate is None:
            candidate = entry
    return candidate


def _find_media_ulaw_path(base: str) -> Optional[str]:
    """Compatibility existence lookup; content readers open through dir_fd."""
    try:
        directory = os.open(_media_dir(), os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
        try:
            entry = _media_entry(directory, base)
            return os.path.join(_media_dir(), entry) if entry else None
        finally:
            os.close(directory)
    except (FileNotFoundError, NotADirectoryError):
        return None


def _media_uri_exists(media_uri: str) -> bool:
    try:
        return _find_media_ulaw_path(_safe_ai_generated_basename(media_uri)) is not None
    except HTTPException:
        return False


def _safe_ai_generated_basename(media_uri: str) -> str:
    uri = (media_uri or "").strip()
    signed_filename = remote_pbx_media.signed_filename_from_uri(uri)
    if signed_filename:
        return signed_filename[:-5]
    if not uri.startswith("sound:ai-generated/"):
        raise HTTPException(status_code=400, detail="media_uri must be in sound:ai-generated/")
    raw_base = uri.split("sound:ai-generated/", 1)[1].strip()
    base = os.path.basename(raw_base)
    if not base:
        raise HTTPException(status_code=400, detail="Invalid media_uri")
    # SECURITY: sanitize and reject path traversal attempts.
    if base != raw_base or (".." in base) or (not _SAFE_NAME_RE.match(base)):
        raise HTTPException(status_code=400, detail="Invalid media_uri basename")
    return base


_SAFE_NAME_RE = re.compile(r"^[a-zA-Z0-9_.-]+$")

def _ulaw_to_wav_bytes(ulaw_data: bytes) -> bytes:
    pcm16 = audioop.ulaw2lin(ulaw_data, 2)
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wavf:
        wavf.setnchannels(1)
        wavf.setsampwidth(2)
        wavf.setframerate(8000)
        wavf.writeframes(pcm16)
    return buf.getvalue()

def _read_media_ulaw(media_uri: str) -> bytes:
    try:
        configuration = remote_pbx_media.media_configuration_snapshot()
    except remote_pbx_media.RemoteMediaConfigurationError:
        configuration = None
    signed_media = remote_pbx_media.signed_media_from_uri(
        media_uri, configuration=configuration
    )
    if signed_media:
        signed_filename, expected_revision = signed_media
        try:
            content = remote_pbx_media.read_media_content(
                signed_filename,
                max_bytes=(
                    configuration.upload_max_bytes
                    if configuration is not None
                    else _vm_upload_max_bytes()
                ),
            )
        except remote_pbx_media.MediaFileTooLargeError as exc:
            raise HTTPException(status_code=413, detail="Media file is too large") from exc
        except OSError as exc:
            raise HTTPException(
                status_code=404, detail="Media file not found on server"
            ) from exc
        if hashlib.sha256(content).hexdigest() != expected_revision:
            raise HTTPException(
                status_code=409,
                detail="The selected outbound recording changed after its media URL was created.",
            )
        return content
    if str(media_uri or "").strip().startswith(("sound:http://", "sound:https://")):
        raise HTTPException(
            status_code=409,
            detail="The selected outbound recording has an invalid or obsolete signature.",
        )
    base = _safe_ai_generated_basename(media_uri)
    try:
        directory = os.open(_media_dir(), os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
        try:
            entry = _media_entry(directory, base)
            if entry:
                fd = os.open(entry, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
                try:
                    if stat.S_ISREG(os.fstat(fd).st_mode):
                        with os.fdopen(fd, "rb", closefd=False) as stream:
                            return stream.read()
                finally:
                    os.close(fd)
        finally:
            os.close(directory)
    except OSError:
        pass
    raise HTTPException(status_code=404, detail="Media file not found on server")



async def _read_media_ulaw_async(media_uri: str) -> bytes:
    try:
        if str(media_uri or "").strip().startswith("sound:ai-generated/"):
            return await bounded_io.run(_read_media_ulaw, media_uri)
        configuration = await bounded_io.run(remote_pbx_media.media_configuration_snapshot)
        signed = remote_pbx_media.signed_media_from_uri(media_uri, configuration=configuration)
        if signed:
            filename, revision = signed
            return await remote_pbx_media.read_media_content_isolated(
                filename, revision, max_bytes=configuration.upload_max_bytes,
            )
        return await bounded_io.run(_read_media_ulaw, media_uri)
    except remote_pbx_media.MediaFileTooLargeError as exc:
        raise HTTPException(413, "Media file is too large") from exc
    except FileNotFoundError as exc:
        raise HTTPException(409, "The selected outbound recording changed or is missing.") from exc
    except (TimeoutError, remote_pbx_media.MediaReadWorkerBusyError) as exc:
        raise HTTPException(503, "Media reader is busy; retry later.") from exc


def _qualified_default_media_uri(media_uri: str) -> Optional[str]:
    base = _safe_ai_generated_basename(media_uri)
    path = _find_media_ulaw_path(base)
    if not path or os.path.islink(path):
        return None
    try:
        configuration = remote_pbx_media.media_configuration_snapshot()
        size_bytes = int(os.path.getsize(path))
        media_uri, _delivery_mode = _recording_delivery(
            os.path.basename(path), size_bytes, configuration
        )
        return media_uri
    except (HTTPException, OSError, remote_pbx_media.RemoteMediaConfigurationError):
        return None


def _recording_delivery(
    filename: str,
    size_bytes: int,
    configuration: remote_pbx_media.MediaConfiguration,
) -> tuple[str, str]:
    delivery_mode = configuration.mode
    if (
        delivery_mode in {"shared", "http"}
        and size_bytes > remote_pbx_media.remote_prompt_max_bytes()
    ):
        raise HTTPException(
            status_code=413,
            detail=(
                "Remote outbound prompt exceeds "
                f"{remote_pbx_media.REMOTE_PROMPT_MAX_SECONDS} seconds."
            ),
        )
    if delivery_mode == "http" and size_bytes > configuration.upload_max_bytes:
        raise HTTPException(
            status_code=413,
            detail="Recording exceeds AAVA_VM_UPLOAD_MAX_BYTES.",
        )
    revision = None
    if delivery_mode == "http":
        try:
            revision = remote_pbx_media.media_content_revision(
                filename,
                max_bytes=min(
                    configuration.upload_max_bytes,
                    remote_pbx_media.remote_prompt_max_bytes(),
                ),
            )
        except remote_pbx_media.MediaFileTooLargeError as exc:
            raise HTTPException(
                status_code=413,
                detail="Recording exceeds the supported remote prompt size.",
            ) from exc
        except OSError as exc:
            raise HTTPException(
                status_code=409,
                detail="Recording changed or is not a direct regular file.",
            ) from exc
    return _delivery(filename, configuration, revision=revision)

def _convert_upload_to_ulaw(data: bytes, ext: str) -> bytes:
    if not data:
        raise HTTPException(status_code=400, detail="Empty upload")
    max_bytes = _vm_upload_max_bytes()
    if len(data) > max_bytes:
        raise HTTPException(status_code=400, detail=f"Upload too large (max {max_bytes} bytes)")

    if ext == ".ulaw":
        return data

    try:
        with wave.open(io.BytesIO(data), "rb") as wavf:
            nch = wavf.getnchannels()
            sampwidth = wavf.getsampwidth()
            fr = wavf.getframerate()
            nframes = wavf.getnframes()
            frames = wavf.readframes(nframes)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid WAV file: {e}")

    if nch not in (1, 2):
        raise HTTPException(status_code=400, detail="WAV must be mono or stereo (1–2 channels)")
    if sampwidth not in (1, 2, 3, 4):
        raise HTTPException(status_code=400, detail="Unsupported WAV sample width")

    if sampwidth != 2:
        frames = audioop.lin2lin(frames, sampwidth, 2)
    if nch == 2:
        frames = audioop.tomono(frames, 2, 0.5, 0.5)
    if fr != 8000:
        frames, _ = resample_audio(frames, fr, 8000)
    return audioop.lin2ulaw(frames, 2)


def _convert_and_persist_upload(
    prefix: str, data: bytes, ext: str
) -> tuple[str, str]:
    return _persist_ulaw(prefix, _convert_upload_to_ulaw(data, ext))

def _list_recordings_sync() -> List[RecordingRow]:
    media_dir = _media_dir()
    configuration_error = None
    try:
        configuration = remote_pbx_media.media_configuration_snapshot()
    except remote_pbx_media.RemoteMediaConfigurationError as exc:
        configuration = None
        configuration_error = str(exc)
    try:
        os.makedirs(media_dir, exist_ok=True)
    except Exception:
        pass

    rows: List[RecordingRow] = []
    try:
        for entry in sorted(os.listdir(media_dir)):
            if not entry.lower().endswith(".ulaw"):
                continue
            filename = entry
            base = entry[: -len(Path(entry).suffix)] if Path(entry).suffix else entry
            path = os.path.join(media_dir, entry)
            regular_file = os.path.isfile(path) and not os.path.islink(path)
            try:
                size_bytes = int(os.path.getsize(path)) if regular_file else 0
            except Exception:
                size_bytes = 0
            delivery_ready = regular_file
            delivery_error = None if regular_file else "Recording is not a direct regular file"
            media_uri = f"sound:ai-generated/{base}"
            if regular_file:
                try:
                    if configuration is None:
                        raise ValueError(configuration_error)
                    media_uri, _delivery_mode = _recording_delivery(
                        entry, size_bytes, configuration
                    )
                except (HTTPException, ValueError) as exc:
                    delivery_ready = False
                    delivery_error = str(exc.detail if isinstance(exc, HTTPException) else exc)
            else:
                media_uri = f"sound:ai-generated/{base}"
            rows.append(
                RecordingRow(
                    media_uri=media_uri,
                    filename=filename,
                    size_bytes=size_bytes,
                    delivery_ready=delivery_ready,
                    delivery_error=delivery_error,
                )
            )
    except Exception:
        return []
    return rows


@router.get("/recordings", response_model=List[RecordingRow])
async def list_recordings():
    """List recordings without blocking unrelated Admin requests on file I/O."""
    try:
        return await bounded_io.run(_list_recordings_sync)
    except remote_pbx_media.RemoteMediaConfigurationError:
        return []

@router.get("/recordings/preview.wav")
async def preview_recording_wav(media_uri: str = Query(...)):
    """
    Preview any `sound:ai-generated/*` recording as WAV (browser-playable).
    Useful for Create Campaign flow (no campaign_id yet).
    """
    ulaw_data = await _read_media_ulaw_async(media_uri)
    wav_bytes = _ulaw_to_wav_bytes(ulaw_data)
    return Response(content=wav_bytes, media_type="audio/wav")

@router.post("/recordings/upload")
async def upload_recording_to_library(kind: str = Query("generic"), file: UploadFile = File(...)):
    """
    Upload a recording to the shared library (`AAVA_MEDIA_DIR`), returning its `media_uri`.

    - Accepts `.ulaw` (8kHz μ-law) or `.wav` (PCM; auto-converted to 8kHz μ-law).
    - Enforces max upload size via `AAVA_VM_UPLOAD_MAX_BYTES`.
    """
    filename = (file.filename or "").strip() or "recording.ulaw"
    ext = os.path.splitext(filename)[1].lower().strip()
    if ext not in (".ulaw", ".wav"):
        raise HTTPException(status_code=400, detail="Upload must be .ulaw (8kHz μ-law) or .wav (PCM) audio")

    raw_name = os.path.basename(filename)
    if raw_name and not _SAFE_NAME_RE.match(raw_name):
        raise HTTPException(status_code=400, detail="Invalid filename")

    data = await file.read()
    media_uri, delivery_mode = await bounded_io.run(
        _convert_and_persist_upload, "outbound-recording", data, ext
    )
    return {"media_uri": media_uri, "delivery_mode": delivery_mode}

def _detect_server_timezone() -> str:
    """
    Best-effort detection of server timezone as an IANA string.
    Prefer the AAVA-specific override, then TZ, /etc/localtime, and /etc/timezone.
    """
    def _validate_iana(tz: str) -> Optional[str]:
        tz = (tz or "").strip()
        if not tz:
            return None
        if tz.upper() == "UTC":
            return "UTC"
        if ZoneInfo is None:
            return tz
        try:
            ZoneInfo(tz)
            return tz
        except Exception:
            return None

    # Prefer configured `.env` (UI saves here), then container environment.
    env_tz = _validate_iana(_dotenv_value("AAVA_SERVER_TIMEZONE") or "")
    if env_tz:
        return env_tz
    env_tz = _validate_iana(os.getenv("AAVA_SERVER_TIMEZONE") or "")
    if env_tz:
        return env_tz
    env_tz = _validate_iana(_dotenv_value("TZ") or "")
    if env_tz:
        return env_tz
    # Standard Docker env var.
    env_tz = _validate_iana(os.getenv("TZ") or "")
    if env_tz:
        return env_tz

    try:
        target = os.path.realpath("/etc/localtime")
        marker = f"{os.sep}zoneinfo{os.sep}"
        if marker in target:
            tz = target.split(marker, 1)[1].strip(os.sep)
            if tz:
                validated = _validate_iana(tz)
                if validated:
                    return validated
    except Exception:
        pass

    try:
        tz = Path("/etc/timezone").read_text(encoding="utf-8").strip()
        validated = _validate_iana(tz)
        if validated:
            return validated
    except Exception:
        pass

    return "UTC"

def _try_load_active_agents() -> Optional[List[Dict[str, Any]]]:
    """Load active Agent metadata, preserving unavailable vs. valid-empty state."""
    try:
        try:
            from agents_store import AgentsStore
        except ImportError:
            from admin_ui.backend.agents_store import AgentsStore

        with AgentsStore() as store:
            rows = store.list_all()
        return [
            {
                "slug": str(row.get("slug") or "").strip(),
                "display_name": str(row.get("display_name") or "").strip(),
                "is_default": bool(row.get("is_default")),
            }
            for row in rows
            if bool(row.get("is_active")) and str(row.get("slug") or "").strip()
        ]
    except Exception:
        logger.warning(
            "Unable to load active Agents for outbound validation", exc_info=True
        )
        return None


def _load_active_agents() -> List[Dict[str, Any]]:
    """Best-effort active Agent metadata for API/UI responses."""
    return _try_load_active_agents() or []


def _load_known_agent_selectors() -> Tuple[Optional[List[str]], Optional[List[str]]]:
    """Return canonical slugs and legacy display-name selectors for validation."""
    agents = _try_load_active_agents()
    if agents is None:
        return None, None
    slugs = [
        str(agent.get("slug") or "").strip()
        for agent in agents
        if agent.get("slug")
    ]
    legacy_names = [
        str(agent.get("display_name") or "").strip()
        for agent in agents
        if agent.get("display_name")
    ]
    # AI_CONTEXT resolution accepts display names first, then exact slugs.
    return slugs, list(dict.fromkeys([*legacy_names, *slugs]))


def _validate_campaign_schedule_for_start(campaign: Dict[str, Any]) -> None:
    """Reject invalid campaign schedule data before it can enter running state."""
    tz_name = str(campaign.get("timezone") or "").strip() or "UTC"
    if ZoneInfo is not None:
        try:
            ZoneInfo(tz_name)
        except Exception as exc:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid timezone '{tz_name}'. Use an IANA timezone like 'America/Phoenix' or 'UTC'.",
            ) from exc

    start_local = normalize_outbound_daily_window(
        campaign.get("daily_window_start_local"), "09:00"
    )
    end_local = normalize_outbound_daily_window(
        campaign.get("daily_window_end_local"), "17:00"
    )
    if start_local is None or end_local is None:
        raise HTTPException(
            status_code=400,
            detail="Daily calling window must use a valid 24-hour H:MM or HH:MM value.",
        )

    parsed_absolute: Dict[str, datetime] = {}
    for field_name, label in (
        ("run_start_at_utc", "absolute run start"),
        ("run_end_at_utc", "absolute run end"),
    ):
        raw_value = str(campaign.get(field_name) or "").strip()
        if not raw_value:
            continue
        try:
            value = datetime.fromisoformat(raw_value.replace("Z", "+00:00"))
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            parsed_absolute[field_name] = value.astimezone(timezone.utc)
        except Exception as exc:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid {label} timestamp '{raw_value}'.",
            ) from exc

    run_start = parsed_absolute.get("run_start_at_utc")
    run_end = parsed_absolute.get("run_end_at_utc")
    if run_start and run_end and run_start > run_end:
        raise HTTPException(status_code=400, detail="Absolute run start must be before or equal to run end.")

@router.get("/meta")
async def outbound_meta():
    """
    UI helper metadata:
    - server_timezone: what the server/container thinks is the local timezone (IANA)
    - iana_timezones: list for validation/autocomplete
    """
    tz = _detect_server_timezone()
    tzs: List[str] = []
    if available_timezones is not None:
        try:
            tzs = sorted(list(available_timezones()))
        except Exception:
            tzs = []
    return {
        "server_timezone": tz,
        "iana_timezones": tzs,
        "agents": _load_active_agents(),
        "server_now_iso": datetime.now(timezone.utc).isoformat(),
        "default_amd_options": {
            "initial_silence_ms": 2000,
            "greeting_ms": 2000,
            "after_greeting_silence_ms": 1000,
            "total_analysis_time_ms": 5000,
            "minimum_word_length_ms": 100,
            "between_words_silence_ms": 50,
            "maximum_number_of_words": 10,
        },
    }


class CampaignCreateRequest(BaseModel):
    name: str = Field(..., min_length=1)
    timezone: str = "UTC"
    run_start_at_utc: Optional[str] = None
    run_end_at_utc: Optional[str] = None
    daily_window_start_local: str = "09:00"
    daily_window_end_local: str = "17:00"
    max_concurrent: int = Field(1, ge=1, le=5)
    min_interval_seconds_between_calls: int = Field(5, ge=0, le=3600)
    default_context: str = "default"
    voicemail_drop_enabled: bool = True
    voicemail_drop_mode: str = "upload"  # upload|tts
    voicemail_drop_text: Optional[str] = None
    voicemail_drop_media_uri: Optional[str] = None
    consent_enabled: bool = False
    consent_media_uri: Optional[str] = None
    consent_timeout_seconds: int = Field(5, ge=1, le=30)
    amd_options: Dict[str, Any] = Field(default_factory=dict)


class CampaignStatusRequest(BaseModel):
    status: str  # running|paused|stopped|draft|archived|completed
    cancel_pending: bool = False

class LeadRecycleRequest(BaseModel):
    mode: str = Field("redial", pattern="^(redial|reset)$")  # redial|reset


class LeadImportResponse(BaseModel):
    accepted: int = 0
    rejected: int = 0
    duplicates: int = 0
    errors: List[Dict[str, Any]] = Field(default_factory=list)
    error_csv: str = ""
    error_csv_truncated: bool = False
    warnings: List[Dict[str, Any]] = Field(default_factory=list)
    warnings_truncated: bool = False


class ManualLeadCreateRequest(BaseModel):
    phone_number: str = Field(..., min_length=1, max_length=64)
    name: Optional[str] = Field(None, max_length=200)
    agent: Optional[str] = Field(None, max_length=64)
    timezone: Optional[str] = Field(None, max_length=100)
    caller_id: Optional[str] = Field(None, max_length=64)
    custom_vars: Dict[str, Any] = Field(default_factory=dict)


@router.get("/sample.csv")
async def download_sample_csv():
    """
    Download a sample CSV for lead import.

    Columns supported by the importer (full format):
      - name (optional)
      - phone_number (required)
        - Can be E.164 (+15551234567) or an internal extension (e.g., 2765)
      - agent (optional; active Agent slug used with AI_AGENT)
      - context (deprecated compatibility alias for agent)
      - timezone (optional)
      - caller_id (optional)
      - custom_vars (optional JSON object)
    """
    active_agents = _load_active_agents()
    sample_agent = next(
        (str(agent["slug"]) for agent in active_agents if agent.get("is_default")),
        str(active_agents[0]["slug"]) if active_agents else "default",
    )
    csv_text = (
        "name,phone_number,agent,timezone,caller_id,custom_vars\n"
        f"Extension Test,2765,{sample_agent},America/Phoenix,6789,\"{{\"\"name\"\":\"\"Extension Test\"\",\"\"note\"\":\"\"Call internal extension\"\"}}\"\n"
        f"Alice Example,+15557654321,{sample_agent},America/Phoenix,6789,\"{{\"\"name\"\":\"\"Alice Example\"\",\"\"account_id\"\":\"\"A-1002\"\",\"\"note\"\":\"\"US lead example\"\"}}\"\n"
        f"International Example,+447700900123,{sample_agent},America/Phoenix,6789,\"{{\"\"name\"\":\"\"International Example\"\",\"\"account_id\"\":\"\"A-1003\"\",\"\"note\"\":\"\"International lead example\"\"}}\"\n"
    )
    return Response(
        content=csv_text,
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="outbound_sample_leads.csv"'},
    )


_CAMPAIGN_MEDIA = ("voicemail_drop_media_uri", "consent_media_uri")


def _media_view(campaign_id, field, value):
    spans = credential_spans(value, provider_url=True)
    if not spans:
        return value
    binding = _fingerprint(value)
    shown = value
    for index in reversed(range(len(spans))):
        start, end = spans[index]
        marker = _marker(("outbound_campaigns", campaign_id, field), index, value[start:end], binding)
        shown = shown[:start] + marker + shown[end:]
    return shown


def _campaign_view(row):
    return {**row, **{key: _media_view(row["id"], key, row[key]) for key in _CAMPAIGN_MEDIA if key in row}}


@router.get("/campaigns")
async def list_campaigns(include_archived: bool = Query(False)):
    store = _get_outbound_store()
    return [_campaign_view(row) for row in await store.list_campaigns(include_archived=bool(include_archived))]


@router.post("/campaigns")
async def create_campaign(req: CampaignCreateRequest):
    store = _get_outbound_store()
    payload = req.model_dump()
    if any(has_markers(payload.get(field)) for field in _CAMPAIGN_MEDIA):
        raise HTTPException(400, "Enter a complete media URI for a new campaign.")
    try:
        if payload.get("voicemail_drop_enabled") and (payload.get("voicemail_drop_media_uri") or "").strip() in {"", DEFAULT_VOICEMAIL_MEDIA_URI}:
            default_uri = await bounded_io.run(_qualified_default_media_uri, DEFAULT_VOICEMAIL_MEDIA_URI)
            if default_uri:
                payload["voicemail_drop_media_uri"] = default_uri
        if payload.get("consent_enabled") and (payload.get("consent_media_uri") or "").strip() in {"", DEFAULT_CONSENT_MEDIA_URI}:
            default_uri = await bounded_io.run(_qualified_default_media_uri, DEFAULT_CONSENT_MEDIA_URI)
            if default_uri:
                payload["consent_media_uri"] = default_uri
    except Exception:
        pass
    return _campaign_view(await store.create_campaign(payload))


@router.get("/campaigns/{campaign_id}")
async def get_campaign(campaign_id: str):
    store = _get_outbound_store()
    try:
        return _campaign_view(await store.get_campaign(campaign_id))
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")


@router.patch("/campaigns/{campaign_id}")
async def update_campaign(campaign_id: str, body: Dict[str, Any]):
    store = _get_outbound_store()
    try:
        retained = {field: body[field] for field in _CAMPAIGN_MEDIA if has_markers(body.get(field))}
        if not retained:
            return _campaign_view(await store.update_campaign(campaign_id, body))

        def validate(current):
            for field, shown in retained.items():
                if not isinstance(shown, str) or _media_view(campaign_id, field, current[field]) != shown:
                    raise ValueError(f"Reload {field} or enter a complete replacement URI.")

        # Validate under the store's write transaction; omit unchanged fields so
        # the signed view cannot become an executable URI.
        changes = {key: value for key, value in body.items() if key not in retained}
        return _campaign_view(await store.update_campaign(campaign_id, changes, validate_retained_media=validate))
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/campaigns/{campaign_id}/clone")
async def clone_campaign(campaign_id: str):
    store = _get_outbound_store()
    try:
        return _campaign_view(await store.clone_campaign(campaign_id))
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")

@router.post("/campaigns/{campaign_id}/archive")
async def archive_campaign(campaign_id: str):
    store = _get_outbound_store()
    try:
        campaign = await store.get_campaign(campaign_id)
        if str(campaign.get("status") or "").strip().lower() == "running":
            raise HTTPException(status_code=400, detail="Pause/stop the campaign before archiving")
        return _campaign_view(await store.set_campaign_status(campaign_id, "archived", cancel_pending=False))
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.delete("/campaigns/{campaign_id}")
async def delete_campaign(campaign_id: str):
    store = _get_outbound_store()
    try:
        await store.delete_campaign(campaign_id)
        return {"ok": True}
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/campaigns/{campaign_id}/status")
async def set_campaign_status(
    campaign_id: str,
    req: CampaignStatusRequest,
    http_request: Request = None,
):
    store = _get_outbound_store()
    expected_start_media = None
    expected_media_configuration: remote_pbx_media.MediaConfiguration | None = None
    expected_media_content_revisions: Dict[str, str] = {}
    expected_start_deadline: float | None = None
    start_media_uris: List[str] = []
    requester_disconnected = threading.Event()
    disconnect_watcher: asyncio.Task | None = None
    try:
        # Guardrails: require enabled recordings before running.
        if req.status.strip().lower() == "running":
            expected_start_deadline = (
                time.monotonic()
                + remote_pbx_media.START_QUALIFICATION_TIMEOUT_SECONDS
            )
            if http_request is not None:
                disconnect_watcher = asyncio.create_task(
                    _watch_request_disconnect(
                        http_request, requester_disconnected
                    )
                )
            campaign = await store.get_campaign(campaign_id)
            _validate_campaign_schedule_for_start(campaign)
            if voicemail_drop_enabled(campaign.get("voicemail_drop_enabled")):
                media_uri = (campaign.get("voicemail_drop_media_uri") or "").strip()
                if not media_uri:
                    raise HTTPException(
                        status_code=400,
                        detail=VOICEMAIL_RECORDING_REQUIRED,
                    )
                start_media_uris.append(media_uri)
            if consent_gate_enabled(campaign.get("consent_enabled")):
                consent_uri = (campaign.get("consent_media_uri") or "").strip()
                if not consent_uri:
                    raise HTTPException(
                        status_code=400,
                        detail="Consent gate is enabled but no consent recording is set. Upload consent before starting.",
                    )
                start_media_uris.append(consent_uri)
            qualification = await _qualify_start_media(
                start_media_uris,
                None,
                deadline=expected_start_deadline,
                disconnected=requester_disconnected,
            )
            if qualification is not None:
                (
                    expected_media_configuration,
                    expected_media_content_revisions,
                    expected_start_deadline,
                ) = qualification
            expected_start_media = {
                "status": campaign.get("status"),
                "updated_at_utc": campaign.get("updated_at_utc"),
                "voicemail_drop_enabled": campaign.get("voicemail_drop_enabled"),
                "voicemail_drop_media_uri": campaign.get("voicemail_drop_media_uri"),
                "consent_enabled": campaign.get("consent_enabled"),
                "consent_media_uri": campaign.get("consent_media_uri"),
                "consent_timeout_seconds": campaign.get("consent_timeout_seconds"),
                "timezone": campaign.get("timezone"),
                "run_start_at_utc": campaign.get("run_start_at_utc"),
                "run_end_at_utc": campaign.get("run_end_at_utc"),
                "daily_window_start_local": campaign.get("daily_window_start_local"),
                "daily_window_end_local": campaign.get("daily_window_end_local"),
                "default_context": campaign.get("default_context"),
                "agent_routing_method": campaign.get("agent_routing_method"),
                "max_concurrent": campaign.get("max_concurrent"),
                "min_interval_seconds_between_calls": campaign.get(
                    "min_interval_seconds_between_calls"
                ),
            }
        if requester_disconnected.is_set():
            raise HTTPException(
                status_code=409,
                detail="Campaign start was canceled because the requester disconnected.",
            )
        if expected_media_configuration is not None:
            try:
                current_revision = (
                    (await bounded_io.run(remote_pbx_media.media_configuration_snapshot, deadline=expected_start_deadline)).revision
                )
            except TimeoutError as exc:
                raise HTTPException(409, "Campaign Start qualification deadline expired.") from exc
            except remote_pbx_media.RemoteMediaConfigurationError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            if current_revision != expected_media_configuration.revision:
                raise HTTPException(
                    status_code=409,
                    detail="Remote PBX media configuration changed before Start committed.",
                )
            if expected_start_deadline is None:
                raise HTTPException(
                    status_code=409,
                    detail="Remote PBX media qualification did not produce a deadline.",
                )
            await _assert_media_content_revisions_before_deadline(
                start_media_uris,
                expected_media_content_revisions,
                expected_start_deadline,
                expected_media_configuration,
            )

        def precommit_media_guard():
            # No media lock acquisition or file hashing inside SQLite's writer
            # transaction. This callback only validates the final admission.
            if requester_disconnected.is_set():
                raise ValueError("requester disconnected before Start committed")
            if time.monotonic() >= expected_start_deadline:
                raise ValueError("campaign Start qualification deadline expired")
            if expected_media_configuration is not None:
                check = asyncio.run_coroutine_threadsafe(
                    bounded_io.run(remote_pbx_media.media_configuration_snapshot,
                                   deadline=expected_start_deadline), request_loop,
                )
                try:
                    revision = check.result(timeout=max(0.001, expected_start_deadline - time.monotonic())).revision
                except BaseException:
                    check.cancel()  # Filesystem worker keeps its slot until it exits.
                    raise
                if revision != expected_media_configuration.revision:
                    raise ValueError("remote PBX media configuration changed before Start committed")
            if requester_disconnected.is_set() or time.monotonic() >= expected_start_deadline:
                raise ValueError("campaign Start admission expired or requester disconnected")

        request_loop = asyncio.get_running_loop()

        def prepare_media_guard():
            # A filesystem stall must not retain a DB worker beyond Start's
            # deadline. Late acquisitions release themselves before settlement.
            handoff = {"abandoned": False, "release": None}
            handoff_guard = threading.Lock()
            def acquire():
                releases = []
                try:
                    if start_media_uris:
                        releases.append(_acquire_media_mutation_lock(deadline=expected_start_deadline))
                    releases.append(configuration_lock.acquire(deadline=expected_start_deadline))
                except BaseException:
                    for release in reversed(releases):
                        release()
                    raise
                def release_all():
                    for release in reversed(releases):
                        release()
                with handoff_guard:
                    if handoff["abandoned"]:
                        release_all()
                    else:
                        handoff["release"] = release_all
            pending = asyncio.run_coroutine_threadsafe(
                bounded_io.run(acquire, deadline=expected_start_deadline), request_loop)
            try:
                pending.result(timeout=max(0.001, expected_start_deadline - time.monotonic()))
            except BaseException:
                with handoff_guard:
                    handoff["abandoned"] = True
                    release = handoff.pop("release", None)
                    if release is not None:
                        release()
                pending.cancel()
                raise
            with handoff_guard:
                release_media_lock = handoff.pop("release")
            try:
                precommit_media_guard()
                if expected_media_configuration is not None:
                    check = asyncio.run_coroutine_threadsafe(
                        _assert_media_content_revisions_before_deadline(
                            start_media_uris, expected_media_content_revisions,
                            expected_start_deadline, expected_media_configuration,
                        ), request_loop,
                    )
                    try:
                        check.result(timeout=max(0.001, expected_start_deadline - time.monotonic()))
                    except BaseException:
                        check.cancel()  # Child/reaper retains the bounded worker slot.
                        raise
                precommit_media_guard()
                return release_media_lock
            except BaseException:
                if release_media_lock is not None:
                    release_media_lock()
                raise

        return _campaign_view(
            await store.set_campaign_status(
                campaign_id,
                req.status,
                cancel_pending=bool(req.cancel_pending),
                expected_start_media=expected_start_media,
                require_pending_leads=expected_start_media is not None,
                precommit_guard=(
                    precommit_media_guard if expected_start_media is not None else None
                ),
                pretransaction_guard=(
                    prepare_media_guard if expected_start_media is not None else None
                ),
            )
        )
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")
    except TimeoutError as exc:
        raise HTTPException(409, "Campaign Start qualification deadline expired.") from exc
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    finally:
        requester_disconnected.set()
        if disconnect_watcher is not None:
            disconnect_watcher.cancel()
            try:
                await disconnect_watcher
            except asyncio.CancelledError:
                pass


@router.get("/campaigns/{campaign_id}/stats")
async def campaign_stats(campaign_id: str):
    store = _get_outbound_store()
    return await store.campaign_stats(campaign_id)


@router.post("/campaigns/{campaign_id}/leads/import", response_model=LeadImportResponse)
async def import_leads(
    campaign_id: str,
    file: UploadFile = File(...),
    skip_existing: bool = Query(True),
    max_error_rows: int = Query(20, ge=1, le=200),
):
    store = _get_outbound_store()
    try:
        max_bytes = _lead_import_max_bytes()
        data = await file.read(max_bytes + 1)
        if len(data) > max_bytes:
            raise HTTPException(
                status_code=413,
                detail=f"Lead import is too large (max {max_bytes} bytes)",
            )
        filename = os.path.basename((file.filename or "").strip()).lower()
        if filename.endswith(".xlsx"):
            data = _xlsx_to_csv_bytes(data)
        elif not filename.endswith(".csv"):
            raise HTTPException(
                status_code=400,
                detail="Lead import must be a .csv or .xlsx file",
            )
        known_agents, known_contexts = _load_known_agent_selectors()
        result = await store.import_leads_csv(
            campaign_id,
            data,
            skip_existing=bool(skip_existing),
            max_error_rows=int(max_error_rows),
            known_agents=known_agents,
            known_contexts=known_contexts,
        )
        return LeadImportResponse(**result)
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post(
    "/campaigns/{campaign_id}/leads",
    response_model=LeadImportResponse,
)
async def add_manual_lead(campaign_id: str, req: ManualLeadCreateRequest):
    """Add one lead through the same validation and duplicate path as file imports."""
    output = io.StringIO(newline="")
    writer = csv.DictWriter(
        output,
        fieldnames=[
            "name",
            "phone_number",
            "agent",
            "timezone",
            "caller_id",
            "custom_vars",
        ],
        lineterminator="\n",
    )
    writer.writeheader()
    writer.writerow(
        {
            "name": (req.name or "").strip(),
            "phone_number": req.phone_number.strip(),
            "agent": (req.agent or "").strip(),
            "timezone": (req.timezone or "").strip(),
            "caller_id": (req.caller_id or "").strip(),
            "custom_vars": json.dumps(req.custom_vars or {}, separators=(",", ":")),
        }
    )

    store = _get_outbound_store()
    try:
        known_agents, known_contexts = _load_known_agent_selectors()
        result = await store.import_leads_csv(
            campaign_id,
            output.getvalue().encode("utf-8"),
            skip_existing=True,
            max_error_rows=20,
            known_agents=known_agents,
            known_contexts=known_contexts,
        )
        return LeadImportResponse(**result)
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/campaigns/{campaign_id}/leads")
async def list_leads(
    campaign_id: str,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    state: Optional[str] = Query(None),
    q: Optional[str] = Query(None),
):
    store = _get_outbound_store()
    from src.core.credential_fields import mask_business_data

    result = await store.list_leads(campaign_id, page=page, page_size=page_size, state=state, q=q)
    return {**result, "leads": [{**lead, "custom_vars": mask_business_data(lead["custom_vars"])}
                                if "custom_vars" in lead else lead for lead in result["leads"]]}


@router.post("/leads/{lead_id}/cancel")
async def cancel_lead(lead_id: str):
    store = _get_outbound_store()
    ok = await store.cancel_lead(lead_id)
    if not ok:
        raise HTTPException(status_code=400, detail="Lead cannot be canceled in its current state")
    return {"ok": True}

@router.post("/leads/{lead_id}/ignore")
async def ignore_lead(lead_id: str):
    store = _get_outbound_store()
    ok = await store.ignore_lead(lead_id)
    if not ok:
        raise HTTPException(status_code=400, detail="Lead cannot be ignored in its current state")
    return {"ok": True}

@router.post("/leads/{lead_id}/recycle")
async def recycle_lead(lead_id: str, req: LeadRecycleRequest):
    store = _get_outbound_store()
    ok = await store.recycle_lead(lead_id, mode=req.mode)
    if not ok:
        raise HTTPException(status_code=400, detail="Lead cannot be recycled in its current state")
    return {"ok": True}

@router.delete("/leads/{lead_id}")
async def delete_lead(lead_id: str):
    store = _get_outbound_store()
    try:
        await store.delete_lead(lead_id)
        return {"ok": True}
    except KeyError:
        raise HTTPException(status_code=404, detail="Lead not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/campaigns/{campaign_id}/attempts")
async def list_attempts(
    campaign_id: str,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
):
    store = _get_outbound_store()
    return await store.list_attempts(campaign_id, page=page, page_size=page_size)


@router.post("/campaigns/{campaign_id}/voicemail/upload")
async def upload_voicemail_media(campaign_id: str, file: UploadFile = File(...)):
    store = _get_outbound_store()
    filename = (file.filename or "").strip() or "voicemail.ulaw"
    ext = os.path.splitext(filename)[1].lower().strip()
    if ext not in (".ulaw", ".wav"):
        raise HTTPException(status_code=400, detail="Upload must be .ulaw (8kHz μ-law) or .wav (PCM) audio")

    raw_name = os.path.basename(filename)
    if not _SAFE_NAME_RE.match(raw_name):
        raise HTTPException(status_code=400, detail="Invalid filename")

    data = await file.read()
    media_uri, delivery_mode = await bounded_io.run(
        _convert_and_persist_upload, "outbound-vm", data, ext
    )
    try:
        campaign = await store.update_campaign(campaign_id, {"voicemail_drop_media_uri": media_uri})
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")
    return {
        "media_uri": media_uri,
        "delivery_mode": delivery_mode,
        "campaign": _campaign_view(campaign),
    }

@router.post("/campaigns/{campaign_id}/consent/upload")
async def upload_consent_media(campaign_id: str, file: UploadFile = File(...)):
    store = _get_outbound_store()
    filename = (file.filename or "").strip() or "consent.ulaw"
    ext = os.path.splitext(filename)[1].lower().strip()
    if ext not in (".ulaw", ".wav"):
        raise HTTPException(status_code=400, detail="Upload must be .ulaw (8kHz μ-law) or .wav (PCM) audio")

    raw_name = os.path.basename(filename)
    if not _SAFE_NAME_RE.match(raw_name):
        raise HTTPException(status_code=400, detail="Invalid filename")

    data = await file.read()
    media_uri, delivery_mode = await bounded_io.run(
        _convert_and_persist_upload, "outbound-consent", data, ext
    )
    try:
        campaign = await store.update_campaign(campaign_id, {"consent_media_uri": media_uri})
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")
    return {
        "media_uri": media_uri,
        "delivery_mode": delivery_mode,
        "campaign": _campaign_view(campaign),
    }


@router.get("/campaigns/{campaign_id}/voicemail/preview.wav")
async def preview_voicemail_wav(campaign_id: str, expected_media_uri: Optional[str] = Query(None)):
    store = _get_outbound_store()
    try:
        campaign = await store.get_campaign(campaign_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")

    media_uri = (campaign.get("voicemail_drop_media_uri") or "").strip()
    if isinstance(expected_media_uri, str) and expected_media_uri != _media_view(campaign_id, "voicemail_drop_media_uri", media_uri):
        raise HTTPException(status_code=409, detail="The saved recording changed; refresh the campaign before previewing it.")
    ulaw_data = await _read_media_ulaw_async(media_uri)

    wav_bytes = _ulaw_to_wav_bytes(ulaw_data)
    return Response(content=wav_bytes, media_type="audio/wav")


@router.get("/campaigns/{campaign_id}/consent/preview.wav")
async def preview_consent_wav(campaign_id: str, expected_media_uri: Optional[str] = Query(None)):
    store = _get_outbound_store()
    try:
        campaign = await store.get_campaign(campaign_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="Campaign not found")

    media_uri = (campaign.get("consent_media_uri") or "").strip()
    if isinstance(expected_media_uri, str) and expected_media_uri != _media_view(campaign_id, "consent_media_uri", media_uri):
        raise HTTPException(status_code=409, detail="The saved recording changed; refresh the campaign before previewing it.")
    ulaw_data = await _read_media_ulaw_async(media_uri)

    wav_bytes = _ulaw_to_wav_bytes(ulaw_data)
    return Response(content=wav_bytes, media_type="audio/wav")
