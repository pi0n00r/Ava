"""Token-checked media fetch used by a remote Asterisk host."""

import hashlib
import logging
from urllib.parse import unquote_plus

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import PlainTextResponse, Response

from services import remote_pbx_media, bounded_io


router = APIRouter(prefix="/api/pbx-media", include_in_schema=False)

# Content-addressed objects can be cached briefly without changing their bytes.
# Cache lifetime is not proof of cold-fetch concurrency or a PBX race repair.
PBX_MEDIA_IMMUTABLE_CACHE_SECONDS = 300


def _redact_media_signature_target(target: str) -> str:
    path, separator, query = target.partition("?")
    if not separator:
        return target
    redacted_parts = []
    for part in query.split("&"):
        raw_key, equals, _raw_value = part.partition("=")
        try:
            is_signature = unquote_plus(raw_key).lower() in {"signature", "media_uri", "expected_media_uri"}
        except ValueError:
            is_signature = False
        redacted_parts.append(
            f"{raw_key}=[REDACTED]" if is_signature else part
        )
    return f"{path}?{'&'.join(redacted_parts)}"


class _MediaSignatureAccessLogFilter(logging.Filter):
    """Keep the signed media credential out of Uvicorn request targets."""

    installed_marker = "aava-media-signature-redaction"

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if not isinstance(args, tuple) or len(args) < 3:
            return True
        target = args[2]
        if not isinstance(target, str) or not any(path in target for path in (
            "/api/pbx-media/", "/api/outbound/recordings/preview.wav", "/api/outbound/campaigns/"
        )):
            return True
        redacted = _redact_media_signature_target(target)
        if redacted != target:
            updated = list(args)
            updated[2] = redacted
            record.args = tuple(updated)
        return True


def _install_access_log_filter() -> None:
    access_logger = logging.getLogger("uvicorn.access")
    if any(
        getattr(item, "installed_marker", None)
        == _MediaSignatureAccessLogFilter.installed_marker
        for item in access_logger.filters
    ):
        return
    access_logger.addFilter(_MediaSignatureAccessLogFilter())


_install_access_log_filter()


async def _fetch_outbound_media(
    filename: str,
    revision: str,
    request: Request,
    signature: str,
):
    try:
        configuration = await bounded_io.run(remote_pbx_media.media_configuration_snapshot)
        mode = configuration.mode
    except (TimeoutError, OSError) as exc:
        raise HTTPException(503, "Media configuration is temporarily unavailable",
                            headers={"Retry-After": "1"}) from exc
    except remote_pbx_media.RemoteMediaConfigurationError:
        mode = "unconfigured"
        configuration = None
    if mode != "http":
        raise HTTPException(status_code=404, detail="Remote media serving is disabled")
    query_items = request.query_params.multi_items()
    query_keys = [key for key, _value in query_items]
    if (
        query_keys != ["signature"]
        or not remote_pbx_media.signature_matches(
            filename,
            signature,
            revision=revision,
            configuration=configuration,
        )
    ):
        raise HTTPException(status_code=404, detail="Media file not found")
    try:
        max_bytes = configuration.upload_max_bytes
        content = await remote_pbx_media.read_media_content_isolated(
            filename,
            revision,
            max_bytes=max_bytes,
        )
    except remote_pbx_media.MediaFileTooLargeError:
        raise HTTPException(status_code=413, detail="Media file is too large")
    except remote_pbx_media.MediaReadWorkerBusyError:
        raise HTTPException(
            status_code=503,
            detail="Media reader capacity is temporarily occupied",
            headers={"Retry-After": "1"},
        )
    except TimeoutError:
        raise HTTPException(
            status_code=503,
            detail="Media reader timed out; retry later",
            headers={"Retry-After": "1"},
        )
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Media file not found")
    except OSError:
        raise HTTPException(status_code=503, detail="Media reader I/O temporarily failed", headers={"Retry-After": "1"})
    except (ValueError, remote_pbx_media.RemoteMediaConfigurationError):
        raise HTTPException(status_code=404, detail="Media file not found")
    if hashlib.sha256(content).hexdigest() != revision:
        raise HTTPException(status_code=404, detail="Media file not found")
    return Response(
        content=content,
        media_type="audio/basic",
        headers={
            "Cache-Control": (
                f"private, max-age={PBX_MEDIA_IMMUTABLE_CACHE_SECONDS}, immutable"
            )
        },
    )


@router.get("/probe/{expires}/{nonce}")
def fetch_route_probe(
    expires: int,
    nonce: str,
    request: Request,
    signature: str = Query(...),
):
    query_items = request.query_params.multi_items()
    if (
        [key for key, _value in query_items] != ["signature"]
        or not remote_pbx_media.pbx_route_probe_matches(expires, nonce, signature)
    ):
        raise HTTPException(status_code=404, detail="PBX route probe not found")
    return PlainTextResponse(
        remote_pbx_media.pbx_route_probe_marker(nonce),
        headers={"Cache-Control": "no-store"},
    )


@router.get("/{revision}/{filename}")
async def fetch_outbound_media(
    revision: str,
    filename: str,
    request: Request,
    signature: str = Query(...),
):
    return await _fetch_outbound_media(filename, revision, request, signature)
