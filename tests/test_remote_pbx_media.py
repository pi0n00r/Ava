import asyncio
import hashlib
import importlib.util
import json
import logging
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from urllib.parse import parse_qs, urlsplit

import pytest

if importlib.util.find_spec("fastapi") is None:
    pytest.skip("fastapi not installed; remote PBX media tests skipped", allow_module_level=True)

from fastapi import FastAPI, HTTPException
from httpx import ASGITransport, AsyncClient

from admin_ui.backend.api import outbound, pbx_media
from services import remote_pbx_media


def _stasis_start_message(params):
    return SimpleNamespace(
        type=outbound.aiohttp.WSMsgType.TEXT,
        data=json.dumps(
            {
                "type": "StasisStart",
                "application": params["app"],
                "channel": {"id": params["channelId"]},
            }
        ),
    )


@pytest.fixture
def media_env(tmp_path, monkeypatch):
    monkeypatch.setattr(remote_pbx_media, "MEDIA_ROOT", tmp_path / "media")
    monkeypatch.setenv("PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", "12582912")
    for name in (
        "AAVA_REMOTE_MEDIA_MODE",
        "AAVA_PBX_MEDIA_BASE_URL",
        "AAVA_PBX_MEDIA_SIGNING_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    return tmp_path / "media"


@pytest.fixture(autouse=True)
def probe_cleanup_state(tmp_path, monkeypatch):
    monkeypatch.setenv("PROJECT_ROOT", str(tmp_path))
    outbound._pending_probe_cleanup.clear()
    outbound._active_probe_resources.clear()
    outbound._claimed_probe_cleanup.clear()
    outbound._probe_channel_applications.clear()
    outbound._uncertain_probe_creates.clear()
    yield
    for owner in set(outbound._probe_owners.values()):
        owner.close()
    outbound._probe_owners.clear()
    outbound._probe_journal_paths.clear()
    outbound._pending_probe_cleanup.clear()
    outbound._active_probe_resources.clear()
    outbound._claimed_probe_cleanup.clear()
    outbound._probe_channel_applications.clear()
    outbound._uncertain_probe_creates.clear()


@pytest.mark.asyncio
async def test_isolated_media_reader_uses_the_selected_media_root(media_env):
    media_env.mkdir()
    prompt = media_env / "isolated.ulaw"
    prompt.write_bytes(b"isolated-prompt")
    revision = hashlib.sha256(prompt.read_bytes()).hexdigest()

    content = await remote_pbx_media.read_media_content_isolated(
        prompt.name,
        revision,
        max_bytes=1024,
    )

    assert content == b"isolated-prompt"
    assert remote_pbx_media._media_read_workers == 0


@pytest.mark.asyncio
async def test_isolated_media_reader_kills_a_timed_out_worker(
    media_env, monkeypatch
):
    class Process:
        returncode = None

        def __init__(self):
            self.killed = False
            self.release = asyncio.Event()

        async def communicate(self):
            await self.release.wait()
            return b"", b""

        def kill(self):
            self.killed = True
            self.returncode = -9
            self.release.set()

        async def wait(self):
            await self.release.wait()
            return self.returncode

    process = Process()

    async def create_process(*_args, **_kwargs):
        return process

    monkeypatch.setattr(
        remote_pbx_media.asyncio,
        "create_subprocess_exec",
        create_process,
    )

    with pytest.raises(asyncio.TimeoutError):
        await remote_pbx_media.read_media_content_isolated(
            "timeout.ulaw",
            "a" * 64,
            max_bytes=1024,
            timeout_seconds=0.01,
        )

    assert process.killed
    assert remote_pbx_media._media_read_workers == 0


@pytest.mark.asyncio
async def test_isolated_media_reader_refuses_work_past_its_bound(monkeypatch):
    monkeypatch.setattr(
        remote_pbx_media,
        "_media_read_workers",
        remote_pbx_media._MEDIA_READ_WORKER_LIMIT,
    )

    with pytest.raises(remote_pbx_media.MediaReadWorkerBusyError):
        await remote_pbx_media.read_media_content_isolated(
            "busy.ulaw",
            "b" * 64,
            max_bytes=1024,
            slot_timeout_seconds=0.01,
        )

    assert (
        remote_pbx_media._media_read_workers
        == remote_pbx_media._MEDIA_READ_WORKER_LIMIT
    )


@pytest.mark.asyncio
async def test_media_reader_reaper_drains_stdout_before_releasing_slot(monkeypatch):
    class PausedPipeProcess:
        async def communicate(self):
            return b"drained", b""

        async def wait(self):
            await asyncio.Event().wait()

    monkeypatch.setattr(remote_pbx_media, "_media_read_workers", 1)

    await asyncio.wait_for(
        remote_pbx_media._reap_media_read_worker(PausedPipeProcess()), timeout=0.1
    )

    assert remote_pbx_media._media_read_workers == 0


@pytest.mark.asyncio
async def test_cancelled_real_media_reader_drains_paused_pipe_and_releases_slot(media_env, monkeypatch):
    media_env.mkdir()
    prompt = media_env / "large.ulaw"
    content = b"\xff" * 512_000
    prompt.write_bytes(content)
    revision = hashlib.sha256(content).hexdigest()
    create_process = asyncio.create_subprocess_exec
    children = []
    paused = asyncio.Event()

    async def delayed_pipe_reader(*args, **kwargs):
        child = await create_process(*args, **kwargs)
        children.append(child)
        original_read = child.stdout.read

        async def stalled_read(*_args):
            try:
                while not child.stdout._paused:
                    await asyncio.sleep(0.001)
                paused.set()
                await asyncio.Event().wait()
            finally:
                child.stdout.read = original_read

        child.stdout.read = stalled_read
        return child

    monkeypatch.setattr(remote_pbx_media.asyncio, "create_subprocess_exec", delayed_pipe_reader)
    try:
        read = asyncio.create_task(remote_pbx_media.read_media_content_isolated(
            prompt.name, revision, max_bytes=len(content), timeout_seconds=10))
        await asyncio.wait_for(paused.wait(), timeout=3)
        read.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(read, timeout=2)
        if remote_pbx_media._media_read_reapers:
            await asyncio.wait_for(asyncio.gather(*remote_pbx_media._media_read_reapers), timeout=2)
        assert paused.is_set()
        assert children[0].returncode is not None
        assert remote_pbx_media._media_read_workers == 0
    finally:
        if not read.done():
            read.cancel()
        await asyncio.gather(read, return_exceptions=True)
        if remote_pbx_media._media_read_reapers:
            await asyncio.wait_for(asyncio.gather(*tuple(remote_pbx_media._media_read_reapers)), 2)
        for child in children:
            if child.returncode is None:
                child.kill()
            await asyncio.wait_for(child.communicate(), 2)


@pytest.mark.asyncio
async def test_isolated_media_reader_waits_for_a_bounded_slot(media_env, monkeypatch):
    media_env.mkdir()
    prompt = media_env / "queued.ulaw"
    prompt.write_bytes(b"queued-prompt")
    revision = hashlib.sha256(prompt.read_bytes()).hexdigest()
    monkeypatch.setattr(
        remote_pbx_media,
        "_media_read_workers",
        remote_pbx_media._MEDIA_READ_WORKER_LIMIT,
    )

    async def release_one_slot():
        await asyncio.sleep(0.02)
        remote_pbx_media._release_media_read_worker()

    release = asyncio.create_task(release_one_slot())
    content = await remote_pbx_media.read_media_content_isolated(
        prompt.name,
        revision,
        max_bytes=1024,
        slot_timeout_seconds=0.2,
    )
    await release

    assert content == b"queued-prompt"
    assert (
        remote_pbx_media._media_read_workers
        == remote_pbx_media._MEDIA_READ_WORKER_LIMIT - 1
    )


def test_same_host_upload_keeps_asterisk_local_sound_uri(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    assert remote_pbx_media.remote_media_mode() == "local"
    assert (
        remote_pbx_media.media_uri_for_filename("outbound-consent-fixture.ulaw")
        == "sound:ai-generated/outbound-consent-fixture"
    )


def test_remote_upload_requires_explicit_delivery_mode(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    with pytest.raises(remote_pbx_media.RemoteMediaConfigurationError, match="not configured"):
        remote_pbx_media.media_uri_for_filename("outbound-consent-fixture.ulaw")


def test_remote_shared_mode_preserves_pbx_sound_uri(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "shared")
    assert (
        remote_pbx_media.media_uri_for_filename("outbound-vm-fixture.ulaw")
        == "sound:ai-generated/outbound-vm-fixture"
    )


def test_explicit_media_mode_overrides_ari_hostname_topology(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    assert remote_pbx_media.asterisk_is_remote() is True
    assert remote_pbx_media.remote_media_mode() == "http"

    monkeypatch.setenv("ASTERISK_HOST", "192.0.2.10")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    assert remote_pbx_media.asterisk_is_remote() is False
    assert remote_pbx_media.remote_media_mode() == "local"


def test_probe_uses_admin_startup_ari_snapshot_not_unsaved_runtime_switch(
    media_env, monkeypatch
):
    (media_env.parent / ".env").write_text(
        "ASTERISK_HOST=pbx-b.example.invalid\n"
        "ASTERISK_ARI_PORT=9999\n"
        "ASTERISK_ARI_USERNAME=pbx-b\n"
        "ASTERISK_ARI_PASSWORD=pbx-b-secret\n"
    )
    monkeypatch.setenv("ASTERISK_HOST", "pbx-a.example.invalid")
    monkeypatch.setenv("ASTERISK_ARI_PORT", "8088")
    monkeypatch.setenv("ASTERISK_ARI_SCHEME", "http")
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "pbx-a")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "pbx-a-secret")

    snapshot = outbound._ari_connection_snapshot()

    assert snapshot["base_url"] == "http://pbx-a.example.invalid:8088/ari"
    assert snapshot["username"] == "pbx-a"


def test_probe_and_engine_share_remote_https_ari_binding(media_env, monkeypatch):
    from src.config.security import inject_asterisk_credentials

    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("ASTERISK_ARI_PORT", "9443")
    monkeypatch.setenv("ASTERISK_ARI_SCHEME", "https")
    monkeypatch.setenv("ASTERISK_ARI_SSL_VERIFY", "false")
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture-user")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "fixture-password")
    engine_config = {"asterisk": {"app_name": "fixture"}}

    inject_asterisk_credentials(engine_config)
    snapshot = outbound._ari_connection_snapshot()

    assert snapshot["base_url"] == (
        f"{engine_config['asterisk']['scheme']}://"
        f"{engine_config['asterisk']['host']}:"
        f"{engine_config['asterisk']['port']}/ari"
    )
    assert snapshot["ssl_verify"] is engine_config["asterisk"]["ssl_verify"]
    assert snapshot["username"] == engine_config["asterisk"]["username"]
    assert snapshot["password"] == engine_config["asterisk"]["password"]


def test_probe_and_engine_share_default_host_when_yaml_names_remote_host(
    media_env, monkeypatch
):
    from src.config.security import inject_asterisk_credentials

    for name in (
        "ASTERISK_HOST",
        "ASTERISK_ARI_PORT",
        "ASTERISK_ARI_SCHEME",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture-user")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "fixture-password")
    engine_config = {
        "asterisk": {
            "host": "yaml-pbx.example.invalid",
            "username": "yaml-user",
            "password": "yaml-secret",
        }
    }

    inject_asterisk_credentials(engine_config)
    snapshot = outbound._ari_connection_snapshot()

    assert engine_config["asterisk"]["host"] == "127.0.0.1"
    assert snapshot["base_url"] == "http://127.0.0.1:8088/ari"


@pytest.mark.asyncio
async def test_http_mode_serves_only_the_exact_signed_file(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    (media_env / "outbound-consent-fixture.ulaw").write_bytes(b"prompt")

    uri = remote_pbx_media.media_uri_for_filename("outbound-consent-fixture.ulaw")
    parsed = urlsplit(uri[6:])
    query = parse_qs(parsed.query)
    revision = parsed.path.rstrip("/").split("/")[-2]
    signature = query["signature"][0]
    assert len(revision) == 64
    assert remote_pbx_media.signed_filename_from_uri(uri) == "outbound-consent-fixture.ulaw"
    assert "fixture-signing-key" not in uri
    assert "&" not in uri

    app = FastAPI()
    app.include_router(pbx_media.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://ava.example.invalid") as client:
        response = await client.get(f"{parsed.path}?{parsed.query}")
        assert response.status_code == 200
        assert response.content == b"prompt"
        assert response.headers["content-type"].startswith("audio/basic")
        assert response.headers["cache-control"] == (
            "private, max-age=300, immutable"
        )
        denied = await client.get(f"{parsed.path}?signature={'0' * 64}")
        assert denied.status_code == 404
        non_ascii = await client.get(f"{parsed.path}?signature={'a' * 63}%C3%A9")
        assert non_ascii.status_code == 404
        duplicate = await client.get(
            f"{parsed.path}?signature={signature}&%73ignature={signature}"
        )
        assert duplicate.status_code == 404
        assert not remote_pbx_media.signature_matches(
            "outbound-consent-fixture.ulaw",
            signature,
            revision="",
        )

        replaced_name = "outbound-consent-replaced.ulaw"
        replaced_path = media_env / replaced_name
        replaced_path.write_bytes(b"prompt")
        replaced_url = urlsplit(
            remote_pbx_media.media_uri_for_filename(replaced_name)[6:]
        )
        replaced_path.unlink()
        replaced_path.symlink_to(media_env / "outbound-consent-fixture.ulaw")
        replaced_response = await client.get(
            f"{replaced_url.path}?{replaced_url.query}"
        )
        assert replaced_response.status_code == 404

        symlink_name = "outbound-consent-alias.ulaw"
        (media_env / symlink_name).symlink_to(media_env / "outbound-consent-fixture.ulaw")
        with pytest.raises(OSError):
            remote_pbx_media.media_uri_for_filename(symlink_name)

        default_name = "aava-consent-default.ulaw"
        (media_env / default_name).write_bytes(b"default")
        default_url = urlsplit(remote_pbx_media.media_uri_for_filename(default_name)[6:])
        default_response = await client.get(f"{default_url.path}?{default_url.query}")
        assert default_response.status_code == 200
        assert default_response.headers["cache-control"] == (
            "private, max-age=300, immutable"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [remote_pbx_media.MediaReadWorkerBusyError, TimeoutError])
async def test_http_media_reader_capacity_is_retryable_not_missing(
    media_env, monkeypatch, failure
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    media_env.mkdir()
    prompt = media_env / "capacity.ulaw"
    prompt.write_bytes(b"prompt")
    media_uri = remote_pbx_media.media_uri_for_filename(prompt.name)
    parsed = urlsplit(media_uri[6:])

    async def busy(*_args, **_kwargs):
        raise failure("busy")

    monkeypatch.setattr(remote_pbx_media, "read_media_content_isolated", busy)
    app = FastAPI()
    app.include_router(pbx_media.router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://ava.example.invalid"
    ) as client:
        response = await client.get(f"{parsed.path}?{parsed.query}")

    assert response.status_code == 503
    assert response.headers["retry-after"] == "1"


@pytest.mark.asyncio
async def test_campaign_start_reports_media_reader_capacity_as_retryable(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    media_env.mkdir()
    prompt = media_env / "start-capacity.ulaw"
    prompt.write_bytes(b"prompt")
    media_uri = remote_pbx_media.media_uri_for_filename(prompt.name)

    async def busy(*_args, **_kwargs):
        raise remote_pbx_media.MediaReadWorkerBusyError("busy")

    monkeypatch.setattr(remote_pbx_media, "read_media_content_isolated", busy)
    with pytest.raises(HTTPException) as caught:
        await outbound._assert_remote_media_available(media_uri)

    assert caught.value.status_code == 503
    assert caught.value.headers == {"Retry-After": "1"}


@pytest.mark.asyncio
async def test_content_addressed_uri_changes_with_fixed_name_and_rejects_stale_fetch(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    media_env.mkdir()
    prompt = media_env / "aava-consent-default.ulaw"
    prompt.write_bytes(b"first")
    first_uri = remote_pbx_media.media_uri_for_filename(prompt.name)

    prompt.write_bytes(b"second")
    second_uri = remote_pbx_media.media_uri_for_filename(prompt.name)

    assert first_uri != second_uri
    app = FastAPI()
    app.include_router(pbx_media.router)
    first_url = urlsplit(first_uri[6:])
    second_url = urlsplit(second_uri[6:])
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://ava.example.invalid"
    ) as client:
        stale = await client.get(f"{first_url.path}?{first_url.query}")
        current = await client.get(f"{second_url.path}?{second_url.query}")

    assert stale.status_code == 404
    assert current.status_code == 200
    assert current.content == b"second"


@pytest.mark.asyncio
async def test_signed_media_response_uses_the_validated_byte_snapshot(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    media_env.mkdir()
    prompt = media_env / "snapshot.ulaw"
    prompt.write_bytes(b"validated-bytes")
    media_url = urlsplit(remote_pbx_media.media_uri_for_filename(prompt.name)[6:])
    original_read = remote_pbx_media.read_media_content_isolated

    async def replace_after_read(filename, revision, *, max_bytes, **kwargs):
        content = await original_read(
            filename,
            revision,
            max_bytes=max_bytes,
            **kwargs,
        )
        prompt.write_bytes(b"replacement-bytes")
        return content

    monkeypatch.setattr(
        remote_pbx_media, "read_media_content_isolated", replace_after_read
    )
    app = FastAPI()
    app.include_router(pbx_media.router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://ava.example.invalid"
    ) as client:
        response = await client.get(f"{media_url.path}?{media_url.query}")

    assert response.status_code == 200
    assert response.content == b"validated-bytes"
    assert prompt.read_bytes() == b"replacement-bytes"


@pytest.mark.asyncio
async def test_real_admin_app_serves_valid_signed_media_without_ui_jwt(
    media_env, monkeypatch, tmp_path
):
    import auth
    import settings

    users_path = tmp_path / "config" / "users.json"
    monkeypatch.setattr(auth, "USERS_PATH", str(users_path))
    monkeypatch.setattr(
        auth, "FIRST_RUN_PASSWORD_PATH", str(tmp_path / "config" / ".first-run-password")
    )
    monkeypatch.setattr(settings, "PROJECT_ROOT", str(tmp_path))
    monkeypatch.setattr(settings, "ENV_PATH", str(tmp_path / ".env"))
    monkeypatch.setenv("AGENTS_DB_PATH", str(tmp_path / "data" / "agents.db"))
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    (media_env / "main-app-fixture.ulaw").write_bytes(b"main-app-prompt")
    media_uri = remote_pbx_media.media_uri_for_filename("main-app-fixture.ulaw")
    media_url = urlsplit(media_uri[6:])

    monkeypatch.setenv("AAVA_MODELS_DIR", str(tmp_path / "models"))
    monkeypatch.setenv("JWT_SECRET", "isolated-test-jwt-secret-not-used-outside-fixture")
    monkeypatch.setenv("ADMIN_PASSWORD", "isolated-admin-test-fixture")
    backend_main = Path(__file__).resolve().parents[1] / "admin_ui" / "backend" / "main.py"
    spec = importlib.util.spec_from_file_location("aava_admin_main_for_media_test", backend_main)
    assert spec is not None and spec.loader is not None
    main = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(main)
    async with AsyncClient(
        transport=ASGITransport(app=main.app), base_url="http://ava.example.invalid"
    ) as client:
        response = await client.get(f"{media_url.path}?{media_url.query}")

    assert response.status_code == 200
    assert response.content == b"main-app-prompt"
    assert response.headers["content-type"].startswith("audio/basic")


@pytest.mark.asyncio
async def test_http_mode_accepts_short_lived_route_probe_then_rejects_expiry(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    monkeypatch.setattr(remote_pbx_media.time, "time", lambda: 1_000_000)
    media_env.mkdir()
    probe_uri, marker = remote_pbx_media.pbx_route_probe(lifetime_seconds=60)
    second_probe_uri, second_marker = remote_pbx_media.pbx_route_probe(
        lifetime_seconds=60
    )
    assert second_probe_uri != probe_uri
    assert second_marker != marker
    assert "&" not in probe_uri
    assert remote_pbx_media.signed_filename_from_uri(f"sound:{probe_uri}") is None
    probe_url = urlsplit(probe_uri)

    app = FastAPI()
    app.include_router(pbx_media.router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://ava.example.invalid"
    ) as client:
        accepted = await client.get(f"{probe_url.path}?{probe_url.query}")
        assert accepted.status_code == 200
        assert accepted.text == marker
        assert accepted.headers["cache-control"] == "no-store"
        monkeypatch.setattr(remote_pbx_media.time, "time", lambda: 1_000_061)
        expired = await client.get(f"{probe_url.path}?{probe_url.query}")
        assert expired.status_code == 404


def test_route_probe_requires_the_exact_signed_marker_body():
    marker = "aava_pbx_route=0123456789abcdef"

    assert outbound._pbx_route_probe_matches(marker, marker)
    assert outbound._pbx_route_probe_matches("0123456789abcdef", marker)
    assert not outbound._pbx_route_probe_matches(marker + "\n", marker)
    assert not outbound._pbx_route_probe_matches(
        "aava_pbx_route=fedcba9876543210", marker
    )
    assert not outbound._pbx_route_probe_matches("fedcba9876543210", marker)
    assert not outbound._pbx_route_probe_matches("invalid-marker", "invalid-marker")
    assert not outbound._pbx_route_probe_matches(
        f"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\n{marker}", marker
    )


@pytest.mark.asyncio
async def test_exited_real_reader_retains_slot_until_stdout_is_drained(media_env, monkeypatch):
    media_env.mkdir()
    content = b"completed-child"
    prompt = media_env / "exited.ulaw"
    prompt.write_bytes(content)
    create_process = asyncio.create_subprocess_exec
    children = []
    drain = asyncio.Event()
    monkeypatch.setattr(remote_pbx_media, "_MEDIA_READ_WORKER_LIMIT", 1)

    async def delayed_communicate(*args, **kwargs):
        child = await create_process(*args, **kwargs)
        children.append(child)
        original = child.communicate
        first = True

        async def communicate():
            nonlocal first
            if first:
                first = False
                while child.returncode is None:
                    await asyncio.sleep(0.001)
                exited.set()
                await asyncio.Event().wait()
            await drain.wait()
            return await original()

        child.communicate = communicate
        return child

    monkeypatch.setattr(remote_pbx_media.asyncio, "create_subprocess_exec", delayed_communicate)
    exited = asyncio.Event()
    reader = asyncio.create_task(remote_pbx_media.read_media_content_isolated(
        prompt.name, hashlib.sha256(content).hexdigest(), max_bytes=1024,
        timeout_seconds=10,
    ))
    try:
        await asyncio.wait_for(exited.wait(), 5)
        reader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reader
        assert children[0].returncode == 0
        assert remote_pbx_media._media_read_workers == 1
        with pytest.raises(remote_pbx_media.MediaReadWorkerBusyError):
            await remote_pbx_media.read_media_content_isolated(
                prompt.name, hashlib.sha256(content).hexdigest(),
                max_bytes=1024, slot_timeout_seconds=0.01,
            )
    finally:
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)
        drain.set()
        await asyncio.wait_for(asyncio.gather(*remote_pbx_media._media_read_reapers), 2)
    assert remote_pbx_media._media_read_workers == 0


@pytest.mark.asyncio
async def test_channel_cleanup_requires_application_retirement_before_absence(monkeypatch):
    resources = ("channels/late-a", "channels/late-b")
    application = "aava-route-probe-late"
    app_live = True
    channels = set()
    outbound._probe_channel_applications.update(dict.fromkeys(resources, application))

    async def ari(method, resource, **kwargs):
        if method == "DELETE":
            channels.discard(resource)
            return None
        if resource.startswith("applications/"):
            return {"name": application} if app_live else None
        return {"id": resource} if resource in channels else None

    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    # An early channel 404 is not enough, even if the local POST timed out.
    assert not await outbound._cleanup_probe_resources(
        resources, connection={}, deadline=asyncio.get_running_loop().time() + 0.05
    )
    assert outbound._pending_probe_cleanup == set(resources)
    with pytest.raises(HTTPException, match="requires (cleanup|reconciliation)"):
        await outbound._retry_pending_probe_cleanup(
            connection={}, deadline=asyncio.get_running_loop().time() + 0.05
        )
    channels.update(resources)
    app_live = False
    await outbound._retry_pending_probe_cleanup(
        connection={}, deadline=asyncio.get_running_loop().time() + 1
    )
    assert not channels
    assert not outbound._pending_probe_cleanup
    assert not outbound._probe_channel_applications


@pytest.mark.asyncio
async def test_uncertain_holding_bridge_create_needs_its_own_reconciliation(monkeypatch):
    resource = "bridges/aava-media-probe-late"
    exists = False
    outbound._uncertain_probe_creates.add(resource)

    async def ari(method, path, **kwargs):
        nonlocal exists
        assert path == resource  # No application-lifetime shortcut for bridges.
        if method == "DELETE":
            if not exists and 404 not in kwargs["expected_statuses"]:
                raise HTTPException(409, "ARI HTTP 404")
            exists = False
            return None
        return {"id": path} if exists else None

    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    assert not await outbound._cleanup_probe_resources(
        (resource,), connection={}, deadline=asyncio.get_running_loop().time() + 0.04
    )
    assert resource in outbound._pending_probe_cleanup
    assert resource in outbound._uncertain_probe_creates
    with pytest.raises(HTTPException, match="requires cleanup"):
        await outbound._retry_pending_probe_cleanup(
            connection={}, deadline=asyncio.get_running_loop().time() + 0.04
        )
    exists = True  # The server-side creation arrives after the HTTP timeout.
    await outbound._retry_pending_probe_cleanup(
        connection={}, deadline=asyncio.get_running_loop().time() + 1
    )
    assert not exists
    assert not outbound._pending_probe_cleanup
    assert not outbound._uncertain_probe_creates


@pytest.mark.asyncio
async def test_route_probe_requires_curl_function(monkeypatch):
    observed = []

    async def module(resource):
        observed.append(resource)
        return {"status": "Running"}

    monkeypatch.setattr(outbound, "_ari_get_json", module)
    await outbound._assert_pbx_curl_module()

    assert observed == ["asterisk/modules/func_curl.so"]

    async def missing_function(_resource):
        return {"status": "Not Running"}

    monkeypatch.setattr(outbound, "_ari_get_json", missing_function)
    with pytest.raises(HTTPException, match="func_curl"):
        await outbound._assert_pbx_curl_module()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "route_response",
    ["aava_pbx_route=0123456789abcdef", "0123456789abcdef"],
)
async def test_pbx_route_probe_uses_channel_scoped_curl_without_dialing(
    media_env, monkeypatch, route_response
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture-user")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "fixture-password")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    snapshot = remote_pbx_media.media_configuration_snapshot()
    calls = []
    websocket_kwargs = {}
    deleted = set()
    curl_timeout = {"value": None}
    expected_probe_url = (
        "http://ava.example.invalid:3003/api/pbx-media/probe/100/"
        "0123456789abcdef?signature=" + "a" * 64
    )

    class Events:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def receive(self):
            return _stasis_start_message(calls[0][2]["params"])

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **kwargs):
            websocket_kwargs.update(kwargs)
            return Events()

    async def module_running():
        return None

    async def ari_request(method, resource, **kwargs):
        calls.append((method, resource, kwargs))
        if method == "DELETE":
            deleted.add(resource)
            return None
        if method == "POST" and resource == "channels/create":
            return {"id": kwargs["params"]["channelId"]}
        if method == "POST" and resource.endswith("/variable"):
            if kwargs["params"]["variable"] == "CURLOPT(header)":
                assert kwargs["params"]["value"] == "no"
                return None
            assert kwargs["params"]["variable"] == "CURLOPT(httptimeout)"
            curl_timeout["value"] = kwargs["params"]["value"]
            return None
        if method == "GET" and resource.endswith("/variable"):
            if kwargs["params"]["variable"] == "CURLOPT(header)":
                return {"value": "0"}
            if kwargs["params"]["variable"] == "CURLOPT(httptimeout)":
                return {"value": curl_timeout["value"]}
            return {"value": route_response}
        if method == "GET" and resource.startswith("applications/"):
            return None
        if method == "GET" and resource in deleted:
            return None
        if method == "GET" and resource.startswith("channels/"):
            return {
                "id": resource.removeprefix("channels/"),
                "dialplan": {
                    "app_name": "Stasis",
                    "app_data": (
                        f"{calls[0][2]['params']['app']},"
                        f"{outbound._PBX_ROUTE_PROBE_APP_ARG}"
                    ),
                },
            }
        return None

    monkeypatch.setattr(outbound, "_assert_pbx_curl_module", module_running)
    monkeypatch.setattr(
        remote_pbx_media,
        "pbx_route_probe",
        lambda **_kwargs: (
            expected_probe_url,
            "aava_pbx_route=0123456789abcdef",
        ),
    )
    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)

    await outbound._probe_pbx_http_route(
        deadline=asyncio.get_running_loop().time() + 50,
        configuration=snapshot,
        playback_timeout_seconds=10.0,
    )

    methods_and_resources = [(method, resource) for method, resource, _ in calls]
    assert methods_and_resources[0] == ("POST", "channels/create")
    create_params = calls[0][2]["params"]
    assert create_params["endpoint"] == outbound._PBX_ROUTE_PROBE_ENDPOINT
    assert create_params["formats"] == "ulaw"
    assert create_params["channelId"] != create_params["otherChannelId"]
    assert create_params["channelId"].startswith("aava-route-probe-a-")
    assert create_params["otherChannelId"].startswith("aava-route-probe-b-")
    assert websocket_kwargs["params"] == {"app": create_params["app"]}
    assert "api_key" not in websocket_kwargs["params"]
    variable_call = next(
        item
        for item in calls
        if item[0] == "GET"
        and item[1].endswith("/variable")
        and item[2]["params"]["variable"].startswith("CURL(")
    )
    assert variable_call[0] == "GET"
    assert variable_call[1] == f"channels/{create_params['channelId']}/variable"
    assert variable_call[2]["params"]["variable"] == f"CURL({expected_probe_url})"
    assert variable_call[2]["timeout_seconds"] >= 10.0
    timeout_calls = [
        item
        for item in calls
        if item[1].endswith("/variable")
        and item[2]["params"]["variable"] == "CURLOPT(httptimeout)"
    ]
    assert [item[0] for item in timeout_calls] == ["POST", "GET"]
    assert float(curl_timeout["value"]) > 0
    assert all(not resource.endswith("/dial") for _method, resource, _ in calls)
    assert all(
        not (method == "POST" and resource == "channels")
        for method, resource, _ in calls
    )
    assert [(m, r) for m, r in methods_and_resources if m == "DELETE" or (m == "GET" and r.startswith("channels/") and not r.endswith("/variable"))] == [
        ("DELETE", f"channels/{create_params['channelId']}"),
        ("DELETE", f"channels/{create_params['otherChannelId']}"),
        ("GET", f"channels/{create_params['channelId']}"),
        ("GET", f"channels/{create_params['otherChannelId']}"),
    ]


@pytest.mark.asyncio
async def test_pbx_route_probe_cleans_local_pair_when_marker_mismatches(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture-user")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "fixture-password")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    calls = []
    deleted = set()
    curl_timeout = {"value": None}

    class Events:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def receive(self):
            return _stasis_start_message(calls[0][2]["params"])

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            return Events()

    async def ari_request(method, resource, **kwargs):
        calls.append((method, resource, kwargs))
        if method == "DELETE":
            deleted.add(resource)
            return None
        if method == "POST" and resource == "channels/create":
            return {"id": kwargs["params"]["channelId"]}
        if method == "POST" and resource.endswith("/variable"):
            curl_timeout["value"] = kwargs["params"]["value"]
            return None
        if method == "GET" and resource.endswith("/variable"):
            if kwargs["params"]["variable"] == "CURLOPT(header)":
                return {"value": "0"}
            if kwargs["params"]["variable"] == "CURLOPT(httptimeout)":
                return {"value": curl_timeout["value"]}
            return {"value": "aava_pbx_route=fedcba9876543210"}
        if method == "GET" and resource.startswith("applications/"):
            return None
        if method == "GET" and resource in deleted:
            return None
        if method == "GET":
            return {
                "dialplan": {
                    "app_name": "Stasis",
                    "app_data": calls[0][2]["params"]["app"],
                }
            }
        return None

    async def module_running():
        return None

    monkeypatch.setattr(outbound, "_assert_pbx_curl_module", module_running)
    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)

    with pytest.raises(HTTPException, match="could not verify the live HTTP route"):
        await outbound._probe_pbx_http_route(
            deadline=asyncio.get_running_loop().time() + 50,
            configuration=remote_pbx_media.media_configuration_snapshot(),
            playback_timeout_seconds=10.0,
        )

    create_params = calls[0][2]["params"]
    cleanup_calls = [(method, resource) for method, resource, _ in calls if not resource.startswith("applications/")]
    assert cleanup_calls[-4:] == [
        ("DELETE", f"channels/{create_params['channelId']}"),
        ("DELETE", f"channels/{create_params['otherChannelId']}"),
        ("GET", f"channels/{create_params['channelId']}"),
        ("GET", f"channels/{create_params['otherChannelId']}"),
    ]


@pytest.mark.asyncio
async def test_pbx_route_probe_registers_pair_before_cancelable_cleanup(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture-user")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "fixture-password")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    variable_started = asyncio.Event()
    release_variable = asyncio.Event()
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()
    observed_resources = ()
    create_params = {}

    class Events:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def receive(self):
            return _stasis_start_message(create_params)

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            return Events()

    async def module_running():
        return None

    async def ari_request(method, resource, **kwargs):
        if method == "POST" and resource == "channels/create":
            create_params.update(kwargs["params"])
            return {"id": kwargs["params"]["channelId"]}
        if method == "GET" and resource.endswith("/variable"):
            if kwargs["params"]["variable"] == "CURLOPT(header)":
                return {"value": "0"}
            variable_started.set()
            await release_variable.wait()
            return {"value": "unused"}
        if method == "GET":
            return {
                "dialplan": {
                    "app_name": "Stasis",
                    "app_data": create_params["app"],
                }
            }
        return None

    async def held_cleanup(resources, **_kwargs):
        nonlocal observed_resources
        observed_resources = resources
        assert all(item in outbound._active_probe_resources for item in resources)
        assert all(item in outbound._pending_probe_cleanup for item in resources)
        cleanup_started.set()
        await release_cleanup.wait()
        outbound._active_probe_resources.difference_update(resources)
        outbound._pending_probe_cleanup.difference_update(resources)
        return True

    monkeypatch.setattr(outbound, "_assert_pbx_curl_module", module_running)
    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    monkeypatch.setattr(outbound, "_cleanup_probe_resources", held_cleanup)
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)

    task = asyncio.create_task(
        outbound._probe_pbx_http_route(
            deadline=asyncio.get_running_loop().time() + 50,
            configuration=remote_pbx_media.media_configuration_snapshot(),
            playback_timeout_seconds=10.0,
        )
    )
    try:
        await asyncio.wait_for(variable_started.wait(), timeout=1)
        task.cancel()
        await asyncio.wait_for(cleanup_started.wait(), timeout=1)
        release_cleanup.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1)
    finally:
        release_variable.set()
        release_cleanup.set()
        if not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(task, timeout=1)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass

    assert observed_resources == (
        f"channels/{create_params['channelId']}",
        f"channels/{create_params['otherChannelId']}",
    )
    assert not outbound._pending_probe_cleanup
    assert not outbound._active_probe_resources


@pytest.mark.asyncio
async def test_cancelled_route_probe_keeps_custody_through_early_404_and_late_create(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture-user")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "fixture-password")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    create_started = asyncio.Event()
    release_create = asyncio.Event()
    early_delete = asyncio.Event()
    create_params = {}
    deleted = set()
    calls = []
    lifecycle = []

    class Events:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def receive(self):
            return _stasis_start_message(create_params)

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            return Events()

    async def module_running():
        return None

    async def ari_request(method, resource, **kwargs):
        calls.append((method, resource))
        if method == "POST" and resource == "channels/create":
            create_params.update(kwargs["params"])
            create_started.set()
            await release_create.wait()
            lifecycle.append("create_completed")
            return {"id": create_params["channelId"]}
        if method == "DELETE":
            if not lifecycle:
                early_delete.set()
                return 404
            lifecycle.append(f"delete:{resource}")
            deleted.add(resource)
            return None
        if method == "GET" and resource.startswith("applications/"):
            # The server still owns the pending create until both channels leave.
            return {} if not lifecycle or len(deleted) < 2 else None
        if method == "GET" and resource in deleted:
            return None
        return {"id": resource.removeprefix("channels/")}

    monkeypatch.setattr(outbound, "_assert_pbx_curl_module", module_running)
    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)

    task = asyncio.create_task(
        outbound._probe_pbx_http_route(
            deadline=asyncio.get_running_loop().time() + 50,
            configuration=remote_pbx_media.media_configuration_snapshot(),
            playback_timeout_seconds=10.0,
        )
    )
    await asyncio.wait_for(create_started.wait(), timeout=1)
    task.cancel()
    await asyncio.wait_for(early_delete.wait(), 1)
    assert not deleted
    assert outbound._pending_probe_cleanup
    assert list(outbound.pbx_probe_ownership._root().glob("*.json"))
    assert not task.done()
    release_create.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1)

    resources = {
        f"channels/{create_params['channelId']}",
        f"channels/{create_params['otherChannelId']}",
    }
    assert resources == deleted
    assert lifecycle[0] == "create_completed"
    assert all(item.startswith("delete:channels/") for item in lifecycle[1:])
    assert all(("GET", resource) in calls for resource in resources)
    assert not outbound._pending_probe_cleanup
    assert not outbound._active_probe_resources


@pytest.mark.asyncio
async def test_concurrent_route_probe_does_not_reap_active_peer(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture-user")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "fixture-password")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    marker = "aava_pbx_route=0123456789abcdef"
    first_variable_started = asyncio.Event()
    release_first_variable = asyncio.Event()
    create_calls = []
    applications = {}
    deleted = []
    curl_timeouts = {}

    class Events:
        def __init__(self, application):
            self.application = application

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def receive(self):
            params = next(
                item for item in create_calls if item["app"] == self.application
            )
            return _stasis_start_message(params)

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **kwargs):
            return Events(kwargs["params"]["app"])

    async def module_running():
        return None

    async def ari_request(method, resource, **kwargs):
        if method == "POST" and resource == "channels/create":
            params = kwargs["params"]
            create_calls.append(dict(params))
            applications[params["channelId"]] = params["app"]
            return {"id": params["channelId"]}
        if method == "POST" and resource.endswith("/variable"):
            channel_id = resource.split("/")[1]
            curl_timeouts[channel_id] = kwargs["params"]["value"]
            return None
        if method == "GET" and resource.endswith("/variable"):
            if kwargs["params"]["variable"] == "CURLOPT(header)":
                return {"value": "0"}
            channel_id = resource.split("/")[1]
            if kwargs["params"]["variable"] == "CURLOPT(httptimeout)":
                return {"value": curl_timeouts[channel_id]}
            if channel_id == create_calls[0]["channelId"]:
                first_variable_started.set()
                await release_first_variable.wait()
            return {"value": marker}
        if method == "GET" and resource.startswith("channels/"):
            if resource in deleted:
                return None
            channel_id = resource.split("/")[1]
            return {
                "id": channel_id,
                "dialplan": {
                    "app_name": "Stasis",
                    "app_data": applications[channel_id],
                },
            }
        if method == "DELETE":
            deleted.append(resource)
            return None
        return None

    monkeypatch.setattr(outbound, "_assert_pbx_curl_module", module_running)
    monkeypatch.setattr(
        remote_pbx_media,
        "pbx_route_probe",
        lambda **_kwargs: (
            "http://ava.example.invalid:3003/api/pbx-media/probe/100/"
            "0123456789abcdef?signature=" + "a" * 64,
            marker,
        ),
    )
    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    deadline = asyncio.get_running_loop().time() + 50

    first = asyncio.create_task(
        outbound._probe_pbx_http_route(
            deadline=deadline,
            configuration=remote_pbx_media.media_configuration_snapshot(),
            playback_timeout_seconds=10.0,
        )
    )
    try:
        await asyncio.wait_for(first_variable_started.wait(), timeout=1)
        first_resources = {
            f"channels/{create_calls[0]['channelId']}",
            f"channels/{create_calls[0]['otherChannelId']}",
        }
        assert first_resources.issubset(outbound._active_probe_resources)
        assert first_resources.isdisjoint(outbound._pending_probe_cleanup)

        await asyncio.wait_for(
            outbound._probe_pbx_http_route(
                deadline=deadline,
                configuration=remote_pbx_media.media_configuration_snapshot(),
                playback_timeout_seconds=10.0,
            ),
            timeout=2,
        )

        assert first_resources.isdisjoint(deleted)
        assert first_resources.issubset(outbound._active_probe_resources)
        release_first_variable.set()
        await asyncio.wait_for(first, timeout=2)
    finally:
        release_first_variable.set()
        if not first.done():
            first.cancel()
            try:
                await asyncio.wait_for(first, timeout=1)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass

    assert len(create_calls) == 2
    assert not outbound._active_probe_resources
    assert not outbound._pending_probe_cleanup


@pytest.mark.asyncio
async def test_remote_http_campaign_gate_requires_local_file_and_pbx_module(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    prompt = media_env / "outbound-consent-fixture.ulaw"
    prompt.write_bytes(b"prompt")
    uri = remote_pbx_media.media_uri_for_filename("outbound-consent-fixture.ulaw")
    prompt.unlink()

    async def module_running(_resource):
        return {"name": "res_http_media_cache.so", "status": "Running"}

    async def retrieval_passes(_media_uri, **_kwargs):
        observed.append(_media_uri)
        return None

    async def route_passes(**_kwargs):
        route_checks.append(True)

    observed = []
    route_checks = []
    monkeypatch.setattr(outbound, "_ari_get_json", module_running)
    monkeypatch.setattr(outbound, "_probe_pbx_http_route", route_passes)
    monkeypatch.setattr(outbound, "_probe_http_media_on_pbx", retrieval_passes)
    with pytest.raises(HTTPException, match="recording verification failed|missing from Ava"):
        await outbound._assert_remote_media_available(uri)

    prompt.write_bytes(b"prompt")
    await outbound._assert_remote_media_available(uri)
    assert route_checks == [True]
    assert len(observed) == 1
    assert observed[0] == uri
    assert remote_pbx_media.signed_filename_from_uri(uri) == (
        "outbound-consent-fixture.ulaw"
    )

    async def module_stopped(_resource):
        return {"name": "res_http_media_cache.so", "status": "Not Running"}

    monkeypatch.setattr(outbound, "_ari_get_json", module_stopped)
    with pytest.raises(HTTPException, match="not running"):
        await outbound._assert_remote_media_available(uri)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("size_bytes", "expected_timeout"),
    ((8000, 10.0), (remote_pbx_media.remote_prompt_max_bytes(), 25.0)),
)
async def test_http_prompt_reserves_its_selected_playback_budget(
    media_env, monkeypatch, size_bytes, expected_timeout
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    media_env.mkdir()
    prompt = media_env / "prompt.ulaw"
    prompt.write_bytes(b"x" * size_bytes)
    uri = remote_pbx_media.media_uri_for_filename(prompt.name)
    playbacks = []
    route_reserves = []

    async def module_running(_resource):
        return {"status": "Running"}

    async def route_passes(**kwargs):
        route_reserves.append(kwargs["playback_timeout_seconds"])

    async def playback(media_uri, **kwargs):
        playbacks.append((media_uri, kwargs["timeout_seconds"]))

    monkeypatch.setattr(outbound, "_ari_get_json", module_running)
    monkeypatch.setattr(outbound, "_probe_pbx_http_route", route_passes)
    monkeypatch.setattr(outbound, "_probe_http_media_on_pbx", playback)

    await outbound._assert_remote_media_available(
        uri, deadline=asyncio.get_running_loop().time() + 50
    )

    assert route_reserves == [pytest.approx(expected_timeout)]
    assert len(playbacks) == 1
    assert playbacks[0][0] == uri
    assert playbacks[0][1] == pytest.approx(expected_timeout)


@pytest.mark.asyncio
async def test_route_probe_finishes_before_playback_and_cleanup_reserves(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    observed_deadlines = []

    async def module_running():
        return None

    async def stop_after_deadline_capture(*, deadline, **_kwargs):
        observed_deadlines.append(deadline)
        raise HTTPException(status_code=409, detail="deadline captured")

    monkeypatch.setattr(outbound, "_assert_pbx_curl_module", module_running)
    monkeypatch.setattr(
        outbound,
        "_ari_connection_snapshot",
        lambda: {
            "base_url": "http://pbx.invalid/ari",
            "events_url": "ws://pbx.invalid/ari/events",
            "username": "fixture",
            "password": "fixture",
            "ssl_verify": True,
        },
    )
    monkeypatch.setattr(
        outbound, "_retry_pending_probe_cleanup", stop_after_deadline_capture
    )
    loop = asyncio.get_running_loop()
    hard_deadline = loop.time() + 50.0

    with pytest.raises(HTTPException, match="deadline captured"):
        await outbound._probe_pbx_http_route(
            deadline=hard_deadline,
            configuration=remote_pbx_media.media_configuration_snapshot(),
            playback_timeout_seconds=25.0,
        )

    assert len(observed_deadlines) == 1
    assert hard_deadline - observed_deadlines[0] == pytest.approx(
        remote_pbx_media.START_QUALIFICATION_CLEANUP_RESERVE_SECONDS + 25.0,
        abs=0.001,
    )


@pytest.mark.asyncio
async def test_stale_cleanup_cannot_restart_the_route_operation_budget(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture-user")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", "fixture-password")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    events_entered = asyncio.Event()

    class SlowEvents:
        async def __aenter__(self):
            events_entered.set()
            await asyncio.sleep(1)
            return self

        async def __aexit__(self, *_args):
            return False

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            return SlowEvents()

    async def module_running():
        return None

    async def slow_stale_cleanup(**_kwargs):
        await asyncio.sleep(0.15)

    cleanup = AsyncMock(return_value=True)
    ari_request = AsyncMock()
    monkeypatch.setattr(outbound, "_assert_pbx_curl_module", module_running)
    monkeypatch.setattr(outbound, "_retry_pending_probe_cleanup", slow_stale_cleanup)
    monkeypatch.setattr(outbound, "_cleanup_probe_resources", cleanup)
    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    monkeypatch.setattr(
        outbound,
        "_ari_connection_snapshot",
        lambda: {
            "base_url": "http://pbx.invalid/ari",
            "events_url": "ws://pbx.invalid/ari/events",
            "username": "fixture",
            "password": "fixture",
            "ssl_verify": True,
        },
    )
    loop = asyncio.get_running_loop()
    operation_window = 0.25
    hard_deadline = (
        loop.time()
        + remote_pbx_media.START_QUALIFICATION_CLEANUP_RESERVE_SECONDS
        + 1.0
        + operation_window
    )
    started = loop.time()

    with pytest.raises(HTTPException, match="could not complete"):
        await asyncio.wait_for(
            outbound._probe_pbx_http_route(
                deadline=hard_deadline,
                configuration=remote_pbx_media.media_configuration_snapshot(),
                playback_timeout_seconds=1.0,
            ),
            timeout=1.0,
        )

    assert events_entered.is_set()
    assert loop.time() - started < 0.35
    ari_request.assert_not_awaited()
    cleanup.assert_awaited_once()


@pytest.mark.asyncio
async def test_remote_http_campaign_gate_rejects_oversized_legacy_media_before_ari(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    filename = "legacy-long.ulaw"
    (media_env / filename).write_bytes(
        b"x" * (remote_pbx_media.remote_prompt_max_bytes() + 1)
    )
    uri = remote_pbx_media.media_uri_for_filename(filename)
    called = False

    async def probe(*_args, **_kwargs):
        nonlocal called
        called = True

    monkeypatch.setattr(outbound, "_probe_http_media_on_pbx", probe)

    with pytest.raises(HTTPException, match="20 seconds"):
        await outbound._assert_remote_media_available(uri)
    assert called is False


@pytest.mark.asyncio
async def test_http_probe_fetches_on_isolated_bridge_and_cleans_up(monkeypatch):
    calls = []
    websocket_kwargs = {}

    class Events:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def receive(self):
            play_resource = next(
                resource for method, resource, _kwargs in calls
                if method == "POST" and "/play/" in resource
            )
            playback_id = play_resource.rsplit("/", 1)[1]
            return SimpleNamespace(
                type=outbound.aiohttp.WSMsgType.TEXT,
                data=json.dumps(
                    {
                        "type": "PlaybackFinished",
                        "playback": {"id": playback_id, "state": "done"},
                    }
                ),
            )

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            websocket_kwargs.update(_kwargs)
            return Events()

    async def ari_request(method, resource, **kwargs):
        calls.append((method, resource, kwargs))
        return None if method in {"GET", "DELETE"} else {}

    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    monkeypatch.setattr(outbound, "_ari_credentials", lambda: ("fixture", "fixture"))
    await outbound._probe_http_media_on_pbx(
        "sound:http://ava.example.invalid:3003/api/pbx-media/prompt.ulaw?signature=fixture"
    )

    assert [method for method, _resource, _kwargs in calls] == [
        "POST", "POST", "DELETE", "DELETE", "GET", "GET"
    ]
    assert calls[0][1].startswith("bridges/aava-media-probe-")
    assert "/play/aava-media-probe-" in calls[1][1]
    assert calls[1][2]["json_body"]["media"].startswith("sound:http://")
    assert calls[1][2].get("params") is None
    assert calls[-2][1].startswith("playbacks/aava-media-probe-")
    assert calls[-1][1].startswith("bridges/aava-media-probe-")
    assert len({id(kwargs["connection"]) for _method, _resource, kwargs in calls}) == 1
    assert "api_key" not in websocket_kwargs["params"]
    assert websocket_kwargs["auth"].login == "fixture"
    assert websocket_kwargs["auth"].password == "fixture"


@pytest.mark.asyncio
async def test_http_probe_cleans_generated_ids_after_ambiguous_play_failure(monkeypatch):
    calls = []

    class Events:
        async def receive(self):
            return SimpleNamespace(type=outbound.aiohttp.WSMsgType.CLOSED)
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            return Events()

    async def ari_request(method, resource, **kwargs):
        calls.append((method, resource, kwargs))
        if method == "POST" and "/play/" in resource:
            raise HTTPException(status_code=409, detail="ambiguous fixture failure")
        return None if method in {"GET", "DELETE"} else {}

    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    monkeypatch.setattr(outbound, "_ari_credentials", lambda: ("fixture", "fixture"))

    with pytest.raises(HTTPException, match="ambiguous fixture failure"):
        await outbound._probe_http_media_on_pbx(
            "sound:http://ava.example.invalid:3003/api/pbx-media/prompt.ulaw?signature=fixture"
        )

    assert [method for method, _resource, _kwargs in calls][-4:] == ["DELETE", "DELETE", "GET", "GET"]
    assert not outbound._pending_probe_cleanup
    assert calls[-2][1].startswith("playbacks/aava-media-probe-")
    assert calls[-1][1].startswith("bridges/aava-media-probe-")


@pytest.mark.asyncio
async def test_remote_gate_rejects_mode_mismatch_and_rotated_signature(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    (media_env / "outbound-consent-fixture.ulaw").write_bytes(b"prompt")
    uri = remote_pbx_media.media_uri_for_filename("outbound-consent-fixture.ulaw")

    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "rotated-signing-key-with-at-least-32-bytes")
    with pytest.raises(HTTPException, match="invalid signature"):
        await outbound._assert_remote_media_available(uri)

    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "shared")
    with pytest.raises(HTTPException, match="incompatible with shared"):
        await outbound._assert_remote_media_available(uri)

    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    with pytest.raises(HTTPException, match="incompatible with local"):
        await outbound._assert_remote_media_available(uri)

    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "htp")
    with pytest.raises(HTTPException, match="must be 'local', 'shared', or 'http'"):
        await outbound._assert_remote_media_available("sound:ai-generated/prompt")


@pytest.mark.asyncio
async def test_old_ava_origin_is_not_accepted_as_external_media(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://old-ava.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    (media_env / "prompt.ulaw").write_bytes(b"prompt")
    old_uri = remote_pbx_media.media_uri_for_filename("prompt.ulaw")

    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://new-ava.invalid:3003/api/pbx-media")
    with pytest.raises(HTTPException, match="does not match the active"):
        await outbound._assert_remote_media_available(old_uri)


@pytest.mark.asyncio
async def test_local_mode_preserves_third_party_http_prompt_support(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    observed = []

    async def module_running():
        return None

    async def probe(media_uri, **_kwargs):
        observed.append(media_uri)

    monkeypatch.setattr(outbound, "_assert_http_media_module", module_running)
    monkeypatch.setattr(outbound, "_probe_http_media_on_pbx", probe)
    uri = "sound:https://media.example.invalid/consent.ulaw"

    await outbound._assert_remote_media_available(uri)

    assert observed == [uri]


@pytest.mark.asyncio
async def test_route_probe_cannot_be_saved_as_campaign_media(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    route_probe, _marker = remote_pbx_media.pbx_route_probe()

    with pytest.raises(HTTPException, match="invalid signature"):
        await outbound._assert_remote_media_available(
            f"sound:{route_probe}"
        )


@pytest.mark.asyncio
async def test_start_qualification_rejects_live_media_configuration_rotation(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")

    async def rotate_key(_media_uri, **_kwargs):
        monkeypatch.setenv(
            "AAVA_PBX_MEDIA_SIGNING_KEY",
            "rotated-signing-key-with-at-least-32-bytes",
        )

    monkeypatch.setattr(outbound, "_assert_remote_media_available", rotate_key)
    with pytest.raises(HTTPException, match="configuration changed"):
        await outbound._qualify_start_media(["sound:fixture"], None)


@pytest.mark.asyncio
async def test_start_qualification_has_one_request_deadline(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    monkeypatch.setattr(
        remote_pbx_media, "START_QUALIFICATION_TIMEOUT_SECONDS", 0.01
    )

    async def never_finishes(_media_uri, **_kwargs):
        await asyncio.sleep(10)

    monkeypatch.setattr(outbound, "_assert_remote_media_available", never_finishes)
    with pytest.raises(HTTPException, match="request deadline"):
        await outbound._qualify_start_media(["sound:fixture"], None)


@pytest.mark.asyncio
async def test_start_qualification_probes_each_distinct_uri_once(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    observed = []

    async def observe(media_uri, **_kwargs):
        observed.append(media_uri)

    monkeypatch.setattr(outbound, "_assert_remote_media_available", observe)
    await outbound._qualify_start_media(
        ["sound:fixture", "sound:fixture", "sound:other"], None
    )

    assert observed == ["sound:fixture", "sound:other"]


@pytest.mark.asyncio
async def test_shared_snapshot_still_runs_shared_probe_after_live_mode_flip(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "shared")
    media_env.mkdir()
    (media_env / "prompt.ulaw").write_bytes(b"prompt")
    configuration = remote_pbx_media.media_configuration_snapshot()
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    observed = []

    async def probe(media_uri, **_kwargs):
        observed.append(media_uri)

    monkeypatch.setattr(outbound, "_probe_http_media_on_pbx", probe)
    await outbound._assert_remote_media_available(
        "sound:ai-generated/prompt", configuration=configuration
    )

    assert observed == ["sound:ai-generated/prompt"]


@pytest.mark.asyncio
async def test_revision_check_rejects_fifo_without_waiting_for_writer(
    media_env, monkeypatch
):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "shared")
    media_env.mkdir()
    fifo = media_env / "prompt.ulaw"
    os.mkfifo(fifo)

    with pytest.raises(HTTPException, match="regular file"):
        await asyncio.wait_for(
            asyncio.to_thread(
                outbound._regular_media_revision,
                fifo,
                max_bytes=remote_pbx_media.remote_prompt_max_bytes(),
            ),
            timeout=1,
        )


def test_shared_revision_limit_is_not_the_http_upload_limit(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "shared")
    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", "5")
    media_env.mkdir()
    (media_env / "prompt.ulaw").write_bytes(b"123456")

    assert outbound._media_content_revisions(
        ["sound:ai-generated/prompt"],
        remote_pbx_media.media_configuration_snapshot(),
    )


def test_local_revision_limit_is_not_the_upload_ingestion_limit(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", "5")
    media_env.mkdir()
    (media_env / "prompt.ulaw").write_bytes(b"123456")

    assert outbound._media_content_revisions(
        ["sound:ai-generated/prompt"],
        remote_pbx_media.media_configuration_snapshot(),
    )


@pytest.mark.asyncio
async def test_failed_probe_cleanup_is_retried_with_same_resource(monkeypatch):
    calls = []

    async def delete_resource(_method, resource, **_kwargs):
        calls.append(resource)
        if len(calls) == 1:
            raise HTTPException(status_code=409, detail="temporary ARI outage")

    monkeypatch.setattr(outbound, "_ari_request_json", delete_resource)
    deadline = asyncio.get_running_loop().time() + 2
    assert await outbound._cleanup_probe_resource(
        "bridges/fixture", connection={}, deadline=deadline
    )
    assert calls == ["bridges/fixture", "bridges/fixture", "bridges/fixture"]
    assert "bridges/fixture" not in outbound._pending_probe_cleanup


@pytest.mark.asyncio
async def test_stale_cleanup_snapshot_cannot_requeue_resolved_resource(monkeypatch):
    async def unavailable(*_args, **_kwargs):
        raise HTTPException(status_code=409, detail="temporary ARI outage")

    monkeypatch.setattr(outbound, "_ari_request_json", unavailable)
    resource = "bridges/already-resolved"
    outbound._pending_probe_cleanup.discard(resource)
    deadline = asyncio.get_running_loop().time() + 0.1

    assert not await outbound._cleanup_probe_resource(
        resource,
        connection={},
        deadline=deadline,
        register=False,
    )
    assert resource not in outbound._pending_probe_cleanup


@pytest.mark.asyncio
async def test_pending_cleanup_claim_prevents_a_concurrent_stale_retry(monkeypatch):
    resource = "bridges/claimed-cleanup"
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()
    outbound._pending_probe_cleanup.add(resource)

    async def held_cleanup(resources, **_kwargs):
        assert resources == (resource,)
        cleanup_started.set()
        await release_cleanup.wait()
        outbound._pending_probe_cleanup.discard(resource)
        return True

    monkeypatch.setattr(outbound, "_cleanup_probe_resources", held_cleanup)
    deadline = asyncio.get_running_loop().time() + 2
    first = asyncio.create_task(
        outbound._retry_pending_probe_cleanup(connection={}, deadline=deadline)
    )
    await asyncio.wait_for(cleanup_started.wait(), timeout=1)
    assert resource in outbound._claimed_probe_cleanup

    with pytest.raises(HTTPException, match="still requires cleanup"):
        await outbound._retry_pending_probe_cleanup(
            connection={}, deadline=deadline
        )

    release_cleanup.set()
    await asyncio.wait_for(first, timeout=1)
    assert resource not in outbound._pending_probe_cleanup
    assert resource not in outbound._claimed_probe_cleanup


@pytest.mark.asyncio
async def test_failed_channel_delete_stays_pending_until_absence_is_confirmed(
    monkeypatch,
):
    resource = "channels/aava-route-probe-b-fixture"
    phase = "unavailable"
    calls = []

    async def ari_request(method, requested, **_kwargs):
        calls.append((phase, method, requested))
        assert requested == resource
        if phase == "unavailable":
            if method == "DELETE":
                raise HTTPException(status_code=409, detail="temporary ARI outage")
            return {"id": resource.removeprefix("channels/")}
        if method == "DELETE":
            return None
        return None

    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    assert not await outbound._cleanup_probe_resource(
        resource,
        connection={},
        deadline=asyncio.get_running_loop().time() + 0.1,
    )
    assert resource in outbound._pending_probe_cleanup

    phase = "recovered"
    await outbound._retry_pending_probe_cleanup(
        connection={}, deadline=asyncio.get_running_loop().time() + 1
    )

    assert resource not in outbound._pending_probe_cleanup
    assert ("recovered", "DELETE", resource) in calls
    assert ("recovered", "GET", resource) in calls


@pytest.mark.asyncio
async def test_channel_absence_is_checked_while_delete_response_is_stalled(
    monkeypatch,
):
    resource = "channels/aava-route-probe-a-stalled-delete"
    delete_started = asyncio.Event()
    release_delete = asyncio.Event()
    absence_checked = asyncio.Event()
    delete_cancelled = asyncio.Event()

    async def ari_request(method, requested, **_kwargs):
        assert requested == resource
        if method == "DELETE":
            delete_started.set()
            try:
                await release_delete.wait()
            except asyncio.CancelledError:
                delete_cancelled.set()
                raise
            return None
        absence_checked.set()
        return None

    monkeypatch.setattr(outbound, "_ari_request_json", ari_request)
    cleanup = asyncio.create_task(
        outbound._cleanup_probe_resources(
            (resource,),
            connection={},
            deadline=asyncio.get_running_loop().time() + 1,
        )
    )
    try:
        await asyncio.wait_for(delete_started.wait(), timeout=1)
        await asyncio.wait_for(absence_checked.wait(), timeout=1)
        assert await asyncio.wait_for(cleanup, timeout=1)
    finally:
        release_delete.set()

    assert delete_cancelled.is_set()
    assert resource not in outbound._pending_probe_cleanup


@pytest.mark.asyncio
async def test_probe_registers_both_resources_before_cancelable_cleanup(monkeypatch):
    cleanup_started = asyncio.Event()
    release_cleanup = asyncio.Event()
    observed_resources = ()

    class Events:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class Session:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def ws_connect(self, *_args, **_kwargs):
            return Events()

    async def fail_play(method, resource, **_kwargs):
        if method == "POST" and "/play/" in resource:
            raise HTTPException(status_code=409, detail="fixture play failure")
        return {}

    async def held_cleanup(resources, **_kwargs):
        nonlocal observed_resources
        observed_resources = resources
        assert all(item in outbound._active_probe_resources for item in resources)
        assert all(item in outbound._pending_probe_cleanup for item in resources)
        cleanup_started.set()
        await release_cleanup.wait()
        outbound._active_probe_resources.difference_update(resources)
        outbound._pending_probe_cleanup.difference_update(resources)
        return True

    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    monkeypatch.setattr(
        outbound,
        "_ari_connection_snapshot",
        lambda: {
            "base_url": "http://pbx.invalid/ari",
            "events_url": "ws://pbx.invalid/ari/events",
            "username": "fixture",
            "password": "fixture",
            "ssl_verify": True,
        },
    )
    monkeypatch.setattr(outbound, "_ari_request_json", fail_play)
    monkeypatch.setattr(outbound, "_cleanup_probe_resources", held_cleanup)
    task = asyncio.create_task(
        outbound._probe_http_media_on_pbx("sound:http://fixture.invalid/prompt.ulaw")
    )
    try:
        await asyncio.wait_for(cleanup_started.wait(), timeout=1)
        task.cancel()
        release_cleanup.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1)
    finally:
        release_cleanup.set()
        if not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(task, timeout=1)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass

    assert len(observed_resources) == 2
    assert any(resource.startswith("playbacks/") for resource in observed_resources)
    assert any(resource.startswith("bridges/") for resource in observed_resources)
    assert not outbound._pending_probe_cleanup
    assert not outbound._active_probe_resources


@pytest.mark.asyncio
async def test_start_qualification_rejects_prompt_replaced_at_same_uri(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    media_env.mkdir()
    prompt = media_env / "prompt.ulaw"
    prompt.write_bytes(b"first")

    async def replace_prompt(_media_uri, **_kwargs):
        prompt.write_bytes(b"second")

    monkeypatch.setattr(outbound, "_assert_remote_media_available", replace_prompt)
    with pytest.raises(HTTPException, match="recording changed"):
        await outbound._qualify_start_media(
            ["sound:ai-generated/prompt"], None
        )


def test_default_media_uri_preserves_existing_extension_case(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    (media_env / "Aava-Consent-Default.ULAW").write_bytes(b"prompt")

    uri = outbound._qualified_default_media_uri("sound:ai-generated/Aava-Consent-Default")

    assert urlsplit(uri[6:]).path.endswith("/Aava-Consent-Default.ULAW")

    (media_env / "aava-consent-default.ulaw").symlink_to(
        media_env / "Aava-Consent-Default.ULAW"
    )
    assert (
        outbound._qualified_default_media_uri(
            "sound:ai-generated/aava-consent-default"
        )
        is None
    )

    oversized = media_env / "oversized.ulaw"
    oversized.write_bytes(
        b"x" * (remote_pbx_media.remote_prompt_max_bytes() + 1)
    )
    assert (
        outbound._qualified_default_media_uri("sound:ai-generated/oversized")
        is None
    )


def test_signed_preview_reads_the_exact_signed_filename(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    (media_env / "Promo.ULAW").write_bytes(b"uppercase")
    (media_env / "Promo.ulaw").write_bytes(b"lowercase")

    uri = remote_pbx_media.media_uri_for_filename("Promo.ULAW")

    assert outbound._read_media_ulaw(uri) == b"uppercase"

    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "rotated-signing-key-with-at-least-32-bytes",
    )
    with pytest.raises(HTTPException, match="invalid or obsolete signature"):
        outbound._read_media_ulaw(uri)


@pytest.mark.asyncio
async def test_remote_shared_campaign_gate_plays_exact_sound_uri(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "shared")
    media_env.mkdir()
    (media_env / "outbound-consent-fixture.ulaw").write_bytes(b"prompt")
    observed = []

    async def probe(media_uri, **kwargs):
        observed.append((media_uri, kwargs["timeout_seconds"]))

    monkeypatch.setattr(outbound, "_probe_http_media_on_pbx", probe)
    await outbound._assert_remote_media_available(
        "sound:ai-generated/outbound-consent-fixture"
    )

    assert observed[0][0] == "sound:ai-generated/outbound-consent-fixture"
    assert observed[0][1] == pytest.approx(remote_pbx_media.REMOTE_PROMPT_MAX_SECONDS + 5.0)

    (media_env / "outbound-consent-fixture.ulaw").unlink()
    with pytest.raises(HTTPException, match="recording verification failed|missing from Ava"):
        await outbound._assert_remote_media_available(
            "sound:ai-generated/outbound-consent-fixture"
        )


def test_http_configuration_rejects_invalid_port_and_signature(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:not-a-port/api/pbx-media",
    )

    with pytest.raises(remote_pbx_media.RemoteMediaConfigurationError, match="valid absolute"):
        remote_pbx_media.media_uri_for_filename("prompt.ulaw")

    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    assert not remote_pbx_media.signature_matches("prompt.ulaw", "e" * 63 + "é")
    with pytest.raises(ValueError, match="Invalid outbound media filename"):
        remote_pbx_media.validate_filename(" prompt.ulaw")


def test_route_probe_encodes_function_delimiters_in_existing_base_path(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/voice,(primary)/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )

    snapshot = remote_pbx_media.media_configuration_snapshot()
    probe_url, _marker = remote_pbx_media.pbx_route_probe(
        configuration=snapshot
    )

    assert snapshot.base_url == (
        "http://ava.example.invalid:3003/voice,(primary)/api/pbx-media"
    )
    assert "%2C" in probe_url
    assert "%28primary%29" in probe_url
    assert "," not in probe_url
    assert "(" not in probe_url
    assert ")" not in probe_url


def test_media_configuration_rejects_unbounded_limit_and_invalid_utf8(
    media_env, monkeypatch
):
    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", str(2**80))
    with pytest.raises(
        remote_pbx_media.RemoteMediaConfigurationError,
        match="between 1 and 1073741824",
    ):
        remote_pbx_media.upload_max_bytes()

    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", "12582912")
    (media_env.parent / ".env").write_bytes(b"AAVA_REMOTE_MEDIA_MODE=local\n\xff")
    with pytest.raises(
        remote_pbx_media.RemoteMediaConfigurationError,
        match="Cannot read live project configuration",
    ):
        remote_pbx_media.media_configuration_snapshot()


def test_http_media_revision_includes_effective_serving_limit(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", "100000")
    before = remote_pbx_media.media_configuration_revision()

    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", "50000")

    assert remote_pbx_media.media_configuration_revision() != before


def test_live_project_env_read_failure_does_not_fall_back_to_startup_value(
    media_env, monkeypatch
):
    env_path = media_env.parent / ".env"
    env_path.write_text("AAVA_REMOTE_MEDIA_MODE=http\n")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "shared")

    original_open = Path.open

    def deny_env_open(path, *args, **kwargs):
        if path == env_path:
            raise PermissionError("fixture denial")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", deny_env_open)

    with pytest.raises(remote_pbx_media.RemoteMediaConfigurationError, match="Cannot read"):
        remote_pbx_media.remote_media_mode()


@pytest.mark.asyncio
async def test_library_upload_returns_the_mode_used_to_build_its_uri(monkeypatch):
    class Upload:
        filename = "prompt.ulaw"

        async def read(self):
            return b"prompt"

    monkeypatch.setattr(
        outbound,
        "_persist_ulaw",
        lambda _prefix, _data: ("sound:ai-generated/prompt", "shared"),
    )
    monkeypatch.setattr(
        remote_pbx_media,
        "remote_media_mode",
        lambda: (_ for _ in ()).throw(AssertionError("mode must not be reread")),
    )

    response = await outbound.upload_recording_to_library(file=Upload())

    assert response == {
        "media_uri": "sound:ai-generated/prompt",
        "delivery_mode": "shared",
    }


def test_http_mode_rejects_converted_media_larger_than_fetch_limit(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", "5")

    with pytest.raises(HTTPException) as exc:
        outbound._persist_ulaw("fixture", b"123456")

    assert exc.value.status_code == 413
    assert not media_env.exists()


def test_remote_mode_rejects_prompt_longer_than_request_gate(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "shared")
    payload = b"x" * (remote_pbx_media.remote_prompt_max_bytes() + 1)

    with pytest.raises(HTTPException) as exc:
        outbound._persist_ulaw("fixture", payload)

    assert exc.value.status_code == 413
    assert "20 seconds" in exc.value.detail
    assert not media_env.exists()


@pytest.mark.asyncio
async def test_http_recording_list_marks_oversized_existing_file_unready(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    monkeypatch.setenv("AAVA_VM_UPLOAD_MAX_BYTES", "5")
    media_env.mkdir()
    (media_env / "oversized.ulaw").write_bytes(b"123456")
    monkeypatch.setattr(outbound, "_media_dir", lambda: str(media_env))

    rows = await outbound.list_recordings()

    assert len(rows) == 1
    assert rows[0].delivery_ready is False
    assert "exceeds" in str(rows[0].delivery_error)


def test_uvicorn_access_log_redacts_media_signature():
    record = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        __file__,
        1,
        '%s - "%s %s HTTP/%s" %d',
        (
            "127.0.0.1:1",
            "GET",
            "/api/pbx-media/prompt.ulaw?signature=" + "a" * 64 + "&fixture=1",
            "1.1",
            200,
        ),
        None,
    )

    pbx_media._MediaSignatureAccessLogFilter().filter(record)
    rendered = record.getMessage()

    assert "a" * 64 not in rendered
    assert "signature=[REDACTED]" in rendered
    assert "fixture=1" in rendered

    encoded = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        __file__,
        1,
        '%s - "%s %s HTTP/%s" %d',
        (
            "127.0.0.1:1",
            "GET",
            "/api/pbx-media/prompt.ulaw?%73ignature=first&signature=second",
            "1.1",
            404,
        ),
        None,
    )
    pbx_media._MediaSignatureAccessLogFilter().filter(encoded)
    encoded_rendered = encoded.getMessage()
    assert "first" not in encoded_rendered
    assert "second" not in encoded_rendered
    assert encoded_rendered.count("[REDACTED]") == 2


@pytest.mark.asyncio
async def test_remote_upload_refuses_before_writing_when_mode_is_unset(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    app = FastAPI()
    app.include_router(outbound.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://fixture") as client:
        response = await client.post(
            "/outbound/recordings/upload?kind=consent",
            files={"file": ("prompt.ulaw", b"prompt", "application/octet-stream")},
        )
    assert response.status_code == 409
    assert "not configured" in response.json()["detail"]
    assert not media_env.exists()


@pytest.mark.asyncio
async def test_fresh_http_upload_signs_the_uploaded_bytes_before_persisting(
    media_env, monkeypatch
):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL",
        "http://ava.example.invalid:3003/api/pbx-media",
    )
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_SIGNING_KEY",
        "fixture-signing-key-with-at-least-32-bytes",
    )
    app = FastAPI()
    app.include_router(outbound.router)
    app.include_router(pbx_media.router)

    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://fixture"
    ) as client:
        upload = await client.post(
            "/outbound/recordings/upload?kind=consent",
            files={"file": ("prompt.ulaw", b"prompt", "application/octet-stream")},
        )
        assert upload.status_code == 200, upload.text
        media_url = urlsplit(upload.json()["media_uri"][6:])
        assert hashlib.sha256(b"prompt").hexdigest() in media_url.path
        fetched = await client.get(f"{media_url.path}?{media_url.query}")

    assert fetched.status_code == 200
    assert fetched.content == b"prompt"


@pytest.mark.asyncio
async def test_late_channel_create_is_deleted_while_application_still_exists(monkeypatch):
    resource = "channels/aava-route-probe-a-late"
    app = "aava-route-probe-late"
    outbound._probe_channel_applications[resource] = app
    calls = []
    appeared = False
    deleted = False

    async def ari(method, target, **kwargs):
        nonlocal appeared, deleted
        calls.append((method, target))
        if method == "DELETE":
            deleted = appeared
            return None  # First delete is a 404, subsequent delete removes it.
        if target == f"applications/{app}":
            appeared = True  # Remote create settles after the initial delete.
            return None if deleted else {"channel_ids": [resource]}
        assert target == resource
        return None if deleted else {"id": "late"}

    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    assert await outbound._cleanup_probe_resources((resource,), connection={}, deadline=asyncio.get_running_loop().time() + 1)
    assert calls.count(("DELETE", resource)) >= 2
    assert calls[-2:] == [("GET", f"applications/{app}"), ("GET", resource)]
    assert not outbound._pending_probe_cleanup


@pytest.mark.asyncio
async def test_uncertain_bridge_survives_restart_until_its_effect_is_observed(monkeypatch):
    resource = "bridges/aava-media-probe-" + "a" * 32
    connection = {"base_url": "http://pbx.invalid/ari", "username": "fixture"}
    await outbound._own_probe((resource,), None, connection, deadline=asyncio.get_running_loop().time() + 2)
    owner = outbound._probe_owners[resource]
    path = owner.path
    owner.creating(resource)
    outbound._uncertain_probe_creates.add(resource)

    async def not_yet_created(method, target, **kwargs):
        if method == "DELETE" and kwargs["expected_statuses"] == (204,):
            raise HTTPException(404, "not present yet")
        return None

    monkeypatch.setattr(outbound, "_ari_request_json", not_yet_created)
    assert not await outbound._start_probe_cleanup((resource,), connection, asyncio.get_running_loop().time() + .05)
    assert json.loads(path.read_text())["uncertain"] == [resource]
    # Simulate process restart: only the private journal survives.
    outbound._pending_probe_cleanup.clear()
    outbound._probe_journal_paths.clear()
    outbound._uncertain_probe_creates.clear()
    calls = []

    async def effect_observed(method, target, **kwargs):
        calls.append((method, target))
        assert target == resource
        return None  # DELETE/204 observes/removes it, GET/404 confirms absence.

    monkeypatch.setattr(outbound, "_ari_request_json", effect_observed)
    await outbound._retry_pending_probe_cleanup(connection=connection, deadline=asyncio.get_running_loop().time() + 1)
    assert calls == [("DELETE", resource), ("GET", resource)]
    assert not path.exists()
    assert not outbound._pending_probe_cleanup


@pytest.mark.asyncio
async def test_phase_write_failure_cannot_prevent_remote_cleanup(monkeypatch):
    resource = "bridges/aava-media-probe-" + "b" * 32
    await outbound._own_probe((resource,), None, {}, deadline=asyncio.get_running_loop().time() + 2)
    owner = outbound._probe_owners[resource]
    path = owner.path
    monkeypatch.setattr(owner, "cleaning", lambda: (_ for _ in ()).throw(OSError("fixture disk full")))
    calls = []

    async def ari(method, target, **kwargs):
        calls.append((method, target))
        return None

    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    assert await outbound._start_probe_cleanup((resource,), {}, asyncio.get_running_loop().time() + 1)
    assert calls == [("DELETE", resource), ("GET", resource)]
    assert not path.exists()


@pytest.mark.asyncio
async def test_repeated_request_cancellation_retains_recovery_lock_until_cleanup(monkeypatch):
    resource = "bridges/aava-media-probe-" + "c" * 32
    journal = outbound.pbx_probe_ownership
    owner = journal.create((resource,), None, {})
    path = owner.path
    owner.close()
    confirm_started, release = asyncio.Event(), asyncio.Event()

    async def ari(method, target, **kwargs):
        if method == "GET":
            confirm_started.set()
            await release.wait()
        return None

    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    task = asyncio.create_task(outbound._retry_pending_probe_cleanup(connection={}, deadline=asyncio.get_running_loop().time() + 2))
    await asyncio.wait_for(confirm_started.wait(), 1)
    task.cancel()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(journal.ProbeOwnershipBusy, match="Another worker"):
        journal.recover({})
    assert path.exists()
    release.set()
    await asyncio.wait_for(asyncio.gather(*tuple(outbound._probe_cleanup_tasks)), 1)
    assert not path.exists()
    assert not outbound._pending_probe_cleanup


@pytest.mark.asyncio
async def test_spawn_cancellation_keeps_reader_slot_until_creation_and_drain(monkeypatch):
    started, created, draining, drained = (asyncio.Event() for _ in range(4))
    class Child:
        returncode = None
        def kill(self):
            self.returncode = -9
        async def communicate(self):
            draining.set()
            await drained.wait()
            return b"", b""
    child = Child()
    async def spawn(*args, **kwargs):
        started.set()
        await created.wait()
        return child
    monkeypatch.setattr(remote_pbx_media.asyncio, "create_subprocess_exec", spawn)
    task = asyncio.create_task(remote_pbx_media.read_media_content_isolated("fixture.ulaw", "a" * 64, max_bytes=1024))
    await asyncio.wait_for(started.wait(), 1)
    task.cancel()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert remote_pbx_media._media_read_workers == 1
    created.set()
    await asyncio.wait_for(draining.wait(), 1)
    assert remote_pbx_media._media_read_workers == 1
    drained.set()
    await asyncio.wait_for(asyncio.gather(*tuple(remote_pbx_media._media_read_reapers)), 1)
    assert child.returncode == -9
    assert remote_pbx_media._media_read_workers == 0


@pytest.mark.asyncio
async def test_exited_reader_retains_slot_through_repeated_cancel_until_stdout_drains(monkeypatch):
    started, drained = asyncio.Event(), asyncio.Event()
    class Child:
        returncode = 0  # Child exit alone does not mean pipe EOF was consumed.
        async def communicate(self):
            started.set()
            await drained.wait()
            return b"", b""
        def kill(self):
            pytest.fail("already exited child must not be killed")
    async def spawn(*args, **kwargs):
        return Child()
    monkeypatch.setattr(remote_pbx_media.asyncio, "create_subprocess_exec", spawn)
    task = asyncio.create_task(remote_pbx_media.read_media_content_isolated("fixture.ulaw", "a" * 64, max_bytes=1024))
    await asyncio.wait_for(started.wait(), 1)
    task.cancel()
    await asyncio.sleep(.01)  # Now waiting on the shielded reaper.
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert remote_pbx_media._media_read_workers == 1
    drained.set()
    await asyncio.wait_for(asyncio.gather(*tuple(remote_pbx_media._media_read_reapers)), 1)
    assert remote_pbx_media._media_read_workers == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("evidence", ["refused", "delete_ack", "terminal"])
async def test_restart_settles_absence_only_after_durable_evidence(monkeypatch, evidence):
    resource = "playbacks/aava-media-probe-" + "d" * 32
    connection = {"base_url": "http://pbx.invalid/ari", "username": "fixture"}
    owner = outbound.pbx_probe_ownership.create((resource,), None, connection)
    path = owner.path
    owner.creating(resource)
    owner.settled(resource, evidence=evidence)
    owner.close()
    # This worker cached the old uncertainty before another worker settled it.
    outbound._uncertain_probe_creates.add(resource)
    async def absent(method, target, **kwargs):
        assert target == resource
        if method == "DELETE":
            assert kwargs["expected_statuses"] == (204, 404)
            return 404
        return None
    monkeypatch.setattr(outbound, "_ari_request_json", absent)
    await outbound._retry_pending_probe_cleanup(connection=connection, deadline=asyncio.get_running_loop().time() + 1)
    assert not path.exists()
    assert not outbound._pending_probe_cleanup


@pytest.mark.asyncio
async def test_start_serializes_sibling_qualification_through_cleanup(media_env, monkeypatch):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    first_cleanup = asyncio.Event()
    release = asyncio.Event()
    observed = []
    async def qualify(uri, **kwargs):
        observed.append(uri)
        if uri == "sound:first":
            first_cleanup.set()
            await release.wait()
        else:
            assert release.is_set()
    monkeypatch.setattr(outbound, "_assert_remote_media_available", qualify)
    task = asyncio.create_task(outbound._qualify_start_media(["sound:first", "sound:second"], None))
    try:
        await asyncio.wait_for(first_cleanup.wait(), 1)
        await asyncio.sleep(0)
        assert observed == ["sound:first"]
        release.set()
        await asyncio.wait_for(task, 1)
        assert observed == ["sound:first", "sound:second"]
    finally:
        release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_two_maximum_prompt_budgets_fit_one_start_deadline(media_env, monkeypatch):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    loop = asyncio.get_running_loop()
    real_time = loop.time
    elapsed = 0
    monkeypatch.setattr(loop, "time", lambda: real_time() + elapsed)
    async def qualify(uri, *, deadline, **kwargs):
        nonlocal elapsed
        # <=20s media +10s fresh route +10s cleanup per prompt.
        elapsed += 40
        assert loop.time() < deadline
        await asyncio.sleep(0)
    monkeypatch.setattr(outbound, "_assert_remote_media_available", qualify)
    await outbound._qualify_start_media(["sound:first", "sound:second"], None)
    assert elapsed == 80


def test_preview_query_and_direct_fetch_credentials_are_redacted():
    from urllib.parse import quote
    secret = "private-signature-fixture"
    targets = [
        "/api/pbx-media/hash/prompt.ulaw?signature=" + secret,
        "/api/outbound/campaigns/test/consent/preview.wav?expected_media_uri=" + quote("sound:http://host/prompt?signature=" + secret, safe=""),
        "/api/outbound/recordings/preview.wav?media_uri=" + quote("sound:http://host/custom/hash/prompt.ulaw?signature=" + secret, safe=""),
    ]
    for target in targets:
        record = logging.LogRecord("uvicorn.access", logging.INFO, "", 0, "%s %s %s %s %s", ("client", "GET", target, "1.1", 200), None)
        assert pbx_media._MediaSignatureAccessLogFilter().filter(record)
        assert secret not in record.getMessage()
        assert "REDACTED" in record.getMessage()


@pytest.mark.asyncio
async def test_stale_custom_base_path_is_not_treated_as_third_party(media_env, monkeypatch):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://old.invalid/ava/media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-at-least-32-characters")
    media_env.mkdir()
    (media_env / "outbound-consent-fixture.ulaw").write_bytes(b"test")
    old = remote_pbx_media.media_uri_for_filename("outbound-consent-fixture.ulaw")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://new.invalid/different/media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "changed-signing-key-at-least-32-characters")
    probe = AsyncMock()
    monkeypatch.setattr(outbound, "_probe_http_media_on_pbx", probe)
    with pytest.raises(HTTPException):
        await outbound._assert_remote_media_available(old)
    probe.assert_not_awaited()
    assert not remote_pbx_media.looks_like_ava_media_uri("sound:https://third.invalid/prompt.wav?signature=vendor")


@pytest.mark.asyncio
async def test_reader_drain_error_retains_slot_until_fallback_reaps(monkeypatch, caplog):
    release = asyncio.Event()
    entered = asyncio.Event()
    async def drain():
        entered.set()
        await release.wait()
        return b""
    process = SimpleNamespace(returncode=0, communicate=AsyncMock(side_effect=OSError("broken drain")), stdout=SimpleNamespace(read=drain), wait=AsyncMock(return_value=0))
    assert remote_pbx_media._claim_media_read_worker()
    task = remote_pbx_media._retain_reader_reaper(remote_pbx_media._reap_media_read_worker(process))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        assert remote_pbx_media._media_read_workers == 1
        release.set()
        await asyncio.wait_for(task, 1)
        assert remote_pbx_media._media_read_workers == 0
        process.wait.assert_awaited_once()
        assert "drain failed" in caplog.text
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)


def test_persist_unlink_failure_still_releases_media_lock(media_env, monkeypatch):
    import concurrent.futures
    import time
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    with monkeypatch.context() as patch:
        patch.setattr(outbound.os, "unlink", lambda *a, **k: (_ for _ in ()).throw(PermissionError("cleanup denied")))
        with pytest.raises(PermissionError):
            outbound._persist_ulaw("outbound-consent", b"test")
    def acquire_elsewhere():
        release = outbound._acquire_media_mutation_lock(deadline=time.monotonic() + .1)
        release()
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        pool.submit(acquire_elsewhere).result(timeout=1)


def test_ari_credentials_preserve_password_whitespace(monkeypatch):
    monkeypatch.setenv("ASTERISK_ARI_USERNAME", "fixture")
    monkeypatch.setenv("ASTERISK_ARI_PASSWORD", " test password ")
    assert outbound._ari_credentials() == ("fixture", " test password ")


@pytest.mark.asyncio
@pytest.mark.parametrize("status,message,settled", [(404, "Bridge not found", True), (404, "proxy not found", False), (500, "Bridge not found", False)])
async def test_only_documented_playback_refusal_clears_create_uncertainty(monkeypatch, status, message, settled):
    class Events:
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def receive(self): return SimpleNamespace(type=outbound.aiohttp.WSMsgType.CLOSED)
    class Session(Events):
        def __init__(self, **kwargs): pass
        def ws_connect(self, *args, **kwargs): return Events()
    connection = {"base_url": "http://pbx.invalid/ari", "events_url": "ws://pbx.invalid/ari/events", "username": "fixture", "password": "fixture", "ssl_verify": True}
    retained = {}
    async def ari(method, resource, **kwargs):
        if method == "POST" and "/play/" in resource:
            raise outbound._ARIResponseError(status, message)
        return {}
    async def cleanup(resources, **kwargs):
        playback = next(r for r in resources if r.startswith("playbacks/"))
        retained.update(json.loads(outbound._probe_owners[playback].path.read_text()))
        for owner in set(outbound._probe_owners[r] for r in resources):
            owner.finish(set(), set())
        return True
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    monkeypatch.setattr(outbound, "_ari_connection_snapshot", lambda: connection)
    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    monkeypatch.setattr(outbound, "_cleanup_probe_resources", cleanup)
    with pytest.raises(outbound._ARIResponseError):
        await outbound._probe_http_media_on_pbx("sound:http://fixture.invalid/test.ulaw")
    assert bool(retained.get("refused")) is settled
    assert bool(retained["uncertain"]) is not settled


@pytest.mark.asyncio
async def test_ari_success_null_is_not_authoritative_absence(monkeypatch):
    class Response:
        status = 200
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def json(self, **kwargs): return None
    class Session(Response):
        def __init__(self, **kwargs): pass
        def request(self, *args, **kwargs): return Response()
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    with pytest.raises(HTTPException):
        await outbound._ari_request_json("GET", "bridges/fixture", expected_statuses=(200, 404),
            connection={"base_url": "http://pbx.invalid/ari", "username": "fixture", "password": "fixture", "ssl_verify": True})


@pytest.mark.asyncio
async def test_reader_deadline_includes_late_subprocess_creation(monkeypatch):
    started, release = asyncio.Event(), asyncio.Event()
    child = SimpleNamespace(returncode=None, communicate=AsyncMock(return_value=(b"", b"")))
    child.kill = lambda: setattr(child, "returncode", -9)
    async def spawn(*args, **kwargs):
        started.set()
        await release.wait()
        return child
    monkeypatch.setattr(remote_pbx_media.asyncio, "create_subprocess_exec", spawn)
    task = asyncio.create_task(remote_pbx_media.read_media_content_isolated("fixture.ulaw", "a" * 64, max_bytes=1024, timeout_seconds=.03))
    try:
        await asyncio.wait_for(started.wait(), 1)
        done, _ = await asyncio.wait({task}, timeout=.5)
        assert task in done, "reader did not enforce its own deadline"
        assert isinstance(task.exception(), asyncio.TimeoutError)
        assert remote_pbx_media._media_read_workers == 1
    finally:
        release.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.wait_for(asyncio.gather(*tuple(remote_pbx_media._media_read_reapers)), 1)
    assert child.returncode == -9
    assert remote_pbx_media._media_read_workers == 0


@pytest.mark.asyncio
async def test_lost_playback_response_can_settle_only_from_exact_terminal_event(monkeypatch):
    calls = []
    sent = asyncio.Event()
    class Events:
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        received = 0
        async def receive(self):
            await sent.wait()
            resource = next(r for m, r in calls if m == "POST" and "/play/" in r)
            playback_id = resource.rsplit("/", 1)[1]
            self.received += 1
            if self.received == 1:
                playback_id = "unrelated-playback"
            else:
                owned = "playbacks/" + playback_id
                assert owned in outbound._uncertain_probe_creates
                assert owned not in outbound._probe_owners[owned].data.get("terminal", [])
            return SimpleNamespace(type=outbound.aiohttp.WSMsgType.TEXT,
                data=json.dumps({"type": "PlaybackFinished", "playback": {"id": playback_id, "state": "done"}}))
    class Session(Events):
        def __init__(self, **kwargs): pass
        def ws_connect(self, *args, **kwargs): return Events()
    async def ari(method, resource, **kwargs):
        calls.append((method, resource))
        if method == "POST" and "/play/" in resource:
            sent.set()
            raise outbound._ARIResponseError(502, "proxy lost response")
        if method == "DELETE":
            assert kwargs["expected_statuses"] == (204, 404)
            return 404  # Playback completed and disappeared before cleanup.
        return None if method == "GET" else {}
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    monkeypatch.setattr(outbound, "_ari_credentials", lambda: ("fixture", "fixture"))
    with pytest.raises(outbound._ARIResponseError):
        await outbound._probe_http_media_on_pbx("sound:http://fixture.invalid/test.ulaw")
    assert not outbound._pending_probe_cleanup
    assert not list(outbound.pbx_probe_ownership._root().glob("*.json"))


@pytest.mark.asyncio
async def test_vendor_signed_content_hash_uri_remains_third_party(media_env, monkeypatch):
    monkeypatch.setenv("ASTERISK_HOST", "pbx.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.invalid/custom")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-at-least-32-characters")
    uri = "sound:https://vendor.invalid/" + "a" * 64 + "/prompt.ulaw?signature=" + "b" * 64
    probe = AsyncMock()
    monkeypatch.setattr(outbound, "_probe_http_media_on_pbx", probe)
    assert not remote_pbx_media.looks_like_ava_media_uri(uri)
    monkeypatch.setattr(outbound, "_assert_http_media_module", AsyncMock())
    await outbound._assert_remote_media_available(uri)
    assert probe.await_args.args[0] == uri


@pytest.mark.asyncio
async def test_fingerprint_worker_reads_selected_root_and_times_out_with_owned_cleanup(media_env, monkeypatch):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    monkeypatch.setattr(outbound, "_media_dir", lambda: str(media_env))
    media_env.mkdir()
    (media_env / "prompt.ulaw").write_bytes(b"bounded fixture")
    uris = ["sound:ai-generated/prompt"]
    expected = outbound._media_content_revisions(uris)
    actual = await outbound._media_content_revisions_before_deadline(uris, asyncio.get_running_loop().time() + 5)
    assert actual == expected and actual
    assert remote_pbx_media._media_read_workers == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("failure,status", [(FileNotFoundError("missing"), 404), (OSError("spawn unavailable"), 503)])
async def test_fetch_failure_classifies_missing_vs_transient(media_env, monkeypatch, failure, status):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.invalid/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-at-least-32-characters")
    media_env.mkdir()
    (media_env / "prompt.ulaw").write_bytes(b"fixture")
    uri = remote_pbx_media.media_uri_for_filename("prompt.ulaw")
    parsed = urlsplit(uri.removeprefix("sound:"))
    monkeypatch.setattr(remote_pbx_media, "read_media_content_isolated", AsyncMock(side_effect=failure))
    app = FastAPI()
    app.include_router(pbx_media.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://ava.invalid") as client:
        response = await client.get(parsed.path + "?" + parsed.query)
    assert response.status_code == status


@pytest.mark.asyncio
@pytest.mark.parametrize("field,enabled,default", [
    ("consent_media_uri", "consent_enabled", outbound.DEFAULT_CONSENT_MEDIA_URI),
    ("voicemail_drop_media_uri", "voicemail_drop_enabled", outbound.DEFAULT_VOICEMAIL_MEDIA_URI),
])
@pytest.mark.parametrize("selection", ["empty", "builtin", "explicit"])
async def test_create_qualifies_ui_default_but_preserves_explicit_media(media_env, monkeypatch, field, enabled, default, selection):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock
    monkeypatch.setenv("ASTERISK_HOST", "pbx.example.invalid")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    name = default.rsplit("/", 1)[-1] + ".ulaw"
    (media_env / name).write_bytes(b"default-prompt")
    default_uri = remote_pbx_media.media_uri_for_filename(name)
    (media_env / "explicit-choice.ulaw").write_bytes(b"other-prompt")
    explicit = remote_pbx_media.media_uri_for_filename("explicit-choice.ulaw")
    supplied = {"empty": "", "builtin": default, "explicit": explicit}[selection]
    store = SimpleNamespace(create_campaign=AsyncMock(side_effect=lambda data: {"id": "fixture", **data}))
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    await outbound.create_campaign(outbound.CampaignCreateRequest(name="Fixture", **{enabled: True, field: supplied}))
    written = store.create_campaign.await_args.args[0][field]
    assert written == (explicit if selection == "explicit" else default_uri)
    assert written.startswith("sound:http://")


@pytest.mark.asyncio
async def test_failed_cleanup_persistence_retains_owner_until_fsync_retry(monkeypatch):
    resource = "playbacks/aava-media-probe-" + "e" * 32
    await outbound._own_probe((resource,), None, {}, deadline=asyncio.get_running_loop().time() + 2)
    owner = outbound._probe_owners[resource]
    owner.creating(resource)
    outbound._uncertain_probe_creates.add(resource)
    path = owner.path
    effects = []
    async def ari(method, target, **kwargs):
        effects.append((method, target))
        return 204 if method == "DELETE" else None
    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    with monkeypatch.context() as patch:
        patch.setattr(outbound.pbx_probe_ownership, "_write", lambda *a: (_ for _ in ()).throw(OSError("disk full")))
        with pytest.raises(OSError):
            await outbound._start_probe_cleanup((resource,), {}, asyncio.get_running_loop().time() + 1)
        assert owner.fd is not None
        assert outbound._probe_owners[resource] is owner
        assert resource in outbound._claimed_probe_cleanup
        assert owner._pending_settlements == {resource: "delete_ack"}
    await asyncio.wait_for(owner.finish_task, 2)
    assert owner.fd is None and not path.exists()
    assert resource not in outbound._probe_owners
    assert resource not in outbound._pending_probe_cleanup
    assert effects == [("DELETE", resource), ("GET", resource)]


@pytest.mark.asyncio
async def test_cancelled_start_retains_exact_playback_observer_through_cleanup(monkeypatch):
    calls = []
    posted, finish, response = asyncio.Event(), asyncio.Event(), asyncio.Event()
    socket_closed = []
    class Events:
        async def __aenter__(self): return self
        async def __aexit__(self, *args): socket_closed.append(True)
        async def receive(self):
            await posted.wait()
            await finish.wait()
            resource = next(r for m, r in calls if m == "POST" and "/play/" in r)
            return SimpleNamespace(type=outbound.aiohttp.WSMsgType.TEXT,
                data=json.dumps({"type": "PlaybackFinished", "playback": {"id": resource.rsplit("/", 1)[1], "state": "done"}}))
    class Session:
        def __init__(self, **kwargs): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        def ws_connect(self, *args, **kwargs): return Events()
    async def ari(method, resource, **kwargs):
        calls.append((method, resource))
        if method == "POST" and "/play/" in resource:
            posted.set()
            await response.wait()
            raise outbound._ARIResponseError(502, "lost response")
        if method == "DELETE": return 404
        return None if method == "GET" else {}
    monkeypatch.setattr(outbound.aiohttp, "ClientSession", Session)
    monkeypatch.setattr(outbound, "_ari_request_json", ari)
    monkeypatch.setattr(outbound, "_ari_credentials", lambda: ("fixture", "fixture"))
    task = asyncio.create_task(outbound._probe_http_media_on_pbx("sound:http://fixture.invalid/test.ulaw"))
    try:
        await asyncio.wait_for(posted.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not socket_closed
        finish.set()
        response.set()
        await asyncio.wait_for(asyncio.gather(*tuple(outbound._probe_cleanup_tasks), return_exceptions=True), 2)
        assert socket_closed
        assert not outbound._pending_probe_cleanup
        assert not list(outbound.pbx_probe_ownership._root().glob("*.json"))
    finally:
        finish.set()
        response.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.wait_for(asyncio.gather(*tuple(outbound._probe_cleanup_tasks), return_exceptions=True), 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,field", [("consent", "consent_media_uri"), ("voicemail", "voicemail_drop_media_uri")])
async def test_saved_preview_rejects_stale_selection_before_audio_read(monkeypatch, kind, field):
    from types import SimpleNamespace
    current = "sound:http://media.invalid/prompt?signature=current-fixture"
    old = "sound:http://media.invalid/prompt?signature=old-fixture"
    store = SimpleNamespace(get_campaign=AsyncMock(return_value={"id": "campaign", field: current}))
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    read = Mock(return_value=b"audio")
    monkeypatch.setattr(outbound, "_read_media_ulaw", read)
    monkeypatch.setattr(outbound, "_ulaw_to_wav_bytes", lambda value: b"wav")
    preview = getattr(outbound, f"preview_{kind}_wav")
    with pytest.raises(HTTPException) as error:
        await preview("campaign", outbound._media_view("campaign", field, old))
    assert error.value.status_code == 409
    read.assert_not_called()
    response = await preview("campaign", outbound._media_view("campaign", field, current))
    assert response.body == b"wav"
    read.assert_called_once_with(current)


@pytest.mark.asyncio
async def test_recode_signed_preview_uses_isolated_reader(media_env, monkeypatch):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.example.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "fixture-signing-key-with-at-least-32-bytes")
    media_env.mkdir()
    (media_env / "preview.ulaw").write_bytes(b"selected")
    uri = remote_pbx_media.media_uri_for_filename("preview.ulaw")
    reader = AsyncMock(return_value=b"selected")
    monkeypatch.setattr(remote_pbx_media, "read_media_content_isolated", reader)
    monkeypatch.setattr(outbound, "_read_media_ulaw", Mock(side_effect=AssertionError("sync preview path")))
    assert await outbound._read_media_ulaw_async(uri) == b"selected"
    reader.assert_awaited_once()
    assert reader.await_args.args[1] == hashlib.sha256(b"selected").hexdigest()


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["configuration", "default"])
async def test_recode_slow_filesystem_does_not_stall_other_admin_requests(media_env, monkeypatch, operation):
    import threading
    import time
    from starlette.requests import Request
    entered, release = threading.Event(), threading.Event()
    configuration = remote_pbx_media.media_configuration_snapshot()
    def slow(*_args):
        entered.set()
        release.wait(0.5)
        return configuration if operation == "configuration" else None
    if operation == "configuration":
        monkeypatch.setattr(remote_pbx_media, "media_configuration_snapshot", slow)
        request = Request({"type": "http", "query_string": b"signature=invalid", "headers": []})
        task = asyncio.create_task(pbx_media._fetch_outbound_media(
            "fixture.ulaw", "a" * 64, request, "invalid"))
    else:
        monkeypatch.setattr(outbound, "_qualified_default_media_uri", slow)
        store = SimpleNamespace(create_campaign=AsyncMock(return_value={"id": "fixture"}))
        monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
        task = asyncio.create_task(outbound.create_campaign(
            outbound.CampaignCreateRequest(name="Fixture", consent_enabled=True)))
    started = time.monotonic()
    try:
        async with asyncio.timeout(1):
            while not entered.is_set():
                await asyncio.sleep(0.001)
        await asyncio.sleep(0.01)
        elapsed = time.monotonic() - started
        assert elapsed < 0.2, "a filesystem stall blocked unrelated event-loop work"
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 1)


@pytest.mark.asyncio
async def test_recode_recovery_filesystem_stall_keeps_admin_loop_responsive(monkeypatch):
    import threading
    import time
    entered, release = threading.Event(), threading.Event()
    def recover(_connection):
        entered.set()
        release.wait(0.5)
        return []
    monkeypatch.setattr(outbound.pbx_probe_ownership, "recover", recover)
    started = time.monotonic()
    task = asyncio.create_task(outbound._retry_pending_probe_cleanup(
        connection={}, deadline=asyncio.get_running_loop().time() + 1))
    try:
        async with asyncio.timeout(1):
            while not entered.is_set():
                await asyncio.sleep(0.001)
        await asyncio.sleep(0.01)
        elapsed = time.monotonic() - started
        assert elapsed < 0.2
    finally:
        release.set()
        await asyncio.wait_for(task, 1)


@pytest.mark.parametrize("mode", ["local", "shared"])
def test_review_missing_generated_consent_has_no_empty_revision_success(media_env, monkeypatch, mode):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", mode)
    monkeypatch.setattr(outbound, "_find_media_ulaw_path", lambda _: None)
    with pytest.raises(HTTPException, match="missing"):
        outbound._media_content_revisions(["sound:ai-generated/missing-consent"])


@pytest.mark.asyncio
async def test_review_managed_signing_key_delete_cannot_restore_startup_key(media_env, monkeypatch, tmp_path):
    from admin_ui.backend.api import config
    key1, key2 = "startup-key-with-at-least-thirty-two-bytes", "rotated-key-with-at-least-thirty-two-bytes"
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", key1)
    path = tmp_path / ".env"
    monkeypatch.setattr(config.settings, "ENV_PATH", str(path))
    monkeypatch.setattr(config, "_credential_env_references", lambda: set())
    assert remote_pbx_media.media_configuration_snapshot().signing_key == key1
    await config.update_env({"AAVA_PBX_MEDIA_SIGNING_KEY": key2})
    assert remote_pbx_media.media_configuration_snapshot().signing_key == key2
    await config.update_env({"AAVA_PBX_MEDIA_SIGNING_KEY": None})
    assert key1 not in path.read_text() and key2 not in path.read_text()
    with pytest.raises(remote_pbx_media.RemoteMediaConfigurationError):
        remote_pbx_media.media_configuration_snapshot()


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["library", "voicemail", "consent"])
async def test_review_upload_workers_are_bounded_and_do_not_occupy_default_executor(monkeypatch, route):
    import threading
    from services import bounded_io
    entered, release = [], threading.Event()
    def blocked(*args):
        entered.append(args[0])
        assert release.wait(2)
        return "sound:fixture", "local"
    monkeypatch.setattr(outbound, "_convert_and_persist_upload", blocked)
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: SimpleNamespace())
    tasks = []
    for _ in range(8):
        file = SimpleNamespace(filename="fixture.ulaw", read=AsyncMock(return_value=b"1234"))
        operation = (outbound.upload_recording_to_library(file=file) if route == "library" else
            getattr(outbound, "upload_" + route + "_media")("fixture", file=file))
        tasks.append(asyncio.create_task(operation))
    try:
        for _ in range(100):
            if len(entered) >= 4:
                break
            await asyncio.sleep(.001)
        await asyncio.sleep(.02)
        assert len(entered) == 4
        assert await asyncio.wait_for(asyncio.to_thread(lambda: "database worker available"), .2) == "database worker available"
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        assert len(bounded_io._inflight) == 4
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        for _ in range(100):
            if not bounded_io._inflight:
                break
            await asyncio.sleep(.005)
        assert not bounded_io._inflight


@pytest.mark.asyncio
async def test_final_revoked_http_key_keeps_local_preview_and_recording_inventory(media_env, monkeypatch):
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "http://ava.invalid:3003/api/pbx-media")
    monkeypatch.setenv("AAVA_PBX_MEDIA_SIGNING_KEY", "")
    media_env.mkdir()
    (media_env / "retained.ulaw").write_bytes(b"retained-preview")
    assert await outbound._read_media_ulaw_async("sound:ai-generated/retained") == b"retained-preview"
    result = outbound._list_recordings_sync()
    assert result[0].filename == "retained.ulaw"
    assert result[0].delivery_ready is False
    assert result[0].delivery_error
