import asyncio
import importlib.util

import pytest

# admin_ui backend imports fastapi at module load. Skip the whole module on
# environments that don't have it (CI's engine-only jobs run without admin_ui
# deps), matching tests/test_admin_call_recordings.py.
if importlib.util.find_spec("fastapi") is None:
    pytest.skip("fastapi not installed; admin_ui outbound tests skipped", allow_module_level=True)

from fastapi import HTTPException

from admin_ui.backend.api import outbound
from admin_ui.backend.agents_store import AgentsStore


@pytest.fixture(autouse=True)
def _local_media_contract(tmp_path, monkeypatch):
    monkeypatch.setenv("PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    monkeypatch.setattr(outbound, "_media_dir", lambda: str(tmp_path / "media"))


def test_media_ulaw_lookup_only_relaxes_extension_case(tmp_path, monkeypatch):
    upper_dir = tmp_path / "upper"
    lower_dir = tmp_path / "lower"
    upper_dir.mkdir()
    lower_dir.mkdir()

    monkeypatch.setattr(outbound, "_media_dir", lambda: str(upper_dir))
    promo_upper = upper_dir / "Promo.ULAW"
    promo_upper.write_bytes(b"upper")

    assert outbound._find_media_ulaw_path("Promo") == str(promo_upper)
    assert outbound._read_media_ulaw("sound:ai-generated/Promo") == b"upper"
    assert outbound._find_media_ulaw_path("promo") is None

    monkeypatch.setattr(outbound, "_media_dir", lambda: str(lower_dir))
    promo_lower = lower_dir / "promo.ulaw"
    promo_lower.write_bytes(b"lower")

    assert outbound._find_media_ulaw_path("promo") == str(promo_lower)
    assert outbound._read_media_ulaw("sound:ai-generated/promo") == b"lower"


def test_media_reader_rejects_symlink_leaf(tmp_path, monkeypatch):
    media = tmp_path / "media"
    media.mkdir()
    outside = tmp_path / "outside.ulaw"
    outside.write_bytes(b"private")
    (media / "Greeting.ulaw").symlink_to(outside)
    monkeypatch.setattr(outbound, "_media_dir", lambda: str(media))

    assert not outbound._media_uri_exists("sound:ai-generated/Greeting")
    with pytest.raises(HTTPException) as exc:
        outbound._read_media_ulaw("sound:ai-generated/Greeting")
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_list_recordings_includes_uppercase_ulaw_suffix(tmp_path, monkeypatch):
    monkeypatch.setattr(outbound, "_media_dir", lambda: str(tmp_path))
    monkeypatch.setenv("PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    (tmp_path / "Greeting.ULAW").write_bytes(b"abc")
    (tmp_path / "notes.txt").write_text("ignore")

    rows = await outbound.list_recordings()

    assert len(rows) == 1
    assert rows[0].filename == "Greeting.ULAW"
    assert rows[0].media_uri == "sound:ai-generated/Greeting"
    assert rows[0].size_bytes == 3


@pytest.mark.asyncio
async def test_list_recordings_keeps_valid_rows_when_other_entries_are_unsupported(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(outbound, "_media_dir", lambda: str(tmp_path))
    monkeypatch.setenv("PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("ASTERISK_HOST", "127.0.0.1")
    (tmp_path / "good.ulaw").write_bytes(b"good")
    (tmp_path / "old greeting.ulaw").write_bytes(b"legacy")
    (tmp_path / "pipe.ulaw").mkdir()

    rows = await outbound.list_recordings()
    by_name = {row.filename: row for row in rows}

    assert by_name["good.ulaw"].delivery_ready is True
    assert by_name["old greeting.ulaw"].delivery_ready is False
    assert by_name["pipe.ulaw"].delivery_ready is False


@pytest.mark.asyncio
async def test_outbound_meta_lists_active_agent_slugs(tmp_path, monkeypatch):
    agents_db = tmp_path / "agents.db"
    monkeypatch.setenv("AGENTS_DB_PATH", str(agents_db))
    with AgentsStore(db_path=str(agents_db)) as store:
        sales = store.create(display_name="Sales", slug="sales", provider="local", prompt="Sell")
        disabled = store.create(display_name="Old", slug="old", provider="local", prompt="Old")
        with store.conn:
            store.conn.execute("UPDATE agents SET is_default=1 WHERE id=?", (sales["id"],))
            store.conn.execute("UPDATE agents SET is_active=0 WHERE id=?", (disabled["id"],))

    meta = await outbound.outbound_meta()

    assert meta["agents"] == [{"slug": "sales", "display_name": "Sales", "is_default": True}]


@pytest.mark.asyncio
async def test_sample_csv_prefers_configured_default_agent_header(monkeypatch):
    monkeypatch.setattr(
        outbound,
        "_load_active_agents",
        lambda: [
            {"slug": "support", "display_name": "Support", "is_default": False},
            {"slug": "sales", "display_name": "Sales", "is_default": True},
        ],
    )
    response = await outbound.download_sample_csv()
    body = response.body.decode("utf-8")

    assert body.splitlines()[0] == "name,phone_number,agent,timezone,caller_id,custom_vars"
    assert ",sales," in body
    assert ",context," not in body


def test_campaign_schedule_start_validation_accepts_valid_and_cross_midnight_windows():
    for start_local, end_local in (("22:00", "06:00"), (" 9:00 ", "17:00")):
        outbound._validate_campaign_schedule_for_start(
            {
                "timezone": "America/Phoenix",
                "daily_window_start_local": start_local,
                "daily_window_end_local": end_local,
                "run_start_at_utc": "2026-07-18T00:00:00Z",
                "run_end_at_utc": "2026-07-19T00:00:00+00:00",
            }
        )


@pytest.mark.parametrize(
    "campaign,detail_fragment",
    [
        (
            {"timezone": "Invalid/Zone", "daily_window_start_local": "09:00", "daily_window_end_local": "17:00"},
            "Invalid timezone",
        ),
        (
            {"timezone": "UTC", "daily_window_start_local": "24:00", "daily_window_end_local": "17:00"},
            "H:MM",
        ),
        (
            {
                "timezone": "UTC",
                "daily_window_start_local": "09:00",
                "daily_window_end_local": "17:00",
                "run_start_at_utc": "not-a-timestamp",
            },
            "Invalid absolute run start",
        ),
        (
            {
                "timezone": "UTC",
                "daily_window_start_local": "09:00",
                "daily_window_end_local": "17:00",
                "run_start_at_utc": "2026-07-19T00:00:00Z",
                "run_end_at_utc": "2026-07-18T00:00:00Z",
            },
            "start must be before",
        ),
    ],
)
def test_campaign_schedule_start_validation_rejects_invalid_values(campaign, detail_fragment):
    with pytest.raises(HTTPException) as exc_info:
        outbound._validate_campaign_schedule_for_start(campaign)

    assert exc_info.value.status_code == 400
    assert detail_fragment in str(exc_info.value.detail)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "flag,consent,expected_detail",
    [
        ({"voicemail_drop_enabled": 0}, False, None),
        ({"voicemail_drop_enabled": False}, False, None),
        ({"voicemail_drop_enabled": 1}, False, "Voicemail drop is enabled"),
        ({"voicemail_drop_enabled": True}, False, "Voicemail drop is enabled"),
        ({}, False, "Voicemail drop is enabled"),
        ({"voicemail_drop_enabled": None}, False, "Voicemail drop is enabled"),
        ({"voicemail_drop_enabled": 0}, True, "Consent gate is enabled"),
    ],
)
async def test_start_recording_guards_preserve_disabled_and_legacy_defaults(monkeypatch, flag, consent, expected_detail):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    campaign = {
        "timezone": "UTC", "daily_window_start_local": "09:00", "daily_window_end_local": "17:00",
        "consent_enabled": int(consent), **flag,
    }
    store = SimpleNamespace(
        get_campaign=AsyncMock(return_value=campaign),
        campaign_stats=AsyncMock(return_value={"lead_states": {"pending": 1}}),
        set_campaign_status=AsyncMock(return_value={"status": "running"}),
    )
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    request = outbound.CampaignStatusRequest(status="running")
    if expected_detail:
        with pytest.raises(HTTPException) as exc:
            await outbound.set_campaign_status("fixture", request)
        assert exc.value.status_code == 400
        assert expected_detail in exc.value.detail
        store.set_campaign_status.assert_not_awaited()
    else:
        assert await outbound.set_campaign_status("fixture", request) == {"status": "running"}
        call = store.set_campaign_status.await_args
        assert call.args == ("fixture", "running")
        assert callable(call.kwargs["precommit_guard"])
        assert callable(call.kwargs["pretransaction_guard"])
        assert {key: value for key, value in call.kwargs.items() if key not in {"precommit_guard", "pretransaction_guard"}} == {
            "cancel_pending": False,
            "expected_start_media": {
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
            },
            "require_pending_leads": True,
        }


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled,consent,detail", [(True, False, "Voicemail drop"), (False, True, "Consent gate")])
async def test_start_rejects_enabled_feature_without_recording_after_api_persistence(tmp_path, monkeypatch, enabled, consent, detail):
    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    monkeypatch.setattr(outbound, "_media_uri_exists", lambda _uri: False)
    app = FastAPI()
    app.include_router(outbound.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://fixture") as api:
        response = await api.post("/outbound/campaigns", json={
            "name": "Synthetic missing recording", "voicemail_drop_enabled": enabled, "consent_enabled": consent,
        })
        assert response.status_code == 200
        campaign_id = response.json()["id"]
        assert response.json()["voicemail_drop_enabled"] == int(enabled)
        await store.import_leads_csv(campaign_id, b"phone_number\n1001\n")
        response = await api.post(f"/outbound/campaigns/{campaign_id}/status", json={"status": "running"})
        assert response.status_code == 400
        assert detail in response.json()["detail"]
        assert (await store.get_campaign(campaign_id))["status"] == "draft"


@pytest.mark.asyncio
async def test_running_campaign_patch_checks_merged_recording_and_preserves_setup_workflow(tmp_path, monkeypatch):
    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    app = FastAPI()
    app.include_router(outbound.router)
    campaign = await store.create_campaign({"name": "Synthetic", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.set_campaign_status(cid, "running")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://fixture") as api:
        response = await api.patch(f"/outbound/campaigns/{cid}", json={"voicemail_drop_enabled": True})
        assert response.status_code == 400
        assert response.json()["detail"] == outbound.VOICEMAIL_RECORDING_REQUIRED
        response = await api.patch(f"/outbound/campaigns/{cid}", json={"voicemail_drop_enabled": True, "voicemail_drop_media_uri": "sound:fixture"})
        assert response.status_code == 200
        response = await api.patch(f"/outbound/campaigns/{cid}", json={"voicemail_drop_enabled": True, "name": "Renamed"})
        assert response.status_code == 200
        assert response.json()["voicemail_drop_media_uri"] == "sound:fixture"
        assert response.json()["status"] == "paused"
        await store.set_campaign_status(cid, "running")
        response = await api.patch(f"/outbound/campaigns/{cid}", json={"voicemail_drop_media_uri": None})
        assert response.status_code == 400
        assert (await store.get_campaign(cid))["voicemail_drop_media_uri"] == "sound:fixture"
        await store.set_campaign_status(cid, "paused")
        response = await api.patch(f"/outbound/campaigns/{cid}", json={"voicemail_drop_enabled": True, "voicemail_drop_media_uri": ""})
        assert response.status_code == 200
        response = await api.patch(f"/outbound/campaigns/{cid}", json={"name": "Finish recording later"})
        assert response.status_code == 200


@pytest.mark.asyncio
async def test_start_preserves_nondefault_concurrency_and_zero_interval(tmp_path, monkeypatch):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    campaign = await store.create_campaign({
        "name": "Nondefault scheduling", "voicemail_drop_enabled": False,
        "max_concurrent": 2, "min_interval_seconds_between_calls": 0,
    })
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")

    result = await outbound.set_campaign_status(campaign["id"], outbound.CampaignStatusRequest(status="running"))

    assert result["status"] == "running"
    saved = await store.get_campaign(campaign["id"])
    assert saved["status"] == "running"
    assert saved["max_concurrent"] == 2
    assert saved["min_interval_seconds_between_calls"] == 0


@pytest.mark.asyncio
async def test_start_revalidates_after_concurrent_patch_changes_api_snapshot(tmp_path, monkeypatch):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "history.db")
    store, editor = OutboundStore(db_path=path), OutboundStore(db_path=path)
    campaign = await store.create_campaign({"name": "Synthetic stale API snapshot", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")
    original_qualify = outbound._qualify_start_media
    async def qualify_after_concurrent_edit(*args, **kwargs):
        # The API has already loaded the disabled campaign. A separate writer
        # enables voicemail during setup before the status transaction begins.
        await editor.update_campaign(cid, {"voicemail_drop_enabled": True, "voicemail_drop_media_uri": ""})
        return await original_qualify(*args, **kwargs)
    monkeypatch.setattr(outbound, "_qualify_start_media", qualify_after_concurrent_edit)
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    with pytest.raises(HTTPException) as exc:
        await outbound.set_campaign_status(cid, outbound.CampaignStatusRequest(status="running"))
    assert exc.value.status_code == 400
    assert exc.value.detail == "campaign changed during start verification"
    assert (await store.get_campaign(cid))["status"] == "draft"


@pytest.mark.asyncio
async def test_start_rejects_valid_media_replaced_during_remote_verification(tmp_path, monkeypatch):
    (tmp_path / "media").mkdir(exist_ok=True)
    (tmp_path / "media" / "recording-a.ulaw").write_bytes(b"\xff" * 8000)
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "history.db")
    store, editor = OutboundStore(db_path=path), OutboundStore(db_path=path)
    campaign = await store.create_campaign(
        {
            "name": "Synthetic media race",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": "sound:ai-generated/recording-a",
        }
    )
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")

    async def replace_after_verification(_media_uri, **_kwargs):
        await editor.update_campaign(
            cid,
            {"voicemail_drop_media_uri": "sound:ai-generated/recording-b"},
        )

    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    monkeypatch.setattr(outbound, "_assert_remote_media_available", replace_after_verification)

    with pytest.raises(HTTPException) as exc:
        await outbound.set_campaign_status(
            cid,
            outbound.CampaignStatusRequest(status="running"),
        )

    assert exc.value.status_code == 400
    assert exc.value.detail == "campaign changed during start verification"
    assert (await store.get_campaign(cid))["status"] == "draft"


@pytest.mark.asyncio
async def test_start_cancels_media_qualification_when_request_disconnects(tmp_path, monkeypatch):
    (tmp_path / "media").mkdir(exist_ok=True)
    (tmp_path / "media" / "fixture.ulaw").write_bytes(b"\xff" * 8000)
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    campaign = {
        "status": "draft",
        "timezone": "UTC",
        "daily_window_start_local": "09:00",
        "daily_window_end_local": "17:00",
        "voicemail_drop_enabled": 1,
        "voicemail_drop_media_uri": "sound:ai-generated/fixture",
        "consent_enabled": 0,
    }
    store = SimpleNamespace(
        get_campaign=AsyncMock(return_value=campaign),
        campaign_stats=AsyncMock(return_value={"lead_states": {"pending": 1}}),
        set_campaign_status=AsyncMock(return_value={"status": "running"}),
    )

    async def blocked_probe(_media_uri, **_kwargs):
        await asyncio.sleep(30)

    request = SimpleNamespace(is_disconnected=AsyncMock(return_value=True))
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    monkeypatch.setattr(outbound, "_assert_remote_media_available", blocked_probe)

    with pytest.raises(HTTPException) as exc:
        await outbound.set_campaign_status(
            "fixture",
            outbound.CampaignStatusRequest(status="running"),
            http_request=request,
        )

    assert exc.value.status_code == 409
    assert "requester disconnected" in exc.value.detail
    store.set_campaign_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_start_guard_rejects_disconnect_after_qualification_without_prompts(
    monkeypatch,
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    campaign = {
        "status": "draft",
        "timezone": "UTC",
        "daily_window_start_local": "09:00",
        "daily_window_end_local": "17:00",
        "voicemail_drop_enabled": 0,
        "consent_enabled": 0,
    }

    class Store:
        async def get_campaign(self, _campaign_id):
            return campaign

        async def campaign_stats(self, _campaign_id):
            return {"lead_states": {"pending": 1}}

        async def set_campaign_status(self, *_args, **kwargs):
            await asyncio.sleep(0.08)
            kwargs["precommit_guard"]()
            return {"status": "running"}

    request = SimpleNamespace(
        is_disconnected=AsyncMock(side_effect=[False, True])
    )
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: Store())

    with pytest.raises(HTTPException, match="requester disconnected"):
        await outbound.set_campaign_status(
            "fixture",
            outbound.CampaignStatusRequest(status="running"),
            http_request=request,
        )


@pytest.mark.asyncio
async def test_start_guard_rejects_expired_deadline_before_status_write(monkeypatch):
    campaign = {
        "status": "draft",
        "timezone": "UTC",
        "daily_window_start_local": "09:00",
        "daily_window_end_local": "17:00",
        "voicemail_drop_enabled": 0,
        "consent_enabled": 0,
    }

    class Store:
        async def get_campaign(self, _campaign_id):
            return campaign

        async def campaign_stats(self, _campaign_id):
            return {"lead_states": {"pending": 1}}

        async def set_campaign_status(self, *_args, **kwargs):
            await asyncio.sleep(0.03)
            kwargs["precommit_guard"]()
            return {"status": "running"}

    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: Store())
    monkeypatch.setattr(
        outbound.remote_pbx_media, "START_QUALIFICATION_TIMEOUT_SECONDS", 0.01
    )

    with pytest.raises(HTTPException, match="deadline expired"):
        await outbound.set_campaign_status(
            "fixture", outbound.CampaignStatusRequest(status="running")
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "concurrent_change",
    [
        {"status": "stopped"},
        {"daily_window_start_local": "10:00"},
        {"max_concurrent": 2},
        {"min_interval_seconds_between_calls": 30},
    ],
)
async def test_start_rejects_concurrent_stop_or_schedule_change(
    tmp_path, monkeypatch, concurrent_change
):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "history.db")
    store, editor = OutboundStore(db_path=path), OutboundStore(db_path=path)
    campaign = await store.create_campaign(
        {"name": "Synthetic start race", "voicemail_drop_enabled": False}
    )
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")

    original_qualify = outbound._qualify_start_media
    async def change_during_qualification(*args, **kwargs):
        if "status" in concurrent_change:
            await editor.set_campaign_status(cid, concurrent_change["status"])
        else:
            await editor.update_campaign(cid, concurrent_change)
        return await original_qualify(*args, **kwargs)

    monkeypatch.setattr(outbound, "_qualify_start_media", change_during_qualification)
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)

    with pytest.raises(HTTPException) as exc:
        await outbound.set_campaign_status(
            cid, outbound.CampaignStatusRequest(status="running")
        )

    assert exc.value.status_code == 400
    assert exc.value.detail == "campaign changed during start verification"
    saved = await store.get_campaign(cid)
    if "status" in concurrent_change:
        assert saved["status"] == "stopped"
    else:
        assert saved["status"] == "draft"
        key, value = next(iter(concurrent_change.items()))
        assert saved[key] == value


@pytest.mark.asyncio
async def test_older_start_cannot_revive_campaign_after_newer_start_and_stop(
    tmp_path, monkeypatch
):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "history.db")
    older_start, operator = OutboundStore(db_path=path), OutboundStore(db_path=path)
    original = await older_start.create_campaign(
        {"name": "Synthetic generation race", "voicemail_drop_enabled": False}
    )
    cid = original["id"]

    await operator.set_campaign_status(cid, "running")
    await operator.set_campaign_status(cid, "stopped")

    with pytest.raises(ValueError, match="campaign changed during start verification"):
        await older_start.set_campaign_status(
            cid,
            "running",
            expected_start_media=original,
        )
    assert (await older_start.get_campaign(cid))["status"] == "stopped"


@pytest.mark.asyncio
async def test_start_rechecks_pending_leads_after_media_probe(tmp_path, monkeypatch):
    (tmp_path / "media").mkdir(exist_ok=True)
    (tmp_path / "media" / "fixture.ulaw").write_bytes(b"\xff" * 8000)
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "history.db")
    store, editor = OutboundStore(db_path=path), OutboundStore(db_path=path)
    campaign = await store.create_campaign(
        {
            "name": "Synthetic lead race",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": "sound:ai-generated/fixture",
        }
    )
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")
    lead = (await store.list_leads(cid))["leads"][0]

    async def cancel_during_probe(_media_uri, **_kwargs):
        assert await editor.cancel_lead(lead["id"])

    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    monkeypatch.setattr(
        outbound, "_media_content_revisions", lambda _uris, _configuration=None: {}
    )
    monkeypatch.setattr(
        outbound, "_assert_remote_media_available", cancel_during_probe
    )

    with pytest.raises(HTTPException, match="no pending leads to dial"):
        await outbound.set_campaign_status(
            cid, outbound.CampaignStatusRequest(status="running")
        )
    assert (await store.get_campaign(cid))["status"] == "draft"


@pytest.mark.asyncio
async def test_start_precommit_guard_runs_inside_status_transaction(
    tmp_path, monkeypatch
):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    campaign = await store.create_campaign(
        {"name": "Synthetic precommit guard", "voicemail_drop_enabled": False}
    )

    def reject_stale_media():
        raise ValueError("fixture media changed before commit")

    with pytest.raises(ValueError, match="media changed before commit"):
        await store.set_campaign_status(
            campaign["id"],
            "running",
            expected_start_media=campaign,
            precommit_guard=reject_stale_media,
        )
    assert (await store.get_campaign(campaign["id"]))["status"] == "draft"


@pytest.mark.asyncio
async def test_status_transaction_releases_precommit_custody_after_commit(
    tmp_path, monkeypatch
):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    campaign = await store.create_campaign(
        {"name": "Synthetic media custody", "voicemail_drop_enabled": False}
    )
    events = []

    def guard():
        events.append("guarded")
        def release():
            import sqlite3
            with sqlite3.connect(store._db_path) as db:
                assert db.execute("SELECT status FROM outbound_campaigns WHERE id=?", (campaign["id"],)).fetchone()[0] == "running"
            events.append("released")
        return release

    await store.set_campaign_status(
        campaign["id"],
        "running",
        expected_start_media=campaign,
        precommit_guard=guard,
    )

    assert events == ["guarded", "released"]
    assert (await store.get_campaign(campaign["id"]))["status"] == "running"


@pytest.mark.asyncio
async def test_running_status_does_not_apply_stop_only_cancel_pending(tmp_path, monkeypatch):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    campaign = await store.create_campaign(
        {"name": "Cancel flag boundary", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")

    await store.set_campaign_status(
        campaign["id"], "running", cancel_pending=True
    )

    stats = await store.campaign_stats(campaign["id"])
    assert stats["lead_states"]["pending"] == 1
