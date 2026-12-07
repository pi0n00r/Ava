"""Real SQLite admission/recovery gates, with no network or PBX effects."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import sqlite3
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from admin_ui.backend.api import outbound
from src.core import outbound_store
from src.core.outbound_store import OutboundStore
from src.engine import Engine


@pytest.fixture
def clock(monkeypatch):
    class Clock(datetime):
        current = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
        @classmethod
        def now(cls, tz=None):
            return cls.current.astimezone(tz) if tz is not None else cls.current.replace(tzinfo=None)
    monkeypatch.setattr(outbound_store, "datetime", Clock)
    return Clock


@pytest.fixture
def store(tmp_path, monkeypatch, clock):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    monkeypatch.setenv("PROJECT_ROOT", str(tmp_path))
    return OutboundStore(db_path=str(tmp_path / "history.db"))


async def prepared(store):
    campaign = await store.create_campaign({
        "name": "Synthetic admission", "voicemail_drop_enabled": False,
        "timezone": "UTC", "daily_window_start_local": "09:00", "daily_window_end_local": "17:00",
    })
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    await store.set_campaign_status(campaign["id"], "running")
    lead, = await store.lease_pending_leads(campaign["id"], limit=1)
    attempt = await store.create_attempt(campaign["id"], lead["id"])
    engine = Engine.__new__(Engine)
    engine.outbound_store = store
    engine._outbound_attempt_meta_by_attempt_id = {attempt: {"attempt_id": attempt}}
    engine._outbound_attempt_meta_by_channel_id = {}
    engine._outbound_extension_identity = "1000"
    engine._outbound_pbx_type = "generic"
    engine.providers = {}
    engine.transport_orchestrator = SimpleNamespace(get_context_config=lambda *_: None)
    engine.ari_client = SimpleNamespace(originate_channel=AsyncMock(return_value={"id": "synthetic"}))
    engine.config = SimpleNamespace(asterisk=SimpleNamespace(app_name="synthetic"))
    engine._outbound_choose_endpoint = AsyncMock(return_value="Local/1001@synthetic")
    return engine, lead["_campaign_snapshot"], lead, attempt


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["pause", "window"])
async def test_endpoint_delay_cannot_cross_final_dial_admission(store, clock, change):
    if change == "window":
        clock.current = clock.current.replace(hour=17, minute=0, second=50)
    engine, campaign, lead, attempt = await prepared(store)
    async def delayed_endpoint(_phone):
        if change == "pause":
            await store.set_campaign_status(campaign["id"], "paused")
        else:
            clock.current += timedelta(seconds=20)
            # Still inside the original lease: only the calling window closed.
            assert clock.current < datetime.fromisoformat(lead["leased_until_utc"].replace("Z", "+00:00"))
        return "Local/1001@synthetic"
    engine._outbound_choose_endpoint = delayed_endpoint
    await engine._outbound_originate_attempt(campaign, lead, attempt)
    engine.ari_client.originate_channel.assert_not_awaited()
    saved = (await store.list_leads(campaign["id"]))["leads"][0]
    assert saved["state"] == "pending"
    row = (await store.list_attempts(campaign["id"]))["attempts"][0]
    assert row["outcome"] == "canceled" and row["ended_at_utc"]
    assert not engine._outbound_attempt_meta_by_attempt_id


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [asyncio.TimeoutError, asyncio.CancelledError])
async def test_originate_failure_keeps_admitted_attempt_out_of_pending(store, failure):
    engine, campaign, lead, attempt = await prepared(store)
    engine.ari_client.originate_channel.side_effect = failure
    with pytest.raises(failure):
        await engine._outbound_originate_attempt(campaign, lead, attempt)
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "dialing"
    assert await store.get_active_attempt_runtime_context(attempt) is not None
    assert attempt in engine._outbound_attempt_meta_by_attempt_id


@pytest.mark.asyncio
@pytest.mark.parametrize("replacement", ["canceled", "successor"])
async def test_permanent_preparation_failure_closes_only_its_owned_attempt(store, replacement):
    engine, campaign, lead, attempt = await prepared(store)
    if replacement == "canceled":
        await store.set_lead_state(lead["id"], state="canceled")
    else:
        await store.finish_attempt(attempt, outcome="canceled")
        await store.recycle_lead(lead["id"])
        await store.lease_pending_leads(campaign["id"], limit=1)
    with sqlite3.connect(store._db_path) as db:
        before = db.execute("SELECT * FROM outbound_leads WHERE id=?", (lead["id"],)).fetchone()
    engine._serialize_outbound_custom_vars = lambda _: (_ for _ in ()).throw(ValueError("fixture invalid input"))
    await engine._outbound_originate_attempt(campaign, lead, attempt)
    with sqlite3.connect(store._db_path) as db:
        assert db.execute("SELECT * FROM outbound_leads WHERE id=?", (lead["id"],)).fetchone() == before
    assert await store.get_active_attempt_runtime_context(attempt) is None
    assert attempt not in engine._outbound_attempt_meta_by_attempt_id
    engine.ari_client.originate_channel.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancelled_preparation_cleanup_updates_metadata_after_caller_has_gone(store):
    engine, campaign, lead, attempt = await prepared(store)
    started, release = asyncio.Event(), asyncio.Event()
    original = store.release_leased_lead
    async def delayed_release(*args, **kwargs):
        started.set()
        await release.wait()
        return await original(*args, **kwargs)
    store.release_leased_lead = delayed_release
    task = asyncio.create_task(engine._outbound_release_prepared_attempt(lead, attempt, "fixture interrupted"))
    await asyncio.wait_for(started.wait(), 1)
    task.cancel()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert attempt in engine._outbound_attempt_meta_by_attempt_id
    release.set()
    await asyncio.wait_for(asyncio.gather(*engine._outbound_preparation_cleanup_tasks), 1)
    assert attempt not in engine._outbound_attempt_meta_by_attempt_id
    assert await store.get_active_attempt_runtime_context(attempt) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["eligible", "canceled", "live", "unfinished", "finished_same_lease", "successor"])
async def test_admin_start_recovers_only_eligible_pre_attempt_lease(store, clock, monkeypatch, case):
    campaign = await store.create_campaign({"name": "Synthetic Start recovery", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")
    await store.set_campaign_status(cid, "running")
    lead, = await store.lease_pending_leads(cid, limit=1, lease_seconds=60)
    if case in {"unfinished", "finished_same_lease", "successor"}:
        attempt = await store.create_attempt(cid, lead["id"])
        if case != "unfinished":
            await store.finish_attempt(attempt, outcome="error")
    if case == "successor":
        await store.recycle_lead(lead["id"])
        await store.lease_pending_leads(cid, limit=1, lease_seconds=600)
    if case == "canceled":
        await store.set_lead_state(lead["id"], state="canceled")
    if case not in {"live", "successor"}:
        clock.current += timedelta(seconds=120)
    await store.set_campaign_status(cid, "paused")
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    before = (await store.list_leads(cid))["leads"][0]
    if case == "eligible":
        result = await outbound.set_campaign_status(cid, outbound.CampaignStatusRequest(status="running"))
        assert result["status"] == "running"
        saved = (await store.list_leads(cid))["leads"][0]
        assert saved["state"] == "pending" and saved["lease_token"] is None
    else:
        with pytest.raises(HTTPException, match="pending"):
            await outbound.set_campaign_status(cid, outbound.CampaignStatusRequest(status="running"))
        assert (await store.get_campaign(cid))["status"] == "paused"
        assert (await store.list_leads(cid))["leads"][0] == before



@pytest.mark.asyncio
@pytest.mark.parametrize("case", [
    "no_attempt", "unfinished_same_lease", "unfinished_older_lease",
    "finished_same_lease", "finished_equal_attempt", "finished_newer_attempt", "finished_older_lease",
])
async def test_running_scheduler_after_restart_preserves_attempt_owned_expired_leases(store, clock, case):
    campaign = await store.create_campaign({"name": "Synthetic running recovery", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")
    await store.set_campaign_status(cid, "running")
    lead, = await store.lease_pending_leads(cid, limit=1, lease_seconds=60)
    if case != "no_attempt":
        attempt = await store.create_attempt(cid, lead["id"], expected_lease_token=lead["lease_token"])
        assert attempt
        if case.startswith("finished_"):
            await store.finish_attempt(attempt, outcome="error")
        if case in {"unfinished_older_lease", "finished_older_lease"}:
            # A retained historical attempt can belong to an earlier generation.
            clock.current += timedelta(seconds=2)
            await store.recycle_lead(lead["id"])
            lead, = await store.lease_pending_leads(cid, limit=1, lease_seconds=60)
        elif case in {"finished_equal_attempt", "finished_newer_attempt"}:
            # Legacy data can lack a matching token while its timestamp still
            # proves this is not an abandoned pre-attempt lease.
            with sqlite3.connect(store._db_path) as db:
                later = (clock.current + timedelta(seconds=int(case == "finished_newer_attempt"))).isoformat().replace("+00:00", "Z")
                db.execute("UPDATE outbound_attempts SET lease_token=?, started_at_utc=? WHERE id=?", ("legacy-other-generation", later, attempt))
    clock.current += timedelta(seconds=120)
    before_lead = (await store.list_leads(cid))["leads"][0]
    before_attempts = (await store.list_attempts(cid))["attempts"]
    await store.import_leads_csv(cid, b"phone_number\n1002\n")
    # A new store models a restarted worker with no surviving in-memory owners.
    restarted = OutboundStore(db_path=store._db_path)
    assert (await restarted.get_campaign(cid))["status"] == "running"
    leased = await restarted.lease_pending_leads(cid, limit=2, lease_seconds=60)
    recovered = next((row for row in leased if row["id"] == lead["id"]), None)
    assert any(row["phone_number"] == "1002" for row in leased)
    if case in {"no_attempt", "finished_older_lease"}:
        assert recovered and recovered["lease_token"] != lead["lease_token"]
    else:
        assert recovered is None
        current = next(row for row in (await restarted.list_leads(cid))["leads"] if row["id"] == lead["id"])
        assert current == before_lead
    assert (await restarted.list_attempts(cid))["attempts"] == before_attempts


def test_concurrent_legacy_database_initialization_serializes_migrations(tmp_path, monkeypatch):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "legacy.db")
    assert OutboundStore(db_path=path)._enabled
    with sqlite3.connect(path) as connection:
        connection.execute("ALTER TABLE outbound_leads DROP COLUMN lease_token")
        connection.execute("ALTER TABLE outbound_attempts DROP COLUMN lease_token")
        connection.execute("ALTER TABLE outbound_attempts DROP COLUMN dialing_started_at_utc")
    barrier = threading.Barrier(4)
    def initialize(_):
        barrier.wait(timeout=5)
        return OutboundStore(db_path=path)
    with ThreadPoolExecutor(max_workers=4) as workers:
        stores = list(workers.map(initialize, range(4)))
    assert all(store._enabled for store in stores)
    with sqlite3.connect(path) as connection:
        assert connection.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        columns = {row[1] for row in connection.execute("PRAGMA table_info(outbound_attempts)")}
        assert {"lease_token", "dialing_started_at_utc"} <= columns


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["start", "scheduler"])
async def test_expired_successor_lease_uses_token_identity_after_clock_rollback(store, clock, route):
    engine, campaign, lead, attempt = await prepared(store)
    await store.finish_attempt(attempt, outcome="error")
    clock.current -= timedelta(minutes=10)
    await store.recycle_lead(lead["id"])
    successor, = await store.lease_pending_leads(campaign["id"], limit=1, lease_seconds=60)
    assert successor["lease_token"] != lead["lease_token"]
    clock.current += timedelta(seconds=90)
    restarted = OutboundStore(db_path=store._db_path)
    if route == "start":
        await restarted.set_campaign_status(campaign["id"], "paused")
        await restarted.set_campaign_status(campaign["id"], "running", require_pending_leads=True)
        assert (await restarted.list_leads(campaign["id"]))["leads"][0]["state"] == "pending"
    else:
        recovered, = await restarted.lease_pending_leads(campaign["id"], limit=1)
        assert recovered["lease_token"] != successor["lease_token"]
    assert len((await restarted.list_attempts(campaign["id"]))["attempts"]) == 1
    if route == "start":
        recovered, = await restarted.lease_pending_leads(campaign["id"], limit=1)
    successor_attempt = await restarted.create_attempt(
        campaign["id"], lead["id"], expected_lease_token=recovered["lease_token"])
    assert successor_attempt and successor_attempt != attempt
    assert await restarted.mark_lead_dialing(
        lead["id"], attempt_id=successor_attempt, expected_lease_token=recovered["lease_token"])


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["start", "scheduler"])
@pytest.mark.parametrize("consent,prompt", [("corrupt", "sound:consent"), (1, "")])
async def test_invalid_consent_blocks_admission_without_consuming_leads(store, route, consent, prompt):
    campaign = await store.create_campaign({"name": "Invalid stored consent", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n1002\n")
    with sqlite3.connect(store._db_path) as db:
        db.execute("UPDATE outbound_campaigns SET consent_enabled=?, consent_media_uri=?, status=? WHERE id=?",
                   (consent, prompt, "running" if route == "scheduler" else "paused", cid))
    before = (await store.list_leads(cid))["leads"]
    if route == "start":
        with pytest.raises(ValueError):
            await store.set_campaign_status(cid, "running")
    else:
        assert await store.lease_pending_leads(cid, limit=2) == []
    assert (await store.get_campaign(cid))["status"] == "paused"
    assert (await store.list_leads(cid))["leads"] == before
    assert (await store.list_attempts(cid))["attempts"] == []


@pytest.mark.asyncio
async def test_attempt_media_binding_survives_restart_and_running_edit_requires_start(store):
    engine, campaign, lead, attempt = await prepared(store)
    await store.update_campaign(campaign["id"], {"consent_enabled": 1, "consent_media_uri": "sound:new-consent"})
    current = await store.get_campaign(campaign["id"])
    assert current["status"] == "paused"
    restarted = OutboundStore(db_path=store._db_path)
    meta = await restarted.get_active_attempt_runtime_context(attempt)
    assert meta["media_revision"]
    assert Engine._outbound_media_matches(meta, campaign)
    assert not Engine._outbound_media_matches(meta, current)


@pytest.mark.asyncio
async def test_cancelled_start_marks_late_store_worker_disconnected(store, monkeypatch):
    campaign = await store.create_campaign({"name": "Canceled Start", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")
    entered, release = threading.Event(), threading.Event()
    original = store.set_campaign_status
    retained = []
    async def delayed_status(*args, **kwargs):
        guard = kwargs["pretransaction_guard"]
        def delayed_guard():
            entered.set()
            if not release.wait(2):
                raise RuntimeError("fixture timeout")
            return guard()
        kwargs["pretransaction_guard"] = delayed_guard
        task = asyncio.create_task(original(*args, **kwargs))
        retained.append(task)
        return await asyncio.shield(task)
    monkeypatch.setattr(store, "set_campaign_status", delayed_status)
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    task = asyncio.create_task(outbound.set_campaign_status(cid, outbound.CampaignStatusRequest(status="running")))
    try:
        assert await asyncio.to_thread(entered.wait, 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        result, = await asyncio.wait_for(asyncio.gather(*retained, return_exceptions=True), 2)
        assert isinstance(result, ValueError) and "disconnected" in str(result)
        assert (await store.get_campaign(cid))["status"] == "draft"
    finally:
        release.set()
        await asyncio.gather(task, *retained, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("expiry", ["lease", "window"])
async def test_time_passing_during_admission_reads_cannot_authorize_dial(store, clock, monkeypatch, expiry):
    engine, campaign, lead, attempt = await prepared(store)
    snapshot = outbound_store._campaign_start_snapshot
    advanced = False
    def delayed_snapshot(row):
        nonlocal advanced
        if not advanced:
            advanced = True
            clock.current = (
                datetime.fromisoformat(lead["leased_until_utc"].replace("Z", "+00:00")) + timedelta(seconds=1)
                if expiry == "lease" else clock.current.replace(hour=17, minute=1)
            )
        return snapshot(row)
    monkeypatch.setattr(outbound_store, "_campaign_start_snapshot", delayed_snapshot)
    assert not await store.mark_lead_dialing(
        lead["id"], attempt_id=attempt, expected_campaign=campaign,
        expected_lease_token=lead["lease_token"])
    current = (await store.list_leads(campaign["id"]))["leads"][0]
    assert current["state"] == "leased" and current["attempt_count"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [("default_context", "support"), ("agent_routing_method", "ai_context")])
async def test_recode_route_edit_with_same_timestamp_blocks_prepared_dial(store, clock, field, value):
    engine, campaign, lead, attempt = await prepared(store)
    async def delayed_endpoint(_phone):
        await store.update_campaign(campaign["id"], {field: value})
        current = await store.get_campaign(campaign["id"])
        assert current["updated_at_utc"] == campaign["updated_at_utc"]
        return "Local/1001@synthetic"
    engine._outbound_choose_endpoint = delayed_endpoint
    await engine._outbound_originate_attempt(campaign, lead, attempt)
    engine.ari_client.originate_channel.assert_not_awaited()
