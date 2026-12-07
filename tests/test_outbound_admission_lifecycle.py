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


async def prepared(store, **overrides):
    campaign = await store.create_campaign({
        "name": "Synthetic admission", "voicemail_drop_enabled": False,
        "timezone": "UTC", "daily_window_start_local": "09:00", "daily_window_end_local": "17:00", **overrides,
    })
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    await store.set_campaign_status(campaign["id"], "running")
    lead, = await store.lease_pending_leads(campaign["id"], limit=1)
    attempt = await store.create_attempt(campaign["id"], lead["id"])
    engine = Engine.__new__(Engine)
    engine.outbound_store = store
    engine._outbound_last_dial_ts = {}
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
                later = lead["updated_at_utc"] if case == "finished_equal_attempt" else (
                    datetime.fromisoformat(lead["updated_at_utc"]) + timedelta(seconds=1)
                ).isoformat()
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
        # Reconstruct the legacy shape without SQLite 3.35 DROP COLUMN.
        definitions = {}
        for table in ("outbound_leads", "outbound_attempts"):
            fields = []
            for _, name, kind, required, default, primary in connection.execute(f"PRAGMA table_info({table})"):
                if name in {"lease_token", "dialing_started_at_utc"}:
                    continue
                fields.append(f'"{name}" {kind}' + (" PRIMARY KEY" if primary else "")
                              + (" NOT NULL" if required else "")
                              + (f" DEFAULT {default}" if default is not None else ""))
            definitions[table] = ", ".join(fields)
        for table in ("outbound_attempts", "outbound_leads"):
            connection.execute(f"DROP TABLE {table}")
        for table, definition in definitions.items():
            connection.execute(f"CREATE TABLE {table} ({definition})")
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


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [("name", "Edited"), ("context_override", "support"),
    ("agent_routing_method", "ai_context"), ("custom_vars_json", '{"purpose":"changed"}')])
async def test_review_same_clock_lead_edit_blocks_prepared_dial(store, field, value):
    engine, campaign, lead, attempt = await prepared(store)
    async def endpoint(_):
        with sqlite3.connect(store._db_path) as db:
            db.execute(f"UPDATE outbound_leads SET {field}=? WHERE id=?", (value, lead["id"]))
        return "Local/1001@synthetic"
    engine._outbound_choose_endpoint = endpoint
    await engine._outbound_originate_attempt(campaign, lead, attempt)
    engine.ari_client.originate_channel.assert_not_awaited()
    assert engine._outbound_last_dial_ts == {}
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "pending"


@pytest.mark.asyncio
async def test_review_lead_edit_before_attempt_creation_rejects_stale_snapshot(store):
    engine, campaign, lead, attempt = await prepared(store)
    await store.release_leased_lead(lead["id"], expected_lease_token=lead["lease_token"], attempt_id=attempt)
    lead, = await store.lease_pending_leads(campaign["id"], limit=1)
    revision = outbound_store.lead_call_revision(lead)
    with sqlite3.connect(store._db_path) as db:
        db.execute("UPDATE outbound_leads SET context_override='changed' WHERE id=?", (lead["id"],))
    assert await store.create_attempt(campaign["id"], lead["id"],
        expected_lead_revision=revision, expected_lease_token=lead["lease_token"]) is None
    assert len((await store.list_attempts(campaign["id"]))["attempts"]) == 1


@pytest.mark.asyncio
async def test_review_same_clock_consent_timeout_change_blocks_dial_and_start(store):
    engine, campaign, lead, attempt = await prepared(store, consent_enabled=True, consent_media_uri="sound:consent")
    with sqlite3.connect(store._db_path) as db:
        db.execute("UPDATE outbound_campaigns SET consent_timeout_seconds=29 WHERE id=?", (campaign["id"],))
    # Durable attempt binding works even without an optional caller snapshot.
    assert not await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    with pytest.raises(ValueError):
        await store.set_campaign_status(campaign["id"], "running", expected_start_media=campaign)


@pytest.mark.asyncio
async def test_review_closed_preparation_lease_recovers_after_restart(store, clock):
    engine, campaign, lead, attempt = await prepared(store)
    await store.finish_attempt(attempt, outcome="no_answer")
    assert await store.set_lead_state(lead["id"], state="failed", last_outcome="no_answer",
        only_if_active=True, expected_attempt_id=attempt) is False
    clock.current += timedelta(minutes=10)
    restarted = OutboundStore(store._db_path)
    receipt = await restarted.cleanup_stale_attempts_and_leads()
    assert receipt["leads_repaired"] == 1
    assert (await restarted.list_leads(campaign["id"]))["leads"][0]["state"] == "failed"
    assert await restarted.lease_pending_leads(campaign["id"], limit=1) == []
    assert await restarted.set_lead_state(lead["id"], state="failed", last_outcome="no_answer",
        only_if_active=True, expected_attempt_id=attempt) is True


@pytest.mark.asyncio
async def test_review_uncertain_ari_dispatch_consumes_pacing_slot(store):
    engine, campaign, lead, attempt = await prepared(store)
    engine.ari_client.originate_channel.side_effect = asyncio.TimeoutError
    with pytest.raises(asyncio.TimeoutError):
        await engine._outbound_originate_attempt(campaign, lead, attempt)
    assert engine._outbound_last_dial_ts[campaign["id"]] > 0


@pytest.mark.asyncio
async def test_review_stalled_final_env_read_releases_sqlite_writer_by_deadline(store, monkeypatch):
    import time
    from services import bounded_io, remote_pbx_media
    campaign = await store.create_campaign({"name": "Bounded final config", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")
    snapshot = remote_pbx_media.media_configuration_snapshot()
    deadline = time.monotonic() + .25
    monkeypatch.setattr(outbound, "_qualify_start_media", AsyncMock(return_value=(snapshot, {}, deadline)))
    monkeypatch.setattr(outbound, "_assert_media_content_revisions_before_deadline", AsyncMock())
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    entered, release, final = threading.Event(), threading.Event(), threading.Event()
    def read():
        if final.is_set():
            entered.set()
            assert release.wait(2)
        return snapshot
    monkeypatch.setattr(remote_pbx_media, "media_configuration_snapshot", read)
    original = store.set_campaign_status
    async def save(*args, **kwargs):
        guard = kwargs["precommit_guard"]
        def final_guard():
            final.set()
            guard()
        kwargs["precommit_guard"] = final_guard
        return await original(*args, **kwargs)
    monkeypatch.setattr(store, "set_campaign_status", save)
    try:
        with pytest.raises(outbound.HTTPException) as failure:
            await outbound.set_campaign_status(cid, outbound.CampaignStatusRequest(status="running"))
        assert failure.value.status_code == 409
        assert "deadline" in failure.value.detail
        assert entered.is_set()
        with sqlite3.connect(store._db_path, timeout=.05) as db:
            db.execute("BEGIN IMMEDIATE")
            assert db.execute("SELECT status FROM outbound_campaigns WHERE id=?", (cid,)).fetchone()[0] == "draft"
            db.rollback()
    finally:
        release.set()
        for _ in range(100):
            if not bounded_io._inflight:
                break
            await asyncio.sleep(.005)


@pytest.mark.asyncio
async def test_review_completed_release_refusal_keeps_dialed_owner_watchable(store):
    engine, campaign, lead, attempt = await prepared(store)
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    assert not await engine._outbound_release_prepared_attempt(lead, attempt, "admission completed late")
    owner = engine._outbound_attempt_meta_by_attempt_id[attempt]
    assert not owner.get("preparation_settlement_pending")
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "dialing"


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["start", "scheduler"])
@pytest.mark.parametrize("attempt_time,blocked", [
    ("2026-12-06T12:00:00Z", True),
    ("2026-12-06T12:00:00.100Z", True),
    ("2026-12-06T11:59:59.999Z", False),
])
async def test_final_legacy_expiry_compares_instants(store, clock, route, attempt_time, blocked):
    engine, campaign, lead, attempt = await prepared(store)
    await store.finish_attempt(attempt, outcome="error")
    with sqlite3.connect(store._db_path) as db:
        db.execute("UPDATE outbound_leads SET lease_token=NULL WHERE id=?", (lead["id"],))
        db.execute("UPDATE outbound_attempts SET lease_token=NULL, started_at_utc=? WHERE id=?", (attempt_time, attempt))
    clock.current += timedelta(minutes=10)
    restarted = OutboundStore(store._db_path)
    if route == "start":
        await restarted.set_campaign_status(campaign["id"], "paused")
        if blocked:
            with pytest.raises(ValueError, match="pending"):
                await restarted.set_campaign_status(campaign["id"], "running", require_pending_leads=True)
        else:
            await restarted.set_campaign_status(campaign["id"], "running", require_pending_leads=True)
    else:
        result = await restarted.lease_pending_leads(campaign["id"], limit=1)
        assert bool(result) is not blocked


@pytest.mark.asyncio
async def test_final_timestamp_alone_cannot_release_tokenized_successor(store):
    engine, campaign, lead, attempt = await prepared(store)
    await store.finish_attempt(attempt, outcome="error")
    await store.recycle_lead(lead["id"])
    successor, = await store.lease_pending_leads(campaign["id"], limit=1)
    assert successor["updated_at_utc"] == lead["updated_at_utc"]
    assert successor["lease_token"] != lead["lease_token"]
    assert not await store.release_leased_lead(lead["id"], expected_lease_updated_at=lead["updated_at_utc"])
    current = (await store.list_leads(campaign["id"]))["leads"][0]
    assert current["state"] == "leased" and current["lease_token"] == successor["lease_token"]
    assert await store.release_leased_lead(lead["id"], expected_lease_token=successor["lease_token"])
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "pending"


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("phone_number", "1002"), ("name", "Changed"),
    ("context_override", "other"), ("agent_routing_method", "ai_context"),
    ("lead_timezone", "America/Toronto"), ("caller_id_override", "1003"),
    ("custom_vars_json", '{"purpose":"changed"}'),
])
async def test_final_recovery_rejects_changed_dialed_lead_content(store, field, value):
    engine, campaign, lead, attempt = await prepared(store)
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    before = await store.get_active_attempt_runtime_context(attempt)
    assert before["lead_revision_valid"]
    with sqlite3.connect(store._db_path) as db:
        db.execute(f"UPDATE outbound_leads SET {field}=? WHERE id=?", (value, lead["id"]))
    after = await store.get_active_attempt_runtime_context(attempt)
    assert not after["lead_revision_valid"]
    assert after["lead_revision"] == before["lead_revision"]


@pytest.mark.asyncio
async def test_final_lease_expiring_during_schedule_check_cannot_dial(store, clock, monkeypatch):
    engine, campaign, lead, attempt = await prepared(store)
    original = outbound_store.outbound_campaign_in_window
    calls = 0
    def check(*args):
        nonlocal calls
        calls += 1
        result = original(*args)
        if calls == 2:
            clock.current += timedelta(minutes=10)
        return result
    monkeypatch.setattr(outbound_store, "outbound_campaign_in_window", check)
    assert not await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "leased"


@pytest.mark.asyncio
@pytest.mark.parametrize("disposition", ["canceled", "pending", "successor"])
async def test_final_completed_owner_respects_operator_and_successor_state(store, disposition):
    engine, campaign, lead, attempt = await prepared(store)
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    engine._outbound_attempt_amd = {}
    meta = {"attempt_id": attempt, "lead_id": lead["id"], "campaign_id": campaign["id"], "channel_id": "synthetic"}
    engine._outbound_attempt_meta_by_attempt_id[attempt] = meta
    engine._outbound_attempt_meta_by_channel_id["synthetic"] = meta
    if disposition == "canceled":
        await store.set_lead_state(lead["id"], state="canceled")
    else:
        await store.recycle_lead(lead["id"])
        if disposition == "successor":
            await store.lease_pending_leads(campaign["id"], limit=1)
    with sqlite3.connect(store._db_path) as db:
        before = db.execute("SELECT * FROM outbound_leads WHERE id=?", (lead["id"],)).fetchone()
    owner = engine._remember_outbound_completion("synthetic", attempt, meta,
        result={"outcome": "error"}, lead_state="failed")
    owner["completion_hangup_pending"] = False
    await engine._persist_outbound_completion(owner)
    with sqlite3.connect(store._db_path) as db:
        assert db.execute("SELECT * FROM outbound_leads WHERE id=?", (lead["id"],)).fetchone() == before
    assert (await store.list_attempts(campaign["id"]))["attempts"][0]["ended_at_utc"]
    assert attempt not in engine._outbound_attempt_meta_by_attempt_id
    assert not engine._outbound_attempt_meta_by_channel_id


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["predial", "dialed", "legacy"])
async def test_final_restart_canceled_outcome_preserves_dialed_semantics(store, clock, phase):
    engine, campaign, lead, attempt = await prepared(store)
    if phase != "predial":
        assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    if phase == "legacy":
        with sqlite3.connect(store._db_path) as db:
            db.execute("UPDATE outbound_attempts SET lease_token=NULL, dialing_started_at_utc=NULL WHERE id=?", (attempt,))
    await store.finish_attempt(attempt, outcome="canceled")
    clock.current += timedelta(minutes=10)
    restarted = OutboundStore(store._db_path)
    await restarted.cleanup_stale_attempts_and_leads()
    assert (await restarted.list_leads(campaign["id"]))["leads"][0]["state"] == ("canceled" if phase == "predial" else "failed")


@pytest.mark.asyncio
async def test_final_signing_key_writer_waits_for_start_commit(store, monkeypatch, tmp_path):
    from admin_ui.backend.api import config
    from services import remote_pbx_media
    import time
    path = tmp_path / ".env"
    path.write_text("AAVA_PBX_MEDIA_SIGNING_KEY=original-key-at-least-thirty-two-bytes\n")
    monkeypatch.setattr(config.settings, "ENV_PATH", str(path))
    monkeypatch.setattr(config, "_credential_env_references", lambda: set())
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "local")
    snapshot = remote_pbx_media.media_configuration_snapshot()
    campaign = await store.create_campaign({"name": "Config commit", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    monkeypatch.setattr(outbound, "_qualify_start_media", AsyncMock(return_value=(snapshot, {}, time.monotonic()+3)))
    monkeypatch.setattr(outbound, "_assert_media_content_revisions_before_deadline", AsyncMock())
    entered, release = threading.Event(), threading.Event()
    original = store.set_campaign_status
    async def save(*args, **kwargs):
        guard = kwargs["precommit_guard"]
        def hold_commit():
            guard()
            entered.set()
            assert release.wait(2)
        kwargs["precommit_guard"] = hold_commit
        return await original(*args, **kwargs)
    monkeypatch.setattr(store, "set_campaign_status", save)
    start = asyncio.create_task(outbound.set_campaign_status(cid, outbound.CampaignStatusRequest(status="running")))
    writer = None
    try:
        async with asyncio.timeout(1):
            while not entered.is_set():
                await asyncio.sleep(.001)
        writer = asyncio.create_task(config.update_env({"AAVA_PBX_MEDIA_SIGNING_KEY": None}))
        await asyncio.sleep(.03)
        assert not writer.done()
        assert "original-key" in path.read_text()
        release.set()
        assert (await asyncio.wait_for(start, 1))["status"] == "running"
        await asyncio.wait_for(writer, 1)
        assert "original-key" not in path.read_text()
    finally:
        release.set()
        await asyncio.gather(start, *([writer] if writer else []), return_exceptions=True)


@pytest.mark.asyncio
async def test_final_late_media_lock_acquisition_releases_custody(store, monkeypatch):
    from services import remote_pbx_media, bounded_io
    import time
    entered, unblock, released = threading.Event(), threading.Event(), threading.Event()
    def acquire(**kwargs):
        entered.set()
        assert unblock.wait(2)
        return released.set
    monkeypatch.setattr(outbound, "_acquire_media_mutation_lock", acquire)
    snapshot = remote_pbx_media.media_configuration_snapshot()
    campaign = await store.create_campaign({"name": "Lock deadline", "voicemail_drop_enabled": True,
        "voicemail_drop_media_uri": "sound:fixture"})
    cid = campaign["id"]
    await store.import_leads_csv(cid, b"phone_number\n1001\n")
    monkeypatch.setattr(outbound, "_get_outbound_store", lambda: store)
    monkeypatch.setattr(outbound, "_qualify_start_media", AsyncMock(return_value=(snapshot, {}, time.monotonic()+.2)))
    monkeypatch.setattr(outbound, "_assert_media_content_revisions_before_deadline", AsyncMock())
    try:
        with pytest.raises(HTTPException) as failure:
            await outbound.set_campaign_status(cid, outbound.CampaignStatusRequest(status="running"))
        assert failure.value.status_code == 409 and entered.is_set()
        assert (await asyncio.wait_for(store.get_campaign(cid), .2))["status"] == "draft"
    finally:
        unblock.set()
        async with asyncio.timeout(1):
            while bounded_io._inflight:
                await asyncio.sleep(.005)
    assert released.is_set()
