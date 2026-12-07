import sqlite3
import time
from datetime import datetime, timedelta, timezone

import pytest


@pytest.fixture(autouse=True)
def daytime_store_clock(monkeypatch):
    from src.core import outbound_store

    started = time.monotonic()
    baseline = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)

    class DaytimeClock(datetime):
        @classmethod
        def now(cls, tz=None):
            value = baseline + timedelta(seconds=time.monotonic() - started)
            return value.astimezone(tz) if tz is not None else value.replace(tzinfo=None)

    monkeypatch.setattr(outbound_store, "datetime", DaytimeClock)


@pytest.mark.asyncio
async def test_outbound_store_campaign_import_and_leasing(tmp_path, monkeypatch):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    db_path = str(tmp_path / "call_history.db")

    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=db_path)

    campaign = await store.create_campaign(
        {
            "name": "Test Campaign",
            "timezone": "UTC",
            "daily_window_start_local": "09:00",
            "daily_window_end_local": "17:00",
            "max_concurrent": 1,
            "min_interval_seconds_between_calls": 0,
            "default_context": "demo",
            "voicemail_drop_mode": "upload",
            "voicemail_drop_media_uri": "sound:ai-generated/test-vm",
        }
    )
    campaign_id = campaign["id"]
    assert campaign["agent_routing_method"] == "ai_agent"

    csv_bytes = (
        "phone_number,custom_vars,context,timezone\n"
        '+15551230001,"{""name"":""Alice""}",demo,UTC\n'
        '+15551230001,"{""name"":""Alice""}",demo,UTC\n'
        '+15551230002,"{""name"":""Bob""}",demo,UTC\n'
    ).encode("utf-8")

    imported = await store.import_leads_csv(campaign_id, csv_bytes, skip_existing=True, max_error_rows=20)
    assert imported["accepted"] == 2
    assert imported["duplicates"] == 1
    assert imported["rejected"] == 0

    leads_page = await store.list_leads(campaign_id, page=1, page_size=50)
    assert leads_page["total"] == 2
    lead_ids = {l["id"] for l in leads_page["leads"]}
    assert len(lead_ids) == 2

    assert await store.lease_pending_leads(campaign_id, limit=1) == []
    await store.set_campaign_status(campaign_id, "running")
    leased = await store.lease_pending_leads(campaign_id, limit=1, lease_seconds=60)
    assert len(leased) == 1
    lead = leased[0]
    assert lead["state"] == "leased"
    assert lead["phone_number"].startswith("+1555")
    assert isinstance(lead.get("custom_vars"), dict)

    marked = await store.mark_lead_dialing(lead["id"])
    assert marked is True

    # Second mark should fail (not leased anymore)
    marked2 = await store.mark_lead_dialing(lead["id"])
    assert marked2 is False

    await store.set_lead_state(lead["id"], state="completed", last_outcome="answered_human")

    # Leasing again should pick the other pending lead.
    leased2 = await store.lease_pending_leads(campaign_id, limit=1, lease_seconds=60)
    assert len(leased2) == 1
    assert leased2[0]["id"] != lead["id"]


@pytest.mark.asyncio
async def test_lease_returns_the_generation_selected_inside_its_transaction(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {"name": "Lease snapshot", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    await store.set_campaign_status(campaign["id"], "running")
    original_connection = store._get_connection

    class CommitMutatingConnection:
        def __init__(self, connection):
            self.connection = connection

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def commit(self):
            self.connection.commit()
            with sqlite3.connect(db_path) as successor:
                successor.execute(
                    "UPDATE outbound_leads SET lease_token='successor-token' "
                    "WHERE campaign_id=? AND state='leased'",
                    (campaign["id"],),
                )

    monkeypatch.setattr(
        store,
        "_get_connection",
        lambda: CommitMutatingConnection(original_connection()),
    )

    leased = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    with sqlite3.connect(db_path) as conn:
        persisted_token = conn.execute(
            "SELECT lease_token FROM outbound_leads WHERE id=?", (leased["id"],)
        ).fetchone()[0]

    assert leased["lease_token"] != "successor-token"
    assert persisted_token == "successor-token"


@pytest.mark.asyncio
async def test_running_legacy_signed_media_is_paused_before_scheduler_leasing(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL", "https://ava.example.invalid/voice"
    )

    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    legacy = await store.create_campaign(
        {
            "name": "Legacy signed media",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/voice/prompt.ulaw"
                "?signature=" + "a" * 64
            ),
        }
    )
    legacy_consent = await store.create_campaign(
        {
            "name": "Legacy signed consent",
            "voicemail_drop_enabled": False,
            "consent_enabled": True,
            "consent_media_uri": (
                "sound:https://ava.example.invalid/voice/consent.ulaw"
                "?signature=" + "9" * 64
            ),
        }
    )
    current = await store.create_campaign(
        {
            "name": "Content addressed media",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/voice/"
                + "b" * 64
                + "/prompt.ulaw?signature="
                + "c" * 64
            ),
        }
    )
    rewritten = await store.create_campaign(
        {
            "name": "Separate same-origin media service",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/api/pbx-media/prompt.ulaw"
                "?signature=" + "d" * 64
            ),
        }
    )
    third_party = await store.create_campaign(
        {
            "name": "Third-party signed media",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://media.example.invalid/api/pbx-media/prompt.ulaw"
                "?signature=" + "e" * 64
            ),
        }
    )
    same_origin_lookalike = await store.create_campaign(
        {
            "name": "Same-origin external filename",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/api/pbx-media/"
                "greeting%20one.ulaw?signature=" + "f" * 64
            ),
        }
    )
    await store.import_leads_csv(legacy["id"], b"phone_number\n1001\n")
    await store.import_leads_csv(
        legacy_consent["id"], b"phone_number\n1002\n"
    )
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='Running' "
            "WHERE id IN (?, ?, ?)",
            (legacy["id"], legacy_consent["id"], current["id"]),
        )
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' "
            "WHERE id IN (?, ?, ?)",
            (
                rewritten["id"],
                third_party["id"],
                same_origin_lookalike["id"],
            ),
        )

    running = await store.list_running_campaigns()

    assert [campaign["id"] for campaign in running] == [
        same_origin_lookalike["id"],
        third_party["id"],
        current["id"],
    ]
    assert (await store.get_campaign(legacy["id"]))["status"] == "paused"
    assert (
        await store.get_campaign(legacy_consent["id"])
    )["status"] == "paused"
    assert (await store.get_campaign(rewritten["id"]))["status"] == "paused"
    leads = await store.list_leads(legacy["id"])
    assert [(lead["state"], lead["phone_number"]) for lead in leads["leads"]] == [
        ("pending", "1001")
    ]
    assert [campaign["id"] for campaign in await store.list_running_campaigns()] == [
        same_origin_lookalike["id"],
        third_party["id"],
        current["id"],
    ]


@pytest.mark.asyncio
async def test_scheduler_poll_rereads_before_pausing_a_repaired_campaign(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL", "https://ava.example.invalid/voice"
    )
    import src.core.outbound_store as outbound_store

    db_path = str(tmp_path / "call_history.db")
    store = outbound_store.OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Repair during poll",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/voice/prompt.ulaw?signature="
                + "a" * 64
            ),
        }
    )
    current_uri = (
        "sound:https://ava.example.invalid/voice/"
        + "b" * 64
        + "/prompt.ulaw?signature="
        + "c" * 64
    )
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )

    classify = outbound_store._campaign_uses_legacy_ava_http_media
    first_classification = True

    def repair_before_write_lock(row):
        nonlocal first_classification
        if first_classification:
            first_classification = False
            with sqlite3.connect(db_path) as conn:
                conn.execute(
                    "UPDATE outbound_campaigns SET voicemail_drop_media_uri=?, "
                    "status='running' WHERE id=?",
                    (current_uri, campaign["id"]),
                )
            return True
        return classify(row)

    monkeypatch.setattr(
        outbound_store,
        "_campaign_uses_legacy_ava_http_media",
        repair_before_write_lock,
    )

    running = await store.list_running_campaigns()

    assert [row["id"] for row in running] == [campaign["id"]]
    saved = await store.get_campaign(campaign["id"])
    assert saved["status"] == "running"
    assert saved["voicemail_drop_media_uri"] == current_uri


@pytest.mark.asyncio
async def test_scheduler_rechecks_campaign_media_in_the_leasing_transaction(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL", "https://ava.example.invalid/voice"
    )

    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Lease recheck",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/voice/"
                + "b" * 64
                + "/prompt.ulaw?signature="
                + "c" * 64
            ),
        }
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )

    assert [row["id"] for row in await store.list_running_campaigns()] == [
        campaign["id"]
    ]

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET voicemail_drop_media_uri=? WHERE id=?",
            (
                "sound:https://ava.example.invalid/voice/prompt.ulaw?signature="
                + "d" * 64,
                campaign["id"],
            ),
        )

    assert await store.lease_pending_leads(campaign["id"], limit=1) == []
    assert (await store.get_campaign(campaign["id"]))["status"] == "paused"
    leads = await store.list_leads(campaign["id"])
    assert [lead["state"] for lead in leads["leads"]] == ["pending"]


@pytest.mark.asyncio
async def test_lease_binds_the_current_campaign_snapshot_after_restart(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL", "https://ava.example.invalid/voice"
    )
    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Lease snapshot",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/voice/"
                + "a" * 64
                + "/prompt.ulaw?signature="
                + "b" * 64
            ),
        }
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    listed = None
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )
    listed = (await store.list_running_campaigns())[0]
    replacement_uri = (
        "sound:https://ava.example.invalid/voice/"
        + "c" * 64
        + "/prompt.ulaw?signature="
        + "d" * 64
    )
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='paused', "
            "voicemail_drop_media_uri=? WHERE id=?",
            (replacement_uri, campaign["id"]),
        )
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )

    leased = await store.lease_pending_leads(campaign["id"], limit=1)

    assert listed["voicemail_drop_media_uri"] != replacement_uri
    assert leased[0]["_campaign_snapshot"]["voicemail_drop_media_uri"] == replacement_uri


@pytest.mark.asyncio
async def test_mark_dialing_rejects_a_campaign_changed_after_lease(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL", "https://ava.example.invalid/voice"
    )
    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Lease generation",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/voice/"
                + "a" * 64
                + "/prompt.ulaw?signature="
                + "b" * 64
            ),
        }
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )

    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    leased_campaign = lead["_campaign_snapshot"]
    attempt_id = await store.create_attempt(campaign["id"], lead["id"])
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running', "
            "updated_at_utc='new-generation', voicemail_drop_media_uri=? "
            "WHERE id=?",
            (
                "sound:https://ava.example.invalid/voice/"
                + "c" * 64
                + "/prompt.ulaw?signature="
                + "d" * 64,
                campaign["id"],
            ),
        )

    assert not await store.mark_lead_dialing(
        lead["id"],
        attempt_id=attempt_id,
        expected_campaign=leased_campaign,
    )
    saved = (await store.list_leads(campaign["id"]))["leads"][0]
    assert saved["state"] == "leased"


@pytest.mark.asyncio
async def test_release_exact_undialed_lease_closes_its_attempt(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign(
        {"name": "Release exact lease", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt_id = await store.create_attempt(campaign["id"], lead["id"])

    released = await store.release_leased_lead(
        lead["id"],
        expected_lease_updated_at=lead["updated_at_utc"],
        expected_lease_token=lead["lease_token"],
        attempt_id=attempt_id,
        reason="fixture admission changed",
    )

    assert released
    saved = (await store.list_leads(campaign["id"]))["leads"][0]
    assert saved["state"] == "pending"
    attempt = (await store.list_attempts(campaign["id"]))["attempts"][0]
    assert attempt["outcome"] == "canceled"
    assert attempt["error_message"] == "fixture admission changed"
    assert attempt["ended_at_utc"] is not None


@pytest.mark.asyncio
async def test_stale_lease_generation_cannot_release_its_successor(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign(
        {"name": "Lease successor", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    await store.set_campaign_status(campaign["id"], "running")
    first = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    first_attempt = await store.create_attempt(campaign["id"], first["id"])
    assert await store.release_leased_lead(
        first["id"],
        expected_lease_token=first["lease_token"],
        attempt_id=first_attempt,
    )

    second = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    second_attempt = await store.create_attempt(campaign["id"], second["id"])
    assert not await store.release_leased_lead(
        first["id"],
        expected_lease_token=first["lease_token"],
        attempt_id=first_attempt,
    )

    saved = (await store.list_leads(campaign["id"]))["leads"][0]
    assert saved["state"] == "leased"
    attempts = {
        item["id"]: item
        for item in (await store.list_attempts(campaign["id"]))["attempts"]
    }
    assert attempts[second_attempt]["ended_at_utc"] is None


@pytest.mark.asyncio
async def test_mark_dialing_rejects_an_expired_lease(tmp_path, monkeypatch):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {"name": "Expired lease", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    campaign = await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt_id = await store.create_attempt(campaign["id"], lead["id"])
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_leads SET leased_until_utc=? WHERE id=?",
            ("2000-01-01T00:00:00+00:00", lead["id"]),
        )

    assert not await store.mark_lead_dialing(
        lead["id"],
        attempt_id=attempt_id,
        expected_campaign=campaign,
        expected_lease_updated_at=lead["updated_at_utc"],
        expected_lease_token=lead["lease_token"],
    )
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "leased"


@pytest.mark.asyncio
async def test_lease_token_survives_a_csv_metadata_update_for_release(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign(
        {"name": "Metadata update", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(
        campaign["id"], b"name,phone_number\nBefore,1001\n"
    )
    await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    await store.import_leads_csv(
        campaign["id"],
        b"name,phone_number\nAfter,1001\n",
        skip_existing=False,
    )

    assert await store.release_leased_lead(
        lead["id"], expected_lease_token=lead["lease_token"]
    )
    saved = (await store.list_leads(campaign["id"]))["leads"][0]
    assert saved["name"] == "After"
    assert saved["state"] == "pending"


@pytest.mark.asyncio
async def test_csv_agent_change_rejects_old_attempt_and_releases_its_lease(tmp_path, monkeypatch):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign({"name": "Agent revision", "voicemail_drop_enabled": False})
    await store.import_leads_csv(campaign["id"], b"phone_number,agent\n1001,sales\n", known_agents=["sales", "support"])
    campaign = await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt = await store.create_attempt(
        campaign["id"], lead["id"], context="sales", expected_campaign=campaign,
        expected_lease_token=lead["lease_token"], expected_lease_updated_at=lead["updated_at_utc"],
    )
    assert attempt is not None
    await store.import_leads_csv(campaign["id"], b"phone_number,agent\n1001,support\n", skip_existing=False, known_agents=["sales", "support"])

    assert not await store.mark_lead_dialing(
        lead["id"], attempt_id=attempt, expected_campaign=campaign,
        expected_lease_token=lead["lease_token"], expected_lease_updated_at=lead["updated_at_utc"],
    )
    assert await store.release_leased_lead(lead["id"], expected_lease_token=lead["lease_token"], attempt_id=attempt)
    assert await store.get_active_attempt_runtime_context(attempt) is None
    current = (await store.list_leads(campaign["id"]))["leads"][0]
    assert current["state"] == "pending"
    assert current["context_override"] == "support"
    assert current["attempt_count"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("successor_dialing", [False, True])
async def test_superseded_undialed_attempt_closes_without_changing_successor(tmp_path, monkeypatch, successor_dialing):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign({"name": "Expired ownership", "voicemail_drop_enabled": False})
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    campaign = await store.set_campaign_status(campaign["id"], "running")
    first = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    first_attempt = await store.create_attempt(campaign["id"], first["id"], expected_lease_token=first["lease_token"])
    # Model a persisted successor from an older worker. The corrected scheduler
    # must no longer create this state by stealing an attempt-owned expired lease.
    successor_at = datetime.fromisoformat(first["updated_at_utc"]) + timedelta(microseconds=1)
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_leads SET lease_token=?, leased_until_utc=?, updated_at_utc=? WHERE id=?",
            ("legacy-successor-generation", (successor_at + timedelta(seconds=60)).isoformat(), successor_at.isoformat(), first["id"]),
        )
    second = (await store.list_leads(campaign["id"]))["leads"][0]
    second_attempt = await store.create_attempt(campaign["id"], second["id"], expected_lease_token=second["lease_token"])
    if successor_dialing:
        assert await store.mark_lead_dialing(second["id"], attempt_id=second_attempt, expected_lease_token=second["lease_token"])
    before = (await store.list_leads(campaign["id"]))["leads"][0]

    assert not await store.release_leased_lead(first["id"], expected_lease_token=first["lease_token"], attempt_id=first_attempt)
    assert await store.get_active_attempt_runtime_context(first_attempt) is None
    assert await store.get_active_attempt_runtime_context(second_attempt) is not None
    after = (await store.list_leads(campaign["id"]))["leads"][0]
    assert after == before
    attempts = {item["id"]: item for item in (await store.list_attempts(campaign["id"]))["attempts"]}
    assert attempts[first_attempt]["outcome"] == "canceled"
    assert attempts[second_attempt]["ended_at_utc"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["create", "dial"])
@pytest.mark.parametrize("boundary", ["absolute", "daily"])
async def test_window_is_rechecked_after_admission_lock(tmp_path, monkeypatch, operation, boundary):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core import outbound_store

    clock = [datetime(2026, 12, 6, 12, 0, 59, tzinfo=timezone.utc)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0].astimezone(tz) if tz is not None else clock[0].replace(tzinfo=None)

    monkeypatch.setattr(outbound_store, "datetime", Clock)
    store = outbound_store.OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign({
        "name": "Window closes at admission", "voicemail_drop_enabled": False,
        "run_end_at_utc": clock[0].isoformat() if boundary == "absolute" else None,
        "daily_window_start_local": "00:00", "daily_window_end_local": "12:00" if boundary == "daily" else "00:00",
    })
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    campaign = await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt = None
    if operation == "dial":
        attempt = await store.create_attempt(campaign["id"], lead["id"], expected_lease_token=lead["lease_token"])
        assert attempt is not None
    connection = store._get_connection

    class WindowClosingConnection:
        def __init__(self, inner):
            self.inner = inner

        def __getattr__(self, name):
            return getattr(self.inner, name)

        def execute(self, sql, *args):
            result = self.inner.execute(sql, *args)
            if sql == "BEGIN IMMEDIATE":
                clock[0] = datetime(2026, 12, 6, 12, 1, tzinfo=timezone.utc)
            return result

    monkeypatch.setattr(store, "_get_connection", lambda: WindowClosingConnection(connection()))
    if operation == "create":
        assert await store.create_attempt(campaign["id"], lead["id"], expected_campaign=campaign, expected_lease_token=lead["lease_token"]) is None
    else:
        assert not await store.mark_lead_dialing(lead["id"], attempt_id=attempt, expected_campaign=campaign, expected_lease_token=lead["lease_token"])
    assert await store.release_leased_lead(lead["id"], expected_lease_token=lead["lease_token"], attempt_id=attempt)
    current = (await store.list_leads(campaign["id"]))["leads"][0]
    assert current["state"] == "pending"
    assert current["attempt_count"] == 0
    if attempt is not None:
        assert await store.get_active_attempt_runtime_context(attempt) is None


@pytest.mark.asyncio
async def test_running_campaign_is_checked_without_an_expected_snapshot(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign(
        {"name": "Campaign gate", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    campaign = await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    await store.set_campaign_status(campaign["id"], "paused")

    assert not await store.mark_lead_dialing(
        lead["id"],
        expected_lease_updated_at=lead["updated_at_utc"],
        expected_lease_token=lead["lease_token"],
    )


@pytest.mark.asyncio
async def test_release_after_dialing_does_not_cancel_the_active_attempt(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign(
        {"name": "Dial handoff", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    campaign = await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt = await store.create_attempt(
        campaign["id"],
        lead["id"],
        expected_campaign=campaign,
        expected_lease_token=lead["lease_token"],
    )
    assert attempt is not None
    assert await store.mark_lead_dialing(
        lead["id"],
        attempt_id=attempt,
        expected_campaign=campaign,
        expected_lease_token=lead["lease_token"],
    )

    assert not await store.release_leased_lead(
        lead["id"],
        expected_lease_token=lead["lease_token"],
        attempt_id=attempt,
    )
    saved_lead = (await store.list_leads(campaign["id"]))["leads"][0]
    saved_attempt = (await store.list_attempts(campaign["id"]))["attempts"][0]
    assert saved_lead["state"] == "dialing"
    assert saved_attempt["ended_at_utc"] is None
    assert saved_attempt["outcome"] is None


@pytest.mark.asyncio
async def test_guarded_attempt_creation_rejects_a_successor_lease(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {"name": "Attempt lease gate", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    campaign = await store.set_campaign_status(campaign["id"], "running")
    first = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_leads SET leased_until_utc=? WHERE id=?",
            ("2000-01-01T00:00:00+00:00", first["id"]),
        )
    second = (await store.lease_pending_leads(campaign["id"], limit=1))[0]

    attempt = await store.create_attempt(
        campaign["id"],
        first["id"],
        expected_campaign=campaign,
        expected_lease_updated_at=first["updated_at_utc"],
        expected_lease_token=first["lease_token"],
    )

    assert attempt is None
    assert (await store.list_attempts(campaign["id"]))["total"] == 0
    current = (await store.list_leads(campaign["id"]))["leads"][0]
    assert current["lease_token"] == second["lease_token"]


@pytest.mark.asyncio
async def test_stop_with_cancellation_cancels_pending_and_leased_leads(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign(
        {"name": "Stop cancellation", "voicemail_drop_enabled": False}
    )
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n1002\n")
    await store.set_campaign_status(campaign["id"], "running")
    leased = (await store.lease_pending_leads(campaign["id"], limit=1))[0]

    await store.set_campaign_status(
        campaign["id"], "stopped", cancel_pending=True
    )

    leads = (await store.list_leads(campaign["id"]))["leads"]
    assert {lead["state"] for lead in leads} == {"canceled"}
    saved_lease = next(lead for lead in leads if lead["id"] == leased["id"])
    assert saved_lease["leased_until_utc"] is None
    assert saved_lease["lease_token"] is None


@pytest.mark.asyncio
async def test_current_media_scheduler_poll_remains_read_only(tmp_path, monkeypatch):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL", "https://ava.example.invalid/voice"
    )

    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Read-only scheduler poll",
            "voicemail_drop_enabled": True,
            "voicemail_drop_media_uri": (
                "sound:https://ava.example.invalid/voice/"
                + "b" * 64
                + "/prompt.ulaw?signature="
                + "c" * 64
            ),
        }
    )
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )

    statements = []
    original_connection = store._get_connection

    def observed_connection():
        connection = original_connection()
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(store, "_get_connection", observed_connection)

    assert [row["id"] for row in await store.list_running_campaigns()] == [
        campaign["id"]
    ]
    assert not any(
        statement.strip().upper().startswith("BEGIN IMMEDIATE")
        for statement in statements
    )
    assert not any(
        statement.lstrip().upper().startswith(("INSERT ", "UPDATE ", "DELETE "))
        for statement in statements
    )


def test_legacy_ava_media_requires_configured_origin(monkeypatch):
    from src.core.outbound_store import _is_legacy_ava_http_media_uri

    monkeypatch.delenv("AAVA_PBX_MEDIA_BASE_URL", raising=False)
    assert not _is_legacy_ava_http_media_uri(
        "sound:https://ava.example.invalid/api/pbx-media/prompt.ulaw"
        "?signature=" + "a" * 64
    )
    assert not _is_legacy_ava_http_media_uri(
        "sound:https://ava.example.invalid/unrelated/prompt.ulaw"
        "?signature=" + "a" * 64
    )

    monkeypatch.setenv("AAVA_REMOTE_MEDIA_MODE", "http")
    monkeypatch.setenv(
        "AAVA_PBX_MEDIA_BASE_URL", "https://ava.example.invalid/voice"
    )
    assert _is_legacy_ava_http_media_uri(
        "sound:https://ava.example.invalid/voice/prompt.ulaw"
        "?signature=" + "a" * 64
    )
    assert _is_legacy_ava_http_media_uri(
        "sound:https://ava.example.invalid/api/pbx-media/prompt.ulaw"
        "?signature=" + "a" * 64
    )
    assert not _is_legacy_ava_http_media_uri(
        "sound:https://ava.example.invalid/VOICE/prompt.ulaw"
        "?signature=" + "a" * 64
    )
    for path in ("/voice//prompt.ulaw", "/voice/prompt.ulaw/", "/voice//prompt.ulaw/"):
        assert not _is_legacy_ava_http_media_uri(
            "sound:https://ava.example.invalid" + path + "?signature=" + "a" * 64
        )

    monkeypatch.setenv("AAVA_PBX_MEDIA_BASE_URL", "https://ava.example.invalid/")
    assert _is_legacy_ava_http_media_uri(
        "sound:https://ava.example.invalid/api/pbx-media/prompt.ulaw"
        "?signature=" + "a" * 64
    )


@pytest.mark.asyncio
async def test_outbound_store_recovers_active_attempt_lead_context(tmp_path, monkeypatch):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")

    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Restart Recovery",
            "timezone": "UTC",
            "default_context": "sales",
        }
    )
    imported = await store.import_leads_csv(
        campaign["id"],
        (
            'name,phone_number,agent,custom_vars\n'
            'Alice,+15551230021,sales,"{\"\"task\"\":\"\"confirm\"\"}"\n'
        ).encode("utf-8"),
        known_agents=["sales"],
    )
    assert imported["accepted"] == 1
    lead = (await store.list_leads(campaign["id"]))["leads"][0]
    attempt_id = await store.create_attempt(
        campaign["id"],
        lead["id"],
        context="sales",
        provider="deepgram",
    )

    recovered = await store.get_active_attempt_runtime_context(attempt_id)

    from src.core.outbound_config import campaign_media_revision
    from src.core.outbound_store import lead_call_revision
    assert recovered == {
        "lead_revision": lead_call_revision(lead),
        "lead_revision_valid": True,
        "context_override": "sales",
        "agent_routing_method": "ai_agent",
        "lead_timezone": "UTC",
        "caller_id_override": None,
        "media_revision": campaign_media_revision(campaign),
        "attempt_id": attempt_id,
        "campaign_id": campaign["id"],
        "lead_id": lead["id"],
        "context": "sales",
        "provider": "deepgram",
        "channel_id": None,
        "phone_number": "+15551230021",
        "lead_name": "Alice",
        "custom_vars_valid": True,
        "custom_vars": {"task": "confirm"},
        "routing_method": "ai_agent",
        "routing_valid": True,
    }

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_leads SET custom_vars_json='not-json' WHERE id=?",
            (lead["id"],),
        )
        conn.commit()
    invalid = await store.get_active_attempt_runtime_context(attempt_id)
    assert invalid is not None
    assert invalid["lead_id"] == lead["id"]
    assert invalid["custom_vars"] == {}
    assert invalid["custom_vars_valid"] is False

    await store.finish_attempt(attempt_id, outcome="error")
    assert await store.get_active_attempt_runtime_context(attempt_id) is None


@pytest.mark.asyncio
async def test_outbound_store_runtime_context_preserves_campaign_vs_lead_routing_method(tmp_path, monkeypatch):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")

    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Canonical Agent Campaign",
            "timezone": "UTC",
            "default_context": "sales",
            "agent_routing_method": "ai_agent",
        }
    )
    imported = await store.import_leads_csv(
        campaign["id"],
        (
            "name,phone_number,context\n"
            "NoOverride,+15551230031,\n"
            "LegacyOverride,+15551230032,Sales East Team\n"
        ).encode("utf-8"),
        known_agents=["sales"],
        known_contexts=["sales", "Sales East Team"],
    )
    assert imported["accepted"] == 2
    leads = {
        lead["phone_number"]: lead
        for lead in (await store.list_leads(campaign["id"]))["leads"]
    }
    no_override_lead = leads["+15551230031"]
    legacy_override_lead = leads["+15551230032"]

    # Simulate a lead migrated with legacy ai_context default and no context_override:
    # recovery must honor the campaign's ai_agent routing method.
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_leads SET context_override=NULL, agent_routing_method='ai_context' WHERE id=?",
            (no_override_lead["id"],),
        )
        conn.commit()

    attempt_campaign = await store.create_attempt(
        campaign["id"], no_override_lead["id"], context="sales"
    )
    attempt_lead = await store.create_attempt(
        campaign["id"], legacy_override_lead["id"], context="Sales East Team"
    )

    recovered_campaign = await store.get_active_attempt_runtime_context(attempt_campaign)
    recovered_lead = await store.get_active_attempt_runtime_context(attempt_lead)

    assert recovered_campaign is not None
    assert recovered_campaign["routing_method"] == "ai_agent"
    assert recovered_lead is not None
    assert recovered_lead["routing_method"] == "ai_context"


@pytest.mark.asyncio
async def test_outbound_store_prefers_agent_csv_header_and_accepts_context_alias(tmp_path, monkeypatch):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")

    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "call_history.db"))
    campaign = await store.create_campaign(
        {
            "name": "Agent Routing Campaign",
            "timezone": "UTC",
            "daily_window_start_local": "09:00",
            "daily_window_end_local": "17:00",
            "default_context": "sales",
        }
    )

    preferred = await store.import_leads_csv(
        campaign["id"],
        b"phone_number,agent\n+15551230011,support\n",
        known_agents=["sales", "support"],
    )
    compatible = await store.import_leads_csv(
        campaign["id"],
        b"phone_number,context\n+15551230012,sales\n",
        known_agents=["sales", "support"],
    )
    compatible_display_name = await store.import_leads_csv(
        campaign["id"],
        b"phone_number,context\n+15551230015,Sales East Team\n",
        known_agents=["sales", "support"],
        known_contexts=["sales", "support", "Sales East Team"],
    )
    conflicting = await store.import_leads_csv(
        campaign["id"],
        b"phone_number,agent,context\n+15551230014,support,sales\n",
        known_agents=["sales", "support"],
    )
    unknown = await store.import_leads_csv(
        campaign["id"],
        b"phone_number,agent\n+15551230013,missing-agent\n",
        known_agents=["sales", "support"],
    )

    assert preferred["accepted"] == 1
    assert compatible["accepted"] == 1
    assert compatible_display_name["accepted"] == 1
    assert conflicting["accepted"] == 1
    assert unknown["accepted"] == 1
    assert "Unknown Agent slug" in unknown["warnings"][0]["warning_reason"]

    leads = await store.list_leads(campaign["id"], page=1, page_size=50)
    agents_by_phone = {lead["phone_number"]: lead["context_override"] for lead in leads["leads"]}
    routing_by_phone = {
        lead["phone_number"]: lead["agent_routing_method"] for lead in leads["leads"]
    }
    assert agents_by_phone["+15551230011"] == "support"
    assert agents_by_phone["+15551230012"] == "sales"
    assert agents_by_phone["+15551230015"] == "Sales East Team"
    assert agents_by_phone["+15551230013"] == "sales"
    assert agents_by_phone["+15551230014"] == "support"
    assert routing_by_phone["+15551230011"] == "ai_agent"
    assert routing_by_phone["+15551230012"] == "ai_context"
    assert routing_by_phone["+15551230015"] == "ai_context"
    assert routing_by_phone["+15551230013"] == "ai_agent"
    assert routing_by_phone["+15551230014"] == "ai_agent"


@pytest.mark.asyncio
async def test_empty_agent_set_rejects_unknown_and_campaign_edits_preserve_legacy_routing(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")

    from src.core.outbound_store import OutboundStore

    db_path = str(tmp_path / "call_history.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Legacy campaign",
            "timezone": "UTC",
            "default_context": "legacy_sales",
        }
    )
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET agent_routing_method='ai_context' WHERE id=?",
            (campaign["id"],),
        )
        conn.commit()

    imported = await store.import_leads_csv(
        campaign["id"],
        b"phone_number,agent\n+15551230016,missing-agent\n",
        known_agents=[],
        known_contexts=[],
    )
    assert "Unknown Agent slug" in imported["warnings"][0]["warning_reason"]

    unchanged_selector = await store.update_campaign(
        campaign["id"],
        {"name": "Renamed", "default_context": "legacy_sales"},
    )
    assert unchanged_selector["agent_routing_method"] == "ai_context"

    canonical_selector = await store.update_campaign(
        campaign["id"],
        {"default_context": "sales"},
    )
    assert canonical_selector["agent_routing_method"] == "ai_agent"


def test_legacy_agent_selector_rejects_unicode_controls():
    from src.core.outbound_store import _is_safe_legacy_agent_selector

    assert _is_safe_legacy_agent_selector("Ventes – Montréal")
    assert not _is_safe_legacy_agent_selector("Sales\u0085Team")


def test_outbound_schema_migration_marks_existing_selectors_as_ai_context(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")

    from src.core.outbound_store import OutboundStore

    store = OutboundStore(db_path=str(tmp_path / "current.db"))
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE outbound_campaigns (id TEXT PRIMARY KEY)")
        conn.execute("CREATE TABLE outbound_leads (id TEXT PRIMARY KEY)")
        conn.execute("CREATE TABLE outbound_attempts (id TEXT PRIMARY KEY)")
        store._ensure_schema_sync(conn)
        conn.execute("INSERT INTO outbound_campaigns (id) VALUES ('legacy-campaign')")
        conn.execute("INSERT INTO outbound_leads (id) VALUES ('legacy-lead')")

        campaign_method = conn.execute(
            "SELECT agent_routing_method FROM outbound_campaigns"
        ).fetchone()[0]
        lead_method = conn.execute(
            "SELECT agent_routing_method FROM outbound_leads"
        ).fetchone()[0]
    finally:
        conn.close()

    assert campaign_method == "ai_context"
    assert lead_method == "ai_context"


def test_outbound_store_disables_if_required_lease_migration_is_missing(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    from src.core.outbound_store import OutboundStore

    monkeypatch.setattr(
        OutboundStore,
        "_CREATE_TABLES_SQL",
        ["CREATE TABLE IF NOT EXISTS outbound_leads (id TEXT PRIMARY KEY)"],
    )
    monkeypatch.setattr(
        OutboundStore,
        "_ensure_schema_sync",
        lambda _self, _conn: None,
    )

    store = OutboundStore(db_path=str(tmp_path / "missing-migration.db"))

    assert not store._enabled
    assert not store._initialized


@pytest.mark.asyncio
@pytest.mark.parametrize("cleared", ["", "  ", None])
async def test_running_voicemail_edits_preserve_valid_merged_recording(tmp_path, monkeypatch, cleared):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    campaign = await store.create_campaign({"name": "Synthetic", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.set_campaign_status(cid, "running")
    with pytest.raises(ValueError, match="Voicemail drop is enabled"):
        await store.update_campaign(cid, {"voicemail_drop_enabled": True})
    assert (await store.get_campaign(cid))["voicemail_drop_enabled"] == 0
    changed = await store.update_campaign(cid, {"voicemail_drop_enabled": True, "voicemail_drop_media_uri": "sound:fixture"})
    assert changed["status"] == "paused"
    await store.set_campaign_status(cid, "running")
    # An omitted URI inherits the saved recording; unrelated edits remain possible.
    saved = await store.update_campaign(cid, {"voicemail_drop_enabled": True, "name": "Renamed"})
    assert saved["voicemail_drop_media_uri"] == "sound:fixture"
    with pytest.raises(ValueError, match="Voicemail drop is enabled"):
        await store.update_campaign(cid, {"voicemail_drop_media_uri": cleared})
    assert (await store.get_campaign(cid))["voicemail_drop_media_uri"] == "sound:fixture"
    saved = await store.update_campaign(cid, {"voicemail_drop_enabled": False, "voicemail_drop_media_uri": cleared})
    assert saved["voicemail_drop_enabled"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["draft", "paused"])
async def test_incomplete_voicemail_setup_remains_editable_but_cannot_start(tmp_path, monkeypatch, status):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    campaign = await store.create_campaign({"name": "Setup", "voicemail_drop_enabled": False})
    cid = campaign["id"]
    await store.set_campaign_status(cid, status)
    await store.update_campaign(cid, {"voicemail_drop_enabled": True, "voicemail_drop_media_uri": ""})
    await store.update_campaign(cid, {"name": "Finish recording later"})
    with pytest.raises(ValueError, match="Voicemail drop is enabled"):
        await store.set_campaign_status(cid, "running")
    assert (await store.get_campaign(cid))["status"] == status
    await store.update_campaign(cid, {"voicemail_drop_media_uri": "sound:fixture"})
    assert (await store.set_campaign_status(cid, "running"))["status"] == "running"


@pytest.mark.asyncio
@pytest.mark.parametrize("edit", ["enable", "clear"])
async def test_start_and_patch_serialize_voicemail_invariant_across_store_instances(tmp_path, monkeypatch, edit):
    import asyncio
    import threading
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "history.db")
    starter, editor = OutboundStore(db_path=path), OutboundStore(db_path=path)
    campaign = await starter.create_campaign({
        "name": "Race", "voicemail_drop_enabled": edit == "clear",
        "voicemail_drop_media_uri": "sound:fixture" if edit == "clear" else "",
    })
    start_at_write, edit_at_transaction, release_start, timed_out = (threading.Event() for _ in range(4))
    original_start_connection, original_edit_connection = starter._get_connection, editor._get_connection

    def start_connection():
        conn = original_start_connection()
        def trace(sql):
            if sql.startswith("UPDATE outbound_campaigns SET status"):
                start_at_write.set()
                if not release_start.wait(5):
                    timed_out.set()
        conn.set_trace_callback(trace)
        return conn

    def edit_connection():
        conn = original_edit_connection()
        conn.set_trace_callback(lambda sql: edit_at_transaction.set() if sql.startswith("BEGIN") else None)
        return conn

    monkeypatch.setattr(starter, "_get_connection", start_connection)
    monkeypatch.setattr(editor, "_get_connection", edit_connection)
    start = asyncio.create_task(starter.set_campaign_status(campaign["id"], "running"))
    change = None
    try:
        assert await asyncio.to_thread(start_at_write.wait, 5)
        payload = {"voicemail_drop_enabled": True} if edit == "enable" else {"voicemail_drop_media_uri": ""}
        change = asyncio.create_task(editor.update_campaign(campaign["id"], payload))
        assert await asyncio.to_thread(edit_at_transaction.wait, 5)
    finally:
        release_start.set()
        results = await asyncio.gather(start, *([change] if change else []), return_exceptions=True)
    assert not timed_out.is_set()
    assert results[0]["status"] == "running"
    assert isinstance(results[1], ValueError)
    saved = await starter.get_campaign(campaign["id"])
    assert saved["voicemail_drop_enabled"] == int(edit == "clear")
    assert saved["voicemail_drop_media_uri"] == ("sound:fixture" if edit == "clear" else None)


async def _synthetic_dialed_attempt(store):
    campaign = await store.create_campaign({"name": "Synthetic recovery", "voicemail_drop_enabled": False})
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt = await store.create_attempt(campaign["id"], lead["id"])
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    await store.set_lead_state(lead["id"], state="amd_pending")
    return campaign, lead["id"], attempt


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["retry", "restart"])
@pytest.mark.parametrize("replacement", ["none", "recycled", "leased", "dialing", "new_attempt", "canceled", "failed"])
async def test_terminal_completion_never_overwrites_replacement_lead_generation(tmp_path, monkeypatch, path, replacement):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    db_path = str(tmp_path / "history.db")
    store = OutboundStore(db_path=db_path)
    campaign, lead_id, attempt = await _synthetic_dialed_attempt(store)
    await store.finish_attempt(attempt, outcome="machine_detected", only_if_unfinished=True)
    if replacement in ("recycled", "leased", "dialing", "new_attempt"):
        await store.recycle_lead(lead_id)
        if replacement != "recycled":
            await store.lease_pending_leads(campaign["id"], limit=1)
        if replacement == "dialing":
            assert await store.mark_lead_dialing(lead_id)
        if replacement == "new_attempt":
            newer = await store.create_attempt(campaign["id"], lead_id)
            assert await store.mark_lead_dialing(lead_id, attempt_id=newer)
            await store.set_lead_state(lead_id, state="amd_pending")
    elif replacement in ("canceled", "failed"):
        await store.set_lead_state(lead_id, state=replacement, last_outcome="operator decision")
    before = (await store.list_leads(campaign["id"]))["leads"][0]
    # A fresh owner represents restart; no recovery depends on surviving RAM.
    recovered = OutboundStore(db_path=db_path)
    if path == "restart":
        await recovered.cleanup_stale_attempts_and_leads()
    else:
        await recovered.set_lead_state(lead_id, state="completed", last_outcome="machine_detected", only_if_active=True, expected_attempt_id=attempt)
    after = (await recovered.list_leads(campaign["id"]))["leads"][0]
    if replacement == "none":
        assert after["state"] == "completed"
        assert after["last_outcome"] == "machine_detected"
    else:
        assert after["state"] == before["state"]
        assert after["last_outcome"] == before["last_outcome"]
        assert after["leased_until_utc"] == before["leased_until_utc"]
        assert after["last_attempt_at_utc"] == before["last_attempt_at_utc"]


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["voicemail_dropped", "machine_detected", "error"])
async def test_restart_repairs_partial_lead_write_from_latest_durable_terminal_result(tmp_path, monkeypatch, outcome):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "history.db")
    store = OutboundStore(db_path=path)
    campaign, lead, attempt = await _synthetic_dialed_attempt(store)
    await store.finish_attempt(attempt, outcome=outcome, amd_status="MACHINE", only_if_unfinished=True)
    terminal = (await store.list_attempts(campaign["id"]))["attempts"][0]
    # Replaying a possibly committed write must not change its terminal result/time.
    await store.finish_attempt(attempt, outcome="error", only_if_unfinished=True)
    assert (await store.list_attempts(campaign["id"]))["attempts"][0] == terminal
    fresh = OutboundStore(db_path=path)
    result = await fresh.cleanup_stale_attempts_and_leads()
    assert result["leads_repaired"] == 1
    saved = (await fresh.list_leads(campaign["id"]))["leads"][0]
    assert saved["state"] == ("failed" if outcome == "error" else "completed")
    assert saved["last_outcome"] == outcome
    assert (await fresh.list_attempts(campaign["id"]))["attempts"][0] == terminal
    assert (await fresh.cleanup_stale_attempts_and_leads())["leads_repaired"] == 0


@pytest.mark.asyncio
async def test_durable_stale_recovery_excludes_live_owned_attempts_and_newer_leases(tmp_path, monkeypatch):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    path = str(tmp_path / "history.db")
    store = OutboundStore(db_path=path)
    campaign, lead, attempt = await _synthetic_dialed_attempt(store)
    with sqlite3.connect(path) as conn:
        conn.execute("UPDATE outbound_attempts SET started_at_utc='2000-01-01T00:00:00+00:00' WHERE id=?", (attempt,))
        conn.execute("UPDATE outbound_leads SET last_attempt_at_utc='2000-01-01T00:00:00+00:00' WHERE id=?", (lead,))
    assert (await store.cleanup_stale_attempts_and_leads(exclude_attempt_ids=[attempt]))["attempts_closed"] == 0
    assert (await store.list_attempts(campaign["id"]))["attempts"][0]["ended_at_utc"] is None
    await store.recycle_lead(lead)
    await store.lease_pending_leads(campaign["id"], limit=1)
    await store.cleanup_stale_attempts_and_leads()
    assert (await store.list_attempts(campaign["id"]))["attempts"][0]["outcome"] == "error"
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "leased"


@pytest.mark.asyncio
async def test_completion_lead_guard_respects_an_already_different_terminal_result(tmp_path, monkeypatch):
    from src.core.outbound_store import OutboundStore

    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(db_path=str(tmp_path / "history.db"))
    campaign, lead, attempt = await _synthetic_dialed_attempt(store)
    await store.finish_attempt(attempt, outcome="error", only_if_unfinished=True)
    await store.set_lead_state(lead, state="completed", last_outcome="machine_detected", only_if_active=True, expected_attempt_id=attempt)
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "amd_pending"
    await store.cleanup_stale_attempts_and_leads()
    saved = (await store.list_leads(campaign["id"]))["leads"][0]
    assert saved["state"] == "failed"
    assert saved["last_outcome"] == "error"


async def _review_attempt_fixture(tmp_path, monkeypatch):
    from src.core.outbound_store import OutboundStore
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(str(tmp_path / "review.db"))
    campaign = await store.create_campaign({"name": "Review", "voicemail_drop_enabled": False, "default_context": "chosen", "agent_routing_method": "ai_agent", "daily_window_start_local": "00:00", "daily_window_end_local": "00:00"})
    await store.import_leads_csv(campaign["id"], b"phone_number\n1001\n")
    await store.set_campaign_status(campaign["id"], "running")
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt = await store.create_attempt(campaign["id"], lead["id"], context="chosen", routing_method="ai_agent")
    return store, campaign, lead, attempt


@pytest.mark.asyncio
async def test_attempt_routing_pair_survives_campaign_edit_and_restart(tmp_path, monkeypatch):
    from src.core.outbound_store import OutboundStore
    store, campaign, lead, attempt = await _review_attempt_fixture(tmp_path, monkeypatch)
    await store.update_campaign(campaign["id"], {"default_context": "Other", "agent_routing_method": "ai_context"})
    recovered = await OutboundStore(store._db_path).get_active_attempt_runtime_context(attempt)
    assert (recovered["context"], recovered["routing_method"]) == ("chosen", "ai_agent")
    with sqlite3.connect(store._db_path) as conn:
        conn.execute("UPDATE outbound_attempts SET routing_method=NULL WHERE id=?", (attempt,))
    recovered = await OutboundStore(store._db_path).get_active_attempt_runtime_context(attempt)
    assert recovered["routing_valid"] is False
    assert recovered["routing_method"] is None


@pytest.mark.asyncio
async def test_reimport_changed_revision_releases_exact_token_lease(tmp_path, monkeypatch):
    store, campaign, lead, attempt = await _review_attempt_fixture(tmp_path, monkeypatch)
    await store.import_leads_csv(campaign["id"], b"phone_number,name\n1001,Edited\n", skip_existing=False)
    assert await store.release_leased_lead(lead["id"], attempt_id=attempt, expected_lease_token=lead["lease_token"], expected_lease_updated_at=lead["updated_at_utc"])
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "pending"
    assert await store.get_active_attempt_runtime_context(attempt) is None


@pytest.mark.asyncio
async def test_stale_attempt_closes_token_lease_after_lead_revision_changes(tmp_path, monkeypatch):
    store, campaign, lead, attempt = await _review_attempt_fixture(tmp_path, monkeypatch)
    with sqlite3.connect(store._db_path) as conn:
        conn.execute("UPDATE outbound_attempts SET started_at_utc='2000-01-01T00:00:00+00:00' WHERE id=?", (attempt,))
        conn.execute("UPDATE outbound_leads SET updated_at_utc='2026-12-06T12:00:01+00:00' WHERE id=?", (lead["id"],))
    result = await store.cleanup_stale_attempts_and_leads()
    assert result["attempts_closed"] == 1
    assert result["leads_failed"] == 1
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "failed"


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["consent_denied", "consent_timeout"])
async def test_restart_repairs_terminal_consent_lead_as_canceled(tmp_path, monkeypatch, outcome):
    from src.core.outbound_store import OutboundStore
    store, campaign, lead, attempt = await _review_attempt_fixture(tmp_path, monkeypatch)
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    await store.finish_attempt(attempt, outcome=outcome)
    result = await OutboundStore(store._db_path).cleanup_stale_attempts_and_leads()
    assert result["leads_repaired"] == 1
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "canceled"


@pytest.mark.asyncio
async def test_start_media_wait_does_not_hold_sqlite_writer_lock(tmp_path, monkeypatch):
    import asyncio
    import threading
    from src.core.outbound_store import OutboundStore
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    store = OutboundStore(str(tmp_path / "lock.db"))
    campaign = await store.create_campaign({"name": "Wait", "voicemail_drop_enabled": False})
    entered, release, cleaned = threading.Event(), threading.Event(), threading.Event()
    def prepare():
        entered.set()
        if not release.wait(2):
            raise ValueError("test deadline")
        return cleaned.set
    task = asyncio.create_task(store.set_campaign_status(campaign["id"], "running", pretransaction_guard=prepare))
    try:
        assert await asyncio.to_thread(entered.wait, 1)
        with sqlite3.connect(store._db_path, timeout=.05) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("UPDATE outbound_campaigns SET name='Concurrent edit' WHERE id=?", (campaign["id"],))
            conn.commit()
    finally:
        release.set()
        await asyncio.wait_for(task, 2)
    assert cleaned.is_set()


@pytest.mark.asyncio
async def test_token_owned_preparation_release_ignores_colliding_old_dial_timestamp(tmp_path, monkeypatch):
    store, campaign, lead, attempt = await _review_attempt_fixture(tmp_path, monkeypatch)
    with sqlite3.connect(store._db_path) as conn:
        conn.execute("UPDATE outbound_leads SET last_attempt_at_utc=(SELECT started_at_utc FROM outbound_attempts WHERE id=?) WHERE id=?", (attempt, lead["id"]))
    assert await store.release_leased_lead(lead["id"], attempt_id=attempt, expected_lease_token=lead["lease_token"])
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "pending"
    assert await store.get_active_attempt_runtime_context(attempt) is None


@pytest.mark.asyncio
async def test_terminal_recovery_does_not_override_newer_attempt_after_clock_rollback(tmp_path, monkeypatch):
    store, campaign, lead, attempt = await _review_attempt_fixture(tmp_path, monkeypatch)
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt)
    await store.finish_attempt(attempt, outcome="consent_denied")
    current = "later-insertion-after-clock-rollback"
    with sqlite3.connect(store._db_path) as conn:
        conn.execute("INSERT INTO outbound_attempts (id,campaign_id,lead_id,started_at_utc,context) VALUES (?,?,?,'2000-01-01T00:00:00+00:00','chosen')", (current, campaign["id"], lead["id"]))
    result = await store.cleanup_stale_attempts_and_leads(exclude_attempt_ids=[current])
    assert result["leads_repaired"] == 0
    assert (await store.list_leads(campaign["id"]))["leads"][0]["state"] == "dialing"
    assert await store.get_active_attempt_runtime_context(current) is not None
