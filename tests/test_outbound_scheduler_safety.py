import asyncio
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.core.outbound_config import campaign_media_revision
from src.core.models import CallSession
from src.core.session_store import SessionStore
from src.engine import Engine, _outbound_attempt_stale_seconds
from src.core.outbound_store import lead_call_revision
from src.tools.context import PreCallContext
from src.tools.http.generic_lookup import GenericHTTPLookupTool, HTTPLookupConfig


def _outbound_handoff_engine(outcome, presence):
    engine = Engine.__new__(Engine)
    engine._outbound_amd_context = "aava-outbound-amd"
    engine._outbound_awaiting_amd_channel_ids = set()
    engine._outbound_attempt_meta_by_attempt_id = {
        "attempt-1": {
            "attempt_id": "attempt-1",
            "campaign_id": "campaign-1",
            "lead_id": "lead-1",
            "context": "sales",
            "routing_method": "ai_agent",
        }
    }
    engine._outbound_attempt_meta_by_channel_id = {}
    engine._outbound_attempt_amd = {}
    engine._outbound_forced_hangup_tasks = {}
    engine._seen_outbound_channels = set()
    engine._set_outbound_agent_channel_vars = AsyncMock()
    variables = {}
    async def write(channel, variable, value):
        variables[variable] = str(value)
        return True
    async def read(method, resource, **kwargs):
        if resource.endswith("/variable"):
            return {"value": variables.get(kwargs.get("params", {}).get("variable"), "")}
        raise AssertionError("Handoff must not be followed by a channel presence probe")
    engine.ari_client = SimpleNamespace(
        set_channel_var=AsyncMock(side_effect=write),
        continue_in_dialplan=AsyncMock(return_value=outcome),
        send_command=AsyncMock(side_effect=read),
        hangup_channel=AsyncMock(return_value=True),
    )
    engine.outbound_store = SimpleNamespace(
        set_attempt_channel=AsyncMock(),
        set_lead_state=AsyncMock(),
        get_campaign=AsyncMock(
            return_value={
                "id": "campaign-1",
                "voicemail_drop_enabled": 1,
                "consent_enabled": 0,
            }
        ),
        finish_attempt=AsyncMock(),
    )
    engine._outbound_attempt_meta_by_attempt_id["attempt-1"]["media_revision"] = campaign_media_revision(engine.outbound_store.get_campaign.return_value)
    return engine


def _campaign(**overrides):
    campaign = {
        "id": "campaign-1",
        "timezone": "UTC",
        "daily_window_start_local": "09:00",
        "daily_window_end_local": "17:00",
        "run_start_at_utc": None,
        "run_end_at_utc": None,
    }
    campaign.update(overrides)
    return campaign


def _scheduler_engine(poll_campaign, leased_campaign):
    engine = Engine.__new__(Engine)
    engine._outbound_cleanup_stale_attempts = AsyncMock()
    engine._outbound_campaign_capacity = AsyncMock(return_value=(1, 0, 0))
    engine._outbound_maybe_mark_campaign_completed = AsyncMock(return_value=False)
    engine._outbound_last_dial_ts = {}
    engine._outbound_last_campaign_error_log_ts = {}
    engine._outbound_attempt_meta_by_attempt_id = {}
    engine._outbound_agent_selector = lambda *_args: ("default", "ai_context")
    engine.transport_orchestrator = SimpleNamespace(
        get_context_config=lambda *_args: None
    )
    engine.providers = {}
    engine._outbound_originate_attempt = AsyncMock()
    engine.outbound_store = SimpleNamespace(
        list_running_campaigns=AsyncMock(return_value=[poll_campaign]),
        lease_pending_leads=AsyncMock(
            return_value=[
                {
                    "id": "lead-1",
                    "phone_number": "+15551230001",
                    "updated_at_utc": "lease-lead-generation",
                    "lease_token": "lease-token-1",
                    "_campaign_snapshot": leased_campaign,
                }
            ]
        ),
        create_attempt=AsyncMock(return_value="attempt-1"),
        mark_lead_dialing=AsyncMock(return_value=True),
        release_leased_lead=AsyncMock(return_value=True),
        finish_attempt=AsyncMock(),
    )
    return engine


async def _run_one_scheduler_tick(engine, monkeypatch):
    sleeps = 0

    async def bounded_sleep(_seconds):
        nonlocal sleeps
        sleeps += 1
        if sleeps > 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        "src.engine.asyncio",
        SimpleNamespace(sleep=bounded_sleep, CancelledError=asyncio.CancelledError, create_task=asyncio.create_task, shield=asyncio.shield),
    )
    await engine._outbound_scheduler_loop()


def test_scheduled_outbound_metadata_populates_called_number_for_pre_call_lookup():
    session = SimpleNamespace(
        caller_number="6789",
        called_number="unknown",
        outbound_campaign_id=None,
        outbound_lead_id=None,
        outbound_attempt_id=None,
    )

    Engine._apply_outbound_session_metadata(
        session,
        {
            "AAVA_OUTBOUND_PHONE": "+15551234567",
            "AAVA_CAMPAIGN_ID": "campaign-1",
            "AAVA_LEAD_ID": "lead-1",
            "AAVA_ATTEMPT_ID": "attempt-1",
        },
    )

    assert session.caller_number == "+15551234567"
    assert session.called_number == "+15551234567"
    assert session.outbound_campaign_id == "campaign-1"
    assert session.outbound_lead_id == "lead-1"
    assert session.outbound_attempt_id == "attempt-1"

    context = PreCallContext(
        call_id="call-1",
        caller_number=session.caller_number,
        called_number=session.called_number,
        context_name="sales",
    )
    tool = GenericHTTPLookupTool(
        HTTPLookupConfig(
            name="customer_lookup",
            url="https://example.invalid/api/v1/customers?phone={called_number}",
        )
    )
    assert tool._substitute_variables(tool.config.url, context).endswith("phone=+15551234567")


def test_missing_outbound_phone_does_not_overwrite_existing_number_fields():
    session = SimpleNamespace(caller_number="existing-caller", called_number="existing-called")

    Engine._apply_outbound_session_metadata(session, {"AAVA_CAMPAIGN_ID": "campaign-1"})

    assert session.caller_number == "existing-caller"
    assert session.called_number == "existing-called"
    assert session.outbound_campaign_id == "campaign-1"


@pytest.mark.asyncio
async def test_outbound_agent_vars_prefer_ai_agent_and_keep_compatibility_alias():
    calls = []

    class _AriClient:
        async def set_channel_var(self, channel_id, name, value):
            calls.append((channel_id, name, value))

    engine = Engine.__new__(Engine)
    engine.ari_client = _AriClient()

    await engine._set_outbound_agent_channel_vars("channel-1", "sales")

    assert calls == [
        ("channel-1", "AI_AGENT", "sales"),
        ("channel-1", "AI_CONTEXT", "sales"),
    ]

    calls.clear()
    await engine._set_outbound_agent_channel_vars(
        "channel-2", "sales_east", "ai_context"
    )
    assert calls == [("channel-2", "AI_CONTEXT", "sales_east")]
    assert Engine._outbound_routing_channel_vars("sales", "ai_agent") == {
        "AI_AGENT": "sales",
        "AI_CONTEXT": "sales",
    }
    assert Engine._outbound_routing_channel_vars("sales_east", "ai_context") == {
        "AI_CONTEXT": "sales_east"
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("outcome", "presence", "guard_retained"),
    [
        (True, None, True),
        (False, None, False),
        (None, {"id": "channel-1", "state": "Up"}, True),
        (None, {"status": 404}, True),
        (None, {"status": 503}, True),
        (None, None, True),
    ],
)
async def test_outbound_amd_handoff_retains_ownership_when_indeterminate(
    outcome,
    presence,
    guard_retained,
):
    engine = _outbound_handoff_engine(outcome, presence)

    await engine._handle_outbound_answered(
        "channel-1",
        {"id": "channel-1"},
        ["outbound", "attempt-1"],
    )

    assert ("channel-1" in engine._outbound_awaiting_amd_channel_ids) is guard_retained
    assert all(c.args[1].endswith("/variable") for c in engine.ari_client.send_command.await_args_list)
    if guard_retained:
        engine.outbound_store.finish_attempt.assert_not_awaited()
        engine.ari_client.hangup_channel.assert_not_awaited()
    else:
        engine.outbound_store.finish_attempt.assert_awaited_once_with(
            "attempt-1",
            outcome="error",
            error_message="continueInDialplan failed",
            only_if_unfinished=True,
        )
        engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")


@pytest.mark.asyncio
async def test_outbound_amd_handoff_exceptions_retain_guard():
    engine = _outbound_handoff_engine(None, None)
    engine.ari_client.continue_in_dialplan.side_effect = RuntimeError(
        "continue response lost"
    )

    await engine._handle_outbound_answered(
        "channel-1",
        {"id": "channel-1"},
        ["outbound", "attempt-1"],
    )

    assert "channel-1" in engine._outbound_awaiting_amd_channel_ids
    assert all(c.args[1].endswith("/variable") for c in engine.ari_client.send_command.await_args_list)
    engine.outbound_store.finish_attempt.assert_not_awaited()
    engine.ari_client.hangup_channel.assert_not_awaited()


@pytest.mark.asyncio
async def test_outbound_channel_destroyed_releases_indeterminate_amd_guard():
    engine = Engine.__new__(Engine)
    engine._outbound_awaiting_amd_channel_ids = {"channel-1"}
    engine._outbound_attempt_meta_by_channel_id = {}

    await engine._handle_outbound_channel_destroyed(
        {"channel": {"id": "channel-1"}}
    )

    assert "channel-1" not in engine._outbound_awaiting_amd_channel_ids


def test_outbound_selector_preserves_legacy_rows_and_uses_agent_for_new_rows():
    legacy = Engine._outbound_agent_selector(
        {"default_context": "sales_east"},
        {},
    )
    canonical = Engine._outbound_agent_selector(
        {"default_context": "sales", "agent_routing_method": "ai_agent"},
        {
            "context_override": "support",
            "agent_routing_method": "ai_agent",
        },
    )

    assert legacy == ("sales_east", "ai_context")
    assert canonical == ("support", "ai_agent")


@pytest.mark.parametrize(
    "overrides",
    [
        {"timezone": "Not/A_Timezone"},
        {"daily_window_end_local": "24:00"},
        {"daily_window_end_local": "17:99"},
        {"run_start_at_utc": "not-a-timestamp"},
        {"run_end_at_utc": "not-a-timestamp"},
        {
            "run_start_at_utc": "2026-07-19T13:00:00Z",
            "run_end_at_utc": "2026-07-19T12:00:00Z",
        },
    ],
)
def test_campaign_window_rejects_invalid_configuration(overrides):
    engine = Engine.__new__(Engine)
    now = datetime(2026, 7, 19, 12, 0, tzinfo=timezone.utc)

    assert engine._outbound_campaign_in_window(_campaign(**overrides), now) is False


def test_campaign_window_fails_closed_on_unexpected_input():
    engine = Engine.__new__(Engine)
    now = datetime(2026, 7, 19, 12, 0, tzinfo=timezone.utc)

    assert engine._outbound_campaign_in_window(None, now) is False
    assert engine._outbound_campaign_in_window(_campaign(), now.replace(tzinfo=None)) is False


def test_campaign_window_normalizes_legacy_and_whitespace_values():
    engine = Engine.__new__(Engine)
    now = datetime(2026, 7, 19, 12, 0, tzinfo=timezone.utc)

    assert engine._outbound_campaign_in_window(
        _campaign(daily_window_start_local=" 9:00 ", daily_window_end_local=" 17:00 "),
        now,
    )


def test_invalid_daily_window_warning_is_rate_limited(monkeypatch):
    engine = Engine.__new__(Engine)
    now = datetime(2026, 7, 19, 12, 0, tzinfo=timezone.utc)
    warning_calls = []

    monkeypatch.setattr(
        "src.engine.logger.warning",
        lambda *args, **kwargs: warning_calls.append((args, kwargs)),
    )
    campaign = _campaign(daily_window_start_local="invalid")

    assert not engine._outbound_campaign_in_window(campaign, now)
    assert not engine._outbound_campaign_in_window(campaign, now)
    assert len(warning_calls) == 1
    assert warning_calls[0][1]["campaign_id"] == "campaign-1"


def test_campaign_window_preserves_valid_and_cross_midnight_behavior():
    engine = Engine.__new__(Engine)

    assert engine._outbound_campaign_in_window(
        _campaign(), datetime(2026, 7, 19, 12, 0, tzinfo=timezone.utc)
    )
    assert engine._outbound_campaign_in_window(
        _campaign(daily_window_start_local="22:00", daily_window_end_local="06:00"),
        datetime(2026, 7, 19, 23, 0, tzinfo=timezone.utc),
    )
    assert engine._outbound_campaign_in_window(
        _campaign(daily_window_start_local="00:00", daily_window_end_local="00:00"),
        datetime(2026, 7, 19, 23, 0, tzinfo=timezone.utc),
    )


def test_campaign_window_enforces_absolute_boundaries():
    engine = Engine.__new__(Engine)
    campaign = _campaign(
        daily_window_start_local="00:00",
        daily_window_end_local="00:00",
        run_start_at_utc="2026-07-19T10:00:00Z",
        run_end_at_utc="2026-07-19T14:00:00Z",
    )

    assert not engine._outbound_campaign_in_window(
        campaign, datetime(2026, 7, 19, 9, 59, tzinfo=timezone.utc)
    )
    assert engine._outbound_campaign_in_window(
        campaign, datetime(2026, 7, 19, 10, 0, tzinfo=timezone.utc)
    )
    assert engine._outbound_campaign_in_window(
        campaign, datetime(2026, 7, 19, 14, 0, tzinfo=timezone.utc)
    )
    assert not engine._outbound_campaign_in_window(
        campaign, datetime(2026, 7, 19, 14, 1, tzinfo=timezone.utc)
    )


@pytest.mark.asyncio
async def test_scheduler_uses_the_transactional_lease_campaign_snapshot(monkeypatch):
    poll_campaign = _campaign(
        status="running",
        daily_window_start_local="00:00",
        daily_window_end_local="00:00",
        updated_at_utc="poll-generation",
        max_concurrent=1,
        min_interval_seconds_between_calls=0,
        default_context="default",
        agent_routing_method="ai_context",
        consent_enabled=1,
        consent_media_uri="sound:poll-consent",
        consent_timeout_seconds=5,
    )
    leased_campaign = {
        **poll_campaign,
        "updated_at_utc": "lease-generation",
        "default_context": "leased-default",
        "consent_media_uri": "sound:leased-consent",
        "consent_timeout_seconds": 9,
    }
    engine = _scheduler_engine(poll_campaign, leased_campaign)

    engine._outbound_agent_selector = lambda campaign, lead: (campaign["default_context"], campaign["agent_routing_method"])
    await _run_one_scheduler_tick(engine, monkeypatch)

    engine.outbound_store.create_attempt.assert_awaited_once_with(
        "campaign-1",
        "lead-1",
        context="leased-default",
        routing_method="ai_context",
        provider=None,
        expected_campaign=leased_campaign,
        expected_lead_revision=lead_call_revision(engine.outbound_store.lease_pending_leads.return_value[0]),
        expected_lease_updated_at="lease-lead-generation",
        expected_lease_token="lease-token-1",
    )
    engine.outbound_store.mark_lead_dialing.assert_not_awaited()
    engine.outbound_store.release_leased_lead.assert_not_awaited()
    engine._outbound_originate_attempt.assert_awaited_once()
    assert engine._outbound_originate_attempt.await_args.args[0] == leased_campaign

    owner = engine._outbound_attempt_meta_by_attempt_id["attempt-1"]
    assert owner["media_revision"] == campaign_media_revision(leased_campaign)
    assert owner["media_revision"] != campaign_media_revision(poll_campaign)


@pytest.mark.asyncio
async def test_scheduler_rejects_a_lease_snapshot_outside_its_current_window(
    monkeypatch,
):
    poll_campaign = _campaign(
        status="running",
        daily_window_start_local="00:00",
        daily_window_end_local="00:00",
        max_concurrent=1,
        min_interval_seconds_between_calls=0,
        default_context="default",
        agent_routing_method="ai_context",
    )
    leased_campaign = {
        **poll_campaign,
        "run_end_at_utc": "2000-01-01T00:00:00Z",
    }
    engine = _scheduler_engine(poll_campaign, leased_campaign)

    await _run_one_scheduler_tick(engine, monkeypatch)

    engine.outbound_store.lease_pending_leads.assert_awaited_once()
    engine.outbound_store.create_attempt.assert_not_awaited()
    engine.outbound_store.mark_lead_dialing.assert_not_awaited()
    engine._outbound_originate_attempt.assert_not_awaited()
    engine.outbound_store.release_leased_lead.assert_awaited_once_with(
        "lead-1",
        expected_lease_token="lease-token-1",
        reason="Campaign calling window changed before dialing",
    )


@pytest.mark.asyncio
async def test_scheduler_rechecks_capacity_after_the_transactional_lease(
    monkeypatch,
):
    poll_campaign = _campaign(
        status="running",
        daily_window_start_local="00:00",
        daily_window_end_local="00:00",
        max_concurrent=1,
        min_interval_seconds_between_calls=0,
    )
    engine = _scheduler_engine(poll_campaign, dict(poll_campaign))
    engine._outbound_campaign_capacity = AsyncMock(
        side_effect=[(1, 0, 0), (0, 1, 0)]
    )

    await _run_one_scheduler_tick(engine, monkeypatch)

    engine.outbound_store.create_attempt.assert_not_awaited()
    engine._outbound_originate_attempt.assert_not_awaited()
    engine.outbound_store.release_leased_lead.assert_awaited_once_with(
        "lead-1",
        expected_lease_token="lease-token-1",
        reason="Campaign concurrency or pacing changed before dialing",
    )


@pytest.mark.asyncio
async def test_scheduler_rechecks_pacing_from_the_transactional_lease(
    monkeypatch,
):
    poll_campaign = _campaign(
        status="running",
        daily_window_start_local="00:00",
        daily_window_end_local="00:00",
        max_concurrent=1,
        min_interval_seconds_between_calls=0,
    )
    leased_campaign = {
        **poll_campaign,
        "min_interval_seconds_between_calls": 60,
    }
    engine = _scheduler_engine(poll_campaign, leased_campaign)
    engine._outbound_last_dial_ts["campaign-1"] = time.time()

    await _run_one_scheduler_tick(engine, monkeypatch)

    engine.outbound_store.create_attempt.assert_not_awaited()
    engine._outbound_originate_attempt.assert_not_awaited()
    engine.outbound_store.release_leased_lead.assert_awaited_once_with(
        "lead-1",
        expected_lease_token="lease-token-1",
        reason="Campaign concurrency or pacing changed before dialing",
    )


@pytest.mark.asyncio
async def test_scheduler_releases_lease_when_attempt_admission_is_rejected(
    monkeypatch,
):
    campaign = _campaign(
        status="running",
        daily_window_start_local="00:00",
        daily_window_end_local="00:00",
        max_concurrent=1,
        min_interval_seconds_between_calls=0,
    )
    engine = _scheduler_engine(campaign, dict(campaign))
    engine.outbound_store.create_attempt.return_value = None

    await _run_one_scheduler_tick(engine, monkeypatch)

    engine.outbound_store.mark_lead_dialing.assert_not_awaited()
    engine._outbound_originate_attempt.assert_not_awaited()
    engine.outbound_store.release_leased_lead.assert_awaited_once_with(
        "lead-1",
        expected_lease_token="lease-token-1",
        reason="Campaign or lease changed before attempt creation",
    )
    assert engine._outbound_attempt_meta_by_attempt_id == {}


def test_stale_attempt_timeout_uses_one_validated_default(monkeypatch):
    monkeypatch.delenv("AAVA_OUTBOUND_ATTEMPT_STALE_SECONDS", raising=False)
    assert _outbound_attempt_stale_seconds() == 120.0

    monkeypatch.setenv("AAVA_OUTBOUND_ATTEMPT_STALE_SECONDS", "45")
    assert _outbound_attempt_stale_seconds() == 45.0

    monkeypatch.setenv("AAVA_OUTBOUND_ATTEMPT_STALE_SECONDS", "1")
    assert _outbound_attempt_stale_seconds() == 10.0

    monkeypatch.setenv("AAVA_OUTBOUND_ATTEMPT_STALE_SECONDS", "invalid")
    assert _outbound_attempt_stale_seconds() == 120.0


def test_amd_defaults_are_human_first_and_campaign_values_override():
    engine = Engine.__new__(Engine)

    assert engine._outbound_build_amd_opts({}) == "2000,2000,1000,5000,100,50,10"
    assert engine._outbound_build_amd_opts({"maximum_number_of_words": 4}) == (
        "2000,2000,1000,5000,100,50,4"
    )


@pytest.mark.asyncio
async def test_campaign_completion_is_independent_of_dialing_window():
    class _Store:
        def __init__(self):
            self.status_updates = []

        async def campaign_stats(self, campaign_id):
            return {"lead_states": {"completed": 2}}

        async def set_campaign_status(self, campaign_id, status, cancel_pending=False):
            self.status_updates.append((campaign_id, status, cancel_pending))

    engine = Engine.__new__(Engine)
    engine.outbound_store = _Store()
    campaign = _campaign(status="running")

    assert not engine._outbound_campaign_in_window(
        campaign, datetime(2026, 7, 19, 20, 0, tzinfo=timezone.utc)
    )
    completed = await engine._outbound_maybe_mark_campaign_completed(
        campaign,
        inflight=0,
        active_outbound=0,
    )

    assert completed is True
    assert engine.outbound_store.status_updates == [
        ("campaign-1", "completed", False)
    ]


def test_empty_pre_call_value_removes_only_its_optional_greeting_phrase():
    engine = Engine.__new__(Engine)
    session = SimpleNamespace(
        call_id="call-1",
        caller_name="Alice",
        caller_number="13164619284",
        context_name="sales",
        is_outbound=True,
        outbound_campaign_id="campaign-1",
        outbound_lead_id="lead-1",
        pre_call_results={"carrier": ""},
    )

    rendered = engine._apply_prompt_template_substitution(
        "Hi {caller_name} from {carrier}, welcome to {unknown}.", session
    )

    assert rendered == "Hi Alice, welcome to {unknown}."

@pytest.mark.asyncio
async def test_active_human_session_is_not_double_counted_against_capacity():
    engine = Engine.__new__(Engine)
    engine.session_store = SessionStore()
    engine._outbound_attempt_meta_by_attempt_id = {
        "attempt-1": {"attempt_id": "attempt-1", "campaign_id": "campaign-1"}
    }

    active = CallSession(
        call_id="channel-1",
        caller_channel_id="channel-1",
        provider_name="local",
    )
    active.is_outbound = True
    active.outbound_campaign_id = "campaign-1"
    active.outbound_attempt_id = "attempt-1"
    await engine.session_store.upsert_call(active)

    capacity, tracked, additional_active = await engine._outbound_campaign_capacity("campaign-1", 2)

    assert tracked == 1
    assert additional_active == 0
    assert capacity == 1


@pytest.mark.asyncio
async def test_untracked_active_session_still_consumes_capacity():
    engine = Engine.__new__(Engine)
    engine.session_store = SessionStore()
    engine._outbound_attempt_meta_by_attempt_id = {
        "attempt-1": {"attempt_id": "attempt-1", "campaign_id": "campaign-1"}
    }

    active = CallSession(
        call_id="channel-2",
        caller_channel_id="channel-2",
        provider_name="local",
    )
    active.is_outbound = True
    active.outbound_campaign_id = "campaign-1"
    active.outbound_attempt_id = "attempt-not-in-memory"
    await engine.session_store.upsert_call(active)

    capacity, tracked, additional_active = await engine._outbound_campaign_capacity("campaign-1", 2)

    assert tracked == 1
    assert additional_active == 1
    assert capacity == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("maximum", [1, 2, 3, 4, 5])
async def test_campaign_capacity_matrix_respects_configured_limit(maximum):
    engine = Engine.__new__(Engine)
    engine.session_store = SessionStore()
    engine._outbound_attempt_meta_by_attempt_id = {
        f"attempt-{index}": {
            "attempt_id": f"attempt-{index}",
            "campaign_id": "campaign-1",
        }
        for index in range(maximum)
    }

    capacity, tracked, additional_active = await engine._outbound_campaign_capacity(
        "campaign-1", maximum
    )

    assert (capacity, tracked, additional_active) == (0, maximum, 0)


@pytest.mark.asyncio
async def test_campaign_capacity_is_independent_between_campaigns():
    engine = Engine.__new__(Engine)
    engine.session_store = SessionStore()
    engine._outbound_attempt_meta_by_attempt_id = {
        "attempt-a": {"attempt_id": "attempt-a", "campaign_id": "campaign-a"},
        "attempt-b": {"attempt_id": "attempt-b", "campaign_id": "campaign-b"},
    }

    assert await engine._outbound_campaign_capacity("campaign-a", 2) == (1, 1, 0)
    assert await engine._outbound_campaign_capacity("campaign-b", 3) == (2, 1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("inserted", ["late-attempt", None])
async def test_cancelled_scheduler_retains_late_attempt_insert_owner(inserted):
    campaign = _campaign(voicemail_drop_enabled=0)
    engine = _scheduler_engine(campaign, campaign)
    engine._outbound_campaign_in_window = lambda *args: True
    engine._outbound_release_prepared_attempt = AsyncMock()
    entered, release = asyncio.Event(), asyncio.Event()
    async def create(*args, **kwargs):
        entered.set()
        await release.wait()
        return inserted
    engine.outbound_store.create_attempt = create
    task = asyncio.create_task(engine._outbound_scheduler_loop())
    try:
        await asyncio.wait_for(entered.wait(), 3)
        task.cancel()
        await asyncio.wait_for(task, 1)
        assert engine._outbound_preparation_cleanup_tasks
        engine._outbound_originate_attempt.assert_not_awaited()
        release.set()
        await asyncio.wait_for(asyncio.gather(*tuple(engine._outbound_preparation_cleanup_tasks)), 1)
        if inserted:
            assert engine._outbound_release_prepared_attempt.await_args.args[1] == inserted
        else:
            engine.outbound_store.release_leased_lead.assert_awaited_once()
            assert engine.outbound_store.release_leased_lead.await_args.kwargs["expected_lease_token"] == "lease-token-1"
        engine._outbound_originate_attempt.assert_not_awaited()
    finally:
        release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
