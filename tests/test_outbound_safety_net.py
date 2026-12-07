"""Lifecycle and fail-closed verification tests for post-answer outbound safety-net writes (issue #614)."""

from __future__ import annotations

import asyncio
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from src.core.models import CallSession
from src.core.outbound_config import consent_gate_enabled, campaign_media_revision
from src.core.outbound_store import OutboundStore
from src.core.session_store import SessionStore
from src.engine import Engine


def _make_campaign(**overrides):
    campaign = {
        "id": "campaign-1",
        "name": "Safety Net Campaign",
        "default_context": "sales",
        "agent_routing_method": "ai_agent",
        "voicemail_drop_enabled": 1,
        "voicemail_drop_media_uri": "sound:ai-generated/vm-1",
        "consent_enabled": 0,
        "consent_timeout_seconds": 7,
        "consent_media_uri": "sound:custom/consent-prompt",
        "amd_options": {"maximum_number_of_words": 4},
    }
    campaign.update(overrides)
    return campaign


def _make_meta(**overrides):
    meta = {
        "attempt_id": "attempt-1",
        "campaign_id": "campaign-1",
        "lead_id": "lead-1",
        "channel_id": "channel-1",
        "context": "sales",
        "routing_method": "ai_agent",
        "phone_number": "+15559876543",
        "lead_name": "Secret Lead Name",
        "custom_vars": {},
        "custom_vars_valid": True,
    }
    meta.update(overrides)
    return meta


_UNSET = object()


def _make_engine(*, campaign=_UNSET, meta=_UNSET, store=None):
    engine = Engine.__new__(Engine)
    engine.config = SimpleNamespace(
        asterisk=SimpleNamespace(app_name="asterisk-ai-voice-agent"),
        default_provider="deepgram",
        audio_transport="audiosocket",
    )
    engine._outbound_amd_context = "aava-outbound-amd"
    engine._outbound_extension_identity = "6789"
    engine._outbound_pbx_type = "generic"
    engine._outbound_awaiting_amd_channel_ids = set()
    engine._seen_outbound_channels = set()
    engine._seen_caller_stasis_channels = set()
    engine._outbound_forced_hangup_tasks = {}
    engine._outbound_attempt_amd = {}
    engine._ari_playback_waiters = {}
    engine._called_number_cache = {}
    engine.bridges = {}
    engine._attended_transfer_agent_channel_to_call_id = {}
    engine.session_store = SessionStore()
    engine.providers = {}
    engine.vad_manager = None
    engine.transport_orchestrator = SimpleNamespace(get_context_config=Mock(return_value=None))
    engine.playback_manager = SimpleNamespace(on_playback_finished=AsyncMock())

    resolved_meta = _make_meta() if meta is _UNSET else meta
    if resolved_meta:
        engine._outbound_attempt_meta_by_attempt_id = {
            resolved_meta["attempt_id"]: resolved_meta
        }
        engine._outbound_attempt_meta_by_channel_id = (
            {resolved_meta["channel_id"]: resolved_meta}
            if resolved_meta.get("channel_id")
            else {}
        )
    else:
        engine._outbound_attempt_meta_by_attempt_id = {}
        engine._outbound_attempt_meta_by_channel_id = {}

    channel_vars: dict[str, str] = {}

    async def default_write_result(channel_id, variable, value=""):
        channel_vars[variable] = str(value)
        return (True, 204)

    async def default_send_command(method, resource, data=None, params=None, **kwargs):
        if method == "GET" and resource.endswith("/variable") and params:
            var_name = params.get("variable")
            if var_name in channel_vars:
                return {"value": channel_vars[var_name]}
            return {
                "status": 404,
                "reason": '{"message":"Provided variable was not found"}',
            }
        return {"status": 204}

    async def finish_owned_playback(_channel, _uri, playback_id):
        await engine._on_playback_finished(
            {"playback": {"id": playback_id, "state": "done"}}
        )
        return True

    engine.ari_client = SimpleNamespace(
        set_channel_var_result=AsyncMock(side_effect=default_write_result),
        set_channel_var=AsyncMock(return_value=True),
        send_command=AsyncMock(side_effect=default_send_command),
        continue_in_dialplan=AsyncMock(return_value=True),
        hangup_channel=AsyncMock(return_value=True),
        play_media=AsyncMock(return_value={"id": "playback-1"}),
        play_media_on_channel_with_id=AsyncMock(side_effect=finish_owned_playback),
    )
    engine._test_channel_vars = channel_vars

    if store is not None:
        engine.outbound_store = store
    else:
        resolved_campaign = _make_campaign() if campaign is _UNSET else campaign
        if resolved_meta and isinstance(resolved_campaign, dict):
            try:
                resolved_meta.setdefault("media_revision", campaign_media_revision(resolved_campaign))
            except (TypeError, ValueError):
                pass
        engine.outbound_store = SimpleNamespace(
            set_attempt_channel=AsyncMock(),
            set_lead_state=AsyncMock(),
            set_attempt_gate_result=AsyncMock(),
            get_campaign=AsyncMock(return_value=resolved_campaign),
            get_active_attempt_runtime_context=AsyncMock(return_value=None),
            finish_attempt=AsyncMock(),
        )

    engine._handle_caller_stasis_start_hybrid = AsyncMock()
    return engine


# ---------------------------------------------------------------------------
# 1. Strict consent flag decoding & read-back classification
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, False),
        (0, False),
        (False, False),
        ("0", False),
        (" 0 ", False),
        (1, True),
        (True, True),
        ("1", True),
        (" 1 ", True),
    ],
)
def test_consent_gate_enabled_accepts_valid_values(raw, expected):
    assert consent_gate_enabled(raw) is expected


@pytest.mark.parametrize("raw", ["", "yes", "true", "corrupt", "2", 2, -1, 1.5, {}, []])
def test_consent_gate_enabled_rejects_corrupt_values(raw):
    with pytest.raises((TypeError, ValueError)):
        consent_gate_enabled(raw)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "expected"),
    [
        ({"value": "1"}, ("present", "1")),
        ({"status": 200, "value": "sales"}, ("present", "sales")),
        ({"value": ""}, ("present", "")),
        (
            {"status": 404, "reason": '{"message":"Provided variable was not found"}'},
            ("missing_var", ""),
        ),
        (
            {"status": 404, "reason": '{"message":"Channel not found"}'},
            ("channel_missing", ""),
        ),
        ({"status": 404}, ("channel_missing", "")),
        ({"status": 500, "reason": "server error"}, ("indeterminate", "")),
        ({"status": 302, "reason": "redirect"}, ("indeterminate", "")),
        ({"status": 400, "reason": "bad request"}, ("indeterminate", "")),
        ({"status": 200}, ("indeterminate", "")),
        ({}, ("indeterminate", "")),
        (None, ("indeterminate", "")),
    ],
)
async def test_read_outbound_channel_var_state_classification(response, expected):
    engine = _make_engine()
    engine.ari_client.send_command = AsyncMock(return_value=response)

    assert await engine._read_outbound_channel_var_state("channel-1", "AAVA_OUTBOUND") == expected


@pytest.mark.asyncio
async def test_read_outbound_channel_var_state_returns_indeterminate_on_exception():
    engine = _make_engine()
    engine.ari_client.send_command = AsyncMock(side_effect=RuntimeError("timeout"))

    assert await engine._read_outbound_channel_var_state("channel-1", "AAVA_OUTBOUND") == (
        "indeterminate",
        "",
    )


# ---------------------------------------------------------------------------
# 2. Happy paths: HUMAN (consent disabled/accepted), MACHINE (vm on/off),
#    and consent_denied / consent_timeout idempotent cleanup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("consent_enabled", [0, 1])
async def test_happy_path_answer_to_amd_to_human(consent_enabled):
    engine = _make_engine(campaign=_make_campaign(consent_enabled=consent_enabled))

    await engine._handle_outbound_answered(
        "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
    )

    engine.ari_client.continue_in_dialplan.assert_awaited_once()
    assert "channel-1" in engine._outbound_awaiting_amd_channel_ids
    assert engine._test_channel_vars["AAVA_OUTBOUND"] == "1"
    assert engine._test_channel_vars["AAVA_ATTEMPT_ID"] == "attempt-1"
    assert engine._test_channel_vars["AI_AGENT"] == "sales"
    assert engine._test_channel_vars["AI_CONTEXT"] == "sales"
    assert engine._test_channel_vars["AAVA_VM_ENABLED"] == "1"
    assert engine._test_channel_vars["AAVA_CONSENT_ENABLED"] == str(consent_enabled)
    assert engine._test_channel_vars["AAVA_CONSENT_TIMEOUT"] == "7"
    if consent_enabled:
        assert engine._test_channel_vars["AAVA_CONSENT_PLAYBACK"] == "custom/consent-prompt"
        # Explicit read-back confirmation was performed for AAVA_CONSENT_ENABLED="1".
        engine.ari_client.send_command.assert_any_await(
            "GET",
            "channels/channel-1/variable",
            params={"variable": "AAVA_CONSENT_ENABLED"},
            tolerate_statuses=[404],
        )

    consent_result = "accepted" if consent_enabled else "skipped"
    await engine._handle_outbound_amd_result(
        "channel-1",
        {"id": "channel-1"},
        ["outbound_amd", "attempt-1", "HUMAN", "HUMAN-1000", "1" if consent_enabled else "", consent_result],
    )

    engine._handle_caller_stasis_start_hybrid.assert_awaited_once()
    engine.ari_client.hangup_channel.assert_not_awaited()
    engine.outbound_store.set_lead_state.assert_any_await(
        "lead-1",
        state="in_progress",
        last_outcome="answered_human",
        only_if_active=True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("vm_enabled", [0, 1])
async def test_happy_path_answer_to_amd_to_machine(vm_enabled):
    engine = _make_engine(campaign=_make_campaign(voicemail_drop_enabled=vm_enabled))

    await engine._handle_outbound_answered(
        "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
    )
    assert engine._test_channel_vars["AAVA_VM_ENABLED"] == str(vm_enabled)
    engine.ari_client.continue_in_dialplan.assert_awaited_once()

    await engine._handle_outbound_amd_result(
        "channel-1",
        {"id": "channel-1"},
        ["outbound_amd", "attempt-1", "MACHINE", "LONGGREETING"],
    )

    expected_outcome = "voicemail_dropped" if vm_enabled else "machine_detected"
    assert engine.ari_client.play_media_on_channel_with_id.await_count == vm_enabled
    engine.outbound_store.finish_attempt.assert_awaited_once()
    assert engine.outbound_store.finish_attempt.await_args.kwargs["outcome"] == expected_outcome
    assert engine.outbound_store.finish_attempt.await_args.kwargs["only_if_unfinished"] is True
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")
    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("consent_result", ["denied", "timeout"])
async def test_consent_denied_and_timeout_use_idempotent_completion_with_retries(
    consent_result, monkeypatch
):
    engine = _make_engine(campaign=_make_campaign(consent_enabled=1))
    engine.outbound_store.finish_attempt.side_effect = RuntimeError("db busy")
    engine.ari_client.hangup_channel.side_effect = [False, True]
    retry_started = asyncio.Event()
    allow_retry = asyncio.Event()

    async def controlled_sleep(_seconds):
        retry_started.set()
        await allow_retry.wait()

    monkeypatch.setattr("src.engine.asyncio.sleep", controlled_sleep)

    try:
        await engine._handle_outbound_amd_result(
            "channel-1",
            {"id": "channel-1"},
            ["outbound_amd", "attempt-1", "HUMAN", "HUMAN-1000", "2" if consent_result == "denied" else "", consent_result],
        )

        await asyncio.wait_for(retry_started.wait(), timeout=2)
        owner = engine._outbound_attempt_meta_by_attempt_id["attempt-1"]
        assert owner["completion_lead_state"] == "canceled"
        assert owner["completion_result"]["outcome"] == f"consent_{consent_result}"
        assert owner["completion_hangup_pending"] is True
        assert not owner["completion_attempt_saved"]
        engine._handle_caller_stasis_start_hybrid.assert_not_awaited()

        # Retry hangup succeeds while DB is still pending -> keeps completion owner.
        retry_task = engine._outbound_forced_hangup_tasks["channel-1"]
        allow_retry.set()
        await asyncio.wait_for(retry_task, timeout=2)
        assert owner["completion_hangup_pending"] is False
        assert engine._outbound_attempt_meta_by_attempt_id["attempt-1"] is owner

        # DB recovers -> stale cleanup flushes pending completion idempotently.
        engine.outbound_store.finish_attempt.side_effect = None
        owner["completion_retry_at"] = 0
        await engine._outbound_cleanup_stale_attempts()
        assert not engine._outbound_attempt_meta_by_attempt_id
        assert not engine._outbound_attempt_meta_by_channel_id
        engine.outbound_store.set_lead_state.assert_awaited_once_with(
            "lead-1",
            state="canceled",
            last_outcome=f"consent_{consent_result}",
            only_if_active=True,
            expected_attempt_id="attempt-1",
        )
    finally:
        allow_retry.set()
        pending = tuple(engine._outbound_forced_hangup_tasks.values())
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)


# ---------------------------------------------------------------------------
# 3. Explicit rejection (4xx): required vs recoverable vs optional
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failing_var", "consent_enabled", "routing_method"),
    [
        ("AAVA_OUTBOUND", 0, "ai_agent"),
        ("AAVA_ATTEMPT_ID", 0, "ai_agent"),
        ("AI_AGENT", 0, "ai_agent"),
        ("AI_CONTEXT", 0, "ai_agent"),
        ("AI_CONTEXT", 0, "ai_context"),
        ("AAVA_VM_ENABLED", 0, "ai_agent"),
        ("AAVA_CONSENT_ENABLED", 1, "ai_agent"),
        ("AAVA_CONSENT_TIMEOUT", 1, "ai_agent"),
        ("AAVA_CONSENT_PLAYBACK", 1, "ai_agent"),
    ],
)
async def test_explicit_4xx_rejection_on_required_var_fails_closed(
    failing_var, consent_enabled, routing_method
):
    engine = _make_engine(
        campaign=_make_campaign(consent_enabled=consent_enabled),
        meta=_make_meta(routing_method=routing_method),
    )

    async def write_result(channel_id, variable, value=""):
        if variable == failing_var:
            return (False, 400)
        engine._test_channel_vars[variable] = str(value)
        return (True, 204)

    engine.ari_client.set_channel_var_result.side_effect = write_result

    await engine._handle_outbound_answered(
        "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
    )

    engine.ari_client.continue_in_dialplan.assert_not_awaited()
    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
    engine.outbound_store.finish_attempt.assert_awaited_once()
    kwargs = engine.outbound_store.finish_attempt.await_args.kwargs
    assert kwargs["outcome"] == "error"
    assert failing_var in kwargs["error_message"]
    assert kwargs["only_if_unfinished"] is True
    engine.outbound_store.set_lead_state.assert_any_await(
        "lead-1",
        state="failed",
        last_outcome="error",
        only_if_active=True,
        expected_attempt_id="attempt-1",
    )
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failing_var",
    [
        "AAVA_CAMPAIGN_ID",
        "AAVA_LEAD_ID",
        "AAVA_OUTBOUND_PHONE",
        "AAVA_LEAD_NAME",
        "AAVA_AMD_OPTS",
        "AAVA_CONSENT_TIMEOUT",
    ],
)
async def test_explicit_4xx_non404_rejection_on_recoverable_or_optional_warns_without_values_and_continues(
    failing_var,
):
    meta = _make_meta(phone_number="+15550009999", lead_name="TopSecret Alice")
    engine = _make_engine(campaign=_make_campaign(consent_enabled=0), meta=meta)

    async def write_result(channel_id, variable, value=""):
        if variable == failing_var:
            return (False, 400)
        engine._test_channel_vars[variable] = str(value)
        return (True, 204)

    engine.ari_client.set_channel_var_result.side_effect = write_result
    warnings = []
    with patch(
        "src.engine.logger.warning",
        side_effect=lambda *args, **kwargs: warnings.append((args, kwargs)),
    ):
        await engine._handle_outbound_answered(
            "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
        )

    engine.ari_client.continue_in_dialplan.assert_awaited_once()
    engine.ari_client.hangup_channel.assert_not_awaited()
    engine.outbound_store.finish_attempt.assert_not_awaited()
    assert any(kw.get("variable") == failing_var and kw.get("status") == 400 for _, kw in warnings)
    for args, kw in warnings:
        rendered = f"{args} {kw}"
        assert "+15550009999" not in rendered
        assert "TopSecret Alice" not in rendered


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["in_memory", "sqlite_recovery"])
async def test_hybrid_attach_hydrates_missing_recoverable_metadata(source):
    meta = _make_meta(
        campaign_id="camp-hydrated",
        lead_id="lead-hydrated",
        phone_number="+15551112222",
    )
    engine = _make_engine(meta=meta if source == "in_memory" else {})
    if source == "sqlite_recovery":
        engine.outbound_store.get_active_attempt_runtime_context = AsyncMock(
            return_value=meta
        )
    # Channel only carries AAVA_OUTBOUND and AAVA_ATTEMPT_ID; recoverable vars are missing.
    engine._test_channel_vars.update({"AAVA_OUTBOUND": "1", "AAVA_ATTEMPT_ID": "attempt-1"})

    # Stub the downstream bridge/session/setup calls after outbound hydration so
    # we exercise the exact real _handle_caller_stasis_start_hybrid hydration block.
    engine._handle_caller_stasis_start_hybrid = Engine._handle_caller_stasis_start_hybrid.__get__(
        engine, Engine
    )
    engine.ari_client.create_bridge = AsyncMock(return_value="bridge-1")
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    engine._get_provider_kind = Mock(return_value="deepgram")
    engine._resolve_session_tool_runtime = Mock()
    engine._should_use_local_vad = Mock(return_value=False)
    engine._save_session = AsyncMock()
    engine._set_outbound_agent_channel_vars = AsyncMock()
    engine._export_config_metrics = AsyncMock(side_effect=RuntimeError("stop-after-hydration"))

    await engine._handle_caller_stasis_start_hybrid(
        "channel-1", {"id": "channel-1", "caller": {"name": "Outbound", "number": ""}}
    )

    saved_sessions = [call.args[0] for call in engine._save_session.await_args_list]
    assert saved_sessions
    final_session = saved_sessions[-1]
    assert final_session.outbound_campaign_id == "camp-hydrated"
    assert final_session.outbound_lead_id == "lead-hydrated"
    assert final_session.outbound_attempt_id == "attempt-1"
    assert final_session.caller_number == "+15551112222"
    assert final_session.called_number == "+15551112222"


# ---------------------------------------------------------------------------
# 4. Indeterminate transport / response loss & bounded reconciliation
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_indeterminate_write_reconciles_when_readback_matches():
    engine = _make_engine()
    write_counts: dict[str, int] = {}

    async def write_result(channel_id, variable, value=""):
        write_counts[variable] = write_counts.get(variable, 0) + 1
        engine._test_channel_vars[variable] = str(value)
        if variable == "AAVA_VM_ENABLED":
            return (None, 500)
        return (True, 204)

    engine.ari_client.set_channel_var_result.side_effect = write_result

    await engine._handle_outbound_answered(
        "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
    )

    assert write_counts["AAVA_VM_ENABLED"] == 1  # No retry needed; read-back matched.
    engine.ari_client.continue_in_dialplan.assert_awaited_once()
    engine.ari_client.hangup_channel.assert_not_awaited()

    assert any(c.kwargs.get("params", {}).get("variable") == "AAVA_VM_ENABLED" for c in engine.ari_client.send_command.await_args_list)


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_succeeds", [True, False])
async def test_indeterminate_write_missing_var_retries_once(retry_succeeds):
    engine = _make_engine()
    write_counts: dict[str, int] = {}

    async def write_result(channel_id, variable, value=""):
        write_counts[variable] = write_counts.get(variable, 0) + 1
        if variable == "AI_AGENT":
            if write_counts[variable] == 1:
                # Simulated response loss where Asterisk did NOT apply the write.
                return (None, 503)
            if retry_succeeds:
                engine._test_channel_vars[variable] = str(value)
                return (True, 204)
            return (False, 409)
        engine._test_channel_vars[variable] = str(value)
        return (True, 204)

    engine.ari_client.set_channel_var_result.side_effect = write_result

    await engine._handle_outbound_answered(
        "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
    )

    assert write_counts["AI_AGENT"] == 2
    if retry_succeeds:
        engine.ari_client.continue_in_dialplan.assert_awaited_once()
        engine.ari_client.hangup_channel.assert_not_awaited()
    else:
        engine.ari_client.continue_in_dialplan.assert_not_awaited()
        engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")
        assert engine.outbound_store.finish_attempt.await_args.kwargs["outcome"] == "error"


@pytest.mark.asyncio
async def test_indeterminate_write_and_indeterminate_readback_retains_ownership_and_fails_closed(
    monkeypatch,
):
    engine = _make_engine()
    engine.ari_client.hangup_channel.side_effect = [False, True]
    retry_started = asyncio.Event()
    allow_retry = asyncio.Event()

    async def controlled_sleep(_seconds):
        retry_started.set()
        await allow_retry.wait()

    monkeypatch.setattr("src.engine.asyncio.sleep", controlled_sleep)

    async def write_result(channel_id, variable, value=""):
        if variable == "AAVA_OUTBOUND":
            return (None, 503)
        return (True, 204)

    engine.ari_client.set_channel_var_result.side_effect = write_result
    engine.ari_client.send_command = AsyncMock(return_value={"status": 503})

    try:
        await engine._handle_outbound_answered(
            "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
        )
        await asyncio.wait_for(retry_started.wait(), timeout=2)

        engine.ari_client.continue_in_dialplan.assert_not_awaited()
        assert "attempt-1" in engine._outbound_attempt_meta_by_attempt_id
        assert "channel-1" in engine._outbound_attempt_meta_by_channel_id
        assert "channel-1" in engine._outbound_forced_hangup_tasks

        retry_task = engine._outbound_forced_hangup_tasks["channel-1"]
        allow_retry.set()
        await asyncio.wait_for(retry_task, timeout=2)
        assert not engine._outbound_attempt_meta_by_attempt_id
        assert not engine._outbound_attempt_meta_by_channel_id
    finally:
        allow_retry.set()
        pending = tuple(engine._outbound_forced_hangup_tasks.values())
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)


# ---------------------------------------------------------------------------
# 5. Channel disappearance (404 Channel not found)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("target_var", "via_readback"),
    [
        ("AAVA_OUTBOUND", False),
        ("AAVA_OUTBOUND_PHONE", False),
        ("AAVA_LEAD_NAME", False),
        ("AAVA_LEAD_NAME", True),
    ],
)
async def test_channel_disappearance_404_aborts_amd_even_for_optional_vars(
    target_var, via_readback
):
    engine = _make_engine()

    async def write_result(channel_id, variable, value=""):
        if variable == target_var:
            return (None, 500) if via_readback else (False, 404)
        engine._test_channel_vars[variable] = str(value)
        return (True, 204)

    async def send_cmd(method, resource, data=None, params=None, **kwargs):
        if method == "GET" and params and params.get("variable") == target_var:
            return {"status": 404, "reason": '{"message":"Channel not found"}'}
        return {"value": engine._test_channel_vars.get((params or {}).get("variable", ""), "")}

    engine.ari_client.set_channel_var_result.side_effect = write_result
    engine.ari_client.send_command.side_effect = send_cmd

    await engine._handle_outbound_answered(
        "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
    )

    engine.ari_client.continue_in_dialplan.assert_not_awaited()
    engine.outbound_store.finish_attempt.assert_awaited_once()
    kwargs = engine.outbound_store.finish_attempt.await_args.kwargs
    assert kwargs["outcome"] == "error"
    assert "disappeared" in kwargs["error_message"]
    assert target_var in kwargs["error_message"]
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")


# ---------------------------------------------------------------------------
# 6. Consent fail-closed guarantees (AC #3) & HUMAN routing refresh
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "lookup_error",
        "deleted",
        "empty",
        "none",
        "invalid_vm_flag",
        "invalid_consent_flag",
        "invalid_consent_timeout",
    ],
)
async def test_post_answer_campaign_lookup_or_flag_error_fails_closed(case):
    campaign = _make_campaign(consent_enabled=1)
    if case == "empty":
        campaign = {}
    elif case == "none":
        campaign = None
    elif case == "invalid_vm_flag":
        campaign["voicemail_drop_enabled"] = "corrupt"
    elif case == "invalid_consent_flag":
        campaign["consent_enabled"] = "corrupt"
    elif case == "invalid_consent_timeout":
        campaign["consent_timeout_seconds"] = "not-an-int"

    engine = _make_engine(campaign=campaign)
    if case == "lookup_error":
        engine.outbound_store.get_campaign.side_effect = RuntimeError("db unavailable")
    elif case == "deleted":
        engine.outbound_store.get_campaign.side_effect = KeyError("campaign not found")

    await engine._handle_outbound_answered(
        "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
    )

    engine.ari_client.continue_in_dialplan.assert_not_awaited()
    engine.outbound_store.finish_attempt.assert_awaited_once()
    assert engine.outbound_store.finish_attempt.await_args.kwargs["outcome"] == "error"
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "readback_response",
    [
        {"value": "0"},
        {"status": 404, "reason": '{"message":"Provided variable was not found"}'},
        {"status": 404, "reason": '{"message":"Channel not found"}'},
        {"status": 500},
    ],
)
async def test_consent_enabled_readback_mismatch_fails_closed_even_after_204_write(
    readback_response,
):
    engine = _make_engine(campaign=_make_campaign(consent_enabled=1))

    async def send_cmd(method, resource, data=None, params=None, **kwargs):
        if method == "GET" and params and params.get("variable") == "AAVA_CONSENT_ENABLED":
            return readback_response
        return {"value": engine._test_channel_vars.get((params or {}).get("variable"), "")}

    engine.ari_client.send_command.side_effect = send_cmd

    await engine._handle_outbound_answered(
        "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
    )

    engine.ari_client.continue_in_dialplan.assert_not_awaited()
    engine.outbound_store.finish_attempt.assert_awaited_once()
    kwargs = engine.outbound_store.finish_attempt.await_args.kwargs
    assert kwargs["outcome"] == "error"
    assert "AAVA_CONSENT_ENABLED" in kwargs["error_message"]
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")


@pytest.mark.asyncio
@pytest.mark.parametrize("consent_result", ["skipped", ""])
async def test_human_amd_return_blocks_skipped_or_empty_consent_when_enabled(consent_result):
    engine = _make_engine(campaign=_make_campaign(consent_enabled=1))

    await engine._handle_outbound_amd_result(
        "channel-1",
        {"id": "channel-1"},
        ["outbound_amd", "attempt-1", "HUMAN", "HUMAN-1000", "", consent_result],
    )

    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
    engine.outbound_store.finish_attempt.assert_awaited_once()
    kwargs = engine.outbound_store.finish_attempt.await_args.kwargs
    assert kwargs["outcome"] == "error"
    assert "consent" in kwargs["error_message"].lower()
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["unavailable", "corrupt_flag"])
async def test_human_amd_return_fails_closed_when_campaign_unavailable_or_corrupt(case):
    campaign = _make_campaign(consent_enabled="corrupt") if case == "corrupt_flag" else None
    engine = _make_engine(campaign=campaign)

    await engine._handle_outbound_amd_result(
        "channel-1",
        {"id": "channel-1"},
        ["outbound_amd", "attempt-1", "HUMAN", "HUMAN-1000", "", "accepted"],
    )

    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
    engine.outbound_store.finish_attempt.assert_awaited_once()
    assert engine.outbound_store.finish_attempt.await_args.kwargs["outcome"] == "error"
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")


@pytest.mark.asyncio
@pytest.mark.parametrize("failing_var", ["AAVA_OUTBOUND", "AI_AGENT", "AI_CONTEXT"])
async def test_human_amd_return_fails_closed_when_routing_refresh_fails(failing_var):
    engine = _make_engine(campaign=_make_campaign(consent_enabled=0))

    async def write_result(channel_id, variable, value=""):
        if variable == failing_var:
            return (False, 400)
        return (True, 204)

    engine.ari_client.set_channel_var_result.side_effect = write_result

    await engine._handle_outbound_amd_result(
        "channel-1",
        {"id": "channel-1"},
        ["outbound_amd", "attempt-1", "HUMAN", "HUMAN-1000", "", "skipped"],
    )

    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
    engine.outbound_store.finish_attempt.assert_awaited_once()
    kwargs = engine.outbound_store.finish_attempt.await_args.kwargs
    assert kwargs["outcome"] == "error"
    assert failing_var in kwargs["error_message"]
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")


# ---------------------------------------------------------------------------
# 7. Cleanup idempotency & no sensitive leaks
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_post_rejection_duplicate_events_are_idempotent_and_leak_no_sensitive_values():
    secret_phone = "+15558675309"
    secret_name = "Confidential Customer"
    secret_custom = {"account_secret": "tok-sensitive-999"}
    meta = _make_meta(
        phone_number=secret_phone,
        lead_name=secret_name,
        custom_vars=secret_custom,
    )
    engine = _make_engine(campaign=_make_campaign(consent_enabled=1), meta=meta)
    expected_custom = Engine._serialize_outbound_custom_vars(secret_custom)
    engine._test_channel_vars["AAVA_CUSTOM_VARS_JSON"] = expected_custom

    async def write_result(channel_id, variable, value=""):
        if variable == "AAVA_CONSENT_PLAYBACK":
            return (False, 400)
        engine._test_channel_vars[variable] = str(value)
        return (True, 204)

    engine.ari_client.set_channel_var_result.side_effect = write_result

    captured_logs: list[str] = []

    def _capture(*args, **kwargs):
        captured_logs.append(f"{args} {kwargs}")

    with (
        patch("src.engine.logger.error", side_effect=_capture),
        patch("src.engine.logger.warning", side_effect=_capture),
        patch("src.engine.logger.info", side_effect=_capture),
    ):
        await engine._handle_outbound_answered(
            "channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"]
        )

    assert engine.outbound_store.finish_attempt.await_count == 1
    persisted_error = engine.outbound_store.finish_attempt.await_args.kwargs["error_message"]
    for sensitive in (secret_phone, secret_name, "tok-sensitive-999"):
        assert sensitive not in persisted_error
        for entry in captured_logs:
            assert sensitive not in entry

    # Duplicate ChannelDestroyed, late AMD, and stale cleanup must not overwrite
    # the error outcome or disturb a replacement owner.
    replacement = _make_meta(attempt_id="attempt-2", channel_id="channel-2")
    engine._outbound_attempt_meta_by_attempt_id["attempt-2"] = replacement
    engine._outbound_attempt_meta_by_channel_id["channel-2"] = replacement

    await engine._handle_outbound_channel_destroyed(
        {"channel": {"id": "channel-1"}, "cause_txt": "Normal Clearing"}
    )
    await engine._handle_outbound_amd_result(
        "channel-1", {"id": "channel-1"}, ["outbound_amd", "attempt-1", "HUMAN", "", "", "accepted"]
    )
    await engine._outbound_cleanup_stale_attempts()

    assert engine.outbound_store.finish_attempt.await_count == 1
    assert engine._outbound_attempt_meta_by_attempt_id["attempt-2"] is replacement
    assert engine._outbound_attempt_meta_by_channel_id["channel-2"] is replacement
    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()


# ---------------------------------------------------------------------------
# 8. Engine restart / recovery (while ringing & across AMD hop)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_restart_while_ringing_recovers_campaign_ai_agent_routing_and_hands_off(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    db_path = str(tmp_path / "restart_ringing.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Restart Ringing",
            "timezone": "UTC",
            "daily_window_start_local": "00:00",
            "daily_window_end_local": "00:00",
            "default_context": "sales",
            "agent_routing_method": "ai_agent",
            "voicemail_drop_enabled": False,
            "consent_enabled": False,
        }
    )
    await store.import_leads_csv(campaign["id"], b"name,phone_number\nAlice,+15552223333\n")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    # Simulate legacy lead agent_routing_method column while context_override is absent.
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_leads SET context_override=NULL, agent_routing_method='ai_context' WHERE id=?",
            (lead["id"],),
        )
        conn.commit()
    attempt_id = await store.create_attempt(campaign["id"], lead["id"], context="sales")
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt_id)

    # Fresh engine after restart has empty in-memory maps.
    engine = _make_engine(meta={}, store=store)
    await engine._handle_outbound_answered(
        "channel-ring-1", {"id": "channel-ring-1"}, ["outbound", attempt_id]
    )

    engine.ari_client.continue_in_dialplan.assert_awaited_once()
    assert engine._test_channel_vars["AI_AGENT"] == "sales"
    assert engine._test_channel_vars["AI_CONTEXT"] == "sales"
    assert engine._test_channel_vars["AAVA_VM_ENABLED"] == "0"
    assert engine._outbound_attempt_meta_by_attempt_id[attempt_id]["routing_method"] == "ai_agent"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scenario", "amd_args"),
    [
        ("human_no_consent", ["outbound_amd", "{attempt_id}", "HUMAN", "HUMAN-1000", "", "skipped"]),
        ("human_consent_accepted", ["outbound_amd", "{attempt_id}", "HUMAN", "HUMAN-1000", "1", "accepted"]),
        ("human_consent_skipped_blocked", ["outbound_amd", "{attempt_id}", "HUMAN", "HUMAN-1000", "", "skipped"]),
        ("machine", ["outbound_amd", "{attempt_id}", "MACHINE", "LONGGREETING", "", ""]),
        ("human_attempt_id_from_channel_var", ["outbound_amd", "", "HUMAN", "HUMAN-1000", "", "skipped"]),
    ],
)
async def test_restart_during_amd_hop_recovers_and_enforces_policy(
    tmp_path, monkeypatch, scenario, amd_args
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    db_path = str(tmp_path / f"restart_amd_{scenario}.db")
    store = OutboundStore(db_path=db_path)
    consent_on = scenario in ("human_consent_accepted", "human_consent_skipped_blocked")
    campaign = await store.create_campaign(
        {
            "name": f"Restart AMD {scenario}",
            "timezone": "UTC",
            "daily_window_start_local": "00:00",
            "daily_window_end_local": "00:00",
            "default_context": "sales",
            "agent_routing_method": "ai_agent",
            "voicemail_drop_enabled": False,
            "consent_enabled": consent_on,
            "consent_media_uri": "sound:fixture-consent",
        }
    )
    await store.import_leads_csv(campaign["id"], b"name,phone_number\nBob,+15553334444\n")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt_id = await store.create_attempt(campaign["id"], lead["id"], context="sales")
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt_id)
    await store.set_lead_state(lead["id"], state="amd_pending")

    # Fresh engine after restart during AMD hop has empty in-memory maps.
    engine = _make_engine(meta={}, store=store)
    if scenario == "human_attempt_id_from_channel_var":
        engine._test_channel_vars["AAVA_ATTEMPT_ID"] = attempt_id

    resolved_args = [arg.replace("{attempt_id}", attempt_id) for arg in amd_args]
    await engine._handle_outbound_amd_result("channel-amd-1", {"id": "channel-amd-1"}, resolved_args)

    if scenario in ("human_no_consent", "human_consent_accepted", "human_attempt_id_from_channel_var"):
        engine._handle_caller_stasis_start_hybrid.assert_awaited_once()
        assert engine._test_channel_vars["AAVA_OUTBOUND"] == "1"
        assert engine._test_channel_vars["AI_AGENT"] == "sales"
        assert engine._test_channel_vars["AI_CONTEXT"] == "sales"
        saved_lead = (await store.list_leads(campaign["id"]))["leads"][0]
        assert saved_lead["state"] == "in_progress"
    elif scenario == "human_consent_skipped_blocked":
        engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
        engine.ari_client.hangup_channel.assert_awaited_once_with("channel-amd-1")
        saved_attempt = (await store.list_attempts(campaign["id"]))["attempts"][0]
        assert saved_attempt["outcome"] == "error"
        assert "consent" in (saved_attempt["error_message"] or "").lower()
    else:
        engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
        engine.ari_client.hangup_channel.assert_awaited_once_with("channel-amd-1")
        saved_attempt = (await store.list_attempts(campaign["id"]))["attempts"][0]
        assert saved_attempt["outcome"] == "machine_detected"


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["missing_metadata", "corrupt_custom_vars"])
async def test_restart_during_amd_hop_fails_closed_on_missing_or_corrupt_metadata(
    tmp_path, monkeypatch, case
):
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "true")
    db_path = str(tmp_path / f"restart_amd_fail_{case}.db")
    store = OutboundStore(db_path=db_path)
    campaign = await store.create_campaign(
        {
            "name": "Restart AMD Fail", "timezone": "UTC", "default_context": "sales",
            "voicemail_drop_enabled": False,
            "daily_window_start_local": "00:00", "daily_window_end_local": "00:00",
        }
    )
    await store.import_leads_csv(campaign["id"], b"name,phone_number\nBob,+15553334444\n")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE outbound_campaigns SET status='running' WHERE id=?",
            (campaign["id"],),
        )
    lead = (await store.lease_pending_leads(campaign["id"], limit=1))[0]
    attempt_id = await store.create_attempt(campaign["id"], lead["id"], context="sales")
    assert await store.mark_lead_dialing(lead["id"], attempt_id=attempt_id)

    if case == "corrupt_custom_vars":
        with sqlite3.connect(db_path) as conn:
            conn.execute(
                "UPDATE outbound_leads SET custom_vars_json='not-valid-json' WHERE id=?",
                (lead["id"],),
            )
            conn.commit()
        target_attempt = attempt_id
    else:
        target_attempt = "nonexistent-attempt"

    engine = _make_engine(meta={}, store=store)
    await engine._handle_outbound_amd_result(
        "channel-amd-fail",
        {"id": "channel-amd-fail"},
        ["outbound_amd", target_attempt, "HUMAN", "HUMAN-1000", "", "accepted"],
    )

    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-amd-fail")
    if case == "corrupt_custom_vars":
        saved_attempt = (await store.list_attempts(campaign["id"]))["attempts"][0]
        assert saved_attempt["outcome"] == "error"
        assert "custom_vars" in (saved_attempt["error_message"] or "")


@pytest.mark.asyncio
async def test_missing_enabled_consent_prompt_never_falls_back_to_beep():
    engine = _make_engine(campaign=_make_campaign(consent_enabled=1, consent_media_uri=""))
    await engine._handle_outbound_answered("channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"])
    engine.ari_client.continue_in_dialplan.assert_not_awaited()
    assert not any(c.args[1] == "AAVA_CONSENT_PLAYBACK" for c in engine.ari_client.set_channel_var_result.await_args_list)
    assert "recording" in engine.outbound_store.finish_attempt.await_args.kwargs["error_message"]


@pytest.mark.asyncio
async def test_disabled_consent_write_must_be_confirmed_before_amd():
    engine = _make_engine(campaign=_make_campaign(consent_enabled=0))
    write_default = engine.ari_client.set_channel_var_result.side_effect
    async def write(channel, variable, value):
        return (False, 400) if variable == "AAVA_CONSENT_ENABLED" else await write_default(channel, variable, value)
    engine.ari_client.set_channel_var_result.side_effect = write
    await engine._handle_outbound_answered("channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"])
    engine.ari_client.continue_in_dialplan.assert_not_awaited()
    assert "AAVA_CONSENT_ENABLED" in engine.outbound_store.finish_attempt.await_args.kwargs["error_message"]


@pytest.mark.asyncio
async def test_consent_enabled_during_human_routing_blocks_attach():
    campaign = _make_campaign(consent_enabled=0)
    engine = _make_engine(campaign=campaign)
    async def edited(*args, **kwargs):
        campaign["consent_enabled"] = 1
    engine.outbound_store.set_lead_state.side_effect = edited
    await engine._handle_outbound_amd_result("channel-1", {}, ["outbound_amd", "attempt-1", "HUMAN", "", "", "skipped"])
    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
    assert "attach admission" in engine.outbound_store.finish_attempt.await_args.kwargs["error_message"]


@pytest.mark.asyncio
async def test_terminal_owner_winning_last_lead_write_prevents_human_attach():
    engine = _make_engine(campaign=_make_campaign(consent_enabled=0))
    async def retired(*args, **kwargs):
        engine._outbound_attempt_meta_by_attempt_id.pop("attempt-1", None)
        engine._outbound_attempt_meta_by_channel_id.pop("channel-1", None)
    engine.outbound_store.set_lead_state.side_effect = retired
    await engine._handle_outbound_amd_result("channel-1", {}, ["outbound_amd", "attempt-1", "HUMAN", "", "", "skipped"])
    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("outbound", [False, True])
async def test_confirmed_outbound_selector_survives_failed_profile_reads(outbound):
    from unittest.mock import Mock
    class ProfileSaved(Exception):
        pass
    engine = _make_engine()
    engine._outbound_attempt_meta_by_channel_id["channel-1"]["human_routing_verified"] = True
    engine.ari_client.send_command = AsyncMock(side_effect=RuntimeError("GET unavailable"))
    engine.transport_orchestrator = SimpleNamespace(agent_store=SimpleNamespace(default_slug=Mock(return_value="unrelated-default")))
    engine._save_session = AsyncMock(side_effect=ProfileSaved)
    session = SimpleNamespace(call_id="channel-1", is_outbound=outbound)
    with pytest.raises(ProfileSaved):
        await Engine._resolve_audio_profile(engine, session, "channel-1")
    assert session.context_name == ("sales" if outbound else "unrelated-default")
    assert session.routing_method == ("ai_agent" if outbound else "default")


@pytest.mark.asyncio
async def test_scheduler_shutdown_drains_cleanup_created_by_cancellation():
    engine = Engine.__new__(Engine)
    engine._outbound_preparation_cleanup_tasks = set()
    entered, cleanup_started, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    async def cleanup():
        cleanup_started.set()
        await release.wait()
    async def scheduler():
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            task = asyncio.create_task(cleanup())
            engine._outbound_preparation_cleanup_tasks.add(task)
            task.add_done_callback(engine._outbound_preparation_cleanup_tasks.discard)
    engine._outbound_scheduler_task = asyncio.create_task(scheduler())
    await asyncio.wait_for(entered.wait(), 1)
    stop = asyncio.create_task(engine._stop_outbound_scheduler(timeout_seconds=1))
    try:
        await asyncio.wait_for(cleanup_started.wait(), 1)
        assert not stop.done()
        release.set()
        await asyncio.wait_for(stop, 1)
        assert not engine._outbound_preparation_cleanup_tasks
    finally:
        release.set()
        await asyncio.gather(stop, engine._outbound_scheduler_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_bridge_is_owned_before_add_channel_can_fail():
    engine = _make_engine()
    engine._outbound_attempt_meta_by_channel_id["channel-1"]["human_routing_verified"] = True
    engine.ari_client.create_bridge = AsyncMock(return_value="bridge-1")
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=False)
    engine.bridges = {}
    engine.ari_client.destroy_bridge = AsyncMock(return_value=True)
    await Engine._handle_caller_stasis_start_hybrid(engine, "channel-1", {})
    engine.ari_client.destroy_bridge.assert_awaited_once_with("bridge-1")
    engine.ari_client.hangup_channel.assert_awaited_once_with("channel-1")
    assert "channel-1" not in engine.bridges
    assert not engine._caller_setup_bridge_owners


@pytest.mark.asyncio
async def test_indeterminate_voicemail_flag_conflict_blocks_handoff():
    engine = _make_engine()
    write_default = engine.ari_client.set_channel_var_result.side_effect
    read_default = engine.ari_client.send_command.side_effect
    async def write(channel, variable, value):
        if variable == "AAVA_VM_ENABLED":
            return (None, 500)
        return await write_default(channel, variable, value)
    async def read(method, resource, **kwargs):
        if kwargs.get("params", {}).get("variable") == "AAVA_VM_ENABLED":
            return {"value": "0"}
        return await read_default(method, resource, **kwargs)
    engine.ari_client.set_channel_var_result.side_effect = write
    engine.ari_client.send_command.side_effect = read
    await engine._handle_outbound_answered("channel-1", {}, ["outbound", "attempt-1"])
    engine.ari_client.continue_in_dialplan.assert_not_awaited()
    assert "AAVA_VM_ENABLED" in engine.outbound_store.finish_attempt.await_args.kwargs["error_message"]


@pytest.mark.asyncio
async def test_signed_consent_uri_survives_post_answer_safety_net():
    uri = "sound:https://media.invalid/custom/" + "a" * 64 + "/consent.ulaw?signature=" + "b" * 64
    engine = _make_engine(campaign=_make_campaign(consent_enabled=1, consent_media_uri=uri))
    await engine._handle_outbound_answered("channel-1", {"id": "channel-1"}, ["outbound", "attempt-1"])
    assert engine._test_channel_vars["AAVA_CONSENT_PLAYBACK"] == uri.removeprefix("sound:")
    engine.ari_client.continue_in_dialplan.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_setup_bridge_delete_retains_custody_without_hanging_up_successor():
    engine = _make_engine()
    old = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    engine._caller_setup_bridge_owners = {"channel-1": ("owned-bridge", old)}
    engine.bridges["channel-1"] = "owned-bridge"
    engine.ari_client.destroy_bridge = AsyncMock(return_value=False)
    await engine._cleanup_caller_setup_bridge("channel-1")
    assert engine._caller_setup_bridge_owners["channel-1"][0] == "owned-bridge"
    engine.ari_client.hangup_channel.assert_awaited_once()
    engine.ari_client.hangup_channel.reset_mock()
    engine._outbound_attempt_meta_by_channel_id["channel-1"] = {"attempt_id": "successor"}
    engine.ari_client.destroy_bridge.return_value = True
    await engine._cleanup_caller_setup_bridge("channel-1")
    engine.ari_client.hangup_channel.assert_not_awaited()
    assert not engine._caller_setup_bridge_owners and not engine.bridges


@pytest.mark.asyncio
async def test_outbound_profile_rejection_stops_caller_before_provider_selection():
    from src.engine import _OutboundRoutingRejected
    engine = _make_engine()
    engine._outbound_attempt_meta_by_channel_id["channel-1"]["human_routing_verified"] = True
    engine.ari_client.create_bridge = AsyncMock(return_value="bridge-1")
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    engine._get_provider_kind = Mock(return_value="deepgram")
    engine._resolve_session_tool_runtime = Mock()
    engine._should_use_local_vad = Mock(return_value=False)
    engine._save_session = AsyncMock()
    engine._export_config_metrics = Mock()
    engine._hydrate_vicidial_session = AsyncMock()
    engine._resolve_audio_profile = AsyncMock(side_effect=_OutboundRoutingRejected("retired"))
    engine._cleanup_call = AsyncMock()
    await Engine._handle_caller_stasis_start_hybrid(engine, "channel-1", {})
    engine._resolve_audio_profile.assert_awaited_once()
    engine._cleanup_call.assert_awaited_once()
    # The next operation after this guard would query AI_PROVIDER.
    assert not any(c.kwargs.get("params", {}).get("variable") == "AI_PROVIDER"
                   for c in engine.ari_client.send_command.await_args_list)


@pytest.mark.asyncio
async def test_metadata_get_timeout_keeps_verified_owner_identity():
    engine = _make_engine()
    owner = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    owner["human_routing_verified"] = True
    engine.ari_client.send_command = AsyncMock(side_effect=asyncio.TimeoutError)
    engine.ari_client.create_bridge = AsyncMock(return_value="bridge-1")
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    engine._get_provider_kind = Mock(return_value="deepgram")
    engine._resolve_session_tool_runtime = Mock()
    engine._should_use_local_vad = Mock(return_value=False)
    engine._save_session = AsyncMock()
    engine._export_config_metrics = Mock(side_effect=RuntimeError("stop-after-hydration"))
    engine._cleanup_call = AsyncMock()
    await Engine._handle_caller_stasis_start_hybrid(engine, "channel-1", {})
    saved = [call for call in engine._save_session.await_args_list if call.kwargs.get("require_current")]
    assert saved
    session = saved[-1].args[0]
    assert session.outbound_attempt_id == owner["attempt_id"]
    assert session.outbound_campaign_id == owner["campaign_id"]
    assert session.outbound_lead_id == owner["lead_id"]


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["answer", "machine", "human"])
async def test_changed_enabled_media_rejects_inflight_attempt_without_new_playback(stage):
    campaign = _make_campaign(consent_enabled=1, consent_media_uri="sound:qualified-consent")
    engine = _make_engine(campaign=campaign)
    campaign["consent_media_uri"] = "sound:changed-consent"
    if stage == "answer":
        await engine._handle_outbound_answered("channel-1", {}, ["outbound", "attempt-1"])
    else:
        args = ["outbound_amd", "attempt-1", "MACHINE" if stage == "machine" else "HUMAN", "fixture", "1", "accepted"]
        await engine._handle_outbound_amd_result("channel-1", {}, args)
    engine.ari_client.play_media.assert_not_awaited()
    engine.ari_client.play_media_on_channel_with_id.assert_not_awaited()
    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
    engine.ari_client.hangup_channel.assert_awaited()


@pytest.mark.parametrize("prefix", ["", "_", "__"])
def test_channel_var_logging_redacts_signed_consent_playback(prefix):
    from src.logging_config import sanitize_secrets
    secret = "sound:http://fixture.invalid/prompt?signature=private-test-token"
    event = {"event": "ChannelVarSet", "nested": {"variable": prefix + "AAVA_CONSENT_PLAYBACK", "value": secret}}
    result = sanitize_secrets(None, "debug", event)
    assert "private-test-token" not in str(result)
    assert result["nested"]["variable"] == prefix + "AAVA_CONSENT_PLAYBACK"


@pytest.mark.asyncio
async def test_pre_session_hangup_failure_retains_owner_after_bridge_removed():
    engine = _make_engine()
    old = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    engine._caller_setup_bridge_owners = {"channel-1": ("bridge-1", old)}
    engine.bridges["channel-1"] = "bridge-1"
    engine.ari_client.destroy_bridge = AsyncMock(return_value=True)
    engine.ari_client.hangup_channel.return_value = False
    await engine._cleanup_caller_setup_bridge("channel-1")
    assert engine._caller_setup_bridge_owners["channel-1"] == (None, old)
    assert not engine.bridges
    engine.ari_client.hangup_channel.return_value = True
    await engine._cleanup_caller_setup_bridge("channel-1")
    engine.ari_client.destroy_bridge.assert_awaited_once()
    assert not engine._caller_setup_bridge_owners


@pytest.mark.asyncio
async def test_unchanged_human_consent_media_accepts_shipped_dialplan_arguments():
    campaign = _make_campaign(consent_enabled=1, consent_media_uri="sound:qualified-consent")
    engine = _make_engine(campaign=campaign)
    await engine._handle_outbound_amd_result(
        "channel-1", {}, ["outbound_amd", "attempt-1", "HUMAN", "fixture", "1", "accepted"])
    engine._handle_caller_stasis_start_hybrid.assert_awaited_once()
    engine.ari_client.hangup_channel.assert_not_awaited()


def _setup_race_engine():
    engine = _make_engine()
    engine._outbound_attempt_meta_by_channel_id["channel-1"]["human_routing_verified"] = True
    engine._seen_outbound_channels.add("channel-1")
    engine._invalidate_local_ingress = Mock()
    engine.ari_client.create_bridge = AsyncMock(return_value="bridge-1")
    engine.ari_client.destroy_bridge = AsyncMock(return_value=True)
    engine._get_provider_kind = Mock(return_value="deepgram")
    engine._resolve_session_tool_runtime = Mock()
    engine._should_use_local_vad = Mock(return_value=False)
    engine._save_session = AsyncMock()
    return engine


@pytest.mark.asyncio
@pytest.mark.parametrize("event", ["duplicate", "old-end", "current-end"])
async def test_setup_entry_survives_duplicate_and_old_end_but_retires_on_current_end(event):
    engine = _setup_race_engine()
    entered, release = asyncio.Event(), asyncio.Event()
    stamp = "2026-12-07T00:00:02Z"
    async def add(*args):
        entered.set()
        await release.wait()
        return event == "current-end"  # late success after terminal cleanup
    engine.ari_client.add_channel_to_bridge = AsyncMock(side_effect=add)
    first = asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(
        engine, "channel-1", {"_stasis_entry_id": stamp}))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        if event == "duplicate":
            await Engine._handle_caller_stasis_start_hybrid(
                engine, "channel-1", {"_stasis_entry_id": stamp})
        else:
            await engine._cleanup_call("channel-1", stasis_end_timestamp=(
                "2026-12-07T00:00:01Z" if event == "old-end" else stamp))
        if event != "current-end":
            engine.ari_client.destroy_bridge.assert_not_awaited()
            engine.ari_client.hangup_channel.assert_not_awaited()
            assert not engine._caller_setup_entries["channel-1"]["retired"]
        release.set()
        await asyncio.wait_for(first, 1)
        engine.ari_client.create_bridge.assert_awaited_once()
        engine.ari_client.destroy_bridge.assert_awaited_once_with("bridge-1")
        engine._save_session.assert_not_awaited()
        assert not engine.bridges and not engine._caller_setup_bridge_owners
        assert await engine.session_store.get_by_call_id("channel-1") is None
    finally:
        release.set()
        await asyncio.gather(first, return_exceptions=True)


@pytest.mark.asyncio
async def test_terminal_during_session_insert_retires_exact_late_session():
    engine = _setup_race_engine()
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    entered, release = asyncio.Event(), asyncio.Event()
    inserted = []
    async def save(session, **kwargs):
        assert kwargs.get("new")
        entered.set()
        await release.wait()
        await engine.session_store.upsert_call(session)
        inserted.append(session)
    engine._save_session = AsyncMock(side_effect=save)
    first = asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(
        engine, "channel-1", {"_stasis_entry_id": "2026-12-07T00:00:02Z"}))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        await engine._cleanup_call("channel-1", stasis_end_timestamp="2026-12-07T00:00:03Z")
        async def exact_cleanup(channel, *, expected_session):
            assert await engine.session_store.get_by_call_id(channel) is expected_session
            await engine.session_store.remove_call(channel)
        engine._cleanup_call = AsyncMock(side_effect=exact_cleanup)
        release.set()
        await asyncio.wait_for(first, 1)
        engine._cleanup_call.assert_awaited_once_with("channel-1", expected_session=inserted[0])
        assert await engine.session_store.get_by_call_id("channel-1") is None
        engine._save_session.assert_awaited_once()
    finally:
        release.set()
        await asyncio.gather(first, return_exceptions=True)


@pytest.mark.asyncio
async def test_successor_arriving_during_bridge_delete_is_not_hung_up():
    engine = _make_engine()
    old = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    engine._caller_setup_bridge_owners = {"channel-1": ("bridge-old", old)}
    engine.bridges["channel-1"] = "bridge-old"
    async def destroy(bridge):
        engine._outbound_attempt_meta_by_channel_id["channel-1"] = {"attempt_id": "new"}
        return True
    engine.ari_client.destroy_bridge = AsyncMock(side_effect=destroy)
    await engine._cleanup_caller_setup_bridge("channel-1")
    engine.ari_client.hangup_channel.assert_not_awaited()
    assert not engine.bridges and not engine._caller_setup_bridge_owners


@pytest.mark.asyncio
async def test_sibling_cleanup_does_not_resurrect_owner_after_failed_late_hangup():
    engine = _make_engine()
    old = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    engine._caller_setup_bridge_owners = {"channel-1": ("bridge-old", old)}
    engine.bridges["channel-1"] = "bridge-old"
    engine.ari_client.destroy_bridge = AsyncMock(return_value=True)
    entered, release = asyncio.Event(), asyncio.Event()
    calls = 0
    async def hangup(channel):
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await release.wait()
            return False
        return True
    engine.ari_client.hangup_channel.side_effect = hangup
    first = asyncio.create_task(engine._cleanup_caller_setup_bridge("channel-1"))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        await engine._cleanup_caller_setup_bridge("channel-1")
        assert not engine._caller_setup_bridge_owners
        release.set()
        await asyncio.wait_for(first, 1)
        assert not engine._caller_setup_bridge_owners
        assert not getattr(engine, "_caller_setup_cleanup_tasks", {})
    finally:
        release.set()
        await asyncio.gather(first, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", ["bridge", "hangup"])
async def test_setup_cleanup_retries_without_another_channel_event(failed):
    engine = _make_engine()
    old = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    engine._caller_setup_bridge_owners = {"channel-1": ("bridge-old", old)}
    engine.bridges["channel-1"] = "bridge-old"
    engine.ari_client.destroy_bridge = AsyncMock(side_effect=[False, True] if failed == "bridge" else [True])
    engine.ari_client.hangup_channel.side_effect = [False, True] if failed == "hangup" else [True]
    await engine._cleanup_caller_setup_bridge("channel-1")
    tasks = list(engine._caller_setup_cleanup_tasks.values())
    assert len(tasks) == 1
    await asyncio.wait_for(asyncio.gather(*tasks), 1)
    assert not engine._caller_setup_bridge_owners and not engine.bridges
    assert engine.ari_client.destroy_bridge.await_count == (2 if failed == "bridge" else 1)
    assert engine.ari_client.hangup_channel.await_count == (2 if failed == "hangup" else 1)


@pytest.mark.asyncio
async def test_no_dial_settlement_retries_exact_token_after_sqlite_error():
    engine = _make_engine()
    engine.outbound_store.release_leased_lead = AsyncMock(side_effect=[sqlite3.OperationalError("locked"), True])
    await asyncio.wait_for(engine._outbound_release_prepared_attempt(
        {"id": "lead-1", "lease_token": "original-token"}, "attempt-1", "cancelled"), 1)
    assert engine.outbound_store.release_leased_lead.await_count == 2
    assert all(call.kwargs["expected_lease_token"] == "original-token"
               and call.kwargs["attempt_id"] == "attempt-1"
               for call in engine.outbound_store.release_leased_lead.await_args_list)
    assert "attempt-1" not in engine._outbound_attempt_meta_by_attempt_id


@pytest.mark.asyncio
async def test_repeated_cleanup_failure_keeps_background_retry_on_transitioned_owner():
    engine = _make_engine()
    old = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    engine._caller_setup_bridge_owners = {"channel-1": ("bridge-old", old)}
    engine.bridges["channel-1"] = "bridge-old"
    engine.ari_client.destroy_bridge = AsyncMock(side_effect=[False, True])
    engine.ari_client.hangup_channel.side_effect = [False, False, False, True]
    await engine._cleanup_caller_setup_bridge("channel-1")
    await engine._cleanup_caller_setup_bridge("channel-1")
    await engine._cleanup_caller_setup_bridge("channel-1")
    await asyncio.wait_for(asyncio.gather(*engine._caller_setup_cleanup_tasks.values()), 1)
    assert not engine._caller_setup_bridge_owners
    assert engine.ari_client.destroy_bridge.await_count == 2
    assert engine.ari_client.hangup_channel.await_count == 4


@pytest.mark.asyncio
async def test_concurrent_returning_entries_admit_only_newest_after_prior_setup():
    engine = _make_engine()
    entered, release = asyncio.Event(), asyncio.Event()
    admitted = []
    async def owned(channel, event, *, setup_entry):
        admitted.append(event["_stasis_entry_id"])
        if len(admitted) == 1:
            entered.set()
            await release.wait()
    engine._handle_caller_stasis_start_hybrid_owned = AsyncMock(side_effect=owned)
    tasks = [asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(
        engine, "channel-1", {"_stasis_entry_id": "2026-12-07T00:00:01Z"}))]
    try:
        await asyncio.wait_for(entered.wait(), 1)
        for stamp in ["2026-12-07T00:00:02Z", "2026-12-07T00:00:03Z"]:
            tasks.append(asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(
                engine, "channel-1", {"_stasis_entry_id": stamp})))
            await asyncio.sleep(0)
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 1)
        assert admitted == ["2026-12-07T00:00:01Z", "2026-12-07T00:00:03Z"]
        assert not engine._caller_setup_entries
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_recode_three_entries_cannot_overtake_timed_out_bridge_setup():
    engine = _make_engine()
    engine._caller_setup_timeout = 0.025
    entered, release = asyncio.Event(), asyncio.Event()
    admitted = []
    async def owned(_channel, event, *, setup_entry=None):
        admitted.append(event["_stasis_entry_id"])
        entered.set()
        await release.wait()
    engine._handle_caller_stasis_start_hybrid_owned = owned
    first = asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(
        engine, "channel-1", {"_stasis_entry_id": "2026-12-07T00:00:01Z"}))
    await entered.wait()
    await first  # wrapper timed out; owned PBX operation is still pending
    for second in (2, 3):
        await Engine._handle_caller_stasis_start_hybrid(
            engine, "channel-1", {"_stasis_entry_id": f"2026-12-07T00:00:0{second}Z"})
    assert admitted == ["2026-12-07T00:00:01Z"]
    release.set()
    await asyncio.wait_for(asyncio.gather(*engine._caller_setup_tasks), 1)
    assert not engine._caller_setup_entries


@pytest.mark.asyncio
async def test_recode_verified_owner_ignores_stale_ari_metadata_and_never_reinserts():
    engine = _make_engine()
    engine.conversation_coordinator = None
    owner = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    owner["human_routing_verified"] = True
    owner["custom_vars"] = {"purpose": "owned-fixture"}
    session = CallSession(call_id="channel-1", caller_channel_id="channel-1")
    await engine.session_store.upsert_call(session)
    engine.ari_client.send_command = AsyncMock(return_value={"value": "wrong-attempt"})
    assert await engine._hydrate_verified_outbound_session(session, owner)
    assert session.outbound_attempt_id == "attempt-1"
    assert session.outbound_campaign_id == "campaign-1"
    assert session.outbound_custom_vars == {"purpose": "owned-fixture"}
    engine.ari_client.send_command.assert_not_awaited()
    await engine.session_store.remove_call("channel-1")
    assert not await engine._hydrate_verified_outbound_session(session, owner)
    assert await engine.session_store.get_by_call_id("channel-1") is None


@pytest.mark.asyncio
async def test_recode_settlement_failure_does_not_stop_scheduler_maintenance():
    import sqlite3
    engine = _make_engine()
    engine._outbound_attempt_meta_by_attempt_id["attempt-1"]["created_at_ts"] = 1
    engine.outbound_store.cleanup_stale_attempts_and_leads = AsyncMock()
    engine.outbound_store.release_leased_lead = AsyncMock(side_effect=sqlite3.OperationalError("read-only"))
    result = await asyncio.wait_for(engine._outbound_release_prepared_attempt(
        {"id": "lead-1", "lease_token": "owned"}, "attempt-1", "not admitted"), 0.6)
    assert result is False
    await engine._outbound_cleanup_stale_attempts()
    engine.outbound_store.finish_attempt.assert_not_awaited()
    engine.outbound_store.cleanup_stale_attempts_and_leads.assert_awaited_once()
    assert engine._outbound_preparation_cleanup_tasks
    assert "attempt-1" in engine._outbound_attempt_meta_by_attempt_id
    assert engine.outbound_store.release_leased_lead.await_count <= 4
    engine.outbound_store.release_leased_lead.side_effect = None
    engine.outbound_store.release_leased_lead.return_value = True
    await asyncio.wait_for(asyncio.gather(*engine._outbound_preparation_cleanup_tasks), 1)
    assert "attempt-1" not in engine._outbound_attempt_meta_by_attempt_id


@pytest.mark.asyncio
async def test_recode_superseded_entry_cannot_borrow_successors_identity():
    engine = _setup_race_engine()
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    entered, release = asyncio.Event(), asyncio.Event()
    original = engine.ari_client.send_command.side_effect
    first_read = True
    async def read(*args, **kwargs):
        nonlocal first_read
        if first_read:
            first_read = False
            entered.set()
            await release.wait()
        return await original(*args, **kwargs)
    engine.ari_client.send_command.side_effect = read
    tasks = [asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(
        engine, "channel-1", {"_stasis_entry_id": "2026-12-07T00:00:01Z"}))]
    await asyncio.wait_for(entered.wait(), 1)
    tasks.append(asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(
        engine, "channel-1", {"_stasis_entry_id": "2026-12-07T00:00:02Z"})))
    await asyncio.sleep(0)
    assert engine._caller_setup_entries["channel-1"]["timestamp"].endswith("02Z")
    release.set()
    await asyncio.wait_for(asyncio.gather(*tasks), 1)
    engine.ari_client.create_bridge.assert_awaited_once()
    created = [call.args[0] for call in engine._save_session.await_args_list if call.kwargs.get("new")]
    assert len(created) == 1
    assert created[0]._stasis_entry_id.endswith("02Z")


@pytest.mark.asyncio
async def test_recode_returning_caller_rejected_if_old_bridge_cannot_be_removed():
    engine = _setup_race_engine()
    engine._caller_setup_timeout = 0.025
    old_entry = {"superseded": True, "retired": True}
    owner = ("old-bridge", None)
    engine.bridges["channel-1"] = "old-bridge"
    engine._caller_setup_bridge_owners = {"channel-1": owner}
    engine._caller_setup_bridge_entries = {"channel-1": old_entry}
    engine.ari_client.destroy_bridge.return_value = False
    await Engine._handle_caller_stasis_start_hybrid(
        engine, "channel-1", {"_stasis_entry_id": "2026-12-07T00:00:02Z"})
    engine.ari_client.hangup_channel.assert_awaited()
    engine.ari_client.create_bridge.assert_not_awaited()
    engine.ari_client.destroy_bridge.return_value = True
    await asyncio.wait_for(asyncio.gather(*engine._caller_setup_tasks), 1)
    pending = list(getattr(engine, "_caller_setup_cleanup_tasks", {}).values())
    if pending:
        await asyncio.wait_for(asyncio.gather(*pending), 1)
    assert not engine._caller_setup_bridge_owners


@pytest.mark.asyncio
async def test_recode_full_hydration_keeps_owner_when_first_ari_id_is_stale():
    engine = _setup_race_engine()
    owner = engine._outbound_attempt_meta_by_channel_id["channel-1"]
    owner["custom_vars"] = {"purpose": "current-owned-call"}
    engine._outbound_attempt_meta_by_attempt_id["stale-attempt"] = {
        **owner, "attempt_id": "stale-attempt", "lead_id": "wrong-lead",
        "phone_number": "1002", "custom_vars": {"purpose": "wrong-call"},
    }
    async def read(method, resource, *, params=None, **kwargs):
        variable = (params or {}).get("variable")
        if variable == "AAVA_OUTBOUND":
            return {"value": "1"}
        if variable == "AAVA_ATTEMPT_ID":
            return {"value": "stale-attempt"}
        if variable == "AAVA_OUTBOUND_PHONE":
            raise asyncio.TimeoutError
        return {"status": 404}
    engine.ari_client.send_command.side_effect = read
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    engine._cleanup_call = AsyncMock()
    await Engine._handle_caller_stasis_start_hybrid(engine, "channel-1", {})
    current_saves = [call.args[0] for call in engine._save_session.await_args_list
                     if call.kwargs.get("require_current")]
    assert current_saves
    assert current_saves[-1].outbound_attempt_id == owner["attempt_id"]
    assert current_saves[-1].outbound_lead_id == owner["lead_id"]
    assert current_saves[-1].outbound_custom_vars == {"purpose": "current-owned-call"}


@pytest.mark.asyncio
@pytest.mark.parametrize("variable", ["AAVA_CONSENT_ENABLED", "AAVA_CONSENT_TIMEOUT",
    "AAVA_CONSENT_PLAYBACK", "AAVA_VM_ENABLED", "AI_CONTEXT"])
async def test_review_acknowledged_but_wrong_safety_value_blocks_handoff(variable):
    engine = _make_engine(campaign=_make_campaign(consent_enabled=1))
    read_default = engine.ari_client.send_command.side_effect
    async def read(method, resource, **kwargs):
        if kwargs.get("params", {}).get("variable") == variable:
            return {"value": "not-the-confirmed-value"}
        return await read_default(method, resource, **kwargs)
    engine.ari_client.send_command.side_effect = read
    await engine._handle_outbound_answered("channel-1", {}, ["outbound", "attempt-1"])
    engine.ari_client.continue_in_dialplan.assert_not_awaited()
    assert variable in engine.outbound_store.finish_attempt.await_args.kwargs["error_message"]


@pytest.mark.asyncio
async def test_review_recovered_duplicate_machine_event_has_one_playback():
    campaign = _make_campaign()
    engine = _make_engine(campaign=campaign, meta=None)
    meta = _make_meta(media_revision=campaign_media_revision(campaign))
    engine.outbound_store.get_active_attempt_runtime_context.return_value = meta
    entered, release = asyncio.Event(), asyncio.Event()
    playback_default = engine.ari_client.play_media_on_channel_with_id.side_effect
    async def held(*args):
        entered.set()
        await release.wait()
        return await playback_default(*args)
    engine.ari_client.play_media_on_channel_with_id.side_effect = held
    args = ("channel-1", {}, ["outbound_amd", "attempt-1", "MACHINE", "", "", "skipped"])
    first = asyncio.create_task(engine._handle_outbound_amd_result(*args))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        await engine._handle_outbound_amd_result(*args)
        assert engine.ari_client.play_media_on_channel_with_id.await_count == 1
        release.set()
        await asyncio.wait_for(first, 1)
        engine.outbound_store.finish_attempt.assert_awaited_once()
    finally:
        release.set()
        await asyncio.gather(first, return_exceptions=True)


@pytest.mark.asyncio
async def test_review_zero_row_completion_is_retained_for_reconciliation():
    engine = _make_engine()
    engine.outbound_store.set_lead_state.return_value = False
    meta = engine._outbound_attempt_meta_by_attempt_id["attempt-1"]
    owner = engine._remember_outbound_completion("channel-1", "attempt-1", meta,
        result={"outcome": "error"}, lead_state="failed")
    await engine._persist_outbound_completion(owner)
    assert owner["completion_attempt_saved"] and not owner["completion_lead_saved"]
    assert engine._outbound_attempt_meta_by_attempt_id["attempt-1"] is owner


@pytest.mark.asyncio
async def test_review_late_called_number_read_cannot_resurrect_timed_out_session():
    engine = _setup_race_engine()
    engine.conversation_coordinator = None
    engine._save_session = Engine._save_session.__get__(engine)
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    engine._caller_setup_timeout = .03
    entered, release = asyncio.Event(), asyncio.Event()
    default_read = engine.ari_client.send_command.side_effect
    async def read(method, resource, **kwargs):
        if kwargs.get("params", {}).get("variable") == "DIALED_NUMBER":
            entered.set()
            await release.wait()
            return {"value": "1001"}
        return await default_read(method, resource, **kwargs)
    engine.ari_client.send_command.side_effect = read
    task = asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(engine, "channel-1", {}))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        await task  # Wrapper times out and hangs up; retained GET is still pending.
        engine.ari_client.hangup_channel.assert_awaited()
        await engine.session_store.remove_call("channel-1")
        release.set()
        await asyncio.wait_for(asyncio.gather(*engine._caller_setup_tasks), 1)
        assert await engine.session_store.get_by_call_id("channel-1") is None
    finally:
        release.set()
        await asyncio.gather(task, *getattr(engine, "_caller_setup_tasks", []), return_exceptions=True)


@pytest.mark.asyncio
async def test_review_failed_old_bridge_create_does_not_retire_waiting_successor():
    engine = _setup_race_engine()
    entered, release, successor = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls = 0
    async def create():
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            await release.wait()
            raise RuntimeError("old create failed")
        successor.set()
        return "bridge-new"
    engine.ari_client.create_bridge.side_effect = create
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    # Stop the successor after its bridge is owned, keeping this test about
    # entry identity rather than unrelated provider setup.
    engine._save_session = AsyncMock(return_value=False)
    tasks = [asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(engine, "channel-1",
        {"_stasis_entry_id": "2026-12-07T00:00:01Z"}))]
    try:
        await asyncio.wait_for(entered.wait(), 1)
        tasks.append(asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(engine, "channel-1",
            {"_stasis_entry_id": "2026-12-07T00:00:02Z"})))
        await asyncio.sleep(0)
        current = engine._caller_setup_entries["channel-1"]
        assert current["timestamp"].endswith("02Z")
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 1)
        assert successor.is_set() and not current["retired"]
        engine.ari_client.hangup_channel.assert_not_awaited()
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_final_runtime_revision_mismatch_cannot_attach_or_play():
    engine = _make_engine(meta=None)
    engine.outbound_store.get_active_attempt_runtime_context.return_value = _make_meta(lead_revision_valid=False)
    await engine._handle_outbound_amd_result("channel-1", {},
        ["outbound_amd", "attempt-1", "HUMAN", "", "", "skipped"])
    engine._handle_caller_stasis_start_hybrid.assert_not_awaited()
    engine.ari_client.play_media_on_channel_with_id.assert_not_awaited()
    assert "lead changed" in engine.outbound_store.finish_attempt.await_args.kwargs["error_message"]


@pytest.mark.asyncio
async def test_final_stale_runtime_read_cannot_replay_completed_machine_after_seen_marker_removed():
    campaign = _make_campaign()
    engine = _make_engine(campaign=campaign, meta=None)
    meta = _make_meta(media_revision=campaign_media_revision(campaign))
    first_read, release_stale = asyncio.Event(), asyncio.Event()
    reads = 0
    async def read(_):
        nonlocal reads
        reads += 1
        snapshot = dict(meta)
        if reads == 1:
            first_read.set()
            await release_stale.wait()
        return snapshot
    engine.outbound_store.get_active_attempt_runtime_context.side_effect = read
    args = ("channel-1", {}, ["outbound_amd", "attempt-1", "MACHINE", "", "", "skipped"])
    stale = asyncio.create_task(engine._handle_outbound_amd_result(*args))
    try:
        await asyncio.wait_for(first_read.wait(), 1)
        await engine._handle_outbound_amd_result(*args)
        assert engine.ari_client.play_media_on_channel_with_id.await_count == 1
        engine._seen_outbound_channels.discard("channel-1")
        assert "completion_result" in engine._outbound_attempt_meta_by_attempt_id["attempt-1"]
        release_stale.set()
        await asyncio.wait_for(stale, 1)
        engine.ari_client.play_media_on_channel_with_id.assert_awaited_once()
        engine.outbound_store.finish_attempt.assert_awaited_once()
        assert not engine._outbound_attempt_meta_by_attempt_id
        assert not engine._outbound_recovery_readers
    finally:
        release_stale.set()
        await asyncio.gather(stale, return_exceptions=True)


@pytest.mark.asyncio
async def test_final_scheduled_rejection_rechecks_owner_before_hangup(monkeypatch):
    engine = _make_engine()
    entry = {"retired": False}
    engine._caller_setup_entries = {"channel-1": entry}
    original = asyncio.wait_for
    async def intercept(awaitable, timeout):
        # Replace the owner after reject() constructs the operation but before
        # wait_for schedules the inner ARI coroutine.
        if timeout == 5.0:
            engine._caller_setup_entries["channel-1"] = {"retired": False}
        return await original(awaitable, timeout)
    monkeypatch.setattr(asyncio, "wait_for", intercept)
    await engine._reject_caller_setup_entry("channel-1", entry)
    await entry["rejection_task"]
    engine.ari_client.hangup_channel.assert_not_awaited()


@pytest.mark.asyncio
async def test_final_shutdown_waits_for_caller_rejection_before_ari_disconnect():
    engine = _make_engine()
    entry = {"retired": False}
    engine._caller_setup_entries = {"channel-1": entry}
    entered, release = asyncio.Event(), asyncio.Event()
    async def hangup(_):
        entered.set()
        await release.wait()
        return True
    engine.ari_client.hangup_channel.side_effect = hangup
    reject = asyncio.create_task(engine._reject_caller_setup_entry("channel-1", entry))
    stop = None
    try:
        await asyncio.wait_for(entered.wait(), 1)
        stop = asyncio.create_task(engine._stop_outbound_scheduler(timeout_seconds=1))
        await asyncio.sleep(.02)
        assert not stop.done()
        release.set()
        await asyncio.wait_for(stop, 1)
        assert entry["rejection_task"].done()
    finally:
        release.set()
        await asyncio.gather(reject, *([stop] if stop else []), return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["insert", "called_number"])
async def test_final_old_partial_session_is_removed_before_successor_without_hanging_up_successor(stage, monkeypatch, tmp_path):
    from tests.test_deferred_transfer_commit_audio_gate import _build_engine
    monkeypatch.setenv("CALL_HISTORY_DB_PATH", str(tmp_path / "history.db"))
    monkeypatch.setenv("AGENTS_DB_PATH", str(tmp_path / "agents.db"))
    monkeypatch.setenv("CALL_HISTORY_ENABLED", "false")
    engine = _setup_race_engine()
    # Real cleanup owners with only PBX/provider effects replaced.
    initialized = _build_engine()
    for key, value in vars(initialized).items():
        engine.__dict__.setdefault(key, value)
    engine._persist_call_history = AsyncMock()
    engine._execute_post_call_tools = AsyncMock()
    engine.playback_manager.discard_terminal_playbacks = AsyncMock()
    engine.conversation_coordinator = None
    engine.ari_client.add_channel_to_bridge = AsyncMock(return_value=True)
    entered, release, successor_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original_save = Engine._save_session.__get__(engine)
    saved_old = []
    async def save(session, **kwargs):
        if kwargs.get("new"):
            saved_old.append(session)
            if stage == "insert":
                entered.set()
                await release.wait()
        return await original_save(session, **kwargs)
    engine._save_session = save
    original_read = engine.ari_client.send_command.side_effect
    async def read(method, resource, **kwargs):
        if stage == "called_number" and kwargs.get("params", {}).get("variable") == "DIALED_NUMBER":
            entered.set()
            await release.wait()
            return {"value": "1001"}
        return await original_read(method, resource, **kwargs)
    engine.ari_client.send_command.side_effect = read
    original_owned = engine._handle_caller_stasis_start_hybrid_owned
    async def owned(channel_id, channel, *, setup_entry):
        if setup_entry["timestamp"].endswith("02Z"):
            assert await engine.session_store.get_by_call_id(channel_id) is None
            successor_entered.set()
            return
        await original_owned(channel_id, channel, setup_entry=setup_entry)
    engine._handle_caller_stasis_start_hybrid_owned = owned
    tasks = [asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(engine, "channel-1",
        {"_stasis_entry_id": "2026-12-07T00:00:01Z"}))]
    try:
        await asyncio.wait_for(entered.wait(), 1)
        tasks.append(asyncio.create_task(Engine._handle_caller_stasis_start_hybrid(engine, "channel-1",
            {"_stasis_entry_id": "2026-12-07T00:00:02Z"})))
        await asyncio.sleep(0)
        assert not successor_entered.is_set()
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 1)
        assert len(saved_old) == 1 and successor_entered.is_set()
        engine.ari_client.hangup_channel.assert_not_awaited()
        assert await engine.session_store.get_by_call_id("channel-1") is None
    finally:
        release.set()
        pending = set(tasks) | set(getattr(engine, "_caller_setup_tasks", []))
        done, pending = await asyncio.wait(pending, timeout=2)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
