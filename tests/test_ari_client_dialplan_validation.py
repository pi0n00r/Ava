"""Dialplan target validation must fail closed before ARI channel continuation."""

from unittest.mock import AsyncMock

import pytest

from src.ari_client import ARIClient


def _client(response):
    client = ARIClient.__new__(ARIClient)
    client.send_command = AsyncMock(return_value=response)
    return client


@pytest.mark.asyncio
async def test_dialplan_target_exists_reads_asterisk_function():
    client = _client({"value": "1"})

    exists = await client.dialplan_target_exists(
        "chan-1", context="aava-provider-failure", extension="s", priority=1
    )

    assert exists is True
    client.send_command.assert_awaited_once_with(
        "GET",
        "channels/chan-1/variable",
        params={"variable": "DIALPLAN_EXISTS(aava-provider-failure,s,1)"},
        tolerate_statuses=[404],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "expected"),
    [
        ({"value": "0"}, False),
        ({"value": "false"}, False),
        ({"status": 404}, None),
        ({}, None),
        (None, None),
    ],
)
async def test_dialplan_target_exists_distinguishes_missing_from_unavailable(response, expected):
    client = _client(response)

    assert await client.dialplan_target_exists(
        "chan-1", context="missing", extension="s", priority=1
    ) is expected


@pytest.mark.asyncio
async def test_dialplan_target_exists_rejects_function_argument_injection():
    client = _client({"value": "1"})

    assert not await client.dialplan_target_exists(
        "chan-1", context="safe),SHELL(id", extension="s", priority=1
    )
    client.send_command.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "expected"),
    [
        ({"status": 200}, True),
        ({"status": 204}, True),
        ({"status": 302}, None),
        ({"status": 400}, False),
        ({"status": 404}, False),
        ({"status": 500}, None),
        ({"status": 503}, None),
        ({"status": 503, "request_started": False}, False),
        ({"request_started": False}, False),
        ({"status": "invalid"}, None),
        ({}, None),
        (None, None),
    ],
)
async def test_continue_in_dialplan_returns_tri_state_status(response, expected):
    client = _client(response)

    assert await client.continue_in_dialplan(
        "chan-1", context="ext-queues", extension="1000", priority=1
    ) is expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "expected"),
    [({}, True), ({"status": 204}, True), ({"status": 500}, False), (None, False)],
)
async def test_set_channel_var_checks_ari_response_status(response, expected):
    client = _client(response)

    assert await client.set_channel_var("chan-1", "AI_AGENT", "demo") is expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "expected"),
    [
        ({"status": 200}, (True, 200)),
        ({"status": 204}, (True, 204)),
        ({}, (True, None)),
        ({"status": 400}, (False, 400)),
        ({"status": 404}, (False, 404)),
        ({"status": 409}, (False, 409)),
        ({"status": 503, "request_started": False}, (False, 503)),
        ({"request_started": False}, (False, None)),
        ({"status": 302}, (None, 302)),
        ({"status": 500}, (None, 500)),
        ({"status": 503}, (None, 503)),
        ({"status": "invalid"}, (None, None)),
        ({"status": 204.5}, (None, None)),
        ({"status": float("inf")}, (None, None)),
        ({"status": "204"}, (True, 204)),
        ({"status": True}, (None, None)),
        ({"unexpected": "payload"}, (None, None)),
        (None, (None, None)),
    ],
)
async def test_set_channel_var_result_returns_tri_state_outcome_and_status(response, expected):
    client = _client(response)

    outcome, status = await client.set_channel_var_result("chan-1", "AAVA_OUTBOUND", "1")
    assert outcome is expected[0]
    assert status == expected[1]
    client.send_command.assert_awaited_once_with(
        "POST",
        "channels/chan-1/variable",
        data={"variable": "AAVA_OUTBOUND", "value": "1"},
        allow_redirects=False,
    )


@pytest.mark.asyncio
async def test_set_channel_var_result_returns_indeterminate_on_transport_exception():
    client = _client({})
    client.send_command.side_effect = RuntimeError("connection reset")

    assert await client.set_channel_var_result("chan-1", "AAVA_OUTBOUND", "1") == (None, None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "expected"),
    [({"status": 204}, True), ({"status": 404}, True), ({"status": 500}, False)],
)
async def test_hangup_channel_checks_ari_response_status(response, expected):
    client = _client(response)

    assert await client.hangup_channel("chan-1") is expected


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["channel", "channel_id", "bridge", "bridge_id", "consent_var"])
@pytest.mark.parametrize("failure", ["http", "transport"])
async def test_media_client_logs_never_expose_signed_query_or_echoed_error(monkeypatch, entry, failure):
    from unittest.mock import Mock
    import aiohttp
    import src.ari_client as ari_module

    signature = "synthetic-private-fetch-token"
    uri = f"sound:https://media.invalid/prompt.ulaw?signature={signature}"
    log = Mock()
    monkeypatch.setattr(ari_module, "logger", log)

    class Response:
        status = 409
        async def __aenter__(self):
            return self
        async def __aexit__(self, *_):
            return False
        async def text(self):
            return f"failed: {uri}"

    client = ARIClient.__new__(ARIClient)
    client.http_url = "http://pbx.invalid/ari"
    client.http_session = Mock()
    if failure == "http":
        client.http_session.request.return_value = Response()
    else:
        client.http_session.request.side_effect = aiohttp.ClientError(uri)
    if entry == "channel":
        await client.play_media("channel", uri)
    elif entry == "channel_id":
        await client.play_media_on_channel_with_id("channel", uri, "playback")
    elif entry == "bridge":
        await client.play_audio_via_bridge("bridge", uri)
    elif entry == "bridge_id":
        await client.play_media_on_bridge_with_id("bridge", uri, "playback")
    else:
        await client.set_channel_var_result("channel", "AAVA_CONSENT_PLAYBACK", uri)
    assert log.mock_calls
    assert signature not in repr(log.mock_calls)
    assert not any(call.kwargs.get("exc_info") for call in log.mock_calls)


@pytest.mark.asyncio
async def test_variable_result_omits_escaped_exception_with_signed_media(monkeypatch):
    from unittest.mock import Mock, AsyncMock
    import src.ari_client as module
    secret = "sound:http://fixture.invalid/prompt?signature=private-token"
    client = _client({})
    client.send_command = AsyncMock(side_effect=RuntimeError(secret))
    log = Mock()
    monkeypatch.setattr(module, "logger", log)
    assert await client.set_channel_var_result("chan", "AAVA_CONSENT_PLAYBACK", secret) == (None, None)
    log.error.assert_called_once()
    assert "private-token" not in str(log.mock_calls)
    assert not log.error.call_args.kwargs.get("exc_info")
