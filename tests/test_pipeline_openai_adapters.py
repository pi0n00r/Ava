# AI-NOTICE:Schema-Version=0.1
# AI-NOTICE:License=AGPL-3.0-or-later
# AI-NOTICE:Project=Ava

import asyncio
import base64
import json
import wave
from io import BytesIO
from unittest.mock import MagicMock

import pytest

from src.audio.resampler import convert_pcm16le_to_target_format
from src.config import AppConfig, OpenAIProviderConfig
from src.engine import _context_in_call_tool_names
from src.pipelines.openai import OpenAISTTAdapter, OpenAILLMAdapter, OpenAITTSAdapter
from src.pipelines.orchestrator import PipelineOrchestrator
from src.tools.base import Tool, ToolCategory, ToolDefinition, ToolPhase
from src.tools.registry import ToolRegistry


def _build_app_config() -> AppConfig:
    providers = {
        "openai": {
            "api_key": "test-key",
            "organization": "test-org",
            "project": "test-project",
            "realtime_base_url": "wss://api.openai.com/v1/realtime",
            "chat_base_url": "https://api.openai.com/v1",
            "tts_base_url": "https://api.openai.com/v1/audio/speech",
            "realtime_model": "gpt-realtime",
            "chat_model": "gpt-4o-mini",
            "tts_model": "gpt-4o-mini-tts",
            "voice": "alloy",
            "default_modalities": ["text"],
            "input_encoding": "linear16",
            "input_sample_rate_hz": 8000,
            "target_encoding": "mulaw",
            "target_sample_rate_hz": 8000,
            "chunk_size_ms": 20,
            "response_timeout_sec": 2.0,
        }
    }
    pipelines = {
        "openai_stack": {
            "stt": "openai_stt",
            "llm": "openai_llm",
            "tts": "openai_tts",
            "options": {
                "stt": {},
                "llm": {"use_realtime": False, "temperature": 0.5},
                "tts": {"format": {"encoding": "mulaw", "sample_rate": 8000}},
            },
        }
    }
    return AppConfig(
        default_provider="openai",
        providers=providers,
        asterisk={"host": "127.0.0.1", "username": "ari", "password": "secret"},
        llm={"initial_greeting": "hi", "prompt": "prompt", "model": "gpt-4o"},
        audio_transport="audiosocket",
        downstream_mode="stream",
        pipelines=pipelines,
        active_pipeline="openai_stack",
    )


class _MockWebSocket:
    def __init__(self):
        self.sent = []
        self._queue: asyncio.Queue = asyncio.Queue()
        self.closed = False

    async def send(self, data):
        self.sent.append(data)

    async def recv(self):
        return await self._queue.get()

    async def close(self):
        self.closed = True

    def push(self, message):
        self._queue.put_nowait(message)


class _FakeResponse:
    def __init__(self, body: bytes, status: int = 200):
        self._body = body
        self.status = status

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def read(self):
        return self._body

    async def text(self):
        return self._body.decode("utf-8", errors="ignore")


class _FakeSession:
    def __init__(self, body: bytes, status: int = 200):
        self._body = body
        self._status = status
        self.requests = []
        self.closed = False

    def post(self, url, json=None, data=None, headers=None, timeout=None):
        self.requests.append({"url": url, "json": json, "data": data, "headers": headers, "timeout": timeout})
        return _FakeResponse(self._body, status=self._status)

    async def close(self):
        self.closed = True


class _TimeoutStream:
    def __aiter__(self):
        return self

    async def __anext__(self):
        raise asyncio.TimeoutError("simulated first-token timeout")


class _FakeStreamingResponse(_FakeResponse):
    def __init__(self, content, status: int = 200):
        super().__init__(b"", status=status)
        self.content = content


class _FakeStreamingSession(_FakeSession):
    def __init__(self, content, status: int = 200):
        super().__init__(b"", status=status)
        self._content = content

    def post(self, url, json=None, data=None, headers=None, timeout=None):
        self.requests.append({"url": url, "json": json, "data": data, "headers": headers, "timeout": timeout})
        return _FakeStreamingResponse(self._content, status=self._status)


@pytest.mark.asyncio
async def test_openai_stt_adapter_transcribes(monkeypatch):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"text": "hello"}).encode("utf-8")
    fake_session = _FakeSession(body)
    adapter = OpenAISTTAdapter(
        "openai_stt",
        app_config,
        provider_config,
        {},
        session_factory=lambda: fake_session,
    )

    await adapter.start()
    await adapter.open_call("call-1", {})

    audio_buffer = b"\x00\x10" * 160  # 10 ms @ 16 kHz
    transcript = await adapter.transcribe("call-1", audio_buffer, 16000, {})
    assert transcript == "hello"
    request = fake_session.requests[0]
    assert request["url"].endswith("/audio/transcriptions")
    assert request["headers"]["Authorization"] == "Bearer test-key"
    assert request["data"] is not None


@pytest.mark.asyncio
async def test_openai_llm_adapter_chat_completion(monkeypatch):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"choices": [{"message": {"content": "hi there"}}]}).encode("utf-8")
    fake_session = _FakeSession(body)

    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {"use_realtime": False},
        session_factory=lambda: fake_session,
    )

    await adapter.start()
    summary_prompt = "Summarize the call. Do not use the agent persona."
    response = await adapter.generate(
        "call-1",
        "hello",
        {"system_prompt": summary_prompt},
        {"system_prompt": summary_prompt, "instructions": summary_prompt},
    )
    assert response.text == "hi there"

    request = fake_session.requests[0]
    assert request["json"]["model"] == "gpt-4o-mini"
    assert request["json"]["messages"][0] == {"role": "system", "content": summary_prompt}
    assert request["json"]["messages"][-1] == {"role": "user", "content": "hello"}


def _bind_realistic_tool(adapter, name="blind_transfer"):
    schema = {
        "type": "function",
        "function": {
            "name": name,
            "description": "Transfer through an authoritative configured destination",
            "parameters": {
                "type": "object",
                "properties": {
                    "destination": {"type": "string", "enum": ["jd", "operator"]}
                },
                "required": ["destination"],
            },
        },
    }
    definition = MagicMock()
    definition.phase = ToolPhase.IN_CALL
    definition.to_openai_schema.return_value = schema
    registry = MagicMock()
    registry.get.return_value = MagicMock(definition=definition)
    adapter.bind_tool_registry(registry)
    return schema


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ordinary_tools", "http_tools", "expected_names"),
    [
        (None, ["pbx_message_deposit"], ["pbx_message_deposit"]),
        ([], ["pbx_message_deposit"], ["pbx_message_deposit"]),
        (["ordinary_tool"], ["pbx_message_deposit"], ["ordinary_tool", "pbx_message_deposit"]),
        (["pbx_message_deposit"], ["pbx_message_deposit"], ["pbx_message_deposit"]),
        (
            ["ordinary_tool"],
            {"pbx_message_deposit": {"url": "https://example.invalid/deposit"}},
            ["ordinary_tool", "pbx_message_deposit"],
        ),
        (["ordinary_tool"], None, ["ordinary_tool"]),
    ],
)
async def test_agent_http_tool_projection_reaches_openai_wire_exactly(
    ordinary_tools, http_tools, expected_names
):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"choices": [{"message": {"content": "ok"}}]}).encode("utf-8")
    fake_session = _FakeSession(body)
    context_config = type(
        "Context",
        (),
        {
            "tools": ordinary_tools,
            "in_call_http_tools": http_tools,
        },
    )()
    names = _context_in_call_tool_names(context_config)
    assert names == expected_names

    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {"use_realtime": False},
        session_factory=lambda: fake_session,
    )
    definitions = {}
    for name in names:
        definition = MagicMock()
        definition.phase = ToolPhase.IN_CALL
        definition.to_openai_schema.return_value = {
            "type": "function",
            "function": {
                "name": name,
                "description": f"{name} schema",
                "parameters": {"type": "object", "properties": {}},
            },
        }
        definitions[name] = MagicMock(definition=definition)
    registry = MagicMock()
    registry.get.side_effect = definitions.get
    adapter.bind_tool_registry(registry)

    await adapter.start()
    await adapter.generate("call-1", "hello", {}, {"tools": names})

    wire_names = [
        item["function"]["name"] for item in fake_session.requests[0]["json"]["tools"]
    ]
    assert wire_names == expected_names
    assert wire_names.count("pbx_message_deposit") == (
        1 if "pbx_message_deposit" in expected_names else 0
    )


@pytest.mark.asyncio
async def test_agent_http_tool_wire_retains_global_inclusion_and_context_opt_out():
    class _Tool(Tool):
        def __init__(self, name, *, is_global=False):
            self._definition = ToolDefinition(
                name=name,
                description=f"{name} schema",
                category=ToolCategory.BUSINESS,
                is_global=is_global,
            )

        @property
        def definition(self):
            return self._definition

        async def execute(self, parameters, context):
            return {"status": "success"}

    registry = ToolRegistry.isolated()
    for tool in (
        _Tool("global_tool", is_global=True),
        _Tool("ordinary_tool"),
        _Tool("pbx_message_deposit"),
    ):
        registry.register_instance(tool)
    context_config = type(
        "Context",
        (),
        {
            "tools": ["ordinary_tool"],
            "in_call_http_tools": ["pbx_message_deposit"],
        },
    )()
    projected = _context_in_call_tool_names(context_config)
    enabled = [
        tool.definition.name
        for tool in registry.get_tools_for_context(
            ToolPhase.IN_CALL,
            context_tool_names=projected,
            disabled_global_tools=[],
        )
    ]
    disabled = [
        tool.definition.name
        for tool in registry.get_tools_for_context(
            ToolPhase.IN_CALL,
            context_tool_names=projected,
            disabled_global_tools=["global_tool"],
        )
    ]
    assert enabled == ["global_tool", "ordinary_tool", "pbx_message_deposit"]
    assert disabled == ["ordinary_tool", "pbx_message_deposit"]

    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"choices": [{"message": {"content": "ok"}}]}).encode("utf-8")
    fake_session = _FakeSession(body)
    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {"use_realtime": False},
        session_factory=lambda: fake_session,
    )
    adapter.bind_tool_registry(registry)
    await adapter.start()
    await adapter.generate("call-1", "hello", {}, {"tools": disabled})

    wire_names = [
        item["function"]["name"] for item in fake_session.requests[0]["json"]["tools"]
    ]
    assert wire_names == ["ordinary_tool", "pbx_message_deposit"]


def _extra_body_with_reserved_collisions():
    return {
        "reasoning_effort": "none", "keep_alive": -1,
        "model": "replacement", "messages": [], "tools": [{"unsafe": True}],
        "tool_choice": "required", "stream": False, "temperature": 99,
        "max_tokens": 999, "max_completion_tokens": 999,
        "functions": [{"unsafe": True}],
        "function_call": "unsafe", "parallel_tool_calls": True, "n": 99,
    }


@pytest.mark.asyncio
async def test_openai_llm_adapter_extra_body_preserves_owned_fields_and_tools():
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"choices": [{"message": {"content": "ok"}}]}).encode("utf-8")
    fake_session = _FakeSession(body)
    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {
            "temperature": 0.25, "max_tokens": 80, "tools": ["blind_transfer"],
            "extra_body": _extra_body_with_reserved_collisions(),
        },
        session_factory=lambda: fake_session,
    )
    schema = _bind_realistic_tool(adapter)

    await adapter.start()
    await adapter.generate("call-1", "hello", {}, {})

    payload = fake_session.requests[0]["json"]
    assert payload["reasoning_effort"] == "none"
    assert payload["keep_alive"] == -1
    assert payload["model"] == "gpt-4o-mini"
    assert payload["messages"][-1] == {"role": "user", "content": "hello"}
    assert payload["tools"] == [schema]
    assert payload["tool_choice"] == "auto"
    assert "stream" not in payload
    assert payload["temperature"] == 0.25
    assert payload["max_tokens"] == 80
    assert "max_completion_tokens" not in payload
    for key in ("functions", "function_call", "parallel_tool_calls", "n"):
        assert key not in payload


@pytest.mark.asyncio
async def test_openai_llm_stream_extra_body_preserves_stream_and_real_tools():
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    fake_session = _FakeStreamingSession(_TimeoutStream())
    adapter = OpenAILLMAdapter(
        "openai_llm", app_config, provider_config,
        {
            "temperature": 0.25, "max_tokens": 80, "tools": ["blind_transfer"],
            "extra_body": _extra_body_with_reserved_collisions(),
        },
        session_factory=lambda: fake_session,
    )
    schema = _bind_realistic_tool(adapter)

    await adapter.start()
    chunks = [chunk async for chunk in adapter.generate_stream("call-1", "hello", {}, {})]

    assert chunks == []
    payload = fake_session.requests[0]["json"]
    assert payload["reasoning_effort"] == "none"
    assert payload["keep_alive"] == -1
    assert payload["model"] == "gpt-4o-mini"
    assert payload["messages"][-1] == {"role": "user", "content": "hello"}
    assert payload["tools"] == [schema]
    assert payload["tool_choice"] == "auto"
    assert payload["stream"] is True
    assert payload["temperature"] == 0.25
    assert payload["max_tokens"] == 80
    assert "max_completion_tokens" not in payload
    for key in ("functions", "function_call", "parallel_tool_calls", "n"):
        assert key not in payload


@pytest.mark.asyncio
async def test_openai_llm_adapter_without_extra_body_uses_configured_token_limit(monkeypatch):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"choices": [{"message": {"content": "ok"}}]}).encode("utf-8")
    fake_session = _FakeSession(body)
    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {},
        session_factory=lambda: fake_session,
    )

    await adapter.start()
    await adapter.generate("call-1", "hello", {}, {})

    assert fake_session.requests[0]["json"] == {
        "model": "gpt-4o-mini",
        "messages": [
            {"role": "system", "content": "prompt"},
            {"role": "user", "content": "hello"},
        ],
        "temperature": 0.7,
        "max_tokens": 200,
    }


@pytest.mark.asyncio
async def test_openai_llm_uses_captured_registry_for_tool_schemas(monkeypatch):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"choices": [{"message": {"content": "ok"}}]}).encode("utf-8")
    fake_session = _FakeSession(body)
    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {"use_realtime": False},
        session_factory=lambda: fake_session,
    )
    definition = MagicMock()
    definition.phase = ToolPhase.IN_CALL
    definition.to_openai_schema.return_value = {
        "type": "function",
        "function": {
            "name": "captured_tool",
            "description": "Captured generation tool",
            "parameters": {"type": "object", "properties": {}},
        },
    }
    captured_tool = MagicMock(definition=definition)
    captured_registry = MagicMock()
    captured_registry.get.return_value = captured_tool
    live_registry = MagicMock()
    live_registry.get.return_value = None
    adapter.bind_tool_registry(captured_registry)
    monkeypatch.setattr("src.pipelines.openai.tool_registry", live_registry)

    await adapter.start()
    await adapter.generate(
        "call-1", "hello", {}, {"tools": ["captured_tool"]}
    )

    assert fake_session.requests[0]["json"]["tools"] == [
        definition.to_openai_schema.return_value
    ]
    captured_registry.get.assert_called_once_with("captured_tool")
    live_registry.get.assert_not_called()


def _tool_with_phase(name, phase):
    definition = MagicMock()
    definition.phase = phase
    definition.to_openai_schema.return_value = {
        "type": "function",
        "function": {"name": name, "description": name, "parameters": {"type": "object", "properties": {}}},
    }
    return MagicMock(definition=definition)


@pytest.mark.asyncio
async def test_openai_llm_stream_leaves_non_in_call_tools_out_of_the_request():
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    fake_session = _FakeStreamingSession(_SSEStream([{"choices": [{"delta": {"content": "ok"}}]}]))
    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {"use_realtime": False},
        session_factory=lambda: fake_session,
    )
    in_call = _tool_with_phase("in_call_tool", ToolPhase.IN_CALL)
    post_call = _tool_with_phase("post_call_tool", ToolPhase.POST_CALL)
    registry = MagicMock()
    registry.get.side_effect = {"in_call_tool": in_call, "post_call_tool": post_call}.get
    adapter.bind_tool_registry(registry)

    await adapter.start()
    _ = [
        chunk
        async for chunk in adapter.generate_stream(
            "call-1", "hello", {"system_prompt": "You are helpful."}, {"tools": ["in_call_tool", "post_call_tool"]}
        )
    ]

    assert fake_session.requests[0]["json"]["tools"] == [in_call.definition.to_openai_schema.return_value]


@pytest.mark.asyncio
async def test_openai_llm_stream_timeout_returns_empty_for_serial_fallback():
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    fake_session = _FakeStreamingSession(_TimeoutStream())
    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {"use_realtime": False, "timeout_sec": 1.5},
        session_factory=lambda: fake_session,
    )

    await adapter.start()
    chunks = [chunk async for chunk in adapter.generate_stream("call-1", "hello", {"system_prompt": "You are helpful."}, {})]

    assert chunks == []
    assert fake_session.requests[0]["json"]["stream"] is True
    assert fake_session.requests[0]["timeout"] == 1.5
    assert adapter._pending_tool_calls_by_call["call-1"] == []


class _SSEStream:
    def __init__(self, events):
        self._lines = [("data: " + json.dumps(e) + "\n").encode("utf-8") for e in events] + [b"data: [DONE]\n"]

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._lines:
            raise StopAsyncIteration
        return self._lines.pop(0)


async def _stream_tool_calls(tool_call_deltas):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    events = [{"choices": [{"delta": {"tool_calls": deltas}}]} for deltas in tool_call_deltas]
    adapter = OpenAILLMAdapter(
        "openai_llm",
        app_config,
        provider_config,
        {"use_realtime": False},
        session_factory=lambda: _FakeStreamingSession(_SSEStream(events)),
    )
    await adapter.start()
    _ = [chunk async for chunk in adapter.generate_stream("call-1", "hello", {"system_prompt": "You are helpful."}, {})]
    return adapter._pending_tool_calls_by_call["call-1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("arguments", ["", "  ", None, "null", {}, '{"reason":"done"}'])
async def test_openai_llm_generate_accepts_empty_and_object_tool_arguments(arguments):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"choices": [{"message": {"tool_calls": [
        {"id": "call_1", "function": {"name": "hangup_call", "arguments": arguments}}
    ]}}]}).encode("utf-8")
    adapter = OpenAILLMAdapter(
        "openai_llm", app_config, provider_config, {"use_realtime": False},
        session_factory=lambda: _FakeSession(body),
    )
    await adapter.start()

    result = await adapter.generate("call-1", "hello", {}, {})

    assert result.tool_calls[0]["parameters"] == ({"reason": "done"} if arguments == '{"reason":"done"}' else {})
    assert not result.metadata.get("rejected_tool_calls")


@pytest.mark.asyncio
@pytest.mark.parametrize("arguments", ["{", "[]", "false", 123, [1]])
async def test_openai_llm_generate_rejects_malformed_tool_arguments(arguments):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    body = json.dumps({"choices": [{"message": {"tool_calls": [
        {"id": "bad", "function": {"name": "hangup_call", "arguments": arguments}},
        {"id": "good", "function": {"name": "lookup", "arguments": '{"ext":"100"}'}},
    ]}}]}).encode("utf-8")
    adapter = OpenAILLMAdapter(
        "openai_llm", app_config, provider_config, {"use_realtime": False},
        session_factory=lambda: _FakeSession(body),
    )
    await adapter.start()

    result = await adapter.generate("call-1", "hello", {}, {})

    assert [(call["id"], call["parameters"]) for call in result.tool_calls] == [("good", {"ext": "100"})]
    assert result.metadata["rejected_tool_calls"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("arguments", ["", "  ", None, "null", {}])
async def test_openai_stream_accepts_empty_tool_arguments(arguments):
    calls = await _stream_tool_calls([
        [{"index": 0, "id": "empty", "function": {"name": "hangup_call", "arguments": arguments}}],
    ])

    assert [(call["id"], call["parameters"]) for call in calls] == [("empty", {})]


@pytest.mark.asyncio
@pytest.mark.parametrize("arguments", ["{", "[]", "false", 123, [1]])
async def test_openai_stream_rejects_malformed_arguments_without_dropping_valid_sibling(arguments):
    calls = await _stream_tool_calls([
        [{"index": 0, "id": "bad", "function": {"name": "hangup_call", "arguments": arguments}},
         {"index": 1, "id": "good", "function": {"name": "lookup", "arguments": '{"ext":'}}],
        [{"index": 1, "function": {"arguments": '"100"}'}}],
    ])

    assert [(call["id"], call["parameters"]) for call in calls] == [("good", {"ext": "100"})]


@pytest.mark.asyncio
async def test_openai_stream_rejected_call_preserves_tool_attempt():
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    events = [{"choices": [{"delta": {"tool_calls": [
        {"index": 0, "id": "bad", "function": {"name": "hangup_call", "arguments": "{"}}
    ]}, "finish_reason": "stop"}]}]
    adapter = OpenAILLMAdapter(
        "openai_llm", app_config, provider_config, {"use_realtime": False},
        session_factory=lambda: _FakeStreamingSession(_SSEStream(events)),
    )
    await adapter.start()

    assert [chunk async for chunk in adapter.generate_stream("call-1", "hello", {}, {})] == []
    assert adapter._pending_tool_calls_by_call["call-1"] == []
    assert adapter._finish_reason_by_call["call-1"] == "tool_calls"


@pytest.mark.asyncio
async def test_rejected_structured_stream_does_not_promote_compatibility_text_to_tool():
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    literal = 'blind_transfer{"destination":"jd"}'
    events = [{"choices": [{"delta": {
        "content": literal,
        "tool_calls": [{"index": 0, "id": "bad", "function": {
            "name": "blind_transfer", "arguments": "{",
        }}],
    }, "finish_reason": "tool_calls"}]}]
    adapter = OpenAILLMAdapter(
        "openai_llm", app_config, provider_config,
        {"use_realtime": False, "tools": ["blind_transfer"]},
        session_factory=lambda: _FakeStreamingSession(_SSEStream(events)),
    )
    _bind_realistic_tool(adapter)
    await adapter.start()

    chunks = [chunk async for chunk in adapter.generate_stream("call-1", "hello", {}, {})]

    assert chunks == []
    assert adapter._pending_tool_calls_by_call["call-1"] == []
    assert adapter._finish_reason_by_call["call-1"] == "tool_calls"


@pytest.mark.asyncio
async def test_openai_llm_stream_keeps_two_tool_calls_without_index_apart():
    calls = await _stream_tool_calls([
        [{"id": "call_a", "type": "function", "function": {"name": "hangup_call", "arguments": ""}}],
        [{"function": {"arguments": "{\"reason\":"}}],
        [{"function": {"arguments": "\"done\"}"}}],
        [{"id": "call_b", "type": "function", "function": {"name": "transfer", "arguments": "{\"to\":\"100\"}"}}],
    ])

    assert [(c["id"], c["name"], c["parameters"]) for c in calls] == [
        ("call_a", "hangup_call", {"reason": "done"}),
        ("call_b", "transfer", {"to": "100"}),
    ]


@pytest.mark.asyncio
async def test_openai_llm_stream_joins_fragments_that_repeat_id_without_index():
    calls = await _stream_tool_calls([
        [{"id": "call_a", "function": {"name": "hangup_call", "arguments": "{\"reason\":"}}],
        [{"id": "call_a", "function": {"name": "hangup_call", "arguments": "\"done\"}"}}],
    ])

    assert [(c["id"], c["name"], c["parameters"]) for c in calls] == [("call_a", "hangup_call", {"reason": "done"})]


@pytest.mark.asyncio
async def test_openai_llm_stream_still_merges_indexed_tool_calls():
    calls = await _stream_tool_calls([
        [{"index": 0, "id": "call_a", "function": {"name": "hangup_call", "arguments": ""}},
         {"index": 1, "id": "call_b", "function": {"name": "transfer", "arguments": ""}}],
        [{"index": 1, "function": {"arguments": "{\"to\":\"100\"}"}}],
        [{"index": 0, "function": {"arguments": "{}"}}],
    ])

    assert [(c["id"], c["name"], c["parameters"]) for c in calls] == [
        ("call_a", "hangup_call", {}),
        ("call_b", "transfer", {"to": "100"}),
    ]


@pytest.mark.asyncio
async def test_openai_llm_adapter_realtime(monkeypatch):
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])
    adapter = OpenAILLMAdapter("openai_llm", app_config, provider_config, {"use_realtime": True})

    mock_ws = _MockWebSocket()

    async def fake_connect(*args, **kwargs):
        return mock_ws

    monkeypatch.setattr("src.pipelines.openai.websockets.connect", fake_connect)

    await adapter.start()
    task = asyncio.create_task(
        adapter.generate(
            "call-1",
            "hello listener",
            {"system_prompt": "You are concise."},
            {"use_realtime": True},
        )
    )

    await asyncio.sleep(0)
    mock_ws.push(json.dumps({"type": "response.output_text.delta", "delta": "response"}))
    mock_ws.push(json.dumps({"type": "response.output_text.done"}))

    result = await task
    assert result == "response"

    session_event = json.loads(mock_ws.sent[0])
    assert session_event["type"] == "session.create"
    response_event = json.loads(mock_ws.sent[1])
    assert response_event["type"] == "response.create"


@pytest.mark.asyncio
async def test_openai_tts_adapter_synthesizes_chunks():
    app_config = _build_app_config()
    provider_config = OpenAIProviderConfig(**app_config.providers["openai"])

    pcm_audio = b"\x00\x10" * 160  # 20 ms @ 8 kHz
    buf = BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(8000)
        wf.writeframes(pcm_audio)
    wav_bytes = buf.getvalue()
    fake_session = _FakeSession(wav_bytes)

    adapter = OpenAITTSAdapter(
        "openai_tts",
        app_config,
        provider_config,
        {"response_format": "wav", "format": {"encoding": "mulaw", "sample_rate": 8000}},
        session_factory=lambda: fake_session,
    )

    await adapter.start()
    await adapter.open_call("call-1", {})

    chunks = [chunk async for chunk in adapter.synthesize("call-1", "Hello caller", {})]
    synthesized = b"".join(chunks)
    expected = convert_pcm16le_to_target_format(pcm_audio, "mulaw")

    assert synthesized == expected
    request = fake_session.requests[0]
    assert request["json"]["model"] == "gpt-4o-mini-tts"
    assert request["json"]["voice"] == "alloy"
    assert request["json"]["response_format"] == "wav"


@pytest.mark.asyncio
async def test_pipeline_orchestrator_registers_openai_adapters():
    app_config = _build_app_config()
    orchestrator = PipelineOrchestrator(app_config)
    await orchestrator.start()

    resolution = orchestrator.get_pipeline("call-1")
    assert isinstance(resolution.stt_adapter, OpenAISTTAdapter)
    assert isinstance(resolution.llm_adapter, OpenAILLMAdapter)
    assert isinstance(resolution.tts_adapter, OpenAITTSAdapter)
    assert resolution.tts_options["format"]["encoding"] == "mulaw"


@pytest.mark.asyncio
async def test_openai_llm_stream_keeps_distinct_ids_apart_when_they_share_index_zero():
    calls = await _stream_tool_calls([
        [{"index": 0, "id": "call_a", "type": "function", "function": {"name": "hangup_call", "arguments": "{\"reason\":\"done\"}"}}],
        [{"index": 0, "id": "call_b", "type": "function", "function": {"name": "transfer", "arguments": "{\"to\":\"100\"}"}}],
    ])

    assert [(c["id"], c["name"], c["parameters"]) for c in calls] == [
        ("call_a", "hangup_call", {"reason": "done"}),
        ("call_b", "transfer", {"to": "100"}),
    ]


@pytest.mark.asyncio
async def test_openai_llm_stream_continues_the_latest_call_that_shares_an_index():
    calls = await _stream_tool_calls([
        [{"index": 0, "id": "call_a", "function": {"name": "hangup_call", "arguments": "{}"}}],
        [{"index": 0, "id": "call_b", "function": {"name": "transfer", "arguments": "{\"to\":"}}],
        [{"index": 0, "function": {"arguments": "\"100\"}"}}],
    ])

    assert [(c["id"], c["name"], c["parameters"]) for c in calls] == [
        ("call_a", "hangup_call", {}),
        ("call_b", "transfer", {"to": "100"}),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("final_index", [0, None])
@pytest.mark.parametrize("repeat_final_id", [False, True])
async def test_openai_llm_stream_rejoins_interleaved_calls_sharing_an_index(final_index, repeat_final_id):
    """Repeated IDs and anonymous fragments must continue the same call once."""
    final_delta = {"function": {"arguments": '00"}'}}
    if final_index is not None:
        final_delta["index"] = final_index
    if repeat_final_id:
        final_delta["id"] = "call_a"
    calls = await _stream_tool_calls([
        [{"index": 0, "id": "call_a", "function": {"name": "transfer", "arguments": '{"target":'}}],
        [{"index": 0, "id": "call_b", "function": {"name": "check_extension_status", "arguments": '{"extension":"200"}'}}],
        [{"index": 0, "id": "call_a", "function": {"name": "transfer", "arguments": '"1'}}],
        [final_delta],
    ])

    assert [(c["id"], c["name"], c["parameters"]) for c in calls] == [
        ("call_a", "transfer", {"target": "100"}),
        ("call_b", "check_extension_status", {"extension": "200"}),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("interleave_other_call", [False, True])
async def test_openai_llm_stream_remembers_an_index_first_seen_on_a_known_id(interleave_other_call):
    """A late index must route anonymous fragments back to the original call."""
    deltas = [[{"id": "call_a", "function": {"name": "transfer", "arguments": '{"target":'}}]]
    if interleave_other_call:
        deltas.append([{"index": 0, "id": "call_b", "function": {"name": "hangup_call", "arguments": '{}'}}])
    deltas.extend([
        [{"index": 0, "id": "call_a", "function": {"arguments": '"1'}}],
        [{"index": 0, "function": {"arguments": '00"}'}}],
    ])
    calls = await _stream_tool_calls(deltas)

    expected = [("call_a", "transfer", {"target": "100"})]
    if interleave_other_call:
        expected.append(("call_b", "hangup_call", {}))
    assert [(c["id"], c["name"], c["parameters"]) for c in calls] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("host,day,models", [
    ("api.openai.com", 5, ["gpt-4o-mini-tts", "tts-1"]),
    ("api.openai.com", 6, ["gpt-4o-mini-tts"]),
    ("speech.example.invalid", 6, ["gpt-4o-mini-tts", "tts-1"]),
])
async def test_speech_retry_respects_native_retirement(monkeypatch, host, day, models):
    from datetime import datetime, timezone
    from src.pipelines import openai as pipeline

    clock = MagicMock()
    clock.now.return_value = datetime(2027, 1, day, tzinfo=timezone.utc)
    monkeypatch.setattr(pipeline, "datetime", clock)
    url = f"https://{host}/v1/audio/speech"
    session = _FakeSession(b"invalid model", 400)
    config = _build_app_config()
    provider = OpenAIProviderConfig(**{**config.providers["openai"], "tts_base_url": url})
    adapter = OpenAITTSAdapter("openai_tts", config, provider, {}, session_factory=lambda: session)
    await adapter.start()
    await adapter.open_call("test", {})
    with pytest.raises(RuntimeError, match="OpenAI TTS request failed"):
        _ = [chunk async for chunk in adapter.synthesize("test", "Hello", {})]
    assert [(r["url"], r["json"]["model"]) for r in session.requests] == [(url, m) for m in models]


@pytest.mark.parametrize("model,endpoint,effort", [
    ("gpt-6.2-example", "https://api.openai.com/v1", "none"),
    ("gpt-6-luna", "https://api.openai.com/v1", "low"),
    ("gpt-6-luna", "https://api.openai.com/v1", "none"),
    ("custom-compatible-model", "http://localhost:8080/v1", "none"),
    ("custom-model", "http://localhost:8080/v1", None),
])
def test_chat_payload_preserves_explicit_reasoning_without_model_refusals(model, endpoint, effort):
    config = _build_app_config()
    adapter = OpenAILLMAdapter("openai_llm", config,
        OpenAIProviderConfig(**config.providers["openai"]), {})
    options = {"chat_model": model, "chat_base_url": endpoint,
               "tools": ["blind_transfer"]}
    if effort is not None:
        options["reasoning_effort"] = effort
    payload = adapter._build_chat_payload("hello", {}, options)
    assert payload["model"] == model
    if effort is None:
        assert "reasoning_effort" not in payload
    else:
        assert payload["reasoning_effort"] == effort
