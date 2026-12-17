# AI-NOTICE:Schema-Version=0.1
# AI-NOTICE:License=AGPL-3.0-or-later
# AI-NOTICE:Project=Ava
# AI-NOTICE:Repository=https://github.com/pi0n00r/Ava

import asyncio
from types import SimpleNamespace

import pytest

from src.core.models import CallSession
from src.core.session_store import SessionStore
from src.engine import Engine


@pytest.mark.asyncio
async def test_transport_queue_normalizes_audio_and_rejects_recycled_call():
    store = SessionStore()
    first = CallSession(call_id="same-id", caller_channel_id="same-id")
    await store.upsert_call(first)
    observed = []
    harness = SimpleNamespace(
        session_store=store,
        _note_pipeline_input_audio=lambda session, pcm: observed.append((session, pcm)),
        _pipeline_audio_item=lambda session, pcm: pcm,
    )
    queue = asyncio.Queue()
    source = b"\x00\x10" * 160  # 20 ms of 8 kHz PCM16
    Engine._queue_transport_pipeline_pcm(harness, first, queue, source, 8000)
    assert len(queue.get_nowait()) == 640  # 20 ms of 16 kHz PCM16
    assert observed[0][0] is first
    assert first.pipeline_16k_resample_state is not None

    replacement = CallSession(call_id="same-id", caller_channel_id="same-id")
    await store.upsert_call(replacement)
    Engine._queue_transport_pipeline_pcm(harness, first, queue, source, 8000)
    assert queue.empty()
    assert len(observed) == 1
    Engine._queue_transport_pipeline_pcm(harness, replacement, queue, source, 8000)
    assert len(queue.get_nowait()) == 640
    assert replacement.pipeline_16k_resample_state is not first.pipeline_16k_resample_state
