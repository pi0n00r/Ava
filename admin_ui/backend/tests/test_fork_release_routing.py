# AI-NOTICE:Schema-Version=0.1
# AI-NOTICE:License=AGPL-3.0-or-later
# AI-NOTICE:Project=Ava
# AI-NOTICE:Repository=https://github.com/pi0n00r/Ava

import sys
from pathlib import Path

BACKEND_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_ROOT))

from api import system  # noqa: E402


def test_updater_image_defaults_to_maintained_registry(monkeypatch):
    monkeypatch.delenv("AAVA_UPDATER_IMAGE_REMOTE", raising=False)
    monkeypatch.delenv("AAVA_GHCR_OWNER", raising=False)
    assert system._updater_remote_image_repo() == "ghcr.io/pi0n00r/asterisk-ai-voice-agent-updater"
    monkeypatch.setenv("AAVA_UPDATER_IMAGE_REMOTE", "ghcr.io/operator/updater")
    assert system._updater_remote_image_repo() == "ghcr.io/operator/updater"
