"""Exercise startup seeding without importing the network-facing application."""
import ast
import os
from pathlib import Path


def test_operator_default_survives_restart_and_absent_prompt_is_seeded(tmp_path, monkeypatch):
    source = Path(__file__).resolve().parents[1] / "admin_ui/backend/main.py"
    tree = ast.parse(source.read_text())
    function = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_ensure_outbound_prompt_assets")
    namespace = {"os": os, "Path": Path}
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), namespace)
    assets = tmp_path / "assets/outbound_prompts/en-US"
    assets.mkdir(parents=True)
    media = tmp_path / "media"
    media.mkdir()
    (assets / "aava-consent-default.ulaw").write_bytes(b"bundled")
    (assets / "aava-voicemail-default.ulaw").write_bytes(b"new voicemail")
    custom = media / "aava-consent-default.ulaw"
    custom.write_bytes(b"operator recording of a different length")
    inode = custom.stat().st_ino
    monkeypatch.setenv("PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("AAVA_MEDIA_DIR", str(media))
    namespace["_ensure_outbound_prompt_assets"]()
    namespace["_ensure_outbound_prompt_assets"]()
    assert custom.read_bytes() == b"operator recording of a different length"
    assert custom.stat().st_ino == inode
    assert (media / "aava-voicemail-default.ulaw").read_bytes() == b"new voicemail"


def test_consent_playback_variable_is_redacted():
    from src.logging_config import sanitize_secrets, OUTBOUND_LEAD_CONTEXT_REDACTION
    value = sanitize_secrets(None, "debug", {"variable": "AAVA_CONSENT_PLAYBACK", "value": "private-prompt"})
    assert value["value"] == OUTBOUND_LEAD_CONTEXT_REDACTION
