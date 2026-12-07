"""Shared interpretation of persisted outbound campaign settings."""

import hashlib
import json

from typing import Any, Mapping, Optional


VOICEMAIL_RECORDING_REQUIRED = (
    "Voicemail drop is enabled but no voicemail recording is set. "
    "Upload/generate voicemail before starting."
)


def voicemail_drop_enabled(value: Optional[int]) -> bool:
    """Decode the persisted 0/1 flag, defaulting only absent/None to enabled.

    Campaign requests supply booleans and SQLite returns integers. Keep the
    legacy enabled default for campaigns without this setting, but preserve 0.
    """
    return True if value is None else bool(int(value))


def consent_gate_enabled(value: Optional[int]) -> bool:
    """Decode the persisted 0/1 consent flag, defaulting only absent/None to disabled.

    Raise TypeError/ValueError on corrupt values rather than silently falling
    back to False and bypassing an intended consent gate.
    """
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if stripped not in {"0", "1"}:
            raise ValueError(f"Invalid consent_enabled flag: {value!r}")
        return stripped == "1"
    if isinstance(value, int):
        if value not in (0, 1):
            raise ValueError(f"Invalid consent_enabled flag: {value!r}")
        return bool(value)
    raise TypeError(f"Invalid consent_enabled flag type: {type(value).__name__}")


def validate_voicemail_recording(campaign: Mapping[str, Any]) -> None:
    """Require a configured recording when a campaign is entering/staying running."""
    if voicemail_drop_enabled(campaign.get("voicemail_drop_enabled")) and not str(
        campaign.get("voicemail_drop_media_uri") or ""
    ).strip():
        raise ValueError(VOICEMAIL_RECORDING_REQUIRED)


def campaign_media_revision(campaign: Mapping[str, Any]) -> str:
    """Bind each attempt to the media and consent contract qualified at Start."""
    consent = consent_gate_enabled(campaign.get("consent_enabled"))
    voicemail = voicemail_drop_enabled(campaign.get("voicemail_drop_enabled"))
    contract = {
        "consent": consent, "voicemail": voicemail,
        "consent_uri": str(campaign.get("consent_media_uri") or "").strip() if consent else "",
        "voicemail_uri": str(campaign.get("voicemail_drop_media_uri") or "").strip() if voicemail else "",
        "consent_timeout": campaign.get("consent_timeout_seconds") if consent else None,
    }
    return hashlib.sha256(json.dumps(contract, sort_keys=True).encode()).hexdigest()


def validate_outbound_recordings(campaign: Mapping[str, Any]) -> None:
    validate_voicemail_recording(campaign)
    if consent_gate_enabled(campaign.get("consent_enabled")) and not str(campaign.get("consent_media_uri") or "").strip():
        raise ValueError("Consent gate is enabled but no consent recording is set")
