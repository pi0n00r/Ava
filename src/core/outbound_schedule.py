"""Shared normalization helpers for outbound campaign schedules."""

import re
from datetime import datetime, timezone
from typing import Any, Callable, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import structlog

logger = structlog.get_logger(__name__)


def normalize_outbound_daily_window(value: Any, default: str) -> Optional[str]:
    """Normalize legacy H:MM values while rejecting invalid clock times."""
    raw = str(value or default).strip()
    match = re.fullmatch(r"(\d{1,2}):([0-5]\d)", raw)
    if not match:
        return None
    hour = int(match.group(1))
    if hour > 23:
        return None
    return f"{hour:02d}:{match.group(2)}"


def outbound_campaign_in_window(
    campaign: dict[str, Any],
    now_utc: datetime,
    *,
    warn_invalid_daily: Optional[Callable[..., None]] = None,
) -> bool:
    """Apply the same schedule at polling and transactional dial admission."""
    try:
        campaign_id = str(campaign.get("id") or "").strip() or None
        if now_utc.tzinfo is None:
            logger.warning("Outbound campaign window rejected: current time is timezone-naive", campaign_id=campaign_id)
            return False
        tz_name = str(campaign.get("timezone") or "UTC").strip() or "UTC"
        try:
            tz = ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, ValueError):
            logger.warning("Outbound campaign window rejected: invalid timezone", campaign_id=campaign_id, timezone=tz_name)
            return False

        bounds: list[Optional[datetime]] = []
        for field in ("run_start_at_utc", "run_end_at_utc"):
            raw = str(campaign.get(field) or "").strip()
            if not raw:
                bounds.append(None)
                continue
            try:
                value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                if value.tzinfo is None:
                    value = value.replace(tzinfo=timezone.utc)
                bounds.append(value.astimezone(timezone.utc))
            except ValueError:
                logger.warning("Outbound campaign window rejected: invalid absolute bound", campaign_id=campaign_id, field=field)
                return False
        start, end = bounds
        if start is not None and end is not None and start > end:
            logger.warning("Outbound campaign window rejected: absolute start is after end", campaign_id=campaign_id)
            return False
        now = now_utc.astimezone(timezone.utc)
        if (start is not None and now < start) or (end is not None and now > end):
            return False

        raw_start = str(campaign.get("daily_window_start_local") or "09:00")
        raw_end = str(campaign.get("daily_window_end_local") or "17:00")
        daily_start = normalize_outbound_daily_window(raw_start, "09:00")
        daily_end = normalize_outbound_daily_window(raw_end, "17:00")
        if daily_start is None or daily_end is None:
            if warn_invalid_daily is not None:
                warn_invalid_daily(campaign_id=campaign_id, start_value=raw_start, end_value=raw_end)
            return False
        start_h, start_m = (int(p) for p in daily_start.split(":", 1))
        end_h, end_m = (int(p) for p in daily_end.split(":", 1))
        start_minute, end_minute = start_h * 60 + start_m, end_h * 60 + end_m
        local_now = now_utc.astimezone(tz)
        minute = local_now.hour * 60 + local_now.minute
        if start_minute == end_minute:
            return True
        if end_minute > start_minute:
            return start_minute <= minute <= end_minute
        return minute >= start_minute or minute <= end_minute
    except Exception:
        logger.warning("Outbound campaign window rejected after unexpected validation error", exc_info=True)
        return False
