"""Reconcile recent hourly heart-rate statistics with Zepp minute samples."""
from __future__ import annotations

import base64
import binascii
from datetime import datetime, timedelta, timezone
import logging
import math
from zoneinfo import ZoneInfo

from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.models import StatisticMeanType
from homeassistant.components.recorder.statistics import (
    async_import_statistics,
    get_metadata,
)
from homeassistant.helpers import entity_registry as er

from .const import DOMAIN

_LOGGER = logging.getLogger(__name__)
HOUR = timedelta(hours=1)


def hourly_heart_rate(items, now, tz):
    """Aggregate valid minute samples into UTC hours, skipping open hours.

    Zepp encodes minute positions in local wall time. Skip DST transition
    days because ambiguous/nonexistent minutes cannot be resolved reliably.
    """
    cutoff = now.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    # Leave an extra hour for Recorder's own rollup and startup catch-up.
    cutoff -= HOUR
    samples = {}
    for item in items:
        try:
            day = datetime.strptime(item["date_time"], "%Y-%m-%d").replace(tzinfo=tz)
            raw = base64.b64decode(item.get("data_hr") or "", validate=True)
        except (KeyError, TypeError, ValueError, binascii.Error):
            continue
        if len(raw) != 1440:
            continue
        if day.utcoffset() != (day + timedelta(days=1)).utcoffset():
            continue
        for minute, value in enumerate(raw):
            if not 20 <= value <= 240:
                continue
            stamp = (day + timedelta(minutes=minute)).astimezone(timezone.utc)
            hour = stamp.replace(minute=0, second=0, microsecond=0)
            if hour < cutoff:
                samples.setdefault(hour, {})[stamp] = value
    return [
        {"start": hour, "min": float(min(values.values())),
         "mean": round(sum(values.values()) / len(values), 1),
         "max": float(max(values.values()))}
        for hour, values in sorted(samples.items())
    ]


def changed_rows(rows, existing, latest_compiled):
    """Only update closed hours that Recorder has already passed."""
    old = {datetime.fromisoformat(row["start"]): row for row in existing}
    changed = []
    for row in rows:
        stamp = row["start"]
        if stamp >= latest_compiled:
            continue
        previous = old.get(stamp)
        if previous is None or any(
            previous.get(key) is None
            or not math.isclose(previous[key], row[key], abs_tol=0.01)
            for key in ("min", "mean", "max")
        ):
            changed.append(row)
    return changed


def active_heart_rate_entity_id(registry, entry_id):
    """Resolve the only enabled pulse sensor belonging to this config entry."""
    candidates = [
        entity.entity_id
        for entity in er.async_entries_for_config_entry(registry, entry_id)
        if entity.platform == DOMAIN
        and entity.domain == "sensor"
        and entity.unique_id.endswith("_heart_rate")
        and not entity.disabled
    ]
    return candidates[0] if len(candidates) == 1 else None


async def async_reconcile_heart_rate(hass, entry_id, items, now):
    """Import only changed heart-rate hours, with no writes to counter series."""
    entity_id = active_heart_rate_entity_id(er.async_get(hass), entry_id)
    if not entity_id or not hass.services.has_service("recorder", "get_statistics"):
        return 0
    rows = hourly_heart_rate(items, now, ZoneInfo(hass.config.time_zone))
    if not rows:
        return 0
    recorder = get_instance(hass)
    metadata = await recorder.async_add_executor_job(
        lambda: get_metadata(hass, statistic_ids={entity_id})
    )
    if entity_id not in metadata:
        return 0
    _, meta = metadata[entity_id]
    if (meta["source"] != "recorder" or meta["unit_of_measurement"] != "bpm"
            or meta["has_sum"] or meta["mean_type"] != StatisticMeanType.ARITHMETIC):
        return 0
    response = await hass.services.async_call(
        "recorder", "get_statistics",
        {"statistic_ids": [entity_id], "start_time": rows[0]["start"].isoformat(),
         "period": "hour", "types": ["min", "mean", "max"]},
        blocking=True, return_response=True,
    )
    existing = response["statistics"].get(entity_id, [])
    if not existing:
        return 0
    # A later existing hourly row is evidence that Recorder has already
    # passed the candidate interval. Avoid preempting future hourly inserts.
    latest = max(datetime.fromisoformat(row["start"]) for row in existing)
    updates = changed_rows(rows, existing, latest)
    if updates:
        async_import_statistics(hass, dict(meta), updates)
        _LOGGER.debug("Queued %d corrected Zepp heart-rate hours", len(updates))
    return len(updates)
