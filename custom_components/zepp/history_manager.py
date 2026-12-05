"""Manage historical synchronization tasks and persistent checkpoints."""
from __future__ import annotations

import asyncio
import logging
from datetime import date

from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .const import DOMAIN
from .history_sync import async_sync_historical_data

_LOGGER = logging.getLogger(__name__)


async def _run(hass, entry_id, days):
    info = hass.data[DOMAIN][entry_id]
    store = Store(hass, 1, f"{DOMAIN}.history_checkpoint.{entry_id}")
    try:
        saved = await store.async_load() or {}
        today = dt_util.now().date()
        previous = saved.get("last_success_date")
        if days is None:
            if previous:
                elapsed = (today - date.fromisoformat(previous)).days
                if elapsed == 0 and not saved.get("retry_days"):
                    hass.data[DOMAIN]["history_sync_status"] = saved.get("status", {"status": "completed"})
                    async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")
                    return
                days = min(365, max(2, elapsed + 2, saved.get("retry_days", 0))) if elapsed >= 0 else 365
            else:
                days = 365
        # Remember pending work before querying, so interrupted imports retry.
        saved["retry_days"] = max(days, saved.get("retry_days", 0))
        await store.async_save(saved)
        await async_sync_historical_data(hass, info["data"], days=days)
        status = dict(hass.data[DOMAIN].get("history_sync_status", {}))
        if status.get("status") == "completed" and not status.get("issues"):
            if days >= saved["retry_days"] and (previous or days >= 365):
                saved = {"last_success_date": today.isoformat(), "status": status}
            elif days >= saved["retry_days"]:
                saved.pop("retry_days", None)
            await store.async_save(saved)
    except asyncio.CancelledError:
        hass.data[DOMAIN]["history_sync_status"] = {"status": "idle"}
        async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")
        raise
    except Exception as err:
        _LOGGER.warning("Zepp history task failed: %s", type(err).__name__)
        hass.data[DOMAIN]["history_sync_status"] = {"status": "failed", "issues": 1}
        async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")


def start_history_sync(hass, entry_id, days=None):
    """Start at most one sync per integration entry; serialize shared status."""
    info = hass.data[DOMAIN][entry_id]
    task = info.get("history_sync_task")
    if task and not task.done():
        return False
    lock = hass.data[DOMAIN].setdefault("history_sync_lock", asyncio.Lock())

    async def run_serialized():
        async with lock:
            await _run(hass, entry_id, days)

    info["history_sync_task"] = hass.async_create_task(run_serialized())
    return True
