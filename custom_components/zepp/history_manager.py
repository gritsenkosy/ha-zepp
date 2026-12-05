"""Manage historical sync tasks and persistent checkpoints per config entry."""
from __future__ import annotations

import asyncio
import datetime
import logging
from contextlib import suppress

from homeassistant.helpers.storage import Store
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.util import dt as dt_util

from .const import DOMAIN
from .history_sync import async_sync_historical_data

_LOGGER = logging.getLogger(__name__)


class HistoryManager:
    def __init__(self, hass, entry):
        self.hass = hass
        self.entry = entry
        self.store = Store(hass, 1, f"{DOMAIN}.history_checkpoint.{entry.entry_id}")
        self.task = None

    async def async_startup(self):
        try:
            checkpoint = await self.store.async_load() or {}
            last = datetime.date.fromisoformat(checkpoint["date"])
        except (KeyError, ValueError, TypeError):
            checkpoint = {}
            last = None
        today = dt_util.now().date()
        if last is not None and last <= today:
            self.hass.data[DOMAIN][self.entry.entry_id]["history_sync_status"] = checkpoint.get("status", {})
            async_dispatcher_send(self.hass, f"{DOMAIN}_history_sync_update")
            return
        # Only backfill automatically once; manual synchronization remains available.
        self.start(365, automatic=True)

    def start(self, days=365, automatic=False):
        if self.task is not None and not self.task.done():
            return
        self.task = self.hass.async_create_task(self._run(days, automatic))

    async def _run(self, days, automatic):
        info = self.hass.data[DOMAIN][self.entry.entry_id]
        try:
            count = await async_sync_historical_data(
                self.hass, self.entry.data, days=days, entry_id=self.entry.entry_id
            )
            status = info.get("history_sync_status", {})
            if automatic and count and status.get("status") == "completed":
                await self.store.async_save({"date": dt_util.now().date().isoformat(), "status": status})
        except Exception:
            _LOGGER.exception("Zepp history synchronization failed")
            info.setdefault("history_sync_status", {}).update(status="failed")
            async_dispatcher_send(self.hass, f"{DOMAIN}_history_sync_update")

    async def async_stop(self):
        if self.task and not self.task.done():
            self.task.cancel()
            with suppress(asyncio.CancelledError):
                await self.task
