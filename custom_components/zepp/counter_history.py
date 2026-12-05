"""Atomic prefix backfill for Recorder-owned cumulative sensors.

Uses Recorder internals from HA 2026.12; keep this isolated from normal imports.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
import logging
import math

from sqlalchemy import select
from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.db_schema import Statistics, StatisticsShortTerm
from homeassistant.components.recorder.statistics import (
    _adjust_sum_statistics,
    _import_statistics_with_session,
)
from homeassistant.components.recorder.tasks import RecorderTask
from homeassistant.helpers.recorder import session_scope

_LOGGER = logging.getLogger(__name__)


def historical_prefix(rows, boundary, tz):
    """Use only complete hours before the first hour covered by Recorder."""
    cutoff = boundary.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    result = []
    previous = 0.0
    seen = set()
    for row in sorted(rows, key=lambda row: row["start"].timestamp()):
        start = row["start"].astimezone(timezone.utc)
        if start + timedelta(hours=1) > cutoff:
            continue
        ts = start.timestamp()
        total = row["sum"]
        if (ts in seen or not math.isfinite(total) or total < previous
                or start.astimezone(timezone.utc).minute != 0
                or start.second != 0 or start.microsecond != 0):
            raise ValueError("Invalid cumulative historical series")
        seen.add(ts)
        previous = total
        result.append(dict(row, start=start.astimezone(timezone.utc)))
    return result


@dataclass(slots=True)
class _CounterBackfillTask(RecorderTask):
    statistic_id: str
    unit: str
    rows: list
    tz: object
    future: asyncio.Future

    def run(self, instance):
        """Read the boundary, shift existing sums and insert prefix atomically."""
        try:
            count = self._backfill(instance)
        except Exception as err:
            instance.hass.loop.call_soon_threadsafe(self._finish, None, err)
        else:
            instance.hass.loop.call_soon_threadsafe(self._finish, count, None)

    def _finish(self, count, error):
        if self.future.done():
            return
        if error is not None:
            self.future.set_exception(error)
        else:
            self.future.set_result(count)

    def _backfill(self, instance):
        with session_scope(session=instance.get_session()) as session:
            meta = instance.statistics_meta_manager.get_many(
                session, statistic_ids={self.statistic_id}
            ).get(self.statistic_id)
            if meta is None:
                return 0
            metadata_id, metadata = meta
            if not metadata["has_sum"] or metadata["unit_of_measurement"] != self.unit:
                return 0

            def first(table):
                return session.execute(
                    select(table.start_ts, table.sum, table.state)
                    .where(table.metadata_id == metadata_id)
                    .order_by(table.start_ts)
                    .limit(1)
                ).first()

            short = first(StatisticsShortTerm)
            long = first(Statistics)
            # A live Recorder baseline is required. Do not initialize a second
            # independent cumulative series before Recorder starts compiling.
            if short is None or short.sum is None:
                return 0
            earliest = min(row.start_ts for row in (short, long) if row is not None)
            boundary = datetime.fromtimestamp(earliest, timezone.utc)
            rows = historical_prefix(self.rows, boundary, self.tz)
            if not rows:
                return 0

            offset = rows[-1]["sum"]
            # If the first short-term row belongs to the first recorded hour,
            # its state minus sum is the initial daily counter zero point.
            # Recover activity before the first Recorder sample, including the
            # partial hour, without inventing hourly measurements.
            first_short = datetime.fromtimestamp(short.start_ts, timezone.utc)
            if (boundary.replace(minute=0, second=0, microsecond=0)
                    == first_short.replace(minute=0, second=0, microsecond=0)
                    and short.state is not None
                    and math.isfinite(short.state) and math.isfinite(short.sum)
                    and 0 <= short.sum <= short.state
                    and short.state - short.sum >= 0):
                day_start = datetime.combine(
                    first_short.astimezone(self.tz).date(), time.min, tzinfo=self.tz
                )
                prior_days = [row for row in rows if row["start"] < day_start]
                prior_total = prior_days[-1]["sum"] if prior_days else 0.0
                baseline = short.state - short.sum
                if offset - prior_total > baseline:
                    # Zepp's hourly values disagree with the live zero point.
                    # Keep earlier days, but do not import overlapping or
                    # contradictory detail for the transition day.
                    rows = prior_days
                    if not rows:
                        return 0
                offset = prior_total + baseline
            # Shift before inserting, so the newly imported rows are untouched.
            # Both updates and the insert share a single Recorder transaction.
            for table, first_row in ((Statistics, long), (StatisticsShortTerm, short)):
                if first_row is not None:
                    _adjust_sum_statistics(
                        session, table, metadata_id,
                        datetime.fromtimestamp(first_row.start_ts, timezone.utc), offset
                    )
            if not _import_statistics_with_session(
                instance, session, metadata, rows, Statistics
            ):
                raise RuntimeError("Recorder rejected counter backfill")
            session.flush()
            return len(rows)


async def async_backfill_counter(hass, statistic_id, unit, rows, tz):
    """Serialize the atomic backfill with Recorder's own compilation tasks."""
    future = hass.loop.create_future()
    get_instance(hass).queue_task(
        _CounterBackfillTask(statistic_id, unit, rows, tz, future)
    )
    return await future
