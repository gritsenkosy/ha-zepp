"""Regression tests for recent heart-rate history reconciliation."""
import base64
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from zoneinfo import ZoneInfo

import pytest

from custom_components.zepp import heart_rate_history as module


TZ = ZoneInfo("Asia/Krasnoyarsk")
NOW = datetime(2026, 12, 5, 18, 30, tzinfo=TZ)


def band(day="2026-12-05", samples=None):
    raw = bytearray(1440)
    for minute, value in (samples or {}).items():
        raw[minute] = value
    return {"date_time": day, "data_hr": base64.b64encode(raw).decode()}


def test_aggregate_and_leave_recent_hours_for_recorder():
    rows = module.hourly_heart_rate([band(samples={
        9*60: 70, 9*60+5: 100, 9*60+15: 80, 9*60+20: 255,
        16*60: 72, 17*60: 89, 18*60: 99,
    })], NOW, TZ)
    assert rows == [
        {"start": datetime(2026, 12, 5, 2, tzinfo=timezone.utc),
         "min": 70, "mean": 83.3, "max": 100},
        {"start": datetime(2026, 12, 5, 9, tzinfo=timezone.utc),
         "min": 72, "mean": 72, "max": 72},
    ]


def test_empty_malformed_and_duplicate_samples():
    item = band(samples={60: 70, 61: 80})
    rows = module.hourly_heart_rate([item, item, band(),
        {"date_time": "bad", "data_hr": "?"}, band("2026-12-06", {0: 80})],
        NOW, TZ)
    assert len(rows) == 1
    assert rows[0]["mean"] == 75


def test_changed_rows_fill_gaps_and_do_not_preempt_latest():
    rows = module.hourly_heart_rate([band(samples={
        9*60: 70, 10*60: 80, 11*60: 90, 12*60: 100,
    })], NOW, TZ)
    existing = [dict(rows[0], start=rows[0]["start"].isoformat()),
                dict(rows[2], start=rows[2]["start"].isoformat(), mean=77)]
    assert module.changed_rows(rows, existing, rows[3]["start"]) == rows[1:3]
    assert module.changed_rows(rows, [dict(r, start=r["start"].isoformat())
            for r in rows], rows[3]["start"]) == []


@pytest.mark.asyncio
async def test_import_only_heart_rate_with_existing_metadata(monkeypatch):
    eid = "sensor.custom_heart_rate"
    metadata = {"statistic_id": eid, "source": "recorder",
                "unit_of_measurement": "bpm", "unit_class": None,
                "has_sum": False, "mean_type": module.StatisticMeanType.ARITHMETIC,
                "name": None}
    registry = Mock()
    monkeypatch.setattr(module.er, "async_get", Mock(return_value=registry))
    monkeypatch.setattr(module.er, "async_entries_for_config_entry", Mock(return_value=[
        entity(eid, "test_heart_rate"),
        entity("sensor.other_heart_rate", "other_heart_rate", disabled=True),
    ]))
    recorder = Mock()
    recorder.async_add_executor_job = AsyncMock(return_value={eid: (1, metadata)})
    monkeypatch.setattr(module, "get_instance", Mock(return_value=recorder))
    importer = Mock()
    monkeypatch.setattr(module, "async_import_statistics", importer)
    rows = module.hourly_heart_rate([band(samples={9*60: 70, 10*60: 80})], NOW, TZ)
    services = Mock()
    services.async_call = AsyncMock(return_value={"statistics": {eid: [
        dict(rows[0], start=rows[0]["start"].isoformat(), mean=77),
        dict(rows[1], start=rows[1]["start"].isoformat()),
    ]}})
    hass = SimpleNamespace(services=services, config=SimpleNamespace(time_zone=str(TZ)))
    items = [band(samples={9*60: 70, 10*60: 80})]
    assert await module.async_reconcile_heart_rate(hass, "test", items, NOW) == 1
    importer.assert_called_once_with(hass, metadata, [rows[0]])
    importer.reset_mock()
    metadata["has_sum"] = True
    assert await module.async_reconcile_heart_rate(hass, "test", items, NOW) == 0
    importer.assert_not_called()


def test_dst_transition_day_is_skipped():
    tz = ZoneInfo("Europe/Amsterdam")
    assert module.hourly_heart_rate([band("2026-10-25", {60: 75})],
        datetime(2026, 10, 26, 12, tzinfo=tz), tz) == []


def entity(eid, unique_id, disabled=False, platform="zepp", domain="sensor"):
    return SimpleNamespace(entity_id=eid, unique_id=unique_id,
        disabled=disabled, platform=platform, domain=domain)


@pytest.mark.parametrize("entries,expected", [
    ([entity("sensor.bip", "BIP_heart_rate"),
      entity("sensor.old", "OLD_heart_rate", disabled=True)], "sensor.bip"),
    ([entity("sensor.bip", "BIP_heart_rate"),
      entity("sensor.old", "OLD_heart_rate")], None),
    ([entity("sensor.old", "OLD_heart_rate", disabled=True)], None),
    ([], None),
    ([entity("sensor.bip", "BIP_heart_rate"),
      entity("sensor.resting", "BIP_resting_hr"),
      entity("sensor.sleep", "BIP_sleep_rhr"),
      entity("sensor.foreign", "other_heart_rate", platform="other")], "sensor.bip"),
])
def test_select_only_enabled_pulse_sensor(monkeypatch, entries, expected):
    registry = Mock()
    lookup = Mock(return_value=entries)
    monkeypatch.setattr(module.er, "async_entries_for_config_entry", lookup)
    assert module.active_heart_rate_entity_id(registry, "entry-123") == expected
    lookup.assert_called_once_with(registry, "entry-123")
