"""Exercise the actual HA Recorder schema and transaction helpers on SQLite."""
import asyncio
from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
import sys
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from homeassistant.components.recorder.db_schema import Base, Statistics, StatisticsShortTerm, StatisticsMeta
from homeassistant.components.recorder.models import StatisticMeanType
from homeassistant.components.recorder.statistics import _import_statistics_with_session

spec = importlib.util.spec_from_file_location(
    "zepp_counter_history",
    Path(__file__).parents[1] / "custom_components/zepp/counter_history.py",
)
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


@pytest.mark.parametrize('fail_import', [False, True])
def test_transition_and_repeat(tmp_path, monkeypatch, fail_import):
    engine = create_engine(f"sqlite:///{tmp_path / 'recorder.db'}")
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    start = datetime(2026, 12, 4, tzinfo=timezone.utc)
    boundary = start + timedelta(days=1, hours=11)
    metadata = dict(statistic_id="sensor.test_steps", source="recorder",
                    unit_of_measurement="steps", unit_class=None,
                    mean_type=StatisticMeanType.NONE, has_sum=True, name=None)
    with sessions.begin() as session:
        meta = StatisticsMeta(**metadata)
        session.add(meta)
        session.flush()
        mid = meta.id
        session.add(StatisticsShortTerm(metadata_id=mid, start_ts=boundary.timestamp(),
                                        state=135, sum=0))
    instance = Mock()
    instance.get_session.side_effect = sessions
    instance.max_bind_vars = 999
    instance.statistics_meta_manager.get_many.return_value = {"sensor.test_steps": (mid, metadata)}
    instance.statistics_meta_manager.update_or_add.return_value = (False, mid)
    rows = [
        dict(start=start, state=1000, sum=1000),
        dict(start=boundary-timedelta(hours=1), state=100, sum=1100),
    ]
    task = module._CounterBackfillTask("sensor.test_steps", "steps", rows, timezone.utc, Mock())
    if fail_import:
        def fail(*args):
            raise RuntimeError("forced import failure")
        monkeypatch.setattr(module, "_import_statistics_with_session", fail)
        with pytest.raises(RuntimeError, match="forced import failure"):
            task._backfill(instance)
        with sessions() as session:
            assert session.scalar(select(StatisticsShortTerm.sum)) == 0
            assert list(session.scalars(select(Statistics.sum))) == []
        engine.dispose()
        return
    assert task._backfill(instance) == 2
    with sessions() as session:
        assert session.scalar(select(StatisticsShortTerm.sum)) == 1135
        assert list(session.scalars(select(Statistics.sum).order_by(Statistics.start_ts))) == [1000, 1100]
    assert task._backfill(instance) == 0
    with sessions() as session:
        assert session.scalar(select(StatisticsShortTerm.sum)) == 1135
    engine.dispose()


def test_prefix_excludes_overlapping_hour():
    boundary = datetime(2026, 12, 5, 11, 35, tzinfo=timezone.utc)
    rows = [
        dict(start=boundary.replace(hour=hour, minute=0), state=hour, sum=hour)
        for hour in (9, 10, 11, 12)
    ]
    assert [row["start"].hour for row in module.historical_prefix(
        rows, boundary, timezone.utc
    )] == [9, 10]


def test_prefix_rejects_decreasing_sum():
    boundary = datetime(2026, 12, 5, 11, tzinfo=timezone.utc)
    rows = [
        dict(start=boundary-timedelta(hours=2), state=100, sum=100),
        dict(start=boundary-timedelta(hours=1), state=20, sum=20),
    ]
    with pytest.raises(ValueError):
        module.historical_prefix(rows, boundary, timezone.utc)
