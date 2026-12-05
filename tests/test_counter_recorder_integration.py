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


def test_transition_and_repeat(tmp_path):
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
    assert task._backfill(instance) == 2
    with sessions() as session:
        assert session.scalar(select(StatisticsShortTerm.sum)) == 1135
        assert list(session.scalars(select(Statistics.sum).order_by(Statistics.start_ts))) == [1000, 1100]
    assert task._backfill(instance) == 0
    with sessions() as session:
        assert session.scalar(select(StatisticsShortTerm.sum)) == 1135
    engine.dispose()
