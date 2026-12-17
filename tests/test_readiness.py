"""Regression tests for bounded readiness queries and score selection."""
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from custom_components.zepp.readiness import async_fetch_readiness, select_readiness


def event(stamp, update, score, breathing=100, subtype="watch_score"):
    return {"timestamp": str(stamp), "timestampUpdate": str(update),
            "rdnsScore": str(score), "ahiScore": str(breathing), "subType": subtype}


def test_select_latest_revision_from_ascending_response():
    items = [event(100, 110, 71), event(200, 210, 80),
             event(200, 220, 88), event(100, 999, 99)]
    assert select_readiness(items, 100, 300) == {
        "readiness_score": 88, "breathing_score": 100}
    assert select_readiness(list(reversed(items)), 100, 300) == {
        "readiness_score": 88, "breathing_score": 100}


def test_invalid_scores_and_unrelated_events():
    items = [event(100, 110, 72, 98), event(200, 210, 88, 255),
             event(300, 310, -1, 101), event(250, 260, 100, 100, "watch_score_data")]
    assert select_readiness(items, 100, 300) == {
        "readiness_score": 88, "breathing_score": 98}


def test_stale_future_and_malformed_records_are_ignored():
    assert select_readiness([event(99, 110, 71), event(301, 320, 95),
                             {"subType": "watch_score", "timestamp": "bad"}], 100, 300) == {}


@pytest.mark.asyncio
async def test_request_is_bounded_and_filtered():
    now = datetime(2026, 12, 17, 3, tzinfo=timezone.utc)
    end = int(now.timestamp() * 1000)
    start = end - 7 * 86400000
    fetch = AsyncMock(return_value=[event(start, start + 1, 76),
                                    event(end - 86400000, end - 1, 88)])
    assert await async_fetch_readiness(fetch, None, "host", "token", "user", now) == {
        "readiness_score": 88, "breathing_score": 100}
    fetch.assert_awaited_once_with(None, "host", "token", "user", "readiness",
                                   sub_type="watch_score", from_ts=start, to_ts=end, limit=100)
