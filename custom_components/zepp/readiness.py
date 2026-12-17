"""Select recent Zepp readiness scores without depending on API order."""
from __future__ import annotations

from datetime import timedelta


async def async_fetch_readiness(fetch_events, session, host, token, userid, now):
    """Fetch a bounded window and select the newest valid score per metric."""
    end = int(now.timestamp() * 1000)
    start = int((now - timedelta(days=7)).timestamp() * 1000)
    events = await fetch_events(
        session, host, token, userid, "readiness",
        sub_type="watch_score", from_ts=start, to_ts=end, limit=100,
    )
    return select_readiness(events, start, end)


def select_readiness(events, start, end):
    """Prefer newer measurement dates, then newer revisions of the same day."""
    selected = {}
    for event in events:
        if event.get("subType") != "watch_score":
            continue
        try:
            stamp = int(event["timestamp"])
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        if not start <= stamp <= end:
            continue
        try:
            updated = int(event.get("timestampUpdate") or stamp)
        except (TypeError, ValueError, OverflowError):
            updated = stamp
        rank = (stamp, updated)
        for field, key in (("rdnsScore", "readiness_score"), ("ahiScore", "breathing_score")):
            raw = event.get(field)
            if isinstance(raw, bool) or not isinstance(raw, (str, int)):
                continue
            try:
                score = int(raw)
            except ValueError:
                continue
            if 0 <= score <= 100 and (key not in selected or rank > selected[key][0]):
                selected[key] = (rank, score)
    return {key: value for key, (_, value) in selected.items()}
