"""Historical data synchronization for Zepp (Amazfit) into Home Assistant."""
from __future__ import annotations

import asyncio
import base64
import datetime
import logging
import math
from typing import Any

from homeassistant.components.recorder.models import StatisticData, StatisticMetaData
from homeassistant.components.recorder.statistics import async_import_statistics
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.util import dt as dt_util

from .api import (
    ZeppAuthError,
    async_fetch_band_data,
    async_fetch_user_events,
    async_fetch_v2_events,
    async_fetch_sport_load,
    decode_band_summary,
)
from .const import CONF_APPTOKEN, CONF_REGION_HOST, CONF_USERID, DOMAIN

_LOGGER = logging.getLogger(__name__)


async def _fetch_extra_history(session, host, token, userid, start, end, tz):
    """Fetch additional measurements without altering activity counters."""
    daily = {k: {} for k in ("resting_hr", "readiness_score", "breathing_score",
                            "training_load_today", "training_load")}
    hr_samples = {}
    failures = 0

    def number(value, lower=0, upper=None):
        if isinstance(value, bool):
            return None
        try:
            value = float(value)
        except (ValueError, TypeError, OverflowError):
            return None
        return value if math.isfinite(value) and value >= lower and (upper is None or value <= upper) else None

    def timestamp(value):
        n = number(value)
        if n is None:
            return None
        try:
            return datetime.datetime.fromtimestamp(n / 1000, tz=datetime.timezone.utc)
        except (ValueError, OverflowError, OSError):
            return None

    def put(key, day, value, rank):
        if value is None or not start.date() <= day <= end.date():
            return
        previous = daily[key].get(day)
        if previous is None or rank > previous[0]:
            daily[key][day] = (rank, value)

    cursor = start
    while cursor < end:
        stop = min(cursor + datetime.timedelta(days=30), end)
        lo, hi = int(cursor.timestamp()*1000), int(stop.timestamp()*1000)-1
        for kind in ("pai", "readiness", "hrv", "sport"):
            try:
                if kind == "sport":
                    items = await async_fetch_sport_load(session, host, token, userid,
                        cursor.date().isoformat(), stop.date().isoformat(), limit=500)
                elif kind == "hrv":
                    items = await async_fetch_v2_events(session, host, token, "HRVRMSSD",
                        sub_type="real_data", from_ts=lo, to_ts=hi, limit=500)
                else:
                    items = await async_fetch_user_events(session, host, token, userid,
                        "PaiHealthInfo" if kind == "pai" else "readiness",
                        sub_type="watch_score" if kind == "readiness" else None,
                        from_ts=lo, to_ts=hi, limit=500)
                if not items or len(items) >= 500:
                    failures += 1
                    _LOGGER.warning("Zepp extra history: %s window empty or possibly truncated (%d rows)", kind, len(items))
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    if kind == "sport":
                        try:
                            day = datetime.date.fromisoformat(item.get("dayId", ""))
                        except (TypeError, ValueError):
                            continue
                        rank = number(item.get("updateTime")) or 0
                        put("training_load_today", day, number(item.get("currnetDayTrainLoad")), rank)
                        put("training_load", day, number(item.get("wtlSum")), rank)
                        continue
                    ts = timestamp(item.get("timestamp"))
                    if ts is None:
                        continue
                    day = ts.astimezone(tz).date()
                    if kind == "pai":
                        put("resting_hr", day, number(item.get("restHr"), 20, 240), ts.timestamp())
                    elif kind == "readiness" and item.get("subType") == "watch_score":
                        rank = number(item.get("timestampUpdate")) or ts.timestamp()*1000
                        put("readiness_score", day, number(item.get("rdnsScore"), 0, 100), rank)
                        put("breathing_score", day, number(item.get("ahiScore"), 0, 100), rank)
                    elif kind == "hrv":
                        val = item.get("value")
                        if not isinstance(val, dict):
                            continue
                        base = timestamp(val.get("startTime"))
                        if base is None or not isinstance(val.get("samples"), list):
                            continue
                        for sample in val["samples"]:
                            if not isinstance(sample, dict):
                                continue
                            offset = number(sample.get("s"), 0, 86399999)
                            hrv = number(sample.get("hrv"), 0)
                            if offset is None or hrv is None or hrv == 0:
                                continue
                            t = base + datetime.timedelta(milliseconds=offset)
                            if start <= t < end:
                                rank = number(sample.get("u")) or 0
                                old = hr_samples.get(t)
                                if old is None or rank > old[0]:
                                    hr_samples[t] = (rank, hrv)
            except ZeppAuthError:
                raise
            except Exception as err:
                failures += 1
                _LOGGER.warning("Zepp extra history %s failed: %s", kind, type(err).__name__)
            await asyncio.sleep(0.25)
        cursor = stop

    result = {}
    for key, values in daily.items():
        result[key] = [StatisticData(start=datetime.datetime.combine(day, datetime.time(), tzinfo=tz),
                                     mean=v, min=v, max=v, state=v)
                       for day, (_, v) in sorted(values.items())]
    buckets = {}
    for t, (_, v) in hr_samples.items():
        buckets.setdefault(t.replace(minute=0, second=0, microsecond=0), []).append(v)
    result["hrv"] = [StatisticData(start=t, mean=sum(v)/len(v), min=min(v), max=max(v), state=sum(v)/len(v))
                     for t, v in sorted(buckets.items())]
    return result, failures


async def _sync_historical_data(
    hass: HomeAssistant,
    entry_data: dict[str, Any],
    days: int = 365,
) -> int:
    """Fetch historical band data from Zepp and import into Home Assistant Long-Term Statistics."""
    session = async_get_clientsession(hass)
    apptoken = entry_data[CONF_APPTOKEN]
    userid = str(entry_data[CONF_USERID])
    host = entry_data[CONF_REGION_HOST]
    devices = entry_data.get("devices", [])
    device_id = devices[0]["device_id"] if devices else userid
    device_id_clean = str(device_id).lower().replace(":", "")
    device_name = devices[0]["device_name"] if devices else "Amazfit"

    now = dt_util.now()
    start_date = now - datetime.timedelta(days=days)

    current_status = hass.data.get(DOMAIN, {}).get("history_sync_status", {}).get("status")
    if current_status == "syncing":
        _LOGGER.info("History sync is already in progress, skipping redundant trigger")
        return 0

    _LOGGER.info("Starting Zepp history sync for %s days (%s to %s)", days, start_date.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"))

    # Global/runtime sync progress tracker initialized immediately
    hass.data.setdefault(DOMAIN, {})["history_sync_status"] = {
        "status": "syncing",
        "progress": 5,
        "synced_days": 0,
        "total_days": days + 1,
        "heart_rate_points": 0,
        "last_synced_date": None,
    }
    async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")

    failures = 0
    # 1. Fetch band_data (Steps, Calories, Distance, Sleep, and data_hr for Heart Rate)
    chunk_size_days = 30
    cursor = start_date
    raw_days: dict[str, dict[str, Any]] = {}
    raw_hr_by_day: dict[str, bytes] = {}
    raw_activity_by_day: dict[str, bytes] = {}

    while cursor < now:
        chunk_end = min(cursor + datetime.timedelta(days=chunk_size_days), now)
        from_str = cursor.strftime("%Y-%m-%d")
        to_str = chunk_end.strftime("%Y-%m-%d")

        try:
            items = await async_fetch_band_data(
                session, host, apptoken, userid, from_str, to_str, device_type=0, query_type="detail"
            )
            if not items:
                failures += 1
            for item in items:
                d_str = item.get("date_time")
                if not d_str or d_str in raw_days:
                    continue
                summary_raw = item.get("summary")
                if summary_raw:
                    decoded = decode_band_summary(summary_raw)
                    if decoded:
                        raw_days[d_str] = decoded

                d_hr = item.get("data_hr")
                if d_hr and d_str not in raw_hr_by_day:
                    try:
                        raw_hr_by_day[d_str] = base64.b64decode(d_hr)
                    except Exception:
                        pass

                d_act = item.get("data")
                if d_act and d_str not in raw_activity_by_day:
                    try:
                        raw_activity_by_day[d_str] = base64.b64decode(d_act)
                    except Exception:
                        pass
        except ZeppAuthError:
            _LOGGER.warning("Zepp authentication expired during history sync. Aborting historical backfill.")
            raise
        except Exception as err:
            failures += 1
            _LOGGER.warning("Error fetching Zepp history chunk %s..%s: %s", from_str, to_str, err)

        cursor = chunk_end + datetime.timedelta(days=1)
        progress_val = min(75, int(5 + (len(raw_days) / max(1, days)) * 70))
        hass.data[DOMAIN]["history_sync_status"].update({
            "progress": progress_val,
            "synced_days": len(raw_days),
            "heart_rate_points": sum(len(raw_hr_by_day.get(d, [])) for d in raw_hr_by_day),
            "last_synced_date": sorted(raw_days.keys())[-1] if raw_days else None,
        })
        async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")
        await asyncio.sleep(0.2)

    # 2. Fetch Stress Events
    stress_by_day: dict[str, dict[str, float]] = {}
    from_ms = int(start_date.timestamp() * 1000)
    to_ms = int(now.timestamp() * 1000)
    try:
        stress_events = await async_fetch_user_events(
            session, host, apptoken, userid, "all_day_stress", from_ts=from_ms, to_ts=to_ms, limit=days + 10
        )
        for ev in stress_events:
            ts = ev.get("timestamp")
            if not ts:
                continue
            ev_date = datetime.datetime.fromtimestamp(ts / 1000).strftime("%Y-%m-%d")
            avg_s = ev.get("avgStress")
            if avg_s is not None:
                try:
                    val_avg = float(avg_s)
                    val_min = float(ev.get("minStress", val_avg))
                    val_max = float(ev.get("maxStress", val_avg))
                    if val_avg > 0:
                        stress_by_day[ev_date] = {"mean": val_avg, "min": val_min, "max": val_max}
                except (ValueError, TypeError):
                    pass
    except Exception as err:
        failures += 1
        _LOGGER.warning("Error fetching Zepp stress history: %s", err)

    # 3. Fetch PAI Events
    pai_by_day: dict[str, float] = {}
    try:
        pai_events = await async_fetch_user_events(
            session, host, apptoken, userid, "PaiHealthInfo", from_ts=from_ms, to_ts=to_ms, limit=days + 10
        )
        for ev in pai_events:
            ts = ev.get("timestamp")
            if not ts:
                continue
            ev_date = datetime.datetime.fromtimestamp(ts / 1000).strftime("%Y-%m-%d")
            total_pai = ev.get("totalPai")
            if total_pai is not None:
                try:
                    val_pai = float(total_pai)
                    if val_pai >= 0:
                        pai_by_day[ev_date] = round(val_pai, 1)
                except (ValueError, TypeError):
                    pass
    except Exception as err:
        failures += 1
        _LOGGER.warning("Error fetching Zepp PAI history: %s", err)

    if not raw_days:
        _LOGGER.info("No historical Zepp band data retrieved")
        hass.data[DOMAIN]["history_sync_status"] = {
            "status": "failed",
            "progress": 100,
            "synced_days": 0,
            "total_days": days + 1,
            "heart_rate_points": 0,
            "last_synced_date": None,
        }
        async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")
        return 0

    _LOGGER.info(
        "Retrieved %d daily records, %d HR days, %d stress days, %d PAI days. Importing into LTS...",
        len(raw_days),
        len(raw_hr_by_day),
        len(stress_by_day),
        len(pai_by_day),
    )

    # Sort days chronologically
    sorted_dates = sorted(raw_days.keys())

    steps_stats: list[StatisticData] = []
    distance_stats: list[StatisticData] = []
    calories_stats: list[StatisticData] = []
    sleep_score_stats: list[StatisticData] = []
    deep_sleep_stats: list[StatisticData] = []
    extra_sleep_stats: dict[str, list[StatisticData]] = {
        key: [] for key in ("light_sleep", "rem_sleep", "awake_time", "wake_count", "sleep_duration")
    }
    sleep_rhr_stats: list[StatisticData] = []
    heart_rate_stats: list[StatisticData] = []
    stress_stats: list[StatisticData] = []
    pai_stats: list[StatisticData] = []

    import zoneinfo
    user_tz_name = getattr(hass.config, "time_zone", None) or "UTC"
    try:
        user_tz = zoneinfo.ZoneInfo(user_tz_name)
    except Exception:
        user_tz = datetime.timezone.utc

    now_user = datetime.datetime.now(user_tz)
    running_steps = 0.0
    running_distance = 0.0
    running_calories = 0.0

    for d_str in sorted_dates:
        try:
            # Zepp day record is aligned with user's local timezone (e.g. Europe/Moscow)
            dt = datetime.datetime.strptime(d_str, "%Y-%m-%d").replace(
                hour=0, minute=0, second=0, microsecond=0, tzinfo=user_tz
            )
        except ValueError:
            continue

        day_data = raw_days[d_str]
        stp = day_data.get("stp", {})
        slp = day_data.get("slp", {})

        # 1. Activity: extract from minute activity bytes (4320 bytes), slices, or day ttl
        day_steps_ttl = float(stp.get("ttl", 0))
        day_dis_ttl = float(stp.get("dis", 0))
        day_cal_ttl = float(stp.get("cal", 0))

        raw_act = raw_activity_by_day.get(d_str)
        stp_slices = stp.get("data")

        # Determine hourly steps breakdown
        hourly_steps: list[float] = [0.0] * 24
        if raw_act and len(raw_act) >= 4320:
            # Zepp minute-by-minute activity: 1440 minutes, 3 bytes per minute.
            # Byte 2 is the exact step count for that minute!
            for h in range(24):
                h_sum = 0.0
                for m in range(60):
                    idx = (h * 60 + m) * 3 + 2
                    if idx < len(raw_act):
                        h_sum += float(raw_act[idx])
                hourly_steps[h] = h_sum
        elif isinstance(stp_slices, list) and len(stp_slices) > 0:
            for s in stp_slices:
                t_idx = s.get("time", 0)
                h_idx = min(23, max(0, t_idx // 6))
                hourly_steps[h_idx] += float(s.get("step", 0))
        elif day_steps_ttl > 0:
            active_hours = range(8, 21)
            share = day_steps_ttl / len(active_hours)
            for h in active_hours:
                hourly_steps[h] = share

        # Continuous hourly accumulation for Home Assistant TOTAL_INCREASING LTS
        day_accum_steps = 0.0
        day_accum_distance = 0.0
        day_accum_calories = 0.0

        for h in range(24):
            hour_dt = dt.replace(hour=h, minute=0, second=0, microsecond=0)
            if hour_dt > now_user:
                break

            h_s = hourly_steps[h]
            if day_steps_ttl > 0:
                ratio = h_s / day_steps_ttl
                h_d = round(day_dis_ttl * ratio, 1)
                h_c = round(day_cal_ttl * ratio, 1)
            else:
                h_d = 0.0
                h_c = 0.0

            day_accum_steps += h_s
            day_accum_distance += h_d
            day_accum_calories += h_c
            running_steps += h_s
            running_distance += h_d
            running_calories += h_c

            # We write StatisticData for EVERY valid hour of the day.
            # Even if h_s == 0 (e.g. resting), state remains at current day_accum_steps,
            # which completely eliminates 0-dips and jagged cliff drops in HA LTS!
            steps_stats.append(
                StatisticData(start=hour_dt, state=day_accum_steps, sum=running_steps)
            )
            distance_stats.append(
                StatisticData(start=hour_dt, state=day_accum_distance, sum=running_distance)
            )
            calories_stats.append(
                StatisticData(start=hour_dt, state=day_accum_calories, sum=running_calories)
            )

        # 2. Sleep metrics
        if "ss" in slp:
            score = float(slp["ss"])
            sleep_score_stats.append(
                StatisticData(start=dt, mean=score, min=score, max=score, state=score)
            )

        if "dp" in slp:
            dp = float(slp["dp"])
            deep_sleep_stats.append(
                StatisticData(start=dt, mean=dp, min=dp, max=dp, state=dp)
            )

        if "rhr" in slp and slp["rhr"] > 0:
            rhr = float(slp["rhr"])
            sleep_rhr_stats.append(
                StatisticData(start=dt, mean=rhr, min=rhr, max=rhr, state=rhr)
            )

        # Additional sleep fields use the same mapping as the live coordinator.
        # Missing fields are not replaced with zero.
        phases = [slp.get(key) for key in ("dp", "lt", "dt")]
        complete = all(isinstance(v, (int, float)) and v >= 0 for v in phases)
        score = slp.get("ss")
        valid_sleep = (complete and sum(phases) > 0) or (isinstance(score, (int, float)) and score > 0)
        if valid_sleep:
            values = {
                "light_sleep": slp.get("lt"),
                "rem_sleep": slp.get("dt"),
                "awake_time": slp.get("wk"),
                "wake_count": slp.get("wc"),
                "sleep_duration": sum(phases) if complete else None,
            }
            for key, value in values.items():
                if isinstance(value, (int, float)) and value >= 0:
                    extra_sleep_stats[key].append(
                        StatisticData(start=dt, mean=float(value), min=float(value),
                                      max=float(value), state=float(value))
                    )

        # 3. Heart Rate: aggregate raw minute samples into hourly min/max/mean buckets (HA recorder requirement)
        if d_str in raw_hr_by_day:
            raw_hr = raw_hr_by_day[d_str]
            for h in range(24):
                hr_hour_dt = dt.replace(hour=h, minute=0, second=0, microsecond=0)
                hour_bytes = [
                    raw_hr[m]
                    for m in range(h * 60, min((h + 1) * 60, len(raw_hr)))
                    if 20 <= raw_hr[m] <= 240
                ]
                if hour_bytes:
                    h_min = float(min(hour_bytes))
                    h_max = float(max(hour_bytes))
                    h_mean = round(sum(hour_bytes) / len(hour_bytes), 1)
                    heart_rate_stats.append(
                        StatisticData(
                            start=hr_hour_dt,
                            min=h_min,
                            max=h_max,
                            mean=h_mean,
                            state=h_mean,
                        )
                    )

        # 4. Stress
        if d_str in stress_by_day:
            st_info = stress_by_day[d_str]
            stress_stats.append(
                StatisticData(
                    start=dt,
                    min=st_info["min"],
                    max=st_info["max"],
                    mean=st_info["mean"],
                    state=st_info["mean"],
                )
            )

        # 5. PAI
        if d_str in pai_by_day:
            p_val = pai_by_day[d_str]
            pai_stats.append(
                StatisticData(
                    start=dt,
                    min=p_val,
                    max=p_val,
                    mean=p_val,
                    state=p_val,
                )
            )

    hass.data[DOMAIN]["history_sync_status"] = {
        "status": "syncing",
        "progress": 85,
        "synced_days": len(raw_days),
        "total_days": days + 1,
        "heart_rate_points": len(heart_rate_stats),
        "last_synced_date": sorted_dates[-1] if sorted_dates else None,
    }
    async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")

    # Resolve sensor entity IDs from entity registry
    from homeassistant.components.recorder.const import DOMAIN as RECORDER_DOMAIN
    from homeassistant.helpers import entity_registry as er

    ent_reg = er.async_get(hass)

    fallback_dev_slug = device_name.lower().replace(" ", "_").replace("-", "_")

    def get_entity_id(unique_suffix: str) -> str | None:
        ent_id = ent_reg.async_get_entity_id("sensor", DOMAIN, f"{device_id}_{unique_suffix}")
        if ent_id:
            return ent_id
        return None

    steps_eid = get_entity_id("steps")
    distance_eid = get_entity_id("distance")
    calories_eid = get_entity_id("calories")
    sleep_score_eid = get_entity_id("sleep_score")
    deep_sleep_eid = get_entity_id("deep_sleep")
    sleep_rhr_eid = get_entity_id("sleep_rhr")
    heart_rate_eid = get_entity_id("heart_rate")
    stress_eid = get_entity_id("stress")
    pai_eid = get_entity_id("pai")

    stat_definitions = [
        (steps_eid, "steps", False, True, steps_stats),
        (distance_eid, "m", False, True, distance_stats),
        (calories_eid, "kcal", False, True, calories_stats),
        (sleep_score_eid, "score", True, False, sleep_score_stats),
        (deep_sleep_eid, "min", True, False, deep_sleep_stats),
        (sleep_rhr_eid, "bpm", True, False, sleep_rhr_stats),
        (heart_rate_eid, "bpm", True, False, heart_rate_stats),
        (stress_eid, "score", True, False, stress_stats),
        (pai_eid, "PAI", True, False, pai_stats),
    ]

    stat_definitions.extend(
        (get_entity_id(key), None if key == "wake_count" else "min", True, False, values)
        for key, values in extra_sleep_stats.items()
    )

    end = now_user.replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - datetime.timedelta(days=days)
    extra, extra_failures = await _fetch_extra_history(session, host, apptoken, userid, start, end, user_tz)
    failures += extra_failures
    units = {"resting_hr": "bpm", "readiness_score": "score", "breathing_score": "score",
             "hrv": "ms", "training_load_today": None, "training_load": None}
    stat_definitions.extend((get_entity_id(k), units[k], True, False, v) for k, v in extra.items())
    # Read through Recorder's public service. Fail closed if its response is unexpected.
    async def read_statistics(ids, since, period="hour"):
        response = await hass.services.async_call(
            "recorder", "get_statistics", {"statistic_ids": ids, "start_time": since.isoformat(),
            "period": period, "types": ["mean", "sum"]}, blocking=True, return_response=True)
        result = response["statistics"]
        if not isinstance(result, dict):
            raise ValueError("Invalid recorder response")
        return result

    ids = [row[0] for row in stat_definitions if row[0]]
    existing = await read_statistics(ids, start)
    activity_ids = [r[0] for r in stat_definitions if r[0] and r[3]]
    # An existing counter series must not be rebased to zero by a backfill.
    activity_existing = await read_statistics(activity_ids, datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)) if activity_ids else {}
    activity_short = await read_statistics(activity_ids, dt_util.now() - datetime.timedelta(days=10), "5minute") if activity_ids else {}
    expected = {}
    skipped = []
    preserved = {}
    for stat_id, unit, has_mean, has_sum, stats_list in stat_definitions:
        if not stat_id or not stats_list:
            failures += 1
            continue
        if has_sum and (activity_existing.get(stat_id) or activity_short.get(stat_id)):
            skipped.append(stat_id)
            continue
        old = {datetime.datetime.fromisoformat(r["start"]).timestamp() for r in existing.get(stat_id, [])}
        rows = [r for r in stats_list if start <= r["start"] < end and r["start"].timestamp() not in old]
        preserved[stat_id] = sum(start <= row["start"] < end and row["start"].timestamp() in old for row in stats_list)
        if not rows:
            continue
        meta = StatisticMetaData(
            has_mean=has_mean, mean_type=1 if has_mean else 0, has_sum=has_sum,
            name=None, source=RECORDER_DOMAIN, statistic_id=stat_id, unit_of_measurement=unit,
            unit_class={"min": "duration", "ms": "duration", "kcal": "energy", "m": "distance", "%": "unitless", None: "unitless"}.get(unit),
        )
        try:
            async_import_statistics(hass, meta, rows)
            expected[stat_id] = {r["start"].timestamp() for r in rows}
        except Exception as err:
            failures += 1
            _LOGGER.warning("Failed importing statistics for %s: %s", stat_id, type(err).__name__)
    # Queueing is not persistence: verify rows via Recorder before claiming success.
    missing = {}
    if expected:
        for attempt in range(10):
            actual = await read_statistics(list(expected), start)
            missing = {eid: len(times - {datetime.datetime.fromisoformat(r["start"]).timestamp()
                        for r in actual.get(eid, []) if r.get("sum") is not None or r.get("mean") is not None})
                       for eid, times in expected.items()}
            if not any(missing.values()):
                break
            await asyncio.sleep(2)
    failures += sum(n > 0 for n in missing.values())
    verified = {eid: len(times) - missing.get(eid, 0) for eid, times in expected.items()}
    _LOGGER.warning("Zepp history: verified new rows=%s; preserved=%s; counters skipped=%s; missing=%s; issues=%d",
                    verified, preserved, skipped, missing, failures)
    hass.data[DOMAIN]["history_sync_status"] = {
        "status": "partial" if failures else "completed", "progress": 100,
        "synced_days": len(raw_days), "total_days": days + 1, "heart_rate_points": len(heart_rate_stats),
        "last_synced_date": sorted_dates[-1] if sorted_dates else None,
        "verified_rows": verified, "preserved_rows": preserved, "skipped_counters": skipped, "issues": failures,
    }
    async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")
    return len(raw_days)


async def async_sync_historical_data(hass: HomeAssistant, entry_data: dict[str, Any], days: int = 365) -> int:
    """Keep the status truthful even when fetching or Recorder verification raises."""
    try:
        return await _sync_historical_data(hass, entry_data, days)
    except Exception as err:
        _LOGGER.warning("Zepp history synchronization failed: %s", type(err).__name__)
        status = hass.data.setdefault(DOMAIN, {}).setdefault("history_sync_status", {})
        status.update(status="failed", progress=100)
        async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")
        return 0
