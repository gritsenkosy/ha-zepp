"""Historical data synchronization for Zepp (Amazfit) into Home Assistant."""
from __future__ import annotations

import asyncio
import base64
import datetime
import logging
import math
from collections import defaultdict
from typing import Any

from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.statistics import statistics_during_period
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
from .counter_history import async_backfill_counter

_LOGGER = logging.getLogger(__name__)


async def async_sync_historical_data(
    hass: HomeAssistant,
    entry_data: dict[str, Any],
    days: int = 365,
    entry_id: str | None = None,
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

    runtime = hass.data.setdefault(DOMAIN, {})
    if entry_id is not None:
        runtime = runtime[entry_id]
    failures = 0
    current_status = runtime.get("history_sync_status", {}).get("status")
    if current_status == "syncing":
        _LOGGER.info("History sync is already in progress, skipping redundant trigger")
        return 0

    _LOGGER.info("Starting Zepp history sync for %s days (%s to %s)", days, start_date.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"))

    # Global/runtime sync progress tracker initialized immediately
    runtime["history_sync_status"] = {
        "status": "syncing",
        "progress": 5,
        "synced_days": 0,
        "total_days": days + 1,
        "heart_rate_points": 0,
        "last_synced_date": None,
    }
    async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")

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
        runtime["history_sync_status"].update({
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
        runtime["history_sync_status"] = {
            "status": "partial" if failures else "completed",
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
    sleep_rhr_stats: list[StatisticData] = []
    sleep_extra_stats: dict[str, list[StatisticData]] = {
        key: [] for key in ("light_sleep", "rem_sleep", "awake_time", "wake_count", "sleep_duration")
    }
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

        for field, suffix in (("lt", "light_sleep"), ("dt", "rem_sleep"),
                              ("wk", "awake_time"), ("wc", "wake_count")):
            value = slp.get(field)
            if isinstance(value, (int, float)) and value >= 0:
                sleep_extra_stats[suffix].append(
                    StatisticData(start=dt, mean=float(value), min=float(value), max=float(value), state=float(value))
                )
        phases = [slp.get(key) for key in ("dp", "lt", "dt")]
        if all(isinstance(value, (int, float)) and value >= 0 for value in phases):
            duration = float(sum(phases))
            sleep_extra_stats["sleep_duration"].append(
                StatisticData(start=dt, mean=duration, min=duration, max=duration, state=duration)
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

    runtime["history_sync_status"] = {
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

    def get_entity_id(unique_suffix: str) -> str:
        ent_id = ent_reg.async_get_entity_id("sensor", DOMAIN, f"{device_id}_{unique_suffix}")
        if ent_id:
            return ent_id
        return f"sensor.{fallback_dev_slug}_{unique_suffix}"

    steps_eid = get_entity_id("steps")
    distance_eid = get_entity_id("distance")
    calories_eid = get_entity_id("calories")
    sleep_score_eid = get_entity_id("sleep_score")
    deep_sleep_eid = get_entity_id("deep_sleep")
    sleep_rhr_eid = get_entity_id("sleep_rhr")
    heart_rate_eid = get_entity_id("heart_rate")
    stress_eid = get_entity_id("stress")
    pai_eid = get_entity_id("pai")

    extra_stats = await _fetch_recovery_statistics(session, host, apptoken, userid, start_date.date(), now_user.date(), user_tz)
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
        "total_days": days,
        "heart_rate_points": len(heart_rate_stats),
        "last_synced_date": sorted_dates[-1] if sorted_dates else None,
    }
    async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")

    # Resolve sensor entity IDs from entity registry
    from homeassistant.components.recorder.const import DOMAIN as RECORDER_DOMAIN
    from homeassistant.helpers import entity_registry as er

    ent_reg = er.async_get(hass)

    fallback_dev_slug = device_name.lower().replace(" ", "_").replace("-", "_")

    def get_entity_id(unique_suffix: str) -> str:
        ent_id = ent_reg.async_get_entity_id("sensor", DOMAIN, f"{device_id}_{unique_suffix}")
        if ent_id:
            return ent_id
        return f"sensor.{fallback_dev_slug}_{unique_suffix}"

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
        *((get_entity_id(suffix), None if suffix == "wake_count" else "min", True, False, rows)
          for suffix, rows in sleep_extra_stats.items()),
        *((get_entity_id(suffix), unit, True, False, rows)
          for suffix, (unit, rows) in extra_stats.items()),
        *((get_entity_id(suffix), unit, True, False, rows)
          for suffix, (unit, rows) in extra_stats.items()),
    ]

    for stat_id, unit, has_mean, has_sum, stats_list in stat_definitions:
        if not stats_list:
            continue
        if has_sum:
            try:
                imported = await async_backfill_counter(hass, stat_id, unit, stats_list, user_tz)
            except Exception:
                failures += 1
                _LOGGER.exception("Counter backfill failed for %s", stat_id)
                continue
            if not imported:
                skipped_counters.append(stat_id)
            continue
        meta = StatisticMetaData(
            has_mean=has_mean,
            mean_type=1 if has_mean else 0,
            has_sum=has_sum,
            name=None,
            source=RECORDER_DOMAIN,
            statistic_id=stat_id,
            unit_of_measurement=unit,
            unit_class={"min": "duration", "ms": "duration", "m": "distance", "kcal": "energy", None: "unitless"}.get(unit),
        )
        try:
            async_import_statistics(hass, meta, stats_list)
        except Exception as err:
            _LOGGER.warning("Failed importing statistics for %s: %s", stat_id, err)

    _LOGGER.info(
        "Successfully imported %d days of Zepp history (HR: %d pts, Stress: %d pts, PAI: %d pts) into Home Assistant",
        len(raw_days),
        len(heart_rate_stats),
        len(stress_stats),
        len(pai_stats),
    )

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

    expected = {}
    skipped_counters = []
    for stat_id, unit, has_mean, has_sum, stats_list in stat_definitions:
        if not stats_list:
            continue
        meta = StatisticMetaData(
            has_mean=has_mean,
            mean_type=1 if has_mean else 0,
            has_sum=has_sum,
            name=None,
            source=RECORDER_DOMAIN,
            statistic_id=stat_id,
            unit_of_measurement=unit,
            unit_class={"min": "duration", "ms": "duration", "m": "distance", "kcal": "energy", None: "unitless"}.get(unit),
        )
        try:
            async_import_statistics(hass, meta, stats_list)
            expected[stat_id] = (has_sum, {row['start'].timestamp() for row in stats_list})
        except Exception as err:
            failures += 1
            _LOGGER.warning("Failed importing statistics for %s: %s", stat_id, err)

    recorder = get_instance(hass)
    await recorder.async_block_till_done()
    for stat_id, (has_sum, timestamps) in expected.items():
        actual = await recorder.async_add_executor_job(
            statistics_during_period, hass,
            datetime.datetime.fromtimestamp(min(timestamps), datetime.timezone.utc),
            datetime.datetime.fromtimestamp(max(timestamps) + 3600, datetime.timezone.utc),
            {stat_id}, "hour", None, {"sum" if has_sum else "mean"},
        )
        field = "sum" if has_sum else "mean"
        present = {row["start"] for row in actual.get(stat_id, []) if row.get(field) is not None}
        if not timestamps <= present:
            failures += 1
            _LOGGER.warning("Missing imported statistics for %s", stat_id)

    _LOGGER.info(
        "Finished importing %d days of Zepp history (HR: %d pts, Stress: %d pts, PAI: %d pts) into Home Assistant",
        len(raw_days),
        len(heart_rate_stats),
        len(stress_stats),
        len(pai_stats),
    )

    runtime["history_sync_status"] = {
        "status": "partial" if failures else "completed",
        "progress": 100,
        "synced_days": len(raw_days),
        "total_days": days + 1,
        "heart_rate_points": len(heart_rate_stats),
        "last_synced_date": sorted_dates[-1] if sorted_dates else None,
        "skipped_counters": skipped_counters,
    }
    async_dispatcher_send(hass, f"{DOMAIN}_history_sync_update")
    return len(raw_days)


async def _fetch_recovery_statistics(session, host, token, userid, first_day, today, tz):
    """Fetch completed local days; HRV offsets are milliseconds from startTime."""
    units = {"resting_hr": "bpm", "readiness_score": "score",
             "breathing_score": "score", "hrv": "ms",
             "training_load_today": None, "training_load": None}
    daily = {key: {} for key in units if key != "hrv"}
    samples = {}

    def number(value, lower=0, upper=math.inf):
        if isinstance(value, (int, float)) and math.isfinite(value) and lower <= value <= upper:
            return float(value)
        return None

    def local_day(timestamp):
        try:
            return datetime.datetime.fromtimestamp(timestamp / 1000, tz).date()
        except (TypeError, ValueError, OverflowError, OSError):
            return None

    def put(key, day, value, updated, lower=0, upper=math.inf):
        value = number(value, lower, upper)
        if value is None or day is None or not first_day <= day < today:
            return
        previous = daily[key].get(day)
        if previous is None or updated >= previous[0]:
            daily[key][day] = (updated, value)

    cursor = first_day
    while cursor < today:
        end = min(cursor + datetime.timedelta(days=30), today)
        start_ms = int(datetime.datetime.combine(cursor, datetime.time.min, tz).timestamp() * 1000)
        end_ms = int(datetime.datetime.combine(end, datetime.time.min, tz).timestamp() * 1000) - 1
        for event_type in ("PaiHealthInfo", "readiness"):
            events = await async_fetch_user_events(
                session, host, token, userid, event_type,
                from_ts=start_ms, to_ts=end_ms, limit=500
            )
            for event in events:
                ts = event.get("timestamp")
                day = local_day(ts)
                updated = event.get("timestampUpdate") or event.get("uploadTimestamp") or ts or 0
                if event_type == "PaiHealthInfo":
                    put("resting_hr", day, event.get("restHr"), updated, 20, 240)
                elif event.get("subType") == "watch_score":
                    put("readiness_score", day, event.get("rdnsScore"), updated, 0, 100)
                    put("breathing_score", day, event.get("ahiScore"), updated, 0, 100)
        events = await async_fetch_v2_events(
            session, host, token, "HRVRMSSD", sub_type="real_data",
            from_ts=start_ms, to_ts=end_ms, limit=500
        )
        for event in events:
            value = event.get("value") or {}
            start = number(value.get("startTime"), 1)
            if start is None:
                continue
            for sample in value.get("samples") or []:
                offset = number(sample.get("s"), 0, 86400000)
                hrv = number(sample.get("hrv"), 1)
                if offset is None or hrv is None:
                    continue
                stamp = start + offset
                day = local_day(stamp)
                if day is not None and first_day <= day < today:
                    samples[stamp] = hrv
        load = await async_fetch_sport_load(
            session, host, token, userid, cursor.isoformat(),
            (end - datetime.timedelta(days=1)).isoformat(), limit=100
        )
        for item in load:
            try:
                day = datetime.date.fromisoformat(item["dayId"])
            except (KeyError, TypeError, ValueError):
                continue
            updated = item.get("updateTime") or 0
            put("training_load_today", day, item.get("currnetDayTrainLoad"), updated)
            put("training_load", day, item.get("wtlSum"), updated)
        cursor = end
        await asyncio.sleep(0.2)

    result = {}
    for key, days in daily.items():
        rows = []
        for day, (_, value) in sorted(days.items()):
            start = datetime.datetime.combine(day, datetime.time.min, tz)
            rows.append(StatisticData(start=start, mean=value, min=value, max=value, state=value))
        result[key] = (units[key], rows)
    hourly = defaultdict(list)
    for stamp, value in samples.items():
        hour = datetime.datetime.fromtimestamp(stamp / 1000, datetime.timezone.utc).replace(minute=0, second=0, microsecond=0)
        hourly[hour].append(value)
    result["hrv"] = ("ms", [
        StatisticData(start=hour, mean=sum(values) / len(values), min=min(values), max=max(values), state=sum(values) / len(values))
        for hour, values in sorted(hourly.items())
    ])
    return result
