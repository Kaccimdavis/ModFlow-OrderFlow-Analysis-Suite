"""JustMarkets broker-server timestamp conversion inferred from XAUUSD.m history.

Observed data supports GMT+2 in winter and GMT+3 in summer with European DST transition dates.
The clock is deliberately explicit and rejects the ambiguous/nonexistent transition hour.
"""
from __future__ import annotations

import calendar
from datetime import date, datetime, timedelta, timezone


def _last_sunday(year: int, month: int) -> date:
    last_day = date(year, month, calendar.monthrange(year, month)[1])
    return last_day - timedelta(days=(last_day.weekday() + 1) % 7)


def server_offset_hours(server_time: datetime) -> int:
    """Return the inferred JustMarkets server UTC offset for a naive server timestamp."""
    if server_time.tzinfo is not None:
        raise ValueError("server_time must be a naive broker-clock timestamp")

    day = server_time.date()
    dst_start = _last_sunday(day.year, 3)
    dst_end = _last_sunday(day.year, 10)

    if day == dst_start and server_time.hour == 3:
        raise ValueError("nonexistent local time during the spring server-clock transition")
    if day == dst_end and server_time.hour == 3:
        raise ValueError("ambiguous local time during the autumn server-clock transition")

    if dst_start < day < dst_end:
        return 3
    if day == dst_start:
        return 2 if server_time.hour < 3 else 3
    if day == dst_end:
        return 3 if server_time.hour < 3 else 2
    return 2


def broker_server_to_utc(server_time: datetime) -> datetime:
    """Convert a naive JustMarkets server timestamp to an aware UTC datetime."""
    offset = server_offset_hours(server_time)
    local = server_time.replace(tzinfo=timezone(timedelta(hours=offset)))
    return local.astimezone(timezone.utc)


def broker_server_to_epoch_ms(server_time: datetime) -> int:
    """Convert a naive JustMarkets server timestamp to UTC epoch milliseconds."""
    return int(broker_server_to_utc(server_time).timestamp() * 1000)
