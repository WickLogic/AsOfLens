"""Core symbol, time and error primitives."""

import re
from datetime import UTC, date, datetime, time, timedelta, timezone

CN = timezone(timedelta(hours=8))


class DataError(ValueError):
    """The entire input batch will be rejected."""


def symbol(value: str) -> str:
    s = str(value).strip().upper()
    s = re.sub(r"^(SH|SZ|BJ):?(\d{6})$", r"\2.\1", s)
    for alias, market in (("XSHG", "SH"), ("XSHE", "SZ"), ("BJSE", "BJ")):
        s = s.removesuffix("." + alias) + "." + market if s.endswith("." + alias) else s
    if not re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", s):
        raise DataError("证券代码须指定市场，例如 600519.SH")
    return s


def day(value) -> date:
    if type(value) is date:
        return value
    return date.fromisoformat(str(value))


def instant(value, *, cutoff=False) -> datetime:
    """Naive inputs are CST. A date-only release is used only after that day."""
    if isinstance(value, datetime):
        dt = value
    elif re.fullmatch(r"\d{4}-\d{2}-\d{2}|\d{8}", str(value)):
        dt = datetime.combine(day(value), time.max if cutoff else time.min)
        if not cutoff:
            dt += timedelta(days=1)
    else:
        dt = datetime.fromisoformat(str(value))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=CN)
    return dt.astimezone(UTC)


def close_time(d):
    return datetime.combine(day(d), time(15), CN).astimezone(UTC)
