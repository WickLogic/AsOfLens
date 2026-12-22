"""Validation at the boundary. Every timestamp on disk is an instant (UTC)."""

import re
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation

import pyarrow as pa

CN = timezone(timedelta(hours=8))
TEXT, DAY, TS = pa.string(), pa.date32(), pa.timestamp("us", tz="UTC")
MONEY = pa.decimal128(30, 2)
PRICE = pa.decimal128(24, 6)
FIELDS = {
    "instruments": {"symbol": TEXT, "name": TEXT, "asset": TEXT, "listed": DAY, "delisted": DAY},
    "calendar": {"market": TEXT, "trade_date": DAY, "is_open": pa.bool_()},
    "bars": {
        "symbol": TEXT,
        "asset": TEXT,
        "trade_date": DAY,
        "open": PRICE,
        "high": PRICE,
        "low": PRICE,
        "close": PRICE,
        "volume": pa.int64(),
        "volume_unit": TEXT,
    },
    "adjust_factors": {"symbol": TEXT, "trade_date": DAY, "factor": pa.decimal128(30, 12)},
    "reports": {
        "symbol": TEXT,
        "report_date": DAY,
        "statement": TEXT,
        "metric": TEXT,
        "value": MONEY,
        "prior_year": MONEY,
        "announcement_id": TEXT,
    },
    "announcements": {
        "symbol": TEXT,
        "announcement_id": TEXT,
        "title": TEXT,
        "url": TEXT,
        "pages": TEXT,
    },
    "sentiment": {
        "symbol": TEXT,
        "prediction_date": DAY,
        "status": TEXT,
        "sentiment_index": pa.int8(),
        "confidence": pa.int8(),
        "reasoning": TEXT,
        "price_context": TEXT,
        "time_basis": TEXT,
    },
}
KEYS = {
    "instruments": ("symbol",),
    "calendar": ("market", "trade_date"),
    "bars": ("symbol", "asset", "trade_date"),
    "adjust_factors": ("symbol", "trade_date"),
    "reports": ("symbol", "report_date", "statement", "metric"),
    "announcements": ("symbol", "announcement_id"),
    "sentiment": ("symbol", "prediction_date"),
}
META = {
    "source": TEXT,
    "source_record_id": TEXT,
    "published_at": TS,
    "available_at": TS,
    "ingested_at": TS,
    "batch_id": TEXT,
    "version": pa.int64(),
}
SCHEMAS = {k: pa.schema({**fields, **META}) for k, fields in FIELDS.items()}
METRICS = {
    "income": {"revenue", "total_revenue", "net_profit", "parent_profit", "parent_ex_items"},
    "cashflow": {"operating_cashflow", "sales_cash", "deposit_inflow", "interbank_outflow"},
    "balance": {"assets", "liabilities", "equity"},
}
OPTIONAL = {
    "prior_year",
    "delisted",
    "available_at",
    "volume",
    "volume_unit",
    "listed",
    "sentiment_index",
    "confidence",
    "reasoning",
    "price_context",
    "pages",
}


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


def decimal(value, dtype):
    try:
        x = Decimal(str(value))
        if not x.is_finite() or abs(x) >= Decimal(10) ** (dtype.precision - dtype.scale):
            raise DataError("数值非有限或超出精度")
        if x != x.quantize(Decimal(1).scaleb(-dtype.scale)):
            raise DataError("小数位数超限")
        return x
    except InvalidOperation as exc:
        raise DataError("无效金额或价格") from exc


def normalize(kind: str, item: dict) -> dict:
    if kind not in FIELDS or not isinstance(item, dict):
        raise DataError("未知数据集或记录格式错误")
    types = {
        **FIELDS[kind],
        **{k: META[k] for k in ("source", "source_record_id", "published_at", "available_at")},
    }
    if unknown := set(item) - types.keys():
        raise DataError("未知字段 " + ", ".join(sorted(unknown)))
    r = {}
    for key, typ in types.items():
        val = item.get(key)
        if val is None or (isinstance(val, str) and not val.strip()):
            if key not in OPTIONAL:
                raise DataError("缺少字段 " + key)
            r[key] = None
        elif key == "symbol":
            r[key] = symbol(val)
        elif typ == TS:
            r[key] = instant(val)
        elif typ == DAY:
            r[key] = day(val)
        elif pa.types.is_decimal(typ):
            r[key] = decimal(val, typ)
        elif typ == pa.bool_():
            if type(val) is not bool:
                raise DataError("is_open 要求布尔值")
            r[key] = val
        elif typ == pa.int64():
            if not re.fullmatch(r"[0-9]+", str(val)) or int(val) >= 2**63:
                raise DataError("成交量须为非负整数")
            r[key] = int(val)
        elif typ == pa.int8():
            if type(val) is not int or not (-2 if key == "sentiment_index" else 0) <= val <= 2:
                raise DataError(f"{key} 须为有效范围内的整数")
            r[key] = val
        else:
            r[key] = str(val).strip()
    pub = r["published_at"]
    r["available_at"] = r["available_at"] or pub
    if r["available_at"] < pub:
        raise DataError("可用时间早于公开时间")
    if "asset" in r and r["asset"] not in ("stock", "index"):
        raise DataError("asset 须为 stock 或 index")
    if kind == "bars":
        if not (0 < r["low"] <= min(r["open"], r["close"]) <= max(r["open"], r["close"]) <= r["high"]):
            raise DataError("OHLC 价格范围错误")
        if (r["volume"] is None) != (r["volume_unit"] is None):
            raise DataError("成交量与单位须一起提供")
        if r["volume_unit"] not in (None, "share", "lot", "index_native"):
            raise DataError("未知成交量单位")
        if pub < close_time(r["trade_date"]):
            raise DataError("收盘前不能使用整日日线")
    if kind == "reports":
        d = r["report_date"]
        if (d.month, d.day) not in {(3, 31), (6, 30), (9, 30), (12, 31)}:
            raise DataError("非标准报告期末")
        if pub.astimezone(CN).date() < d:
            raise DataError("财务报表早于所属期末")
        if r["metric"] not in METRICS.get(r["statement"], set()):
            raise DataError("未知报表指标")
    if kind == "adjust_factors" and (r["factor"] <= 0 or pub.astimezone(CN).date() < r["trade_date"]):
        raise DataError("复权因子值或生效日期错误")
    if kind == "instruments" and r["delisted"] and r["listed"] and r["delisted"] < r["listed"]:
        raise DataError("退市日期早于上市")
    if kind == "calendar" and r["market"] != "CN":
        raise DataError("当前支持 CN 交易日历")
    if kind == "sentiment":
        if r["time_basis"] not in {"observed", "published"}:
            raise DataError("情绪时间依据须为 observed 或 published")
        if r["status"] == "ok":
            if r["sentiment_index"] is None or r["confidence"] is None:
                raise DataError("情绪记录缺少分数或置信度")
        elif r["status"] != "no_record" or any(
            r[k] is not None for k in ("sentiment_index", "confidence", "reasoning", "price_context")
        ):
            raise DataError("空情绪记录不得带有分数或正文")
    return r
