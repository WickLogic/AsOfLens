"""Validation at the boundary. Every timestamp on disk is an instant (UTC)."""

import re
from decimal import Decimal, InvalidOperation

import pyarrow as pa

from ..core import CN, DataError, close_time, day, instant, symbol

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
        "report_form_type": TEXT,
        "estimated_published_at": TS,
    },
    "announcements": {
        "symbol": TEXT,
        "announcement_id": TEXT,
        "title": TEXT,
        "url": TEXT,
        "pages": TEXT,
    },
    "suspensions": {
        "symbol": TEXT,
        "trade_date": DAY,
        "suspension_type": TEXT,
        "suspend_time": TEXT,
        "resume_time": TEXT,
        "reason": TEXT,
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
    "suspensions": ("symbol", "trade_date", "suspension_type", "suspend_time"),
    "sentiment": ("symbol", "prediction_date"),
}
META = {
    "source": TEXT,
    "source_record_id": TEXT,
    "published_at": TS,
    "effective_at": TS,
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
    "estimated_published_at",
    "report_form_type",
    "available_at",
    "volume",
    "volume_unit",
    "listed",
    "sentiment_index",
    "confidence",
    "reasoning",
    "price_context",
    "pages",
    "suspend_time",
    "resume_time",
    "reason",
}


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
        estimated = r["estimated_published_at"]
        if estimated and estimated.astimezone(CN).date() < d:
            raise DataError("估计公开时间早于所属期末")
        if r["metric"] not in METRICS.get(r["statement"], set()):
            raise DataError("未知报表指标")
    if kind == "adjust_factors" and (r["factor"] <= 0 or pub.astimezone(CN).date() < r["trade_date"]):
        raise DataError("复权因子值或生效日期错误")
    if kind == "instruments" and r["delisted"] and r["listed"] and r["delisted"] < r["listed"]:
        raise DataError("退市日期早于上市")
    if kind == "calendar" and r["market"] != "CN":
        raise DataError("当前支持 CN 交易日历")
    if kind == "suspensions":
        if r["suspension_type"] not in {"pre-market", "intra-day", "full-day"}:
            raise DataError("停牌类型无效")
        if any(
            value and not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]", value)
            for value in (r["suspend_time"], r["resume_time"])
        ):
            raise DataError("停牌或复牌时间格式无效")
        if pub.astimezone(CN).date() < r["trade_date"]:
            raise DataError("停牌记录早于所属交易日")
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
