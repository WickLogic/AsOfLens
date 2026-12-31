"""FtShare daily bars, including the index and CN trading calendar. No API key on disk."""

import os
from datetime import datetime, timedelta
from decimal import Decimal

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ...core import CN, DataError, close_time, day, symbol
from ...datasets.model import normalize
from ...query.engine import _span
from ...storage.store import now

BASE = "https://market.ft.tech/gateway/api/{version}/market/data/"
NEWS = "ashare-news-sentiment-factors"
NEWS_START = day("2026-04-17")
WINDOW = 90


class FtShare:
    def __init__(self):
        self.key = os.environ.get("FTSHARE_API_KEY", "").strip()
        if not self.key:
            raise DataError("未设置 FTSHARE_API_KEY；离线试用请运行 demo")
        self.session = requests.Session()
        retry = Retry(
            total=2,
            backoff_factor=0.5,
            allowed_methods=["GET"],
            status_forcelist=[429, 500, 502, 503, 504],
            raise_on_status=False,
        )
        self.session.mount("https://", HTTPAdapter(max_retries=retry))

    def get(self, endpoint, params):
        url = BASE.format(version="v3" if endpoint == NEWS else "v1") + endpoint
        try:
            res = self.session.get(
                url,
                headers={"FTSHARE_API_KEY": self.key},
                params=params,
                timeout=(6, 25),
                allow_redirects=False,
            )
            if res.status_code != 200:
                reason = " 权限或密钥异常" if res.status_code in (401, 403) else ""
                raise DataError(f"FtShare {endpoint} HTTP {res.status_code}{reason}")
            payload = res.json(parse_float=Decimal)
        except (requests.RequestException, ValueError) as exc:
            if isinstance(exc, DataError):
                raise
            raise DataError(f"FtShare {endpoint} 请求失败或响应不是 JSON") from None
        if isinstance(payload, dict) and "code" in payload:
            if str(payload["code"]) not in {"0", "200"} or payload.get("data") is None:
                raise DataError(f"FtShare {endpoint} 业务错误，请检查权限与参数")
            return payload["data"]
        return payload


def dates(a, b):
    return [a + timedelta(days=i) for i in range((b - a).days + 1)]


def fetch_window(client, sym, asset, start, end):
    cal_params = {
        "market": "cn",
        "start_date": start.strftime("%Y%m%d"),
        "end_date": end.strftime("%Y%m%d"),
    }
    cal = client.get("time/trading-calendar", cal_params)
    if not isinstance(cal, dict) or not isinstance(cal.get("trade_dates"), list):
        raise DataError("交易日历格式异常")
    if any(str(cal.get(k)) != v for k, v in cal_params.items()):
        raise DataError("交易日历市场或日期不符")
    ordered = [day(d) for d in cal["trade_dates"]]
    sessions = set(ordered)
    if sorted(sessions) != ordered:
        raise DataError("交易日历日期重复或乱序")
    if any(d < start or d > end for d in sessions):
        raise DataError("交易日历超出查询范围")
    cal_rows = [
        {
            "market": "CN",
            "trade_date": d,
            "is_open": d in sessions,
            "source": "ftshare",
            "published_at": close_time(d),
            "source_record_id": f"cn/{d}",
        }
        for d in dates(start, end)
    ]
    endpoint = asset + "-candlesticks"
    params = {
        "symbol": sym,
        "interval_unit": "day",
        "adjust_kind": "none",
        "since_ts_millis": int(datetime.combine(start, datetime.min.time(), CN).timestamp()) * 1000,
        "until_ts_millis": int(datetime.combine(end, datetime.max.time(), CN).timestamp()) * 1000 + 999,
    }
    quotes = client.get(endpoint, params) if sessions else []
    if not isinstance(quotes, list):
        raise DataError("行情响应应为日线数组")
    bars = []
    seen = set()
    for q in quotes:
        if not isinstance(q, dict) or not isinstance(q.get("ts_millis"), int):
            raise DataError("K 线缺少收盘毫秒时间戳")
        t = datetime.fromtimestamp(q["ts_millis"] / 1000, CN)
        d = t.date()
        if d not in sessions or t < close_time(d) or t > now():
            raise DataError(f"{d} 非交易日或未完成收盘的日线")
        if d in seen:
            raise DataError(f"{d} 行情日期重复")
        seen.add(d)
        if q.get("symbol") and symbol(q["symbol"]) != sym:
            raise DataError("行情证券代码错配")
        unit = ("share" if asset == "stock" else "index_native") if q.get("volume") is not None else None
        bars.append(
            dict(
                symbol=sym,
                asset=asset,
                trade_date=d,
                **{k: q.get(k) for k in ("open", "high", "low", "close", "volume")},
                volume_unit=unit,
                published_at=t,
                source="ftshare",
                source_record_id=f"{endpoint}/{sym}/{d}",
            )
        )
    if sessions and not bars:
        raise DataError("窗口内有交易日但行情为空，请检查权限、停牌或上市日期")
    raw = {"calendar": cal, "endpoint": endpoint, "params": params, "quotes": quotes}
    return {"calendar": cal_rows, "bars": bars}, raw


def sync(engine, code, start, end, *, asset="stock", overlap=5, client=None):
    """Resume from existing coverage. One transaction per 90-day window."""
    sym = symbol(code)
    a, b = _span(start, end)
    if asset not in {"stock", "index"} or overlap < 0:
        raise DataError("资产类别或回看天数不合法")
    if close_time(b) > now():
        raise DataError("只同步已收盘日期")
    gaps = engine.coverage(sym, a, b, asset=asset, source="ftshare", calendar_source="ftshare")
    pending = set(gaps["unknown_dates"] + gaps["missing_bars"] + gaps["closed_day_bars"])
    if overlap:
        pending.update(dates(max(a, b - timedelta(days=overlap - 1)), b))
    if not pending:
        return {"runs": [], "coverage": gaps}
    owned = client is None
    if owned:
        client = FtShare()
    try:
        runs = _download(engine, client, sym, asset, pending)
    finally:
        if owned:
            client.session.close()
    return {
        "runs": runs,
        "coverage": engine.coverage(sym, a, b, asset=asset, source="ftshare", calendar_source="ftshare"),
    }


def _download(engine, client, sym, asset, pending):
    runs = []
    while pending:
        low = min(pending)
        high = min(max(pending), low + timedelta(days=WINDOW - 1))
        label = f"ftshare/{sym}/{low}/{high}"
        try:
            batch, raw = fetch_window(client, sym, asset, low, high)
        except (ValueError, TypeError, OverflowError, OSError) as exc:
            message = str(exc) if isinstance(exc, DataError) else "日期、行情或网络响应异常"
            engine.reject(label, "ftshare", message)
            raise DataError(f"{label} / {message}") from None
        runs.append(engine.ingest(batch, label, raw=raw))
        pending.difference_update(dates(low, high))
    return runs


def _news_window(client, sym, start, end, previous):
    params = {
        "trade_code": sym,
        "start_date": start.strftime("%Y%m%d"),
        "end_date": end.strftime("%Y%m%d"),
        "page": 1,
        "page_size": 200,
    }
    page = client.get(NEWS, params)
    if isinstance(page, dict) and "data" in page:
        page = page["data"]
    if not isinstance(page, dict) or not isinstance(page.get("records"), list):
        raise DataError("新闻情绪响应格式异常")
    records = page["records"]
    # At most one prediction per date. Never interpret truncated data as missing news.
    if int(page.get("total", -1)) != len(records) or int(page.get("pages", 1)) > 1:
        raise DataError("新闻情绪分页不完整")
    by_date = {}
    for row in records:
        if not isinstance(row, dict) or symbol(row.get("trade_code")) != sym:
            raise DataError("新闻情绪证券代码错配")
        d = day(row.get("prediction_date"))
        if d < start or d > end or d in by_date:
            raise DataError("新闻情绪日期重复或越界")
        by_date[d] = row
    observed = now()
    rows = []
    fields = ("sentiment_index", "confidence", "reasoning", "price_context")
    for d in dates(start, end):
        row = by_date.get(d)
        item = {
            "symbol": sym,
            "prediction_date": d,
            "status": "ok" if row else "no_record",
            "source": "ftshare",
            "source_record_id": f"{NEWS}/{sym}/{d}",
            "published_at": observed,
            "time_basis": "observed",
        }
        if row:
            item.update({k: row.get(k) for k in fields})
        normalized = normalize("sentiment", item)
        old = previous.get(d)
        if old:
            if old["status"] == "ok" and not row:
                raise DataError(f"{d} 已有情绪记录消失，需核对来源")
            if all(old[k] == normalized[k] for k in ("status", *fields)):
                item["published_at"] = old["published_at"]
        rows.append(item)
    return {"sentiment": rows}, {"endpoint": NEWS, "params": params, "page": page}


def sync_sentiment(engine, code, start, end, *, client=None):
    """Use first observed time, never assume a historical prediction was seen at midnight."""
    sym = symbol(code)
    a, b = _span(start, end)
    if b > now().astimezone(CN).date():
        raise DataError("不能预取未来的情绪数据")
    result = {"runs": [], "outside_coverage": [], "records": 0, "no_record": 0}
    if a < NEWS_START:
        result["outside_coverage"] = [a, min(b, NEWS_START - timedelta(days=1))]
        a = NEWS_START
    if a > b:
        return result
    previous = {
        r["prediction_date"]: r for r in engine.sentiment(sym, source="ftshare").to_dict("records")
    }
    owned = client is None
    if owned:
        client = FtShare()
    try:
        while a <= b:
            high = min(b, a + timedelta(days=30))
            label = f"ftshare/news/{sym}/{a}/{high}"
            try:
                batch, raw = _news_window(client, sym, a, high, previous)
            except (ValueError, TypeError, OverflowError, OSError) as exc:
                message = str(exc) if isinstance(exc, DataError) else "新闻情绪接口异常"
                engine.reject(label, "sentiment", message)
                raise DataError(f"{label} / {message}") from None
            result["runs"].append(engine.ingest(batch, label, raw=raw))
            for row in batch["sentiment"]:
                result["records" if row["status"] == "ok" else "no_record"] += 1
            a = high + timedelta(days=1)
    finally:
        if owned:
            client.session.close()
    return result
