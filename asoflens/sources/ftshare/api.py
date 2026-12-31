"""FtShare daily bars, including the index and CN trading calendar. No API key on disk."""

import math
import os
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from threading import Lock
from time import monotonic, sleep
from urllib.parse import urlsplit

import requests

from ...core import CN, DataError, close_time, day, symbol
from ...datasets.model import normalize
from ...query.engine import _span
from ...storage.store import now

BASE = "https://ftai.chat/ftshare-gateway"
NEWS = "ashare-news-sentiment-factors"
NEWS_START = day("2026-04-17")
WINDOW = 90
RETRYABLE_STATUS = {429, 500, 502, 503, 504}
HISTORY = "stock-history-list"
ADJUST_FACTOR = "stock-adjust-factor"
SUSPENSION = "suspension-list"
MARKET_PAGE_SIZE = 200
FACTOR_PAGE_SIZE = 2000
REPORT_PAGE_SIZE = 500
REPORT_ENDPOINTS = {
    "income": "finance/income",
    "balance": "finance/balance",
    "cashflow": "finance/cashflow",
}
REPORT_FIELDS = {
    "income": {
        "total_revenue": "t_revenue",
        "net_profit": "n_profit",
        "parent_profit": "parcomp_n_profit",
    },
    "balance": {
        "assets": "t_assets",
        "liabilities": "t_liability",
        "equity": "t_equity",
    },
    "cashflow": {
        "operating_cashflow": "net_oper_cash_flow",
        "sales_cash": "goods_sale_render_service_cash",
    },
}


def _env_flag(name, default):
    value = os.environ.get(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise DataError(f"{name} 只接受 true/false")


class FtShare:
    def __init__(self, *, base_url=None, trust_env=None, rate_limit=None):
        self.key = os.environ.get("FTSHARE_API_KEY", "").strip()
        if not self.key:
            raise DataError("未设置 FTSHARE_API_KEY；离线试用请运行 demo")
        self.base_url = (base_url or os.environ.get("FTSHARE_BASE_URL", BASE)).strip().rstrip("/")
        parsed = urlsplit(self.base_url)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.netloc
            or parsed.query
            or parsed.fragment
        ):
            raise DataError("FTSHARE_BASE_URL 须为不带查询参数的 HTTP(S) 地址")
        if trust_env is None:
            trust_env = _env_flag("FTSHARE_TRUST_ENV", True)
        if type(trust_env) is not bool:
            raise DataError("trust_env 须为布尔值")
        if rate_limit is None:
            rate_limit = os.environ.get("FTSHARE_RATE_LIMIT", "8")
        try:
            self.rate_limit = float(rate_limit)
        except (TypeError, ValueError):
            raise DataError("FTSHARE_RATE_LIMIT 须为正数") from None
        if not math.isfinite(self.rate_limit) or self.rate_limit <= 0:
            raise DataError("FTSHARE_RATE_LIMIT 须为正数")
        self._interval = 1 / self.rate_limit
        self._next_request_at = 0.0
        self._pace_lock = Lock()
        self.session = requests.Session()
        self.session.trust_env = trust_env

    def _wait_for_slot(self):
        with self._pace_lock:
            now = monotonic()
            slot = max(now, self._next_request_at)
            delay = slot - now
            if delay:
                sleep(delay)
            self._next_request_at = slot + self._interval

    def _request(self, url, params):
        for attempt in range(3):
            self._wait_for_slot()
            try:
                response = self.session.get(
                    url,
                    headers={"FTSHARE_API_KEY": self.key},
                    params=params,
                    timeout=(6, 25),
                    allow_redirects=False,
                )
            except requests.RequestException:
                if attempt == 2:
                    raise DataError("FtShare 请求失败，请检查网络") from None
                sleep(0.5 * 2**attempt)
                continue
            if response.status_code not in RETRYABLE_STATUS or attempt == 2:
                return response
            sleep(0.5 * 2**attempt)
        raise AssertionError("FtShare 重试逻辑未返回")

    def get(self, endpoint, params):
        version = "v3" if endpoint == NEWS else "v1"
        url = f"{self.base_url}/api/{version}/market/data/{endpoint.lstrip('/')}"
        try:
            res = self._request(url, params)
            if res.status_code != 200:
                reason = " 权限或密钥异常" if res.status_code in (401, 403) else ""
                raise DataError(f"FtShare {endpoint} HTTP {res.status_code}{reason}")
            payload = res.json(parse_float=Decimal)
        except ValueError as exc:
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


def _fetch_calendar(client, start, end):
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
    return cal_params, cal, ordered, cal_rows


def _fetch_pages(client, endpoint, params, page_size):
    records, responses = [], []
    expected_total = expected_pages = None
    page = 1
    while True:
        payload = client.get(endpoint, {**params, "page": page, "page_size": page_size})
        if not isinstance(payload, dict) or not isinstance(payload.get("records"), list):
            raise DataError(f"FtShare {endpoint} 分页响应格式异常")
        try:
            page_num = int(payload["pageNum"])
            response_size = int(payload["pageSize"])
            total = int(payload["total"])
            pages = int(payload["pages"])
        except (KeyError, TypeError, ValueError, OverflowError):
            raise DataError(f"FtShare {endpoint} 分页元数据异常") from None
        if (
            page_num != page
            or response_size != page_size
            or total < 0
            or pages < 0
            or len(payload["records"]) > page_size
        ):
            raise DataError(f"FtShare {endpoint} 分页元数据不一致")
        if expected_total is None:
            expected_total, expected_pages = total, pages
        elif (total, pages) != (expected_total, expected_pages):
            raise DataError(f"FtShare {endpoint} 分页过程中结果已变化")
        records.extend(payload["records"])
        responses.append(payload)
        if page >= pages or pages == 0:
            break
        page += 1
    if len(records) != expected_total:
        raise DataError(f"FtShare {endpoint} 分页记录数量不符")
    return records, responses


def fetch_window(client, sym, asset, start, end):
    cal_params, cal, ordered, cal_rows = _fetch_calendar(client, start, end)
    sessions = set(ordered)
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


def _instruments_as_of(engine, cutoff):
    rows = engine._snapshot("instruments", "asset=?", ["stock"], as_of=cutoff, source="ftshare")
    return {row["symbol"]: row for row in rows.to_dict("records")}


def _synced_since(engine, trade_date):
    """First day of the unbroken run of synced days that leads up to trade_date."""
    first = trade_date
    while engine.has_committed_run(f"ftshare/market/{first - timedelta(days=1)}"):
        first -= timedelta(days=1)
    return first


def _market_batch(engine, client, trade_date, cal_rows):
    observed = now()
    published = close_time(trade_date)
    history_params = {"trade_date": trade_date.strftime("%Y%m%d")}
    history, history_pages = _fetch_pages(client, HISTORY, history_params, MARKET_PAGE_SIZE)
    factors, factor_pages = _fetch_pages(client, ADJUST_FACTOR, history_params, FACTOR_PAGE_SIZE)
    suspended, suspension_pages = _fetch_pages(client, SUSPENSION, history_params, MARKET_PAGE_SIZE)
    if not history:
        raise DataError(f"{trade_date} FtShare 股票历史截面为空")

    previous = _instruments_as_of(engine, published)
    since = _synced_since(engine, trade_date)
    instruments, bars = [], []
    history_symbols = set()
    for row in history:
        if not isinstance(row, dict):
            raise DataError("FtShare 股票历史记录格式异常")
        try:
            trade_day = day(row["trade_date"])
            sym = symbol(row["symbol"])
            name = str(row["name"]).strip()
            status = str(row["status"]).strip()
        except (KeyError, TypeError, ValueError):
            raise DataError("FtShare 股票历史记录字段缺失或无效") from None
        if trade_day != trade_date or not name or sym in history_symbols:
            raise DataError("FtShare 股票历史记录日期重复或不符")
        if status not in {"Normal", "Suspended", "Delisted"}:
            raise DataError(f"{sym} 未知股票状态")
        history_symbols.add(sym)
        instrument = {
            "symbol": sym,
            "name": name,
            "asset": "stock",
            "listed": row.get("listing_date"),
            "delisted": row.get("delisting_date"),
            "source": "ftshare",
            "source_record_id": f"stock-history-list/{sym}",
        }
        # The snapshot is point-in-time. Folding a day into an older edition is only safe when
        # nothing in between is unsynced, or a later backfill could override this day.
        old = previous.get(sym)
        unchanged = (
            old is not None
            and old["published_at"].astimezone(CN).date() >= since
            and all(
                old.get(key) == (day(instrument[key]) if instrument[key] is not None else None)
                if key in {"listed", "delisted"}
                else old.get(key) == instrument[key]
                for key in ("name", "asset", "listed", "delisted")
            )
        )
        instrument["published_at"] = old["published_at"] if unchanged else published
        instruments.append(instrument)
        ohlc = [row.get(key) for key in ("open", "high", "low", "close")]
        if all(value is None for value in ohlc):
            continue
        if any(value is None for value in ohlc):
            raise DataError(f"{sym} 日线 OHLC 部分缺失")
        volume = row.get("volume")
        bars.append(
            {
                "symbol": sym,
                "asset": "stock",
                "trade_date": trade_day,
                "open": ohlc[0],
                "high": ohlc[1],
                "low": ohlc[2],
                "close": ohlc[3],
                "volume": volume,
                "volume_unit": "share" if volume is not None else None,
                "source": "ftshare",
                "source_record_id": f"stock-history-list/{sym}/{trade_day}",
                "published_at": published,
            }
        )

    factor_rows, factor_symbols, unmatched_factors = [], set(), []
    for row in factors:
        if not isinstance(row, dict):
            raise DataError("FtShare 复权因子记录格式异常")
        try:
            sym = symbol(row["symbol"])
            trade_day = day(row["trade_date"])
            value = row.get("ex_adj_factor")
        except (KeyError, TypeError, ValueError):
            raise DataError("FtShare 复权因子字段缺失或无效") from None
        if trade_day != trade_date or sym in factor_symbols:
            raise DataError("FtShare 复权因子日期重复或不符")
        factor_symbols.add(sym)
        # The factor feed keeps retired codes (e.g. 000022.SZ) that the snapshot no longer lists.
        if sym not in history_symbols:
            unmatched_factors.append(sym)
            continue
        if value is None:
            continue
        try:
            rounded = Decimal(str(value)).quantize(Decimal("0.000000000001"), rounding=ROUND_HALF_UP)
        except (ValueError, ArithmeticError):
            raise DataError(f"{sym} 复权因子无效") from None
        factor_rows.append(
            {
                "symbol": sym,
                "trade_date": trade_day,
                "factor": rounded,
                "source": "ftshare",
                "source_record_id": f"stock-adjust-factor/{sym}/{trade_day}",
                "published_at": published,
            }
        )

    suspension_rows, suspension_keys = [], set()
    for row in suspended:
        if not isinstance(row, dict):
            raise DataError("FtShare 停牌记录格式异常")
        try:
            sym = symbol(row["symbol"])
            kind = str(row["suspension_type"]).strip()
        except (KeyError, TypeError, ValueError):
            raise DataError("FtShare 停牌记录字段缺失或无效") from None
        key = (sym, kind, row.get("suspend_time"))
        if key in suspension_keys:
            raise DataError("FtShare 停牌记录重复")
        if sym not in history_symbols:
            raise DataError(f"{sym} 停牌记录缺少同日股票截面")
        suspension_keys.add(key)
        suspension_rows.append(
            {
                "symbol": sym,
                "trade_date": trade_date,
                "suspension_type": kind,
                "suspend_time": row.get("suspend_time"),
                "resume_time": row.get("resume_time"),
                "reason": row.get("reason"),
                "source": "ftshare",
                "source_record_id": (
                    f"suspension-list/{sym}/{trade_date}/{kind}/{row.get('suspend_time') or ''}"
                ),
                "published_at": published,
            }
        )
    batch = {
        "calendar": cal_rows,
        "instruments": instruments,
        "bars": bars,
        "adjust_factors": factor_rows,
        "suspensions": suspension_rows,
    }
    raw = {
        "trade_date": trade_date,
        "observed_at": observed,
        "history": history_pages,
        "adjust_factors": factor_pages,
        "suspensions": suspension_pages,
        "unmatched_factor_symbols": sorted(unmatched_factors),
    }
    return batch, raw


def sync_market(engine, start, end, *, client=None, force=False):
    """Sync one atomic A-share market snapshot per calendar day."""
    a, b = _span(start, end)
    if close_time(b) > now():
        raise DataError("只同步已收盘日期")
    owned = client is None
    if owned:
        client = FtShare()
    try:
        _, calendar, trading_days, calendar_rows = _fetch_calendar(client, a, b)
        calendar_by_date = {row["trade_date"]: row for row in calendar_rows}
        trading = set(trading_days)
        runs, skipped_dates = [], []
        for trade_date in dates(a, b):
            label = f"ftshare/market/{trade_date}"
            if not force and engine.has_committed_run(label):
                skipped_dates.append(trade_date)
                continue
            cal_row = calendar_by_date[trade_date]
            if trade_date in trading:
                try:
                    batch, raw = _market_batch(engine, client, trade_date, [cal_row])
                except (DataError, ValueError, TypeError, OverflowError, OSError) as exc:
                    engine.reject(label, "ftshare-market", exc)
                    raise DataError(f"{label} / {exc}") from None
            else:
                batch = {"calendar": [cal_row]}
                raw = {"trade_date": trade_date, "calendar": calendar}
            stats = engine.ingest(batch, label, raw=raw)
            unmatched = raw.get("unmatched_factor_symbols", [])
            runs.append({"trade_date": trade_date, **stats, "unmatched_factor_symbols": unmatched})
        return {
            "runs": runs,
            "skipped_dates": skipped_dates,
            "trading_dates": sorted(trading),
        }
    finally:
        if owned:
            client.session.close()


def _report_period(year, report_type):
    if type(year) is not int or year < 1990 or year > 2100:
        raise DataError("报告年份须为 1990 到 2100")
    periods = {
        "q1": ("03-31", f"{year}-04-30"),
        "q2": ("06-30", f"{year}-08-31"),
        "q3": ("09-30", f"{year}-10-31"),
        "annual": ("12-31", f"{year + 1}-04-30"),
    }
    if report_type not in periods:
        raise DataError("report_type 须为 q1/q2/q3/annual")
    report_suffix, estimated = periods[report_type]
    return day(f"{year}-{report_suffix}"), estimated


def _fetch_report_items(client, endpoint, params, page_size=REPORT_PAGE_SIZE):
    records, responses = [], []
    page = 1
    paged = "stock_code" not in params
    expected_items = expected_pages = None
    while True:
        request = {**params, "page": page, "page_size": page_size} if paged else params
        payload = client.get(endpoint, request)
        if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
            raise DataError(f"FtShare {endpoint} 报表响应格式异常")
        try:
            total_items = int(payload["total_items"])
            total_pages = int(payload["total_pages"])
        except (KeyError, TypeError, ValueError, OverflowError):
            raise DataError(f"FtShare {endpoint} 报表分页元数据异常") from None
        if total_items < 0 or total_pages < 0 or len(payload["items"]) > page_size:
            raise DataError(f"FtShare {endpoint} 报表分页元数据不一致")
        if expected_items is None:
            expected_items, expected_pages = total_items, total_pages
        elif (total_items, total_pages) != (expected_items, expected_pages):
            raise DataError(f"FtShare {endpoint} 报表分页过程中结果已变化")
        records.extend(payload["items"])
        responses.append(payload)
        if not paged or page >= total_pages or total_pages == 0:
            break
        page += 1
    if len(records) != expected_items:
        raise DataError(f"FtShare {endpoint} 报表分页记录数量不符")
    return records, responses


def _report_rows(statement, items, report_date, year, report_type):
    rows = []
    for item in items:
        if not isinstance(item, dict):
            raise DataError(f"FtShare {statement} 报表记录格式异常")
        try:
            sym = symbol(item["stock_code"])
            item_year = int(item["year"])
            item_type = str(item["report_type"]).strip().lower()
            published = item["publish_date"]
        except (KeyError, TypeError, ValueError):
            raise DataError(f"FtShare {statement} 报表记录字段缺失或无效") from None
        if item_year != year or item_type != report_type:
            continue
        if not published:
            raise DataError(f"{sym} {report_date} 缺少财报发布日期")
        form_type = item.get("detail_report_type") or item.get("report_form_type")
        announcement_id = f"ftshare-finance/{sym}/{report_date}"
        for metric, source_field in REPORT_FIELDS[statement].items():
            value = item.get(source_field)
            if value is None:
                continue
            rows.append(
                {
                    "symbol": sym,
                    "report_date": report_date,
                    "statement": statement,
                    "metric": metric,
                    "value": value,
                    "announcement_id": announcement_id,
                    "report_form_type": form_type,
                    "estimated_published_at": _report_period(year, report_type)[1],
                    "source": "ftshare",
                    "source_record_id": (
                        f"finance/{statement}/{sym}/{report_date}/{metric}/{form_type or 'unknown'}"
                    ),
                    "published_at": published,
                }
            )
    return rows


def sync_reports(engine, year, report_type, *, code=None, client=None, force=False):
    """Sync one A-share report period, optionally for a single symbol."""
    report_date, _ = _report_period(year, report_type)
    sym = symbol(code) if code is not None else None
    scope = sym or "market"
    label = f"ftshare/reports/{year}/{report_type}/{scope}"
    if not force and engine.has_committed_run(label):
        return {"run": None, "skipped": True, "label": label}
    owned = client is None
    if owned:
        client = FtShare()
    try:
        params = {"stock_code": sym} if sym else {"year": year, "report_type": report_type}
        rows, raw = [], {}
        for statement, endpoint in REPORT_ENDPOINTS.items():
            try:
                items, pages = _fetch_report_items(client, endpoint, params)
                rows.extend(_report_rows(statement, items, report_date, year, report_type))
            except (DataError, ValueError, TypeError, OverflowError, OSError) as exc:
                engine.reject(label, "ftshare-reports", exc)
                raise DataError(f"{label} / {exc}") from None
            raw[statement] = pages
        if not rows:
            engine.reject(label, "ftshare-reports", "报告期无可入库财务科目")
            raise DataError(f"{label} / 报告期无可入库财务科目")
        stats = engine.ingest({"reports": rows}, label, raw=raw)
        return {"run": stats, "skipped": False, "label": label, "report_date": report_date}
    finally:
        if owned:
            client.session.close()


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
