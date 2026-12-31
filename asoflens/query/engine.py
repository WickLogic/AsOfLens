"""Point-in-time query API. Dates denote the end of the Beijing calendar day."""

from datetime import timedelta
from decimal import ROUND_HALF_UP, Decimal, localcontext
from functools import wraps

import pandas as pd

from ..core import CN, DataError, close_time, day, instant, symbol
from ..datasets.model import KEYS
from ..storage.store import Store, now
from .research import summarize


def _limit(as_of):
    return now() if as_of is None else instant(as_of, cutoff=True)


def _span(start, end):
    start, end = day(start), day(end)
    if start > end:
        raise DataError("起始日期晚于结束日期")
    return start, end


def _consistent(method):
    """Keep all subqueries on the same set of committed Parquet files."""

    @wraps(method)
    def call(self, *args, **kwargs):
        if self._reading:
            return method(self, *args, **kwargs)
        self.refresh()
        self._reading = True
        try:
            return method(self, *args, **kwargs)
        finally:
            self._reading = False

    return call


class DataEngine(Store):
    def _snapshot(
        self,
        kind,
        where,
        params,
        *,
        as_of=None,
        mode="public",
        source=None,
        time_basis="strict",
    ):
        """Select the latest eligible edition per key, never blend providers silently."""
        if mode not in ("public", "system"):
            raise DataError("mode 要求 public 或 system")
        if time_basis not in {"strict", "estimated"}:
            raise DataError("time_basis 要求 strict 或 estimated")
        if kind != "reports" and time_basis != "strict":
            raise DataError("估计时间只支持财务报表")
        self.refresh()
        cutoff = _limit(as_of)
        keys = ", ".join(KEYS[kind])
        visible_at = "COALESCE(effective_at, published_at)"
        if time_basis == "estimated":
            visible_at = (
                "CASE WHEN effective_at > published_at THEN "
                "GREATEST(effective_at, COALESCE(estimated_published_at, effective_at)) "
                f"ELSE COALESCE(estimated_published_at, {visible_at}) END"
            )
        cond = f"{visible_at} <= ?"
        args = [*params, cutoff]
        if mode == "system":
            cond += " AND available_at <= ? AND committed_at <= ?"
            args.extend([cutoff, cutoff])
        if source is not None:
            cond += " AND source=?"
            args.append(source)
        result = self.db.execute(
            f"""
            SELECT * FROM {kind} JOIN _commits USING(batch_id)
            WHERE {where} AND {cond}
            QUALIFY row_number() OVER (
                PARTITION BY source, {keys}
                ORDER BY published_at DESC,
                         COALESCE(effective_at, published_at) DESC,
                         version DESC,
                         ingested_at DESC
            )=1 ORDER BY {keys}
        """,
            args,
        )
        # Preserve nullable integers (notably volume and sentiment scores) and decimals.
        df = pd.DataFrame(result.fetchall(), columns=[c[0] for c in result.description], dtype=object)
        if not df.empty and df["source"].nunique() > 1:
            raise DataError(f"{kind} 有多个来源，请显式传入 source")
        return df

    def financials(
        self,
        code,
        as_of=None,
        *,
        mode="public",
        source=None,
        statement=None,
        time_basis="strict",
    ):
        where, params = "symbol=?", [symbol(code)]
        if statement:
            where += " AND statement=?"
            params.append(statement)
        return self._snapshot(
            "reports",
            where,
            params,
            as_of=as_of,
            mode=mode,
            source=source,
            time_basis=time_basis,
        )

    def report_snapshot(
        self,
        report_date,
        as_of=None,
        *,
        mode="public",
        source=None,
        statement=None,
        symbols=None,
        time_basis="strict",
    ):
        """Return one report-period cross-section, optionally restricted to selected symbols."""
        where, params = "report_date=?", [day(report_date)]
        if statement:
            where += " AND statement=?"
            params.append(statement)
        where, params = self._symbol_filter(where, params, symbols)
        return self._snapshot(
            "reports",
            where,
            params,
            as_of=as_of,
            mode=mode,
            source=source,
            time_basis=time_basis,
        )

    def announcements(self, code, as_of=None, *, mode="public", source=None):
        return self._snapshot(
            "announcements", "symbol=?", [symbol(code)], as_of=as_of, mode=mode, source=source
        ).sort_values("published_at")

    def suspensions(
        self,
        code,
        start,
        end,
        as_of=None,
        *,
        mode="public",
        source=None,
    ):
        a, b = _span(start, end)
        return self._snapshot(
            "suspensions",
            "symbol=? AND trade_date BETWEEN ? AND ?",
            [symbol(code), a, b],
            as_of=as_of,
            mode=mode,
            source=source,
        ).sort_values("trade_date")

    def sentiment(self, code, as_of=None, *, mode="public", source=None):
        cutoff = _limit(as_of)
        return self._snapshot(
            "sentiment",
            "symbol=? AND prediction_date<=?",
            [symbol(code), cutoff.astimezone(CN).date()],
            as_of=cutoff,
            mode=mode,
            source=source,
        )

    def universe(self, as_of=None, *, asset="stock", mode="public", source=None):
        cutoff = _limit(as_of)
        d = cutoff.astimezone(CN).date()
        df = self._snapshot("instruments", "asset=?", [asset], as_of=cutoff, mode=mode, source=source)
        return df.loc[
            [
                i
                for i, r in df.iterrows()
                if (not r.listed or r.listed <= d) and (not r.delisted or r.delisted > d)
            ]
        ]

    def sessions(self, start, end, *, as_of=None, mode="public", source=None):
        a, b = _span(start, end)
        return self._snapshot(
            "calendar",
            "market='CN' AND trade_date BETWEEN ? AND ?",
            [a, b],
            as_of=as_of,
            mode=mode,
            source=source,
        )

    @_consistent
    def prices(
        self,
        code,
        start,
        end,
        *,
        as_of=None,
        asset="stock",
        adjust="none",
        mode="public",
        source=None,
        factor_source=None,
    ):
        a, b = _span(start, end)
        # By default a historical request uses only editions known by the end date.
        cutoff = _limit(b if as_of is None else as_of)
        sym = symbol(code)
        df = self._snapshot(
            "bars",
            "symbol=? AND asset=? AND trade_date BETWEEN ? AND ?",
            [sym, asset, a, b],
            as_of=cutoff,
            mode=mode,
            source=source,
        )
        if adjust == "none":
            return df
        if asset != "stock" or adjust not in {"forward", "backward"}:
            raise DataError("只支持股票的 forward / backward 复权")
        if df.empty:
            return df
        factors = self._snapshot(
            "adjust_factors",
            "symbol=? AND trade_date BETWEEN ? AND ?",
            [sym, a, b],
            as_of=cutoff,
            mode=mode,
            source=factor_source,
        )
        df = df.merge(
            factors[["trade_date", "factor", "source", "batch_id"]].rename(
                columns={"source": "factor_source", "batch_id": "factor_batch_id"}
            ),
            how="left",
            on="trade_date",
            validate="1:1",
        )
        if df.factor.isna().any():
            raise DataError("复权因子不全，拒绝隐式填充")
        anchor = df.factor.iloc[-1 if adjust == "forward" else 0]
        with localcontext() as ctx:
            ctx.prec = 48
            for col in ("open", "high", "low", "close"):
                df[col] = [
                    (val * f / anchor).quantize(Decimal("0.000001"), ROUND_HALF_UP)
                    for val, f in zip(df[col], df.factor)
                ]
        return df

    def price_snapshot(
        self,
        trade_date,
        *,
        as_of=None,
        asset="stock",
        mode="public",
        source=None,
        symbols=None,
    ):
        """Return the PIT price cross-section for a trading day."""
        d = day(trade_date)
        cutoff = d if as_of is None else as_of
        where, params = "asset=? AND trade_date=?", [asset, d]
        if asset not in {"stock", "index"}:
            raise DataError("asset 须为 stock 或 index")
        where, params = self._symbol_filter(where, params, symbols)
        return self._snapshot("bars", where, params, as_of=cutoff, mode=mode, source=source)

    @staticmethod
    def _symbol_filter(where, params, symbols):
        if symbols is None:
            return where, params
        if isinstance(symbols, str):
            symbols = [symbols]
        try:
            codes = list(dict.fromkeys(symbol(code) for code in symbols))
        except TypeError as exc:
            raise DataError("symbols 须为证券代码序列") from exc
        if not codes:
            return where + " AND 1=0", params
        marks = ", ".join("?" for _ in codes)
        return where + f" AND symbol IN ({marks})", [*params, *codes]

    @_consistent
    def snapshot(
        self,
        code,
        as_of=None,
        *,
        mode="public",
        price_source=None,
        report_source=None,
        announcement_source=None,
        sentiment_source=None,
        report_time_basis="strict",
    ):
        """Stock research view with dates, sources and batch IDs for every component."""
        sym, cut = symbol(code), _limit(as_of)
        bars = self._snapshot(
            "bars", "symbol=? AND asset='stock'", [sym], as_of=cut, mode=mode, source=price_source
        )
        filings = self.announcements(sym, cut, mode=mode, source=announcement_source)
        reports = self.financials(
            sym, cut, mode=mode, source=report_source, time_basis=report_time_basis
        )
        news = self.sentiment(sym, cut, mode=mode, source=sentiment_source)
        latest = reports[reports.report_date == reports.report_date.max()] if len(reports) else reports
        metrics = latest.to_dict("records")
        links = set(latest.announcement_id)
        documents = filings[filings.announcement_id.isin(links)]
        return {
            "symbol": sym,
            "as_of": cut.astimezone(CN),
            "mode": mode,
            "report_time_basis": report_time_basis,
            "price": bars.iloc[-1].to_dict() if len(bars) else None,
            "report_date": latest.report_date.iloc[0] if len(latest) else None,
            "metrics": metrics,
            "research": summarize(metrics) if metrics else None,
            "report_documents": documents.to_dict("records"),
            "sentiment": news.iloc[-1].to_dict() if len(news) else None,
            "announcements": filings.tail(5).iloc[::-1].to_dict("records"),
        }

    @_consistent
    def coverage(
        self,
        code,
        start,
        end,
        *,
        as_of=None,
        asset="stock",
        mode="public",
        source=None,
        calendar_source=None,
        suspension_source=None,
    ):
        """Distinguish a missing quote (possibly suspended) from an unknown session."""
        a, b = _span(start, end)
        cut = _limit(as_of)
        b = min(b, cut.astimezone(CN).date())
        if close_time(b) > cut:
            b -= timedelta(days=1)
        if b < a:
            return {
                "unknown_dates": [],
                "missing_bars": [],
                "suspended_bars": [],
                "closed_day_bars": [],
            }
        cal = self.sessions(a, b, as_of=cut, mode=mode, source=calendar_source)
        bars = self.prices(code, a, b, as_of=cut, asset=asset, mode=mode, source=source)
        dates = {a + timedelta(days=i) for i in range((b - a).days + 1)}
        trading = {r.trade_date for r in cal.itertuples() if r.is_open}
        actual = set(bars.trade_date)
        suspensions = self.suspensions(code, a, b, as_of=cut, mode=mode, source=suspension_source)
        suspended = set(suspensions.trade_date)
        missing = trading - actual
        return {
            "unknown_dates": sorted(dates - set(cal.trade_date)),
            "missing_bars": sorted(missing - suspended),
            "suspended_bars": sorted(missing & suspended),
            "closed_day_bars": sorted((set(cal.trade_date) - trading) & actual),
        }

    @_consistent
    def event_returns(
        self,
        code,
        disclosed,
        as_of,
        *,
        benchmark="000300.SH",
        horizons=(1, 5, 20),
        mode="public",
        source=None,
        calendar_source=None,
    ):
        """Price-only spread in percentage points for a disclosure outside trading hours."""
        event, cut = instant(disclosed), _limit(as_of)
        if event > cut:
            return []
        if not horizons or any(type(n) is not int or n < 1 for n in horizons):
            raise DataError("观察窗口须为正整数")
        local = event.astimezone(CN)
        end = cut.astimezone(CN).date()
        start = local.date() - timedelta(days=30)
        cal = self.sessions(start, end, as_of=cut, mode=mode, source=calendar_source)
        opened = {r.trade_date for r in cal.itertuples() if r.is_open}
        if local.date() in opened and (9, 30) <= (local.hour, local.minute) < (15, 0):
            raise DataError("盘中公告须单独处理部分交易时段")
        before = [d for d in opened if close_time(d) <= event]
        if not before:
            raise DataError("交易日历缺少事件前的基准日")
        base = max(before)
        days = sorted(d for d in opened if d >= base and close_time(d) <= cut)
        known = set(cal.trade_date)

        def prices_for(sym, kind):
            df = self.prices(sym, base, end, asset=kind, as_of=cut, mode=mode, source=source)
            return dict(zip(df.trade_date, df.close))

        stock, index = prices_for(code, "stock"), prices_for(benchmark, "index")
        out = []
        for n in horizons:
            target = days[n] if n < len(days) else None
            stop = target or (end if close_time(end) <= cut else end - timedelta(days=1))
            row = {"horizon": n, "base": base, "target": target, "spread_pp": None}
            if any(base + timedelta(days=i) not in known for i in range((stop - base).days + 1)):
                row.update(status="unknown_calendar", target=None)
            elif target is None:
                row["status"] = "pending"
            elif any(d not in stock or d not in index for d in days[: n + 1]):
                row["status"] = "missing_bar"
            else:
                s = (stock[target] / stock[base] - 1) * 100
                b = (index[target] / index[base] - 1) * 100
                row.update(
                    status="ok",
                    stock_pct=round(s, 6),
                    index_pct=round(b, 6),
                    spread_pp=(s - b).quantize(Decimal("0.01"), ROUND_HALF_UP),
                )
            out.append(row)
        return out
