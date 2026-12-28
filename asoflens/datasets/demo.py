"""Reproducible fictional issuer and benchmark. No third-party market data or network."""

from datetime import timedelta

from ..core import CN, close_time, day
from ..query.research import CORE

STOCK, INDEX = "999001.SH", "999300.SH"
CUTOFFS = [
    "2026-04-16 15:00",
    "2026-04-16 21:00",
    "2026-04-17 15:00",
    "2026-04-23 15:00",
    "2026-04-24 15:00",
    "2026-04-27 15:00",
]


# Values are in yuan. Every entry holds the current and prior year-to-date values.
FLOWS = (
    ("income", "revenue"),
    ("income", "parent_profit"),
    ("cashflow", "sales_cash"),
    ("cashflow", "operating_cashflow"),
    ("cashflow", "deposit_inflow"),
    ("cashflow", "interbank_outflow"),
)
REPORTS = [
    (
        "q3",
        "2025-09-30",
        "2025-10-30",
        [(750, 650), (96, 80), (810, 710), (100, 90), (30, 10), (45, 35)],
    ),
    (
        "annual",
        "2025-12-31",
        "2026-04-16 16:00",
        [(1100, 1000), (140, 125), (1060, 1000), (120, 180), (20, 90), (80, 30)],
    ),
    (
        "q1",
        "2026-03-31",
        "2026-04-24 19:34",
        [(300, 250), (45, 35), (310, 270), (65, 40), (35, 30), (50, 20)],
    ),
]


def _filings():
    announcements, reports = [], []
    for i, (name, period, published, values) in enumerate(REPORTS):
        meta = {
            "symbol": STOCK,
            "source": "demo",
            "source_record_id": name,
            "published_at": published,
            "announcement_id": name,
        }
        announcements.append(
            dict(
                meta,
                title=f"模拟公司 {period} 财报",
                url=f"https://example.invalid/{name}.pdf",
                pages="1-3",
            )
        )
        for (statement, metric), (value, prior) in zip(FLOWS, values, strict=True):
            reports.append(
                dict(
                    meta,
                    report_date=period,
                    statement=statement,
                    metric=metric,
                    value=str(value),
                    prior_year=str(prior),
                )
            )
        for metric, value in [
            ("assets", 2000 + 100 * i),
            ("liabilities", 800),
            ("equity", 1200 + 100 * i),
        ]:
            reports.append(
                dict(meta, report_date=period, statement="balance", metric=metric, value=str(value))
            )
    return announcements, reports


def sample():
    announcements, reports = _filings()
    calendar, bars, instruments = [], [], []
    start, end = day("2025-12-15"), day("2026-04-27")
    for i in range((end - start).days + 1):
        d = start + timedelta(days=i)
        calendar.append(
            {
                "trade_date": d.isoformat(),
                "market": "CN",
                "is_open": d.weekday() < 5,
                "source": "demo",
                "source_record_id": d.isoformat(),
                "published_at": close_time(d).isoformat(),
            }
        )
    # Use weekdays only. This deliberately makes no claims about real exchange holidays.
    for code, name, asset in [(STOCK, "模拟公司", "stock"), (INDEX, "模拟基准", "index")]:
        instruments.append(
            {
                "symbol": code,
                "name": name,
                "asset": asset,
                "source": "demo",
                "source_record_id": code,
                "published_at": close_time(start).isoformat(),
            }
        )
        for i, session in enumerate(calendar):
            if not session["is_open"]:
                continue
            d = session["trade_date"]
            # Chosen to make the event study verifiable by hand.
            prices = {
                "2026-04-16": (100, 1000),
                "2026-04-17": (104, 1010),
                "2026-04-23": (108, 1020),
                "2026-04-24": (110, 1000),
                "2026-04-27": (99, 990),
            }
            pair = prices.get(d, (95 + i % 9, 990 + i % 23))
            close = pair[0 if asset == "stock" else 1]
            bars.append(
                {
                    "symbol": code,
                    "trade_date": d,
                    "asset": asset,
                    "source": "demo",
                    "source_record_id": f"{code}/{d}",
                    "published_at": session["published_at"],
                    "open": close - 1,
                    "high": close + 2,
                    "low": close - 2,
                    "close": str(close),
                    "volume": 100000 + i * 100,
                    "volume_unit": "share" if asset == "stock" else "index_native",
                }
            )
    return {
        "announcements": announcements,
        "reports": reports,
        "calendar": calendar,
        "bars": bars,
        "instruments": instruments,
    }


def replay(engine):
    code = STOCK
    for ts in CUTOFFS:
        snap = engine.snapshot(
            code,
            ts,
            report_source="demo",
            price_source="demo",
            announcement_source="demo",
            sentiment_source="demo",
        )
        report = snap["report_documents"][-1]
        event = report["published_at"]
        summary = snap["research"]
        results = {}
        if event.astimezone(CN).date() >= day("2026-04-09"):
            results = {
                r["horizon"]: r["spread_pp"]
                for r in engine.event_returns(
                    code, event, ts, source="demo", calendar_source="demo", benchmark=INDEX
                )
            }
        yield {
            "as_of": ts,
            "report_date": snap["report_date"],
            "close": snap["price"]["close"],
            "spread_1d_pp": results.get(1),
            "spread_5d_pp": results.get(5),
            "url": report["url"],
            "pages": report["pages"],
            "yoy_pct": [summary["comparison"][m]["yoy_pct"] for m in CORE],
            "cashflow_delta": summary["cashflow"].get("total_delta_yuan"),
        }
