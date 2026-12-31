from datetime import timedelta
from decimal import Decimal
from itertools import count
from unittest.mock import Mock

import pytest
import requests

from asoflens import DataError
from asoflens.ftshare import (
    ADJUST_FACTOR,
    HISTORY,
    NEWS,
    SUSPENSION,
    FtShare,
    dates,
    sync,
    sync_market,
    sync_reports,
    sync_sentiment,
)
from asoflens.model import close_time, day, instant

CODE = "600519.SH"
INDEX = "000300.SH"
START, END = "2026-04-16", "2026-04-21"
D = Decimal


@pytest.fixture(autouse=True)
def fixed_clock(monkeypatch):
    def clock():
        return instant("2026-08-01 12:00")

    for module in ["engine", "ftshare", "store"]:
        monkeypatch.setattr("asoflens." + module + ".now", clock)
    monkeypatch.delenv("FTSHARE_API_KEY", raising=False)


class FakeMarket:
    """Synthetic weekday sessions and OHLC, no external requests."""

    def __init__(self):
        self.windows = []
        self.sessions = []
        self.fail_at = None
        self.skip = set()
        self.quotes = []

    def get(self, endpoint, params):
        if endpoint == "time/trading-calendar":
            start, end = day(params["start_date"]), day(params["end_date"])
            self.windows.append((start, end))
            if self.fail_at == start:
                raise DataError("服务暂时不可用")
            self.sessions = [d for d in dates(start, end) if d.weekday() < 5]
            return {
                "market": "cn",
                "start_date": int(params["start_date"]),
                "end_date": int(params["end_date"]),
                "trade_dates": [int(d.strftime("%Y%m%d")) for d in self.sessions],
            }
        assert params["interval_unit"] == "day" and params["adjust_kind"] == "none"
        self.quotes.append(endpoint)
        return [
            {
                "ts_millis": int(close_time(d).timestamp() * 1000),
                "open": "10",
                "close": "11",
                "high": "12",
                "low": "9",
                "volume": 1000,
            }
            for d in self.sessions
            if d not in self.skip
        ]


class FakeFullMarket:
    def __init__(self):
        self.failed = set()
        self.requests = []
        self.names = {}

    @staticmethod
    def page(records, params):
        return {
            "pageNum": params["page"],
            "pageSize": params["page_size"],
            "total": len(records),
            "pages": 1 if records else 0,
            "records": records,
        }

    def get(self, endpoint, params):
        self.requests.append((endpoint, dict(params)))
        d = day(params.get("trade_date") or params.get("start_date"))
        if endpoint == "time/trading-calendar":
            start, end = day(params["start_date"]), day(params["end_date"])
            return {
                "market": "cn",
                "start_date": int(params["start_date"]),
                "end_date": int(params["end_date"]),
                "trade_dates": [
                    int(day_item.strftime("%Y%m%d"))
                    for day_item in dates(start, end)
                    if day_item.weekday() < 5
                ],
            }
        if d in self.failed:
            raise DataError("模拟分页失败")
        if endpoint == HISTORY:
            return self.page(
                [
                    {
                        "trade_date": d.strftime("%Y%m%d"),
                        "symbol": "000001.SZ",
                        "name": self.names.get(d, "测试甲"),
                        "status": "Normal",
                        "open": "10",
                        "high": "12",
                        "low": "9",
                        "close": "11",
                        "volume": 1000,
                        "listing_date": "20200101",
                        "delisting_date": None,
                    },
                    {
                        "trade_date": d.strftime("%Y%m%d"),
                        "symbol": "600000.SH",
                        "name": "测试乙",
                        "status": "Suspended",
                        "open": None,
                        "high": None,
                        "low": None,
                        "close": None,
                        "volume": 0,
                        "listing_date": "20200102",
                        "delisting_date": None,
                    },
                    {
                        "trade_date": d.strftime("%Y%m%d"),
                        "symbol": "600001.SH",
                        "name": "测试丙(IPO终止)",
                        "status": "Normal",
                        "open": None,
                        "high": None,
                        "low": None,
                        "close": None,
                        "volume": 0,
                        "listing_date": None,
                        "delisting_date": None,
                    },
                ],
                params,
            )
        if endpoint == ADJUST_FACTOR:
            return self.page(
                [
                    {
                        "symbol": "000001.SZ",
                        "trade_date": d.strftime("%Y%m%d"),
                        "adj_factor": 1,
                        "ex_adj_factor": 1.23456789012345,
                    },
                    {
                        "symbol": "600000.SH",
                        "trade_date": d.strftime("%Y%m%d"),
                        "adj_factor": 1,
                        "ex_adj_factor": 2,
                    },
                    {
                        "symbol": "000022.SZ",
                        "trade_date": d.strftime("%Y%m%d"),
                        "adj_factor": 1,
                        "ex_adj_factor": 4,
                    },
                ],
                params,
            )
        assert endpoint == SUSPENSION
        return self.page(
            [
                {
                    "symbol": "600000.SH",
                    "suspension_type": "full-day",
                    "suspend_time": None,
                    "resume_time": None,
                    "reason": "重大事项",
                }
            ],
            params,
        )


class FakeReports:
    def __init__(self):
        self.requests = []

    @staticmethod
    def item(statement):
        base = {
            "stock_code": "000001.SZ",
            "stock_name": "测试银行",
            "year": 2026,
            "report_type": "q1",
            "publish_date": "2026-04-25",
        }
        if statement == "income":
            return {
                **base,
                "report_form_type": "合并调整",
                "t_revenue": "100.00",
                "n_profit": "20.00",
                "parcomp_n_profit": "18.00",
            }
        if statement == "balance":
            return {
                **base,
                "report_form_type": "合并未调整",
                "t_assets": "100.00",
                "t_liability": "60.00",
                "t_equity": "40.00",
            }
        return {
            **base,
            "detail_report_type": "合并调整",
            "net_oper_cash_flow": "25.00",
            "goods_sale_render_service_cash": "50.00",
        }

    def get(self, endpoint, params):
        self.requests.append((endpoint, dict(params)))
        statement = endpoint.rsplit("/", 1)[-1]
        return {"items": [self.item(statement)], "total_items": 1, "total_pages": 1}


def test_sync_backfill_overlap_and_index(engine):
    client = FakeMarket()
    client.skip.add(day("2026-04-17"))
    first = sync(engine, "SH600519", START, END, client=client)
    assert first["runs"][0]["inserted"] == 9
    assert first["coverage"]["missing_bars"] == [day("2026-04-17")]
    client.skip.clear()
    result = sync(engine, CODE, START, END, client=client, overlap=0)
    assert client.windows[-1] == (day("2026-04-17"),) * 2
    assert result["runs"][0]["inserted"] == 1
    assert not any(result["coverage"].values())
    assert not sync(engine, CODE, START, END, overlap=0)["runs"]
    assert sync(engine, CODE, START, END, client=client)["runs"][0]["inserted"] == 0
    assert client.windows[-1] == (day("2026-04-17"), day(END))
    idx = sync(engine, INDEX, START, END, asset="index", client=client)
    assert client.quotes[-1] == "index-candlesticks"
    assert idx["runs"][0]["skipped"] == 6
    assert engine.prices(INDEX, START, END, asset="index").volume_unit.iloc[0] == "index_native"
    assert engine.prices(CODE, START, END).volume_unit.iloc[0] == "share"
    assert engine.audit()["rows"] == {"bars": 8, "calendar": 6}


def test_sync_market_snapshot_resume_and_suspension_coverage(engine):
    client = FakeFullMarket()
    result = sync_market(engine, START, END, client=client)
    assert result["trading_dates"] == [
        day(d) for d in ("2026-04-16", "2026-04-17", "2026-04-20", "2026-04-21")
    ]
    assert len(result["runs"]) == 6
    assert result["runs"][0]["inserted"] == 8
    assert result["runs"][0]["unmatched_factor_symbols"] == ["000022.SZ"]
    assert engine.universe("2026-08-01", source="ftshare").symbol.tolist() == [
        "000001.SZ",
        "600000.SH",
        "600001.SH",
    ]
    factors = engine._snapshot(
        "adjust_factors",
        "symbol=?",
        ["000001.SZ"],
        source="ftshare",
    )
    assert factors.factor.iloc[0] == D("1.234567890123")
    gap = engine.coverage(
        "600000.SH",
        START,
        START,
        as_of="2026-08-01",
        source="ftshare",
        calendar_source="ftshare",
        suspension_source="ftshare",
    )
    assert gap["missing_bars"] == []
    assert gap["suspended_bars"] == [day(START)]
    assert engine.audit()["rows"] == {
        "instruments": 3,
        "bars": 4,
        "adjust_factors": 8,
        "calendar": 6,
        "suspensions": 4,
    }

    repeated = sync_market(engine, START, END, client=client)
    assert repeated["runs"] == []
    assert repeated["skipped_dates"] == dates(day(START), day(END))


def test_sync_market_backfill_keeps_instrument_history(engine):
    client = FakeFullMarket()
    client.names = {day("2026-04-16"): "ST甲"}
    for d in ("2026-04-14", "2026-04-20", "2026-04-16"):
        sync_market(engine, d, d, client=client)

    def name_at(as_of):
        frame = engine.universe(as_of, source="ftshare")
        return frame.set_index("symbol").loc["000001.SZ", "name"]

    assert name_at("2026-04-14 16:00") == "测试甲"
    assert name_at("2026-04-16 16:00") == "ST甲"
    assert name_at("2026-08-01") == "测试甲"


def test_sync_market_resumes_after_daily_failure(engine):
    client = FakeFullMarket()
    client.failed.add(day("2026-04-17"))
    with pytest.raises(DataError, match="模拟分页失败"):
        sync_market(engine, START, "2026-04-17", client=client)
    assert engine.audit()["rejected"] == 1
    assert engine.has_committed_run(f"ftshare/market/{START}")

    client.failed.clear()
    resumed = sync_market(engine, START, "2026-04-17", client=client)
    assert resumed["skipped_dates"] == [day(START)]
    assert [run["trade_date"] for run in resumed["runs"]] == [day("2026-04-17")]
    assert engine.audit()["rows"]["calendar"] == 2


def test_sync_reports_maps_metrics_and_time_basis(engine):
    client = FakeReports()
    result = sync_reports(engine, 2026, "q1", code="000001.SZ", client=client)
    assert result["run"]["inserted"] == 8
    assert result["report_date"] == day("2026-03-31")
    assert engine.financials("000001.SZ", "2026-04-25 23:59").empty
    reports = engine.financials("000001.SZ", "2026-04-26")
    assert set(reports.metric) == {
        "total_revenue",
        "net_profit",
        "parent_profit",
        "assets",
        "liabilities",
        "equity",
        "operating_cashflow",
        "sales_cash",
    }
    assert reports.set_index("metric").loc["total_revenue", "value"] == D("100")
    assert set(reports.report_form_type) == {"合并调整", "合并未调整"}
    assert engine.financials(
        "000001.SZ",
        "2026-04-30 23:59",
        time_basis="estimated",
    ).empty
    estimated = engine.financials(
        "000001.SZ",
        "2026-05-01",
        time_basis="estimated",
    )
    assert len(estimated) == 8
    repeated = sync_reports(engine, 2026, "q1", code="000001.SZ", client=client)
    assert repeated["skipped"] and repeated["run"] is None


def test_sync_reports_full_market_uses_paginated_mode(engine):
    client = FakeReports()
    result = sync_reports(engine, 2026, "q1", client=client)
    assert result["run"]["inserted"] == 8
    assert all(call[1]["page"] == 1 for call in client.requests)
    assert all(call[1]["page_size"] == 500 for call in client.requests)
    assert all(call[1]["year"] == 2026 for call in client.requests)
    assert all(call[1]["report_type"] == "q1" for call in client.requests)


def test_refetching_unchanged_data_adds_no_revisions(engine, monkeypatch):
    seconds = count()

    def clock():
        return instant("2026-08-01 12:00") + timedelta(seconds=next(seconds))

    for module in ["engine", "ftshare", "store"]:
        monkeypatch.setattr("asoflens." + module + ".now", clock)

    sync(engine, CODE, START, END, client=FakeMarket())
    assert sync(engine, CODE, START, END, client=FakeMarket())["runs"][0]["inserted"] == 0

    sync_market(engine, START, END, client=FakeFullMarket())
    market = sync_market(engine, START, END, client=FakeFullMarket(), force=True)
    assert sum(run["inserted"] for run in market["runs"]) == 0

    sync_reports(engine, 2026, "q1", client=FakeReports())
    reports = sync_reports(engine, 2026, "q1", client=FakeReports(), force=True)
    assert reports["run"]["inserted"] == 0


def test_resume_after_second_window_fails(engine):
    client = FakeMarket()
    client.fail_at = day("2026-04-01")
    with pytest.raises(DataError, match="服务暂时不可用"):
        sync(engine, CODE, "2026-01-01", END, client=client, overlap=0)
    assert engine.audit()["rows"]["calendar"] == 90
    assert engine.audit()["rejected"] == 1
    client.fail_at = None
    result = sync(engine, CODE, "2026-01-01", END, client=client, overlap=0)
    assert len(result["runs"]) == 1
    assert client.windows[-1] == (day("2026-04-01"), day(END))
    assert not any(result["coverage"].values())


@pytest.mark.parametrize(
    "field, value",
    [
        ("ts_millis", int(close_time(START).timestamp() * 1000) - 1),
        ("ts_millis", 0),
        ("symbol", INDEX),
        ("volume", -2),
        ("high", "8"),
    ],
)
def test_sync_refuses_bad_data_and_logs(engine, field, value):
    client = FakeMarket()
    get = client.get

    def malformed(endpoint, params):
        data = get(endpoint, params)
        if isinstance(data, list):
            data[0][field] = value
        return data

    client.get = malformed
    with pytest.raises(DataError):
        sync(engine, CODE, START, END, client=client)
    assert engine.audit() == {"rows": {}, "errors": [], "rejected": 1}


def test_weekend_and_empty_session_response(engine):
    client = FakeMarket()
    result = sync(engine, CODE, "2026-04-18", "2026-04-19", client=client)
    assert client.quotes == []
    assert result["runs"][0]["inserted"] == 2
    client.skip.add(day(END))
    with pytest.raises(DataError, match="行情为空"):
        sync(engine, CODE, END, END, client=client)
    with pytest.raises(DataError, match="已收盘"):
        sync(engine, CODE, END, "2026-08-01", client=client)


def test_http_contract_and_no_secret_in_errors(monkeypatch):
    for name in ("FTSHARE_BASE_URL", "FTSHARE_TRUST_ENV", "FTSHARE_RATE_LIMIT"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(DataError, match="FTSHARE_API_KEY"):
        FtShare()
    monkeypatch.setenv("FTSHARE_API_KEY", "test-secret")
    client = FtShare()
    assert client.rate_limit == 8
    assert client.session.trust_env
    fake = Mock(status_code=200)
    fake.json.return_value = {"code": 0, "data": {"records": []}}
    client.session.get = Mock(return_value=fake)
    assert client.get(NEWS, {}) == {"records": []}
    call = client.session.get.call_args
    assert call.args[0] == (
        "https://ftai.chat/ftshare-gateway/api/v3/market/data/ashare-news-sentiment-factors"
    )
    assert call.kwargs["headers"]["FTSHARE_API_KEY"] == "test-secret"
    assert call.kwargs["allow_redirects"] is False
    fake.status_code = 403
    with pytest.raises(DataError, match="403") as error:
        client.get("stock-candlesticks", {})
    assert "/v1/market/data/" in client.session.get.call_args.args[0]
    assert "test-secret" not in str(error.value)
    client.session.get.side_effect = requests.Timeout("test-secret")
    with pytest.raises(DataError) as error:
        client.get("index-candlesticks", {})
    assert "test-secret" not in str(error.value)
    client.session.close()


def test_http_configuration_and_rate_limit(monkeypatch):
    monkeypatch.setenv("FTSHARE_API_KEY", "test-secret")
    monkeypatch.setenv("FTSHARE_BASE_URL", "https://example.test/gateway/")
    monkeypatch.setenv("FTSHARE_TRUST_ENV", "0")
    monkeypatch.setenv("FTSHARE_RATE_LIMIT", "10")
    client = FtShare()
    assert client.base_url == "https://example.test/gateway"
    assert client.rate_limit == 10
    assert not client.session.trust_env
    clock = [0.0]
    delays = []
    monkeypatch.setattr("asoflens.ftshare.monotonic", lambda: clock[0])

    def advance(seconds):
        delays.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr("asoflens.ftshare.sleep", advance)
    client._wait_for_slot()
    client._wait_for_slot()
    assert delays == [0.1]
    client.session.close()


def test_http_retries_then_reports_status(monkeypatch):
    monkeypatch.setenv("FTSHARE_API_KEY", "test-secret")
    client = FtShare()
    monkeypatch.setattr(client, "_wait_for_slot", Mock())
    monkeypatch.setattr("asoflens.ftshare.sleep", Mock())
    unavailable = Mock(status_code=503)
    ok = Mock(status_code=200)
    ok.json.return_value = {"code": 200, "data": []}
    client.session.get = Mock(side_effect=[unavailable, ok])
    assert client.get("stock-candlesticks", {}) == []
    assert client.session.get.call_count == 2
    client.session.get = Mock(return_value=unavailable)
    with pytest.raises(DataError, match="HTTP 503"):
        client.get("stock-candlesticks", {})
    assert client.session.get.call_count == 3
    client.session.close()


def news(score):
    return {
        "prediction_date": "20260417",
        "trade_code": CODE,
        "sentiment_index": score,
        "confidence": 1,
        "reasoning": "这是用于单元测试的模拟情绪记录",
    }


def test_sentiment_no_lookahead_neutral_and_revision(engine, monkeypatch):
    client = Mock()
    client.get.return_value = {"records": [news(0)], "total": 1, "pages": 1}
    result = sync_sentiment(engine, CODE, START, END, client=client)
    assert result["outside_coverage"] == [day(START)] * 2
    assert result["records"] == 1 and result["no_record"] == 4
    assert engine.sentiment(CODE, "2026-07-31").empty
    records = engine.sentiment(CODE)
    assert records.iloc[0].sentiment_index == 0 and records.iloc[0].status == "ok"
    assert records.iloc[1].sentiment_index is None and records.iloc[1].status == "no_record"
    assert engine.snapshot(CODE)["sentiment"]["sentiment_index"] is None
    monkeypatch.setattr("asoflens.ftshare.now", lambda: instant("2026-08-01 12:15"))
    repeated = sync_sentiment(engine, CODE, START, END, client=client)
    assert repeated["runs"][0]["skipped"] == 5
    client.get.return_value = {"data": {"records": [news(2)], "total": 1}}
    assert sync_sentiment(engine, CODE, START, END, client=client)["runs"][0]["inserted"] == 1
    assert engine.sentiment(CODE, "2026-08-01 12:14").iloc[0].sentiment_index == 0
    assert engine.sentiment(CODE, "2026-08-01 12:16").iloc[0].sentiment_index == 2
    client.get.return_value = {"records": [], "total": 0}
    with pytest.raises(DataError, match="消失"):
        sync_sentiment(engine, CODE, START, END, client=client)


def test_sentiment_coverage_and_truncation(engine):
    assert sync_sentiment(engine, CODE, START, START)["runs"] == []
    client = Mock()
    client.get.return_value = {"records": [], "total": 0, "pages": 0}
    result = sync_sentiment(engine, CODE, "2026-04-17", "2026-05-18", client=client)
    assert len(result["runs"]) == 2 and result["no_record"] == 32
    assert client.get.call_args_list[0].args[1]["end_date"] == "20260517"
    client.get.return_value = {"records": [], "total": 2}
    with pytest.raises(DataError, match="分页不完整"):
        sync_sentiment(engine, CODE, START, END, client=client)
    client.get.return_value = {"records": [news(3)], "total": 1}
    with pytest.raises(DataError, match="整数"):
        sync_sentiment(engine, CODE, START, END, client=client)
    assert engine.audit()["rejected"] == 2
