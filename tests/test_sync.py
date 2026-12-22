from unittest.mock import Mock

import pytest
import requests

from asoflens import DataError
from asoflens.ftshare import NEWS, FtShare, dates, sync, sync_sentiment
from asoflens.model import close_time, day, instant

CODE = "600519.SH"
INDEX = "000300.SH"
START, END = "2026-04-16", "2026-04-21"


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
    with pytest.raises(DataError, match="FTSHARE_API_KEY"):
        FtShare()
    monkeypatch.setenv("FTSHARE_API_KEY", "test-secret")
    client = FtShare()
    retry = client.session.get_adapter("https://").max_retries
    assert retry.total == 2 and 429 in retry.status_forcelist
    fake = Mock(status_code=200)
    fake.json.return_value = {"code": 0, "data": {"records": []}}
    client.session.get = Mock(return_value=fake)
    assert client.get(NEWS, {}) == {"records": []}
    call = client.session.get.call_args
    assert "/v3/market/data/" in call.args[0]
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
