import csv
import json
from decimal import Decimal
from pathlib import Path

import pytest

from asoflens import DataEngine, DataError, symbol
from asoflens.cli import main
from asoflens.demo import replay, sample
from asoflens.model import day, instant
from asoflens.research import summarize

CODE = "999001.SH"
D = Decimal


def test_package_layout_and_legacy_modules_are_compatible():
    import asoflens.demo as legacy_demo
    import asoflens.engine as legacy_engine
    import asoflens.ftshare as legacy_ftshare
    import asoflens.model as legacy_model
    import asoflens.research as legacy_research
    import asoflens.store as legacy_store
    from asoflens.core import DataError as CoreDataError
    from asoflens.datasets import demo, model
    from asoflens.query import DataEngine as QueryDataEngine
    from asoflens.query import engine, research
    from asoflens.sources.ftshare import api as ftshare
    from asoflens.storage import store

    assert QueryDataEngine is DataEngine
    assert CoreDataError is DataError
    assert legacy_engine is engine
    assert legacy_model is model
    assert legacy_store is store
    assert legacy_research is research
    assert legacy_demo is demo
    assert legacy_ftshare is ftshare


def test_readme_example_is_self_contained(engine):
    example = Path(__file__).resolve().parents[1] / "examples" / "filings.json"
    assert engine.load(example)["inserted"] == 2
    assert engine.snapshot(CODE, "2026-04-16 15:59")["research"] is None
    visible = engine.snapshot(CODE, "2026-04-16 16:00")
    assert visible["research"]["comparison"]["revenue"]["yoy_pct"] == D("10.00")
    assert visible["price"] is None
    assert visible["research"]["cashflow"]["status"] == "incomplete"


def test_replay_and_persistence(engine):
    batch = sample()
    first = engine.ingest(batch)
    assert first["inserted"] == 358
    second = engine.ingest(batch)
    assert (second["inserted"], second["skipped"]) == (0, 358)
    assert len(list((engine.home / "raw").glob("*.json"))) == 1
    with DataEngine(engine.home) as reader:
        assert reader.audit() == {
            "rows": {"instruments": 2, "bars": 192, "reports": 27, "announcements": 3, "calendar": 134},
            "errors": [],
            "rejected": 0,
        }
        rows = list(replay(reader))
        assert [str(r["report_date"]) for r in rows] == [
            "2025-09-30",
            *(["2025-12-31"] * 4),
            "2026-03-31",
        ]
        assert [r["close"] for r in rows] == list(map(D, ["100", "100", "104", "108", "110", "99"]))
        assert [r["spread_1d_pp"] for r in rows] == [
            None,
            None,
            D("3.00"),
            D("3.00"),
            D("3.00"),
            D("-9.00"),
        ]
        assert [r["spread_5d_pp"] for r in rows] == [None, None, None, D("6.00"), D("6.00"), None]
        assert reader.snapshot(CODE, "2026-04-16T07:59:59Z")["report_date"] == day("2025-09-30")
        after = reader.snapshot("sh999001", "2026-04-16T08:00:00Z")
        assert after["report_date"] == day("2025-12-31")
        assert len(after["metrics"]) == 9
        assert after["announcements"][0]["url"].endswith("annual.pdf")
        assert after["sentiment"] is None
        assert after["price"]["batch_id"] == first["batch_id"]
        assert not any(reader.coverage(CODE, "2025-12-15", "2026-04-27", as_of="2026-04-27").values())


def test_revision_backfill_public_and_system(engine, monkeypatch):
    original = sample()["reports"][0]
    correction = dict(
        original,
        value="100",
        source_record_id="corrected",
        published_at="2025-11-04 17:00",
        available_at="2025-11-06 20:00",
    )
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-05 08:00"))
    engine.ingest({"reports": [correction]})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-05 09:00"))
    engine.ingest({"reports": [original]})
    assert engine.financials(CODE, "2025-10-30").empty
    assert engine.financials(CODE, "2025-10-31 00:00").value.iloc[0] == D(original["value"])
    assert engine.financials(CODE, "2025-11-04 17:00").value.iloc[0] == 100
    assert engine.financials(CODE, "2025-11-05 08:45", mode="system").empty
    assert engine.financials(CODE, "2025-11-06 19:59", mode="system").value.iloc[0] == D(
        original["value"]
    )
    assert engine.financials(CODE, "2025-11-06 20:00", mode="system").value.iloc[0] == 100
    assert engine.audit()["rows"]["reports"] == 2


def test_report_comparison_bridge_and_evidence(engine):
    engine.ingest(sample())
    snap = engine.snapshot(CODE, "2026-04-24 15:00")
    assert snap["report_documents"][0]["pages"] == "1-3"
    annual = snap["research"]
    assert annual["comparison"]["sales_cash"]["delta_yuan"] == D("60")
    bridge = annual["cashflow"]
    assert bridge["total_delta_yuan"] == D("-60")
    assert sum(bridge["contributions_yuan"].values()) == bridge["total_delta_yuan"]
    assert bridge["contributions_yuan"]["interbank_outflow"] == D("-50")
    quarter = engine.snapshot(CODE, "2026-04-24 19:34")["research"]["cashflow"]
    assert quarter["total_delta_yuan"] == D("25")
    assert sum(quarter["contributions_yuan"].values()) == quarter["total_delta_yuan"]
    bad_base = summarize([{"metric": "revenue", "value": D("15"), "prior_year": D("-1")}])
    assert bad_base["comparison"]["revenue"] == {
        "status": "nonpositive_base",
        "yoy_pct": None,
        "delta_yuan": 16,
    }
    assert bad_base["cashflow"]["status"] == "incomplete"


def test_json_load_and_unknown_stock(engine, tmp_path):
    p = tmp_path / "prices.json"
    p.write_text(json.dumps({"bars": sample()["bars"][:1]}), encoding="utf-8-sig")
    assert engine.load(p)["inserted"] == 1
    snap = engine.snapshot("000001.SZ", "2026-03-01")
    assert snap["research"] is None
    assert not snap["announcements"]
    assert snap["price"] is None
    p.write_text("{", encoding="utf-8")
    with pytest.raises(DataError):
        engine.load(p)
    failure, success = engine.runs(2)
    assert failure["status"] == "rejected" and failure["dataset"] == "json"
    assert success["inserted"] == 1


def test_batch_rejection_and_retry(engine):
    original, other = sample()["reports"][:2]
    engine.ingest({"reports": [original]})
    with pytest.raises(DataError, match="冲突"):
        engine.ingest({"reports": [other, dict(original, value=1)]})
    assert engine.audit()["rows"] == {"reports": 1}
    assert engine.log.execute("SELECT row_number FROM quality_issues").fetchone()[0] == 2
    assert engine.ingest({"reports": [other]})["inserted"] == 1
    assert engine.audit()["rejected"] == 1


def test_balance_break_rolls_back_files_and_reader(engine):
    batch = sample()
    rows = [r for r in batch["reports"] if r["statement"] == "balance"][:3]
    engine.ingest({"reports": rows})
    with DataEngine(engine.home) as reader:
        assert len(reader.financials(CODE, "2025-12-01")) == 3
        bad = dict(rows[0], value="5", published_at="2025-11-05 20:00")
        with pytest.raises(DataError, match="不平衡"):
            engine.ingest({"reports": [bad], "bars": batch["bars"][:1]})
        assert len(list(engine.home.rglob("*.parquet"))) == 1
        assert len(list(engine.home.rglob("*.json"))) == 1
        for db in reader, engine:
            assert db.financials(CODE, "2025-12-01").version.max() == 1
        engine.ingest({"bars": batch["bars"][:1]})
        assert len(reader.prices(CODE, "2025-12-15", "2025-12-16")) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"high": 1},
        {"close": "NaN"},
        {"volume": -1},
        {"volume_unit": None},
        {"published_at": "2025-12-15 14:59:59"},
        {"available_at": "2025-12-15 12:00"},
        {"symbol": "999001"},
        {"low": "93.1000001"},
        {"unexpected": 5},
    ],
)
def test_bad_bar_rejected(engine, change):
    with pytest.raises(DataError):
        engine.ingest({"bars": [dict(sample()["bars"][0], **change)]})
    assert engine.audit() == {"rows": {}, "errors": [], "rejected": 1}


def test_adjustment_and_explicit_sources(engine):
    first, second = sample()["bars"][:2]
    start, end = first["trade_date"], second["trade_date"]
    factors = [
        {
            "symbol": CODE,
            "trade_date": r["trade_date"],
            "factor": n,
            "source": "x",
            "source_record_id": str(n),
            "published_at": r["published_at"],
        }
        for n, r in enumerate((first, second), 1)
    ]
    engine.ingest({"bars": [first, second], "adjust_factors": factors[:1]})
    with pytest.raises(DataError, match="不全"):
        engine.prices(CODE, start, end, adjust="forward")
    engine.ingest(
        {"adjust_factors": [factors[1], dict(factors[0], factor=3, published_at="2025-12-22 18:00")]}
    )
    close1, close2 = D(first["close"]), D(second["close"])
    assert list(engine.prices(CODE, start, end, adjust="forward").close) == [close1 / 2, close2]
    assert list(engine.prices(CODE, start, end, adjust="backward").close) == [close1, close2 * 2]
    assert engine.prices(CODE, start, end, as_of=start, adjust="forward").close.iloc[0] == close1
    engine.ingest({"bars": [dict(first, source="other")]})
    with pytest.raises(DataError, match="多个来源"):
        engine.prices(CODE, start, end)
    assert len(engine.prices(CODE, start, end, source="demo")) == 2


def test_gap_does_not_shift_event_window(engine):
    batch = sample()
    batch["bars"] = [
        r for r in batch["bars"] if not (r["symbol"] == CODE and r["trade_date"] == "2026-04-17")
    ]
    batch["calendar"] = [r for r in batch["calendar"] if r["trade_date"] != "2026-04-21"]
    engine.ingest(batch)
    gap = engine.coverage(CODE, "2026-04-16", "2026-04-23", as_of="2026-04-23")
    assert gap["missing_bars"] == [day("2026-04-17")]
    assert gap["unknown_dates"] == [day("2026-04-21")]
    event = "2026-04-16 16:00"
    assert engine.event_returns(CODE, event, "2026-04-16 15:59") == []
    out = engine.event_returns(CODE, event, "2026-04-27", benchmark="999300.SH")
    assert out[0]["target"] == day("2026-04-17")
    assert out[0]["status"] == "missing_bar"
    assert out[1]["status"] == "unknown_calendar"
    assert all(r["spread_pp"] is None for r in out)
    with pytest.raises(DataError, match="盘中"):
        engine.event_returns(CODE, "2026-04-16 14:00", "2026-04-23")


def test_universe_symbols_and_dedup(engine):
    assert symbol("000001.XSHE") == "000001.SZ"
    assert symbol("BJ:920001") == "920001.BJ"
    stock = sample()["instruments"][0]
    engine.ingest({"instruments": [dict(stock, listed="2026-01-01", delisted="2026-04-01")]})
    assert engine.universe("2025-12-31").empty
    assert list(engine.universe("2026-01-01").symbol) == [CODE]
    assert engine.universe("2026-04-01").empty
    r = sample()["bars"][0]
    variant = dict(
        r,
        close=D(r["close"]).quantize(D("0.0001")),
        symbol="999001.XSHG",
        published_at="2025-12-15T15:00:00+08:00",
    )
    assert engine.ingest({"bars": [r, variant]})["skipped"] == 1


def test_full_market_batch_and_price_snapshot(engine):
    base = sample()["bars"][0]
    rows = [dict(base, symbol=f"{600000 + n:06d}.SH", source_record_id=f"bar/{n}") for n in range(800)]
    first = engine.ingest({"bars": rows})
    assert first == {"batch_id": first["batch_id"], "inserted": 800, "skipped": 0}
    assert engine.ingest({"bars": rows})["skipped"] == 800

    trade_date = base["trade_date"]
    assert len(engine.price_snapshot(trade_date)) == 800
    selected = engine.price_snapshot(trade_date, symbols=["600000.SH", "600001.SH"])
    assert set(selected.symbol) == {"600000.SH", "600001.SH"}
    assert engine.price_snapshot(trade_date, symbols=[]).empty

    revision = dict(
        rows[0],
        open="110.000000",
        high="112.000000",
        low="109.000000",
        close="111.000000",
        source_record_id="bar/0/revised",
        published_at="2025-12-16 18:00",
    )
    engine.ingest({"bars": [revision]})
    before = engine.price_snapshot(trade_date, as_of=trade_date, symbols=["600000.SH"])
    after = engine.price_snapshot(trade_date, as_of="2025-12-16 18:00", symbols=["600000.SH"])
    assert before.close.iloc[0] == D(base["close"])
    assert after.close.iloc[0] == D("111.000000")


def test_report_snapshot_is_cross_sectional(engine):
    base = sample()["reports"][0]
    rows = [
        base,
        dict(base, symbol="999002.SH", source_record_id="report/other-company"),
    ]
    engine.ingest({"reports": rows})
    snap = engine.report_snapshot(
        base["report_date"],
        as_of="2027-01-01",
        statement=base["statement"],
    )
    assert set(snap.symbol) == {CODE, "999002.SH"}
    assert engine.report_snapshot(
        base["report_date"],
        as_of="2027-01-01",
        statement=base["statement"],
        symbols="999002.SH",
    ).symbol.tolist() == ["999002.SH"]


def test_cli_and_audit_detect_missing_or_altered_files(tmp_path, capsys):
    home = tmp_path / "data"
    args = ["--home", str(home)]
    out = tmp_path / "replay.csv"
    assert main([*args, "demo", "--csv", str(out)]) == 0
    with out.open(encoding="utf-8-sig") as f:
        assert len(list(csv.reader(f))) == 7
    capsys.readouterr()
    assert main([*args, "snapshot", CODE, "--as-of", "2026-04-16 15:00"]) == 0
    assert json.loads(capsys.readouterr().out)["report_date"] == "2025-09-30"
    next(home.rglob("*.parquet")).unlink()
    next(home.rglob("*.json")).write_text("{}", encoding="utf-8")
    assert main([*args, "audit"]) == 1
    assert len(json.loads(capsys.readouterr().out)["errors"]) == 2
