import csv
import hashlib
import json
import sqlite3
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from asoflens import DataEngine, DataError, symbol
from asoflens.cli import main
from asoflens.datasets.model import SCHEMAS, normalize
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


def test_changed_edition_is_appended_at_observation(engine, monkeypatch):
    original, other = sample()["reports"][:2]
    original = dict(original, estimated_published_at="2025-10-31 00:00")
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-04 12:00"))
    engine.ingest({"reports": [original]})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-05 09:00"))
    correction = dict(original, value="100")
    result = engine.ingest({"reports": [other, correction]})

    assert result["inserted"] == 2
    before = engine.financials(CODE, "2025-11-05 08:59")
    after = engine.financials(CODE, "2025-11-05 09:00")
    metric = original["metric"]
    assert before[before.metric == metric].value.iloc[0] == D(original["value"])
    latest = after[after.metric == metric].iloc[0]
    assert latest.value == D("100")
    assert latest.version == 2
    assert latest.published_at == instant(original["published_at"], cutoff=False)
    assert latest.effective_at == instant("2025-11-05 09:00")
    estimated_before = engine.financials(CODE, "2025-11-05 08:59", time_basis="estimated")
    estimated_after = engine.financials(CODE, "2025-11-05 09:00", time_basis="estimated")
    assert estimated_before[estimated_before.metric == metric].value.iloc[0] == D(original["value"])
    assert estimated_after[estimated_after.metric == metric].value.iloc[0] == D("100")
    assert engine.audit() == {
        "rows": {"reports": 3},
        "errors": [],
        "rejected": 0,
    }


def test_reverting_to_historical_value_appends_new_edition(engine, monkeypatch):
    report = sample()["reports"][0]
    changed = dict(report, value="200")
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-01 09:00"))
    engine.ingest({"reports": [report]})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-02 09:00"))
    engine.ingest({"reports": [changed]})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-03 09:00"))
    reverted = engine.ingest({"reports": [report]})

    assert reverted["inserted"] == 1
    assert reverted["skipped"] == 0
    latest = engine.financials(CODE, "2025-11-03 09:00")
    assert latest.value.iloc[0] == D(report["value"])
    assert latest.version.iloc[0] == 3
    assert engine.audit()["rows"]["reports"] == 3
    assert engine.ingest({"reports": [report]})["skipped"] == 1


def test_old_publication_revision_does_not_override_newer_publication(engine, monkeypatch):
    old = sample()["reports"][0]
    newer = dict(old, value="200", published_at="2025-11-10 18:00")
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-01 09:00"))
    engine.ingest({"reports": [old]})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-11 09:00"))
    engine.ingest({"reports": [newer]})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-20 09:00"))
    engine.ingest({"reports": [dict(old, value="110")]})

    latest = engine.financials(CODE, "2025-11-20 09:00")
    assert latest.value.iloc[0] == D("200")
    assert latest.published_at.iloc[0] == instant(newer["published_at"], cutoff=False)
    old_revision = engine.financials(CODE, "2025-11-20 09:00", time_basis="estimated")
    assert old_revision.value.iloc[0] == D("200")


def test_balance_check_ignores_superseded_publication_revisions(engine, monkeypatch):
    rows = [row for row in sample()["reports"] if row["statement"] == "balance"][:3]
    newer_values = {"assets": "800", "liabilities": "500", "equity": "300"}
    newer = [
        dict(row, value=newer_values[row["metric"]], published_at="2025-11-10 18:00")
        for row in rows
    ]
    assets = next(row for row in rows if row["metric"] == "assets")
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-01 09:00"))
    engine.ingest({"reports": rows})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-11 09:00"))
    engine.ingest({"reports": newer})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-11-20 09:00"))
    result = engine.ingest({"reports": [dict(assets, value="999")]})

    assert result["inserted"] == 1
    selected = engine.financials(CODE, statement="balance", as_of="2025-11-20 09:00")
    assert selected.set_index("metric").loc["assets", "value"] == D("800")


def test_bar_correction_does_not_reject_overlap(engine, monkeypatch):
    bar = sample()["bars"][0]
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-12-15 16:00"))
    engine.ingest({"bars": [bar]})
    monkeypatch.setattr("asoflens.store.now", lambda: instant("2025-12-16 09:00"))
    correction = dict(bar, close="96")
    result = engine.ingest({"bars": [correction]})

    assert result["inserted"] == 1
    before = engine.prices(CODE, bar["trade_date"], bar["trade_date"], as_of="2025-12-16 08:59")
    after = engine.prices(CODE, bar["trade_date"], bar["trade_date"], as_of="2025-12-16 09:00")
    assert before.close.iloc[0] == D(bar["close"])
    assert after.close.iloc[0] == D("96.000000")
    assert after.version.iloc[0] == 2


def test_report_estimated_time_is_explicit(engine):
    report = dict(
        sample()["reports"][0],
        published_at="2025-11-20 09:00",
        estimated_published_at="2025-11-01 00:00",
    )
    engine.ingest({"reports": [report]})

    assert engine.financials(CODE, "2025-11-10").empty
    estimated = engine.financials(CODE, "2025-11-10", time_basis="estimated")
    assert estimated.value.iloc[0] == D(report["value"])
    assert engine.financials(CODE, "2025-11-20 09:00").value.iloc[0] == D(report["value"])
    snapshot = engine.report_snapshot(
        report["report_date"],
        "2025-11-10",
        time_basis="estimated",
    )
    assert snapshot.symbol.tolist() == [CODE]
    with pytest.raises(DataError, match="time_basis"):
        engine.financials(CODE, "2025-11-20", time_basis="unknown")


def test_legacy_catalog_and_parquet_migrate_by_name(tmp_path):
    home = tmp_path / "legacy"
    home.mkdir()
    report = sample()["reports"][0]
    normalized = normalize("reports", report)
    run = "legacy-run"
    started = instant("2025-10-31 00:00")
    path = home / "parquet" / "reports" / f"{run}.parquet"
    path.parent.mkdir(parents=True)
    record = dict(
        normalized,
        ingested_at=started,
        batch_id=run,
        version=1,
    )
    legacy_schema = pa.schema(
        field
        for field in SCHEMAS["reports"]
        if field.name not in {"effective_at", "estimated_published_at"}
    )
    pq.write_table(pa.Table.from_pylist([record], schema=legacy_schema), path)
    raw = home / "raw" / f"{run}.json"
    raw.parent.mkdir()
    raw.write_text(json.dumps({"reports": [report]}, default=str), encoding="utf-8")
    with path.open("rb") as file:
        parquet_checksum = hashlib.file_digest(file, "sha256").hexdigest()
    with raw.open("rb") as file:
        raw_checksum = hashlib.file_digest(file, "sha256").hexdigest()
    canonical = {
        key: format(value, f".{SCHEMAS['reports'].field(key).type.scale}f")
        if isinstance(value, Decimal)
        else value
        for key, value in normalized.items()
        if not (key == "estimated_published_at" and value is None)
    }
    encoded = json.dumps(
        canonical,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        allow_nan=False,
    )
    fingerprint = hashlib.sha256(encoded.encode()).hexdigest()
    with sqlite3.connect(home / "catalog.sqlite") as log:
        log.executescript(
            """
            CREATE TABLE ingestion_runs (
             batch_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT,
             status TEXT NOT NULL, inserted INTEGER NOT NULL DEFAULT 0,
             skipped INTEGER NOT NULL DEFAULT 0, label TEXT NOT NULL
            );
            CREATE TABLE quality_issues (
             batch_id TEXT NOT NULL, dataset TEXT, row_number INTEGER, message TEXT NOT NULL
            );
            CREATE TABLE parts (
             dataset TEXT, batch_id TEXT, rows INTEGER, checksum TEXT,
             PRIMARY KEY (dataset, batch_id)
            );
            CREATE TABLE raw_checksums (batch_id TEXT PRIMARY KEY, checksum TEXT NOT NULL);
            CREATE TABLE revisions (
             dataset TEXT, identity TEXT, published TEXT, fingerprint TEXT,
             version INTEGER, batch_id TEXT,
             PRIMARY KEY (dataset, identity, published)
            );
            """
        )
        identity = json.dumps(
            [
                record["source"],
                *(record[key] for key in ("symbol", "report_date", "statement", "metric")),
            ],
            ensure_ascii=False,
            sort_keys=True,
            default=str,
            allow_nan=False,
        )
        log.execute(
            "INSERT INTO ingestion_runs VALUES (?,?,?,?,?,?,?)",
            (run, started.isoformat(), started.isoformat(), "committed", 1, 0, "legacy"),
        )
        log.execute(
            "INSERT INTO parts VALUES (?,?,?,?)",
            ("reports", run, 1, parquet_checksum),
        )
        log.execute("INSERT INTO raw_checksums VALUES (?,?)", (run, raw_checksum))
        log.execute(
            "INSERT INTO revisions VALUES (?,?,?,?,?,?)",
            (
                "reports",
                identity,
                record["published_at"].isoformat(),
                fingerprint,
                1,
                run,
            ),
        )

    with DataEngine(home) as migrated:
        assert migrated.schema_version == 3
        assert migrated.financials(CODE, "2025-10-31").value.iloc[0] == D(report["value"])
        assert migrated.log.execute("SELECT schema_version FROM parts").fetchone()[0] == 1
        assert migrated.log.execute("SELECT effective_at FROM revisions").fetchone()[0]
        assert migrated.ingest({"reports": [report]})["skipped"] == 1


def test_v2_catalog_migration_allows_reverting_to_historical_value(tmp_path):
    home = tmp_path / "v2"
    report = sample()["reports"][0]
    with DataEngine(home) as engine:
        engine.ingest({"reports": [report]})
    with sqlite3.connect(home / "catalog.sqlite") as log:
        log.executescript(
            """
            ALTER TABLE revisions RENAME TO revisions_v3;
            CREATE TABLE revisions (
             dataset TEXT, identity TEXT, published TEXT, fingerprint TEXT,
             version INTEGER, batch_id TEXT, effective_at TEXT NOT NULL,
             PRIMARY KEY (dataset, identity, version),
             UNIQUE (dataset, identity, published, fingerprint)
            );
            INSERT INTO revisions
                (dataset, identity, published, fingerprint, version, batch_id, effective_at)
            SELECT dataset, identity, published, fingerprint, version, batch_id, effective_at
            FROM revisions_v3;
            DROP TABLE revisions_v3;
            UPDATE schema_meta SET value='2' WHERE key='schema_version';
            """
        )

    with DataEngine(home) as migrated:
        assert migrated.schema_version == 3
        migrated.ingest({"reports": [dict(report, value="200")]})
        reverted = migrated.ingest({"reports": [report]})
        assert reverted["inserted"] == 1
        assert migrated.financials(CODE).version.iloc[0] == 3


def test_newer_catalog_is_rejected(engine):
    engine.log.execute("UPDATE schema_meta SET value='999' WHERE key='schema_version'")
    with pytest.raises(DataError, match="新于"):
        DataEngine(engine.home)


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
