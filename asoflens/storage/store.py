"""One local writer. SQLite publishes a set of immutable files in one transaction."""

import hashlib
import json
import sqlite3
import uuid
from datetime import datetime
from decimal import Decimal, localcontext
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from ..core import UTC, DataError
from ..datasets.model import KEYS, SCHEMAS, normalize

SCHEMA_VERSION = 3
DDL = """
CREATE TABLE IF NOT EXISTS schema_meta (
 key TEXT PRIMARY KEY, value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ingestion_runs (
 batch_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT,
 status TEXT NOT NULL, inserted INTEGER NOT NULL DEFAULT 0,
 skipped INTEGER NOT NULL DEFAULT 0, label TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quality_issues (
 batch_id TEXT NOT NULL, dataset TEXT, row_number INTEGER, message TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS parts (
 dataset TEXT, batch_id TEXT, rows INTEGER, checksum TEXT, schema_version INTEGER NOT NULL,
 PRIMARY KEY (dataset, batch_id)
);
CREATE TABLE IF NOT EXISTS raw_checksums (
 batch_id TEXT PRIMARY KEY, checksum TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS revisions (
 dataset TEXT, identity TEXT, published TEXT, fingerprint TEXT,
 version INTEGER, batch_id TEXT, effective_at TEXT NOT NULL,
 PRIMARY KEY (dataset, identity, version)
);
"""


def now():
    return datetime.now(UTC)


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False)


def checksum(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def check_balance(db, fresh):
    """Re-evaluate all public revisions of affected balance sheets, including backfills."""
    affected = {
        (r["source"], r["symbol"], r["report_date"]) for r in fresh if r["statement"] == "balance"
    }
    for source, sym, period in affected:
        history = db.execute(
            """
            SELECT published_at, COALESCE(effective_at, published_at) AS visible_at,
                   metric, value, version
            FROM reports
            WHERE statement='balance' AND source=? AND symbol=? AND report_date=?
            ORDER BY visible_at, version
        """,
            [source, sym, period],
        ).fetchall()
        snapshot = {}
        for published, ts, metric, value, version in history:
            ranks = snapshot.setdefault(ts, {})
            rank = (published, ts, version)
            if metric not in ranks or rank > ranks[metric][:3]:
                ranks[metric] = (*rank, value)
        state = {}
        for changed in snapshot.values():
            for metric, candidate in changed.items():
                current = state.get(metric)
                if current is None or candidate[:3] > current[:3]:
                    state[metric] = candidate
            if len(state) == 3 and abs(
                state["assets"][3] - state["liabilities"][3] - state["equity"][3]
            ) > Decimal("0.01"):
                raise DataError(f"{sym} {period} 资产负债表不平衡")


def chunks(items, size=400):
    for start in range(0, len(items), size):
        yield items[start : start + size]


class Store:
    def __init__(self, home="data"):
        self.home = Path(home).resolve()
        self.home.mkdir(parents=True, exist_ok=True)
        self.log = sqlite3.connect(self.home / "catalog.sqlite", timeout=15, isolation_level=None)
        self.log.row_factory = sqlite3.Row
        self.log.executescript(DDL)
        try:
            self._migrate_catalog()
        except Exception:
            self.log.close()
            raise
        self.db = duckdb.connect(":memory:")
        self.db.execute("SET TimeZone='UTC'")
        for kind, schema in SCHEMAS.items():
            self.db.register("_empty_" + kind, pa.Table.from_pylist([], schema=schema))
        self._generation = None
        # Lazy binding keeps audit() usable even when a Parquet file is missing.
        self._reading = False

    @property
    def schema_version(self):
        return int(
            self.log.execute("SELECT value FROM schema_meta WHERE key='schema_version'").fetchone()[0]
        )

    def _columns(self, table):
        return {row["name"] for row in self.log.execute(f"PRAGMA table_info({table})")}

    def _migrate_catalog(self):
        version_row = self.log.execute(
            "SELECT value FROM schema_meta WHERE key='schema_version'"
        ).fetchone()
        legacy = "schema_version" not in self._columns("parts") or "effective_at" not in self._columns(
            "revisions"
        )
        version = int(version_row[0]) if version_row else (1 if legacy else SCHEMA_VERSION)
        if version > SCHEMA_VERSION:
            raise DataError(f"目录库版本 {version} 新于当前支持版本 {SCHEMA_VERSION}")
        if version < 1:
            raise DataError(f"目录库版本 {version} 无效")
        if legacy and version != 1:
            raise DataError("目录库版本号与表结构不一致")
        if version == 1:
            self.log.execute("BEGIN IMMEDIATE")
            try:
                if "schema_version" not in self._columns("parts"):
                    self.log.execute("ALTER TABLE parts ADD COLUMN schema_version INTEGER")
                    self.log.execute("UPDATE parts SET schema_version=1")
                if "effective_at" not in self._columns("revisions"):
                    self.log.execute("ALTER TABLE revisions RENAME TO revisions_v1")
                    self.log.execute(
                        """
                        CREATE TABLE revisions (
                         dataset TEXT, identity TEXT, published TEXT, fingerprint TEXT,
                         version INTEGER, batch_id TEXT, effective_at TEXT NOT NULL,
                         PRIMARY KEY (dataset, identity, version)
                        )
                        """
                    )
                    self.log.execute(
                        """
                        INSERT INTO revisions
                            (dataset, identity, published, fingerprint, version, batch_id, effective_at)
                        SELECT dataset, identity, published, fingerprint, version, batch_id, published
                        FROM revisions_v1
                        """
                    )
                    self.log.execute("DROP TABLE revisions_v1")
                self.log.execute(
                    "INSERT INTO schema_meta VALUES ('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (str(SCHEMA_VERSION),),
                )
                self.log.commit()
            except Exception:
                self.log.rollback()
                raise
        elif version == 2:
            self.log.execute("BEGIN IMMEDIATE")
            try:
                self.log.execute("ALTER TABLE revisions RENAME TO revisions_v2")
                self.log.execute(
                    """
                    CREATE TABLE revisions (
                     dataset TEXT, identity TEXT, published TEXT, fingerprint TEXT,
                     version INTEGER, batch_id TEXT, effective_at TEXT NOT NULL,
                     PRIMARY KEY (dataset, identity, version)
                    )
                    """
                )
                self.log.execute(
                    """
                    INSERT INTO revisions
                        (dataset, identity, published, fingerprint, version, batch_id, effective_at)
                    SELECT dataset, identity, published, fingerprint, version, batch_id, effective_at
                    FROM revisions_v2
                    """
                )
                self.log.execute("DROP TABLE revisions_v2")
                self.log.execute(
                    "UPDATE schema_meta SET value=? WHERE key='schema_version'",
                    (str(SCHEMA_VERSION),),
                )
                self.log.commit()
            except Exception:
                self.log.rollback()
                raise
        elif version_row is None:
            self.log.execute(
                "INSERT INTO schema_meta VALUES ('schema_version', ?)", (str(SCHEMA_VERSION),)
            )

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self.db.close()
        self.log.close()

    def _path(self, kind, run):
        return self.home / "parquet" / kind / f"{run}.parquet"

    def _mount(self, kind, files):
        if files:
            # No directory glob: files abandoned by a crashed writer never become visible.
            self.db.read_parquet([str(p) for p in files], union_by_name=True).create_view(
                "_raw_" + kind, replace=True
            )
            self.db.execute(
                f"CREATE OR REPLACE VIEW {kind} AS "
                f"SELECT * FROM _empty_{kind} UNION ALL BY NAME SELECT * FROM _raw_{kind}"
            )
        else:
            self.db.execute(f"CREATE OR REPLACE VIEW {kind} AS FROM _empty_{kind}")

    def refresh(self, force=False):
        """Bind only batches visible at the start of this read."""
        if self._reading and not force:
            return
        generation = self.log.execute("SELECT count(*) FROM parts").fetchone()[0]
        if not force and generation == self._generation:
            return
        files = {k: [] for k in KEYS}
        commits = {}
        for kind, run, ts in self.log.execute("""SELECT dataset,batch_id,finished_at
                FROM parts JOIN ingestion_runs USING(batch_id) WHERE status='committed'"""):
            files[kind].append(self._path(kind, run))
            commits[run] = datetime.fromisoformat(ts)
        self.db.register(
            "_commits",
            pa.table(
                {
                    "batch_id": pa.array(list(commits), type=pa.string()),
                    "committed_at": pa.array(list(commits.values()), type=pa.timestamp("us", tz="UTC")),
                }
            ),
        )
        for kind, paths in files.items():
            self._mount(kind, paths)
        self._generation = generation

    def reject(self, label, dataset, message, *, run=None, started=None, pos=None):
        """Log a refused download or write independently of the failed transaction."""
        run = run or uuid.uuid4().hex
        started = started or now()
        self.log.execute("BEGIN IMMEDIATE")
        try:
            self.log.execute(
                """INSERT INTO ingestion_runs(batch_id,started_at,finished_at,status,label)
                                VALUES (?,?,?,?,?)""",
                (run, started.isoformat(), now().isoformat(), "rejected", label),
            )
            self.log.execute(
                "INSERT INTO quality_issues VALUES (?,?,?,?)",
                (run, str(dataset), pos, str(message)[:500]),
            )
            self.log.commit()
        except Exception:
            self.log.rollback()
            raise

    def ingest(self, batch: dict, label="local", *, raw=None):
        """Import one all-or-nothing bundle and append changed editions."""
        run = uuid.uuid4().hex
        kind = pos = None
        files = []
        log = self.log
        if self._reading:
            raise DataError("读取快照期间不能写入")
        log.execute("BEGIN IMMEDIATE")
        try:
            started = now()
            if not isinstance(batch, dict) or not batch:
                raise DataError("批次须为非空的数据集映射")
            log.execute(
                "INSERT INTO ingestion_runs(batch_id,started_at,status,label) VALUES (?,?,?,?)",
                (run, started.isoformat(), "writing", label),
            )
            new, skipped = {}, 0
            for kind, items in batch.items():
                pos = None
                if kind not in KEYS or not isinstance(items, list):
                    raise DataError("数据集名称或记录列表无效")
                candidates = []
                for pos, item in enumerate(items, 1):
                    with localcontext() as ctx:
                        ctx.prec = 40
                        r = normalize(kind, item)
                    key = encode([r["source"], *(r[k] for k in KEYS[kind])])
                    pub = r["published_at"].isoformat()
                    # Decimal scale and timezone spelling do not create new editions.
                    canonical = {
                        k: format(v, f".{SCHEMAS[kind].field(k).type.scale}f")
                        if isinstance(v, Decimal)
                        else v
                        for k, v in r.items()
                        if not (kind == "reports" and k == "estimated_published_at" and v is None)
                    }
                    fp = hashlib.sha256(encode(canonical).encode()).hexdigest()
                    candidates.append((pos, key, pub, fp, dict(r, batch_id=run, ingested_at=started)))
                identities = sorted({key for _, key, _, _, _ in candidates})
                latest = {}
                revised = set()
                versions = {}
                for group in chunks(identities):
                    marks = ", ".join("?" for _ in group)
                    rows = log.execute(
                        f"""SELECT identity, published, fingerprint, version FROM revisions
                        WHERE dataset=? AND identity IN ({marks})
                        ORDER BY version DESC""",
                        [kind, *group],
                    )
                    for identity, published, fingerprint, version in rows:
                        latest.setdefault((identity, published), fingerprint)
                        revised.add((identity, published))
                        versions[identity] = max(version, versions.get(identity, 0))
                pending = []
                for pos, key, pub, fp, row in candidates:
                    if latest.get((key, pub)) == fp:
                        skipped += 1
                        continue
                    version = versions.get(key, 0) + 1
                    versions[key] = version
                    effective = started if (key, pub) in revised else row["published_at"]
                    row["effective_at"] = effective
                    if effective > row["available_at"]:
                        row["available_at"] = effective
                    latest[key, pub] = fp
                    revised.add((key, pub))
                    pending.append((kind, key, pub, fp, version, run, effective.isoformat()))
                    new.setdefault(kind, []).append(dict(row, version=version))
                if pending:
                    log.executemany("INSERT INTO revisions VALUES (?,?,?,?,?,?,?)", pending)
            pos = None
            if new:
                dest = self.home / "raw" / (run + ".json")
                dest.parent.mkdir(exist_ok=True)
                files.append(dest)
                dest.write_text(encode(batch if raw is None else raw), encoding="utf-8")
                log.execute("INSERT INTO raw_checksums VALUES (?,?)", (run, checksum(dest)))
            for kind, rows in new.items():
                path = self._path(kind, run)
                path.parent.mkdir(exist_ok=True, parents=True)
                files.append(path)
                pq.write_table(
                    pa.Table.from_pylist(rows, schema=SCHEMAS[kind]), path, compression="zstd"
                )
                log.execute(
                    "INSERT INTO parts VALUES (?,?,?,?,?)",
                    (kind, run, len(rows), checksum(path), SCHEMA_VERSION),
                )
            if new.get("reports"):
                kind = "reports"
                paths = [
                    self._path(kind, x[0])
                    for x in log.execute("SELECT batch_id FROM parts WHERE dataset='reports'")
                ]
                self._mount(kind, paths)
                self._generation = None
                check_balance(self.db, new[kind])
            inserted = sum(map(len, new.values()))
            log.execute(
                """UPDATE ingestion_runs SET finished_at=?,status='committed',
                        inserted=?,skipped=? WHERE batch_id=?""",
                (now().isoformat(), inserted, skipped, run),
            )
            log.commit()
        except Exception as exc:
            log.rollback()
            self.refresh(force=True)
            for path in files:
                path.unlink(missing_ok=True)
            self.reject(label, kind, exc, run=run, started=started, pos=pos)
            if isinstance(exc, (ValueError, TypeError, OverflowError)):
                raise DataError(f"{kind} 第 {pos or '-'} 行 / {exc}") from exc
            raise
        if new:
            self._generation = None
        return {"batch_id": run, "inserted": inserted, "skipped": skipped}

    def load(self, path):
        file = Path(path)
        try:
            batch = json.loads(file.read_text(encoding="utf-8-sig"), parse_float=Decimal)
        except (ValueError, OSError) as exc:
            self.reject(file.name, "json", exc)
            raise DataError(f"{file.name} / {exc}") from exc
        return self.ingest(batch, label=file.name)

    def runs(self, limit=10):
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise DataError("批次数量须为 1 到 1000")
        rows = self.log.execute(
            """
            SELECT r.*, q.dataset, q.row_number, q.message
            FROM ingestion_runs r LEFT JOIN quality_issues q USING(batch_id)
            ORDER BY r.finished_at DESC, r.rowid DESC LIMIT ?""",
            (limit,),
        )
        return [dict(row) for row in rows]

    def has_committed_run(self, label):
        return (
            self.log.execute(
                "SELECT 1 FROM ingestion_runs WHERE label=? AND status='committed' LIMIT 1",
                (label,),
            ).fetchone()
            is not None
        )

    def audit(self):
        errors, counts = [], {}
        checked = set()
        for kind, run, count, sha, raw_sha in self.log.execute("""
                SELECT p.dataset, p.batch_id, p.rows, p.checksum, r.checksum
                FROM parts p LEFT JOIN raw_checksums r USING(batch_id)"""):
            path = self._path(kind, run)
            counts[kind] = counts.get(kind, 0) + count
            if not path.is_file() or checksum(path) != sha:
                errors.append(f"{kind}/{run}: 数据分片缺失或内容变更")
            if run not in checked:
                checked.add(run)
                raw = self.home / "raw" / (run + ".json")
                if not raw.is_file() or not raw_sha or checksum(raw) != raw_sha:
                    errors.append(f"{run}: 原始批次缺失、缺少校验值或内容变更")
        return {
            "rows": counts,
            "errors": sorted(set(errors)),
            "rejected": self.log.execute("SELECT count(*) FROM quality_issues").fetchone()[0],
        }
