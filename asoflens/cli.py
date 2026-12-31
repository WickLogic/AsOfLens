"""Command line for local A-share research and reproducible data imports."""

import argparse
import csv
import json
import sqlite3
import sys
from pathlib import Path

import duckdb

from .datasets.demo import replay, sample
from .query.engine import DataEngine
from .sources.ftshare import sync, sync_market, sync_reports, sync_sentiment


def parser():
    root = argparse.ArgumentParser(
        prog="asoflens", description="知时 · AsOfLens | 本地 A 股投研数据引擎"
    )
    root.add_argument("--home", default="data", help="数据目录，默认 ./data")
    sub = root.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init", help="初始化数据目录")
    sub.add_parser("audit", help="检查原始批次和 Parquet 分片")
    runs = sub.add_parser("runs", help="查看最近入库批次及拒收原因")
    runs.add_argument("--limit", type=int, default=10)
    demo = sub.add_parser("demo", help="生成模拟数据并回放六个时点")
    demo.add_argument("--csv", type=Path, help="另存回放结果到新 CSV 文件")
    load = sub.add_parser("load", help="导入一个 JSON 批次")
    load.add_argument("path", type=Path)
    market = sub.add_parser("sync-market", help="按交易日同步 FTShare 全市场股票数据")
    market.add_argument("start")
    market.add_argument("end")
    market.add_argument("--force", action="store_true", help="重新拉取已完成日期")
    reports = sub.add_parser("sync-reports", help="同步 FTShare 单个报告期财务数据")
    reports.add_argument("year", type=int)
    reports.add_argument("report_type", choices=["q1", "q2", "q3", "annual"])
    reports.add_argument("--code", help="仅同步指定股票，缺省同步全市场")
    reports.add_argument("--force", action="store_true", help="重新拉取已完成报告期")
    for name, help_text in [
        ("sync", "同步 FTShare 行情和交易日历"),
        ("sync-sentiment", "同步 FTShare 新闻情绪"),
        ("coverage", "检查日期及行情缺口"),
        ("snapshot", "读取个股在指定时间的快照"),
    ]:
        cmd = sub.add_parser(name, help=help_text)
        cmd.add_argument("code")
        if name != "snapshot":
            cmd.add_argument("start")
            cmd.add_argument("end")
        if name in {"coverage", "sync"}:
            cmd.add_argument("--asset", choices=["stock", "index"], default="stock")
        if name in {"snapshot", "coverage"}:
            cmd.add_argument("--as-of", help="北京时间或带时区的 ISO 时间，默认现在")
            cmd.add_argument("--mode", choices=["public", "system"], default="public")
            cmd.add_argument("--price-source")
        if name == "sync":
            cmd.add_argument("--overlap", type=int, default=5, help="额外回看自然日数")
        if name == "snapshot":
            cmd.add_argument("--report-source")
            cmd.add_argument(
                "--report-time-basis",
                choices=["strict", "estimated"],
                default="strict",
            )
            cmd.add_argument("--announcement-source")
            cmd.add_argument("--sentiment-source")
        if name == "coverage":
            cmd.add_argument("--calendar-source")
            cmd.add_argument("--suspension-source")
    return root


def run_demo(engine, path):
    stats = engine.ingest(sample(), "demo")
    rows = list(replay(engine))
    print(f"模拟数据 · 新增 {stats['inserted']} 条，跳过重复 {stats['skipped']} 条")
    print("北京时间          最近报告期   收盘价(元)  1日相对涨跌(百分点)  5日相对涨跌(百分点)")
    for row in rows:
        spreads = [
            f"{v:+.2f}" if v is not None else "..." for v in (row["spread_1d_pp"], row["spread_5d_pp"])
        ]
        print(
            f"{row['as_of']}  {row['report_date']}  {row['close']:10.2f}  "
            f"{spreads[0]:>16}  {spreads[1]:>18}"
        )
    if path:
        with path.open("x", encoding="utf-8-sig", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(
                [
                    "北京时间",
                    "最近可见报告期",
                    "模拟股票收盘价（元）",
                    "披露后1日相对模拟指数（百分点）",
                    "披露后5日相对模拟指数（百分点）",
                    "营业收入同比（%）",
                    "归母净利润同比（%）",
                    "销售收现同比（%）",
                    "经营现金流净额同比（%）",
                    "经营现金流同比差额（元）",
                    "报告原文",
                    "原文页码",
                ]
            )
            for row in rows:
                writer.writerow(
                    [
                        row["as_of"],
                        row["report_date"],
                        f"{row['close']:.2f}",
                        row["spread_1d_pp"],
                        row["spread_5d_pp"],
                        *row["yoy_pct"],
                        row["cashflow_delta"],
                        row["url"],
                        row["pages"],
                    ]
                )
        print(f"已导出 {path.resolve()}")


def execute(engine, args):
    if args.cmd == "init":
        return {"home": str(engine.home)}
    if args.cmd == "audit":
        return engine.audit()
    if args.cmd == "runs":
        return {"runs": engine.runs(args.limit)}
    if args.cmd == "load":
        return engine.load(args.path)
    if args.cmd == "snapshot":
        return engine.snapshot(
            args.code,
            args.as_of,
            mode=args.mode,
            price_source=args.price_source,
            report_source=args.report_source,
            announcement_source=args.announcement_source,
            sentiment_source=args.sentiment_source,
            report_time_basis=args.report_time_basis,
        )
    if args.cmd == "coverage":
        return engine.coverage(
            args.code,
            args.start,
            args.end,
            as_of=args.as_of,
            mode=args.mode,
            asset=args.asset,
            source=args.price_source,
            calendar_source=args.calendar_source,
            suspension_source=args.suspension_source,
        )
    if args.cmd == "sync":
        return sync(engine, args.code, args.start, args.end, asset=args.asset, overlap=args.overlap)
    if args.cmd == "sync-market":
        return sync_market(engine, args.start, args.end, force=args.force)
    if args.cmd == "sync-reports":
        return sync_reports(
            engine,
            args.year,
            args.report_type,
            code=args.code,
            force=args.force,
        )
    if args.cmd == "sync-sentiment":
        return sync_sentiment(engine, args.code, args.start, args.end)
    raise ValueError("未知子命令")


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        with DataEngine(args.home) as engine:
            if args.cmd == "demo":
                run_demo(engine, args.csv)
                return 0
            result = execute(engine, args)
            print(json.dumps(result, ensure_ascii=False, indent=2, default=str, allow_nan=False))
            return 1 if result.get("errors") else 0
    except (ValueError, OSError, sqlite3.Error, duckdb.Error) as exc:
        print(f"执行失败 / {exc}", file=sys.stderr)
        return 2
