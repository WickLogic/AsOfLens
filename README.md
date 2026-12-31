# 知时 · AsOfLens

[![Tests](https://github.com/WickLogic/AsOfLens/actions/workflows/tests.yml/badge.svg)](https://github.com/WickLogic/AsOfLens/actions/workflows/tests.yml)
[![License MIT](https://img.shields.io/badge/license-MIT-1758a8)](LICENSE)

**在某个历史时刻，研究者能看到哪些数据？** 用 Python 和本地数据库回放 A 股行情、财报、公告与新闻情绪，区分公开时间、可用时间和本地入库时间。

A local, point-in-time research engine for Chinese A-shares. Reconstruct historical snapshots, track data revisions and compare price reactions with a benchmark. The offline demo uses synthetic data and requires no API key.

[快速开始](#快速开始) · [历史视角](#两种历史视角) · [数据格式](#导入自有数据) · [参与贡献](CONTRIBUTING.md) · [MIT 许可](LICENSE)

| 场景 | 可以直接使用的功能 |
| --- | --- |
| 个股研究 | 查看当时可见的最近收盘价、财务同比、现金流拆解、报告证据和新闻情绪 |
| 事件研究 | 以公告前最后一次收盘为基准，计算与指数的价格涨跌幅差 |
| 数据维护 | 批次校验、重复跳过、修订保留、缺口检查、失败回滚和文件审计 |
| 数据接入 | 本地 JSON 导入，以及可选的 FTShare 股票、指数、交易日历与情绪接口 |

首版面向单机研究和小规模数据集。DuckDB 查询 Parquet 文件，SQLite 管理批次和版本。无需启动数据库服务。项目独立开发，与 FTShare 无官方隶属关系。

## 快速开始

使用 Python 3.11 或更高版本。建议在虚拟环境中执行下列命令。

```sh
git clone https://github.com/WickLogic/AsOfLens.git
cd AsOfLens
python -m pip install -e ".[test]"
python -m asoflens --home data/demo demo
python -m asoflens --home data/demo snapshot 999001.SH --as-of "2026-04-16 21:00"
python -m pytest -q
```

只运行本地安装包时可使用 `python -m pip install .`。仓库开发使用 [uv](https://docs.astral.sh/uv/)，
具体命令和锁文件流程见[贡献指南](CONTRIBUTING.md)。

首次运行生成 358 条模拟记录。原样重复运行会跳过全部记录。股票 `999001.SH`、指数 `999300.SH`、金额、披露事件和 `example.invalid` 链接均用于演示。交易日历只按周一至周五生成。请把真实研究数据放在另一个目录。

安装后也可以直接使用 `asoflens --help` 查看命令。

### 用六个时点检查是否提前用了财报

| 截止时间（北京时间） | 最近报告 | 模拟收盘价（元） | 首日差（百分点） | 五日差（百分点） |
| --- | --- | ---: | ---: | ---: |
| 2026-04-16 15:00 | 2025 三季报 | 100 | — | — |
| 2026-04-16 21:00 | 2025 年报 | 100 | — | — |
| 2026-04-17 15:00 | 2025 年报 | 104 | +3 | — |
| 2026-04-23 15:00 | 2025 年报 | 108 | +3 | +6 |
| 2026-04-24 15:00 | 2025 年报 | 110 | +3 | +6 |
| 2026-04-27 15:00 | 2026 一季报 | 99 | −9 | — |

模拟年报在 4 月 16 日 16 时披露。收盘时读到三季报，晚间读到年报，价格仍然是 100 元。次日股票上涨 4%，指数上涨 1%，相差 3 个百分点。新一季报告披露后，重新计算观察窗口。横线表示窗口尚未结束，或该事件早于样例研究区间。

差值采用不复权收盘价，不含分红、拆并股或交易成本。时间上的先后关系无法证明价格波动由公告导致。

```sh
python -m asoflens --home data/demo demo --csv replay.csv
python -m asoflens --home data/demo coverage 999001.SH 2025-12-15 2026-04-27
python -m asoflens --home data/demo audit
python -m asoflens --home data/demo runs --limit 5
```

`--csv` 会写入新的 UTF-8 BOM 文件，保留同名已有文件。省略 `--home` 时使用当前目录下的 `data/`。

## 在 Python 中用快照

```python
from asoflens import DataEngine

with DataEngine("data/demo") as db:
    snap = db.snapshot("999001.SH", "2026-04-16 21:00")
    print(snap["price"]["close"])
    print(snap["research"]["comparison"]["parent_profit"])
    print(snap["research"]["cashflow"])
    print(db.event_returns(
        "999001.SH", "2026-04-16 16:00", "2026-04-23 15:00",
        benchmark="999300.SH", horizons=(1, 5), source="demo", calendar_source="demo",
    ))
```

- `snapshot` 汇总最近一根可见日线、最新报告期的逐项数据、对应公告、最近五份公告和最新可见情绪。不同模块可能对应不同日期，请检查每条记录的日期和来源。缺项返回空列表或 `None`。
- `research.comparison` 从同一张合并报表的本期与上年同期累计数计算营业收入、归母净利润、销售收现、经营现金流净额的同比。基期非正时只给差额，缺少同期值时停算。`yoy_pct` 的 1 表示 1%。
- `research.cashflow` 按元分解经营现金流净额同比变化。销售收现和存款流入按本期减同期，存放央行及同业款项流出反向计算，余项为算术残差。缺少指定字段时返回 `incomplete` 和缺项清单。这些明细适用于有相关业务的合并报表，请按实际披露口径使用。计算版本见 `research.version`，输入记录及批次见 `metrics`。
- `financials`、`announcements`、`sentiment`、`prices`、`sessions` 和 `universe` 返回 pandas 表。`universe` 只按当时可见的上市和退市日筛选，未覆盖 ST、停牌或历史指数成分。`prices` 默认以查询结束日为截止时间，其他方法默认当前时刻。
- `prices(..., adjust="forward")` 以区间内最后一根可见日线的因子为锚，`backward` 以第一根为锚。价格乘当日因子再除以锚点因子。日线缺因子时会报错。按区间归一的结果不适合直接拼接。
- `coverage` 区分未知日历、开市无行情、停牌无行情和闭市有行情。仍无法归类的停牌或未上市缺项会保留为 `missing_bars`。`event_returns` 处理盘外公告，默认 1、5、20 个交易日。状态包括 `ok`、`pending`、`missing_bar`、`unknown_calendar`。缺数据不会顺延，也不会把缺失填成零。
- 同一个数据集存在多个来源时，请显式选源。命令行可传 `--price-source demo` 和 `--calendar-source demo`，快照也可指定 `--report-source`、`--announcement-source` 和 `--sentiment-source`。

### 全市场截面

```python
with DataEngine("data/research") as db:
    bars = db.price_snapshot("2026-04-27")
    selected = db.price_snapshot(
        "2026-04-27", as_of="2026-04-28", symbols=["600519.SH", "000001.SZ"]
    )
    reports = db.report_snapshot("2025-12-31", as_of="2026-04-30", statement="income")
```

`price_snapshot` 默认以交易日结束为历史截止时间，`report_snapshot` 默认以当前时间判断可见版本。
两者都返回 pandas 表；不传 `symbols` 时查询全部已有证券，结果沿用来源、公开时间、入库批次和版本字段。
这不是“当前市场清单”：若要排除当时未上市、已退市或缺少行情的证券，应结合 `universe` 和数据覆盖率判断。
同一截面包含多个来源时必须显式传入 `source`，引擎不会静默混合。

### 两种历史视角

`as_of` 接受日期或带时间的 ISO 字符串。不带时区时按北京时间解释，存储统一使用 UTC。查询只给日期时取当日结束，披露只给日期时保守地从次日零点可见。

| 模式 | 记录进入视野的条件 | 适用问题 |
| --- | --- | --- |
| `public`（默认） | `effective_at` 不晚于研究截止时间 | 按现有证据，那时公开了什么 |
| `system` | 还要求 `available_at` 和本地批次 `committed_at` 都不晚于截止时间 | 当时本机实际能用什么 |

`effective_at` 通常等于 `published_at`。同一来源、业务键和公开时点的内容若事后改变，原版本保留，改正内容从本机观察到的时间起生效。先按时间过滤，再按来源和业务键取最新可见版本。明确给出新公开时点的迟到记录仍可在 `public` 回放中回填，早于本地入库的 `system` 快照则可能为空。版本号只表示入库顺序。源头缺失的历史修订无法靠引擎恢复。快照内各模块读取同一批已提交文件。

财报查询默认使用 `published_at` 对应的严格时点。导入记录可额外提供 `estimated_published_at`；
`financials` 和 `report_snapshot` 可传 `time_basis="estimated"`，`snapshot` 可传
`report_time_basis="estimated"`，命令行快照可传 `--report-time-basis estimated`，显式切换到估计时点。
没有估计时间的记录仍回退到严格时点，修正记录不会因估计时间提前进入历史。

## 导入自有数据

```powershell
python -m asoflens --home data/example init
python -m asoflens --home data/example load examples/filings.json
python -m asoflens --home data/example snapshot 999001.SH --as-of "2026-04-24 20:00"
```

文件是 UTF-8 JSON 对象，键为数据集名，值为记录数组。可把多张表放在同一批次。见[模拟财报样本](examples/filings.json)和[字段、类型与业务键](asoflens/datasets/model.py)。每条记录都需要 `source`、`source_record_id`、`published_at`，可选 `available_at` 默认为披露时间。证券代码须带市场，支持 `600519.SH`、`SH600519`、`600519.XSHG` 等格式。金额建议用十进制字符串。

| 数据集 | 字段和约定 |
| --- | --- |
| `instruments` | `symbol, name, asset`，可提供 `listed, delisted`。`asset` 取 `stock` 或 `index` |
| `calendar` | `market, trade_date, is_open`。当前支持 CN，闭市日也需要记录 |
| `bars` | `symbol, asset, trade_date, open, high, low, close`。价格最多 6 位小数。可选 `volume, volume_unit` 成对出现，单位为股、手或指数原生单位 |
| `adjust_factors` | `symbol, trade_date, factor`。因子为正数，最多 12 位小数 |
| `reports` | `symbol, report_date, statement, metric, value, announcement_id`，可选 `prior_year, report_form_type, estimated_published_at`。合并口径，以元计到分，利润和现金流为年初至报告期末累计，资产负债为期末存量；`report_form_type` 保留来源的调整/未调整标记 |
| `announcements` | `symbol, announcement_id, title, url`，可选 `pages`。通过公告编号关联报表 |
| `suspensions` | `symbol, trade_date, suspension_type, suspend_time`，可选 `resume_time, reason`。停牌类型取 `pre-market`、`intra-day` 或 `full-day` |
| `sentiment` | `symbol, prediction_date, status, time_basis`。`ok` 要求整数 `sentiment_index`（−2 至 2）和 `confidence`（0 至 2），可加 `reasoning, price_context`。`no_record` 禁止填写分数。时间依据取 `published` 或 `observed` |

`revenue` 对应营业收入，`total_revenue` 对应营业总收入。`parent_profit` 是归母净利润，`parent_ex_items` 是扣非归母净利润。导入方负责核对主体、单位、合并范围和报告期。示例只收录三张表的选定字段，暂未实现 PDF 自动提取和公告在线同步。

## 可选的 FTShare 同步

本机进程可读取环境变量 `FTSHARE_API_KEY` 时才会发起请求。默认网关为
`https://ftai.chat/ftshare-gateway`，可通过 `FTSHARE_BASE_URL` 覆盖。`FTSHARE_RATE_LIMIT`
设置每秒请求上限，默认保守值为 8；设置 `FTSHARE_TRUST_ENV=0` 可让请求跳过系统
`HTTP_PROXY` / `HTTPS_PROXY` 等代理环境变量。请使用自己的密钥管理方式，勿把密钥放进
命令行、项目、原始数据或聊天记录。运行前确认账户权限和数据本地留存范围。

```powershell
python -m asoflens --home data/research sync 600519.SH 2026-04-09 2026-04-27
python -m asoflens --home data/research sync 000300.SH 2026-04-09 2026-04-27 --asset index
python -m asoflens --home data/research sync-market 2026-04-09 2026-04-27
python -m asoflens --home data/research sync-reports 2025 annual --code 600519.SH
python -m asoflens --home data/research sync-sentiment 600519.SH 2026-04-16 2026-04-27
python -m asoflens --home data/research runs
```

- [股票](https://ftai.chat/ftshare-gateway/doc/pages/owq0364i.md)、[指数](https://github.com/FtShare-Lab/FtShare-skill/blob/ad4d684bc5486d257fe4263bf9b1aaadf9bddf0f/ftshare-market-data/sub-skills/index-candlesticks/SKILL.md)和[日历](https://github.com/FtShare-Lab/FtShare-skill/blob/ad4d684bc5486d257fe4263bf9b1aaadf9bddf0f/ftshare-market-data/sub-skills/trading-calendar/SKILL.md)按最多 90 个自然日分批提交。只请求已收盘区间的不复权日线，默认回看最后 5 个自然日。`--overlap 0` 只补缺口。网络暂时失败、429 和部分 5xx 最多重试两次，全部请求和重试都受频率上限约束。窗口失败后保留此前已提交批次，重新执行原命令即可。整段有交易日却没有行情会报错，需检查上市区间、停牌或权限。
- `sync-market` 按交易日拉取[历史股票截面](https://ftai.chat/ftshare-gateway/doc/pages/jmcwf10j.md)、[复权因子](https://ftai.chat/ftshare-gateway/doc/pages/1eu6rgc8.md)和[停牌列表](https://ftai.chat/ftshare-gateway/doc/pages/e42u4fqk.md)。当前接口的日截面与停牌最大为 200 条/页，复权因子最大为 2000 条/页。每个交易日先完成全部分页，再以单批原子入库；已成功日以后自动跳过。某日失败时只保留前面已完成日期，重跑即可续传，传 `--force` 可重拉已完成日。复权因子接口仍返回部分已换码的旧代码（如 `000022.SZ`），同日股票截面中没有的因子行不入库，代码列在结果的 `unmatched_factor_symbols` 中。证券档案以截面日收盘为披露时间，回补更早日期不会覆盖较新的名称和退市日。
- 已知限制：北交所股票换用 920 代码后，历史截面中的新代码与旧代码（43/83/87 开头）尚未建立映射，来源也不为旧代码给出退市日。只要同步过换码前的日期，`universe()` 在换码后仍会同时返回新旧两个代码，两段行情历史也分开存放。需要某日实际在交易的股票时，请与当日 `price_snapshot(交易日)` 取交集（停牌股票不在其中）。
- `sync-reports` 按年份和 `q1/q2/q3/annual` 查询[利润表](https://ftai.chat/ftshare-gateway/doc/pages/dv3kxyb2.md)、[资产负债表](https://ftai.chat/ftshare-gateway/doc/pages/qf2a0ocw.md)和[现金流量表](https://ftai.chat/ftshare-gateway/doc/pages/6ch0qd83.md)。缺省扫描全市场，单次每表 500 条/页；传 `--code` 时只取单票历史并筛选指定报告期。实际披露日期只到日，严格模式从次日 00:00 可见；估计时点按一季报 4/30、半年报 8/31、三季报 10/31、年报次年 4/30 的次日 00:00 计算。接口已优先返回合并调整版本，否则返回合并未调整版本，`report_form_type` 原样保存。历史原版本无法从当前接口恢复。
- [新闻情绪](https://github.com/FtShare-Lab/FtShare-skill/blob/ad4d684bc5486d257fe4263bf9b1aaadf9bddf0f/ftshare-market-data/sub-skills/ashare-news-sentiment-factors/SKILL.md)按预测日分段，每段最多 31 个自然日。2026-04-17 前的区间列入 `outside_coverage`。查询成功但未返回该日记录时标为 `no_record`，这也可能是非交易日。零分保留为数字 0。接口缺少逐条公开时刻，首次获取或内容更改时以本机观察时刻作为可见时间，标为 `observed`。因此今天回填的情绪不会出现在更早的历史快照中。重复抓取相同内容保留原时间。权限错误、响应异常和分页缺失会报错。
- 单票日线、全市场同步和财报同步已用真实账户做过小范围联调，情绪接口尚未联调。样例没有填充模拟情绪或复权因子。实际响应、历史修订和数据延迟仍需核对。

## 存储和核对

| 位置 | 作用 |
| --- | --- |
| `data/catalog.sqlite` | SQLite 管理批次、质量问题、业务键版本、原始批次和分片校验值 |
| `data/raw/<批次>.json` | 保存新增批次的输入或解析后的接口数据及请求参数，密钥只在请求头内 |
| `data/parquet/<数据集>/<批次>.parquet` | 追加式列式存储，DuckDB 在内存中查询 SQLite 已提交的分片清单 |

目录库记录 Schema 版本。打开旧目录时迁移表结构，查询会按列名合并旧 Parquet，并为新增字段补空值；遇到更新版本的目录库会拒绝打开。

相同来源、业务键、公开时点以及归一化内容只写一次。同一公开时点内容变化时追加新版本，从本机观察时刻生效，不覆盖原记录。价格范围、成交量、收盘时刻、有效报告期和数值精度都在入库前检查。资产、负债、权益齐全时逐版检查平衡，容差 0.01 元。文件异常用 `audit` 定位，导入拒绝用 `runs` 查看批次、行号及原因。`audit` 统计的是版本行数，校验失败时退出码为 1，命令执行错误时为 2。

备份前停止写入，整体复制数据目录。每个线程或进程新建自己的引擎连接。未提交分片不会被查询读取。大规模部署前仍需做全市场压力测试、文件合并和备份恢复演练。

## 参与贡献

从 [贡献指南](CONTRIBUTING.md) 了解开发环境和测试要求。欢迎在 [Issues](https://github.com/WickLogic/AsOfLens/issues) 提交可复现的问题、讨论数据源和提出研究场景。

希望与社区一起完善的方向包括财报更正与重述的字段映射、停牌与缺数的区分、复权和除权事件的测试，以及更多数据源的离线适配。明确计算口径并配一条能手工核对的测试，就是有价值的贡献。

## 许可和数据

代码及项目自制的模拟样例使用 [MIT 许可证](LICENSE)。仓库不提供第三方行情包、真实财报数据或访问凭据。通过接口取得的数据受相应提供方的条款约束。研究工具的输出不构成投资建议。
