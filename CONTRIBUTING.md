# 参与 知时 · AsOfLens

欢迎提交问题、测试和小范围改进。优先考虑能够离线复现的贡献，例如补一条会导致历史回放失真的边界用例，或改进一个数据源的字段映射。

## 本地开发

1. 在 GitHub 上 Fork 仓库并克隆到本地。安装 [uv](https://docs.astral.sh/uv/getting-started/installation/)，
   使用仓库固定的开发 Python 版本并建立环境。
2. 从 `main` 新建分支。尽量让一次拉取请求只解决一个问题。
3. 在仓库根目录运行以下命令。测试不需要密钥，也不会向 FTShare 发送请求。

```sh
uv sync --locked
uv run --no-sync pytest -q
uv run --no-sync ruff check asoflens tests
uv run --no-sync ruff format --check asoflens tests
uv run --no-sync asoflens --home data/demo demo
```

`uv.lock` 是开发和 CI 的唯一依赖锁。依赖声明变化后运行 `uv lock` 更新锁文件，并在提交前运行
`uv lock --check`。不要提交 `.venv`。仍可使用 `pip install -e ".[test]"` 运行测试，但它只用于兼容
已有环境，不是贡献者的标准流程。

## 代码结构

`asoflens/core/` 提供代码、时间和异常等基础类型，`datasets/` 定义数据集结构与校验，
`storage/` 管理本地写入和审计，`query/` 提供时点查询，`sources/ftshare/` 包含 FTShare 适配器。
公开命令行入口仍为 `asoflens/cli.py`。旧模块路径保留为兼容别名，外部可继续使用
`from asoflens import DataEngine`。

## 财务数据和时间

- 用能手算复核的虚构数值构造案例。请勿提交个人持仓、交易记录、密钥、供应商原始响应或无再分发许可的数据。
- 涉及历史数据时，应分别测试公开前、公开后和入库后的视图。如果修改修订规则，还要验证迟到与乱序数据。
- 新数据源需说明代码格式、时区、成交量单位、金额单位、报告口径、分页和空值语义。用离线响应测试权限错误、空记录和重试。
- 若改动会影响已有库、快照字段或计算结果，请在拉取请求中写明变化、迁移办法和测试结果。

## 提交前

请先检查 `git diff --cached`。数据库、抓取缓存和本地配置均应保留在仓库外或忽略目录中。公开问题里只贴去除敏感信息后的最小复现。提交的项目代码按仓库的 [MIT 许可证](LICENSE) 提供。
