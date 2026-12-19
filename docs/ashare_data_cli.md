# A 股数据管线命令行参数说明

入口命令：

```powershell
python -m scripts.ashare_data.pipeline <子命令> [参数]
```

命令行使用 Python Fire。方法名就是子命令，参数写成 `--参数名 值`，例如：

```powershell
python -m scripts.ashare_data.pipeline full --start_date 2020-01-01 --skip_export True
```

日期参数支持以下格式：

- `YYYY-MM-DD`
- `YYYYMMDD`
- `YYYY/MM/DD`

布尔参数建议显式写成 `True` 或 `False`。

## 子命令总览

| 子命令 | 功能 |
|---|---|
| `init_db` | 幂等应用 PostgreSQL `qlib` schema、新增列和索引。 |
| `full` | 全量同步交易日历、证券主数据、个股日线、估值、Qlib 数据和扩展因子。 |
| `incremental` | 按水位执行每日增量，回填新上市股票，并刷新 Qlib 与扩展因子。 |
| `factors` | 独立更新日频因子、逐股财务因子、指数与行业数据。 |
| `namechange` | 全量刷新 Tushare 历史证券名称与 ST 区间。 |
| `export` | 只从 PostgreSQL 重新导出 Qlib 个股、`SH000300` 和 `csi300.txt`。 |
| `status` | 查看数据库、水位、因子规模和最近运行记录。 |

## init_db

```powershell
python -m scripts.ashare_data.pipeline init_db
```

无参数。该命令只执行建表和增量迁移，不会删除已有数据。

## full

```powershell
python -m scripts.ashare_data.pipeline full [参数]
```

| 参数 | 默认值 | 功能 |
|---|---|---|
| `start_date` | `1990-12-19` | 全量行情起始日期。 |
| `end_date` | 当前日期 | 全量行情结束日期。 |
| `markets` | `sh,sz,bj` | 核心行情和证券主数据包含的市场。 |
| `include_basic` | `True` | 是否请求 `daily_basic`。关闭后不调用该接口，估值字段为空。 |
| `resume` | `True` | 是否从 `full:tushare` 水位之后继续，避免重复处理。 |
| `skip_export` | `False` | 是否跳过个股、`SH000300` 和 `csi300.txt` 的 Qlib 导出。 |
| `max_workers` | `8` | 本地 Qlib CSV/bin 导出的并行线程数，不是 Tushare API 并发数。 |
| `rpm` | `None` | 每分钟 Tushare 请求上限。未指定时读取 `TUSHARE_RPM`，默认 50。 |
| `limit_dates` | `None` | 测试用，只处理前 N 个交易日；不推进正式全量水位，并自动跳过因子阶段。 |
| `skip_factors` | `False` | 是否跳过全量因子同步。 |
| `factor_start_date` | `2010-01-01` | 全量扩展因子回填起始日期。 |

执行顺序：

1. 刷新交易日历和证券主数据。
2. 按交易日同步 `daily`、`adj_factor`、`daily_basic`。
3. 更新 PostgreSQL 和个股 Qlib 数据。
4. 导出或刷新 `SH000300` 与 `csi300.txt`。
5. 未跳过因子时，回填日频、逐股财务、指数和行业因子。
6. 更新 `full:tushare` 和 `incremental:tushare` 水位。

`full` 与 `incremental` 还会刷新 Tushare `namechange`，写入
`qlib.factor_observation` 的 `namechange` 数据集。

## incremental

```powershell
python -m scripts.ashare_data.pipeline incremental [参数]
```

| 参数 | 默认值 | 功能 |
|---|---|---|
| `end_date` | 当前日期 | 增量更新截止日期。 |
| `markets` | `sh,sz,bj` | 核心证券和行情处理的市场范围。 |
| `include_basic` | `True` | 是否请求增量 `daily_basic`。 |
| `skip_export` | `False` | 跳过个股、指数基准和股票池的 Qlib 导出。 |
| `max_workers` | `8` | 本地导出并行线程数。 |
| `rpm` | `None` | Tushare 请求频率，未指定时使用 `TUSHARE_RPM`。 |
| `limit_dates` | `None` | 测试用，只处理部分增量日期，并跳过自动因子阶段。 |
| `skip_factors` | `False` | 跳过增量扩展因子同步。 |

增量模式要求存在 `incremental:tushare` 或 `full:tushare` 水位，否则会报错。常规增量会从当前日线水位向前回看最近 5 个交易日，补齐源端某日只返回部分股票造成的缺失，再继续处理水位之后交易日。日线水位只增不减；若回看发现历史交易日新增了股票，程序会同步修复对应日期的 Qlib Bin。`limit_dates` 是测试模式，不启用回看。

增量因子阶段要求对应的因子水位已经初始化：

- `factors-daily:tushare`
- `factors-company:tushare`
- `factors-index:tushare`

某个因子水位不存在时，该组会被跳过并写入日志。

## namechange

```powershell
python -m scripts.ashare_data.pipeline namechange [--rpm 50]
```

全量分页拉取 Tushare `namechange` 并幂等写入 PostgreSQL。记录包含证券名称、
开始日期、结束日期、公告日期和变更原因；`end_date` 为空表示当前仍沿用该名称。

## factors

```powershell
python -m scripts.ashare_data.pipeline factors [参数]
```

| 参数 | 默认值 | 功能 |
|---|---|---|
| `mode` | `incremental` | 更新模式：`full`、`incremental`、`daily`、`company`、`index`。`all` 等价于 `full`，`update` 等价于 `incremental`。 |
| `start_date` | `None` | 指定起始日期；全量回填时必须明确填写。 |
| `end_date` | 当前日期 | 因子更新截止日期。 |
| `symbols` | `None` | 只更新指定股票的公司财务因子，例如 `SH600000,SZ000001`。仅作用于 company 组，显式指定时不推进公司因子全局水位。 |
| `rpm` | `None` | Tushare 请求频率。 |
| `limit_dates` | `None` | 只限制日频因子处理的交易日数量，不推进日频水位，也不限制 company 和 index 组。 |
| `export_index` | `True` | `index`、`full`、`incremental` 模式完成后，是否刷新 `SH000300` 和 `csi300.txt`。 |

模式说明：

| 模式 | 功能 |
|---|---|
| `full` | 依次回填日频因子、逐股财务因子、指数和行业数据，然后导出指数 Qlib 文件。 |
| `incremental` | 按三个独立水位执行增量更新，并刷新指数 Qlib 文件。水位缺失的组会跳过。 |
| `daily` | 只更新日频市场和公告事件数据。 |
| `company` | 只更新 `income`、`balancesheet`、`cashflow`、`fina_indicator`、`fina_audit`。 |
| `index` | 只更新主要指数行情、指数估值、沪深300权重、申万行业分类及成分，并导出 `SH000300`、`csi300.txt`。 |

## export

```powershell
python -m scripts.ashare_data.pipeline export [参数]
```

| 参数 | 默认值 | 功能 |
|---|---|---|
| `mode` | `update` | `update` 只导出有新增数据的股票；`all` 全量重建个股 Qlib 文件。目标目录未初始化时自动改用 `all`。 |
| `max_workers` | `8` | 本地 CSV 转 bin 的并行线程数。 |
| `keep_export` | `False` | 是否保留临时 CSV。默认导出完成后删除 `QLIB_ASHARE_EXPORT_DIR` 中的临时文件。 |

该命令只读取 PostgreSQL，不调用 Tushare。导出个股后会自动刷新：

- `features/sh000300/`
- `instruments/csi300.txt`

## status

```powershell
python -m scripts.ashare_data.pipeline status
```

无参数。显示数据库、证券数、行情和估值行数、最新交易日、核心水位、三类因子水位、因子观察总数、数据集数量以及最近 5 次运行记录。

## 环境变量

命令行之外，脚本还会从项目根目录 `.env` 读取以下配置：

| 环境变量 | 功能 |
|---|---|
| `QLIB_DATABASE_URL` | PostgreSQL 连接地址。 |
| `QLIB_DATA_DIR` | Qlib 数据目录，例如 `D:/stock/qlib/data/qlib_data/cn`。 |
| `QLIB_ASHARE_EXPORT_DIR` | 导出 CSV 的临时目录。 |
| `TUSHARE_TOKEN` | Tushare Pro Token。 |
| `TUSHARE_API_URL` | Tushare API 地址，默认 `https://api.tushare.pro`。 |
| `TUSHARE_RPM` | 未传 `--rpm` 时使用的请求频率。 |

## 常用命令

```powershell
# 初始化和查看状态
python -m scripts.ashare_data.pipeline init_db
python -m scripts.ashare_data.pipeline status

# 全量行情，不执行扩展因子
python -m scripts.ashare_data.pipeline full --start_date 1990-12-19 --skip_factors True

# 每日增量行情和因子
python -m scripts.ashare_data.pipeline incremental

# 只更新日频因子
python -m scripts.ashare_data.pipeline factors --mode daily --start_date 2010-01-01 --rpm 200

# 只更新逐股财务因子
python -m scripts.ashare_data.pipeline factors --mode company --start_date 2010-01-01 --rpm 200

# 更新指数、沪深300股票池和基准
python -m scripts.ashare_data.pipeline factors --mode index --start_date 2005-04-08 --rpm 200

# 只重新导出 Qlib
python -m scripts.ashare_data.pipeline export --mode update

# 小范围测试
python -m scripts.ashare_data.pipeline full `
  --start_date 2026-12-01 `
  --end_date 2026-12-11 `
  --limit_dates 3 `
  --skip_export True

# 导出时保留临时 CSV
python -m scripts.ashare_data.pipeline export --mode all --keep_export True
```

## 注意事项

- `limit_dates` 是测试参数。对 `full` 和 `incremental`，它同时会让自动因子阶段不执行。
- `skip_export True` 只跳过 Qlib 文件导出，不会跳过 PostgreSQL 入库。
- `skip_factors True` 只跳过扩展因子，不影响 OHLCV、复权因子和 `daily_basic`。
- `rpm` 应按账号实际权限设置；2000 积分档通常最高可到每分钟 200 次。
- PostgreSQL 保存事实数据，Qlib 二进制目录是可重新生成的派生产物。
