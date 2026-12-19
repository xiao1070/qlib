# Qlib 项目分析与 A 股数据方案

## 1. 项目定位

当前目录是 Microsoft Qlib 的开源量化研究平台源码，提交
`8a165037`。它不是一套已经内置“全 A 股每日更新”的数据产品，而是一个
面向量化研究的完整框架：把数据、特征计算、模型训练、预测、组合构建、
回测、实验记录和在线服务串成统一的流水线。

Qlib 的核心价值不是单个模型，而是统一了量化研究中的数据和实验契约：

- 同一份行情可以用 `D.features()` 或表达式引擎生成一致的因子矩阵。
- 模型、数据集、训练器和回测策略都通过配置装配，方便批量实验。
- 数据文件、模型和回测结果都有固定目录或记录器，实验可以复现。
- 本地文件、Redis 缓存、MongoDB 任务管理和在线数据服务可以按需组合。

## 2. 整体原理

```text
原始行情/财务数据
        |
        v
Qlib binary data: calendar + instruments + features
        |
        v
Data Loader -> Data Handler -> Processor -> Dataset
        |
        v
Model + Trainer
        |
        v
Prediction / Signal
        |
        v
Strategy -> Executor -> Exchange -> Position / Account
        |
        v
Portfolio analysis, risk report, experiment recorder
```

### 2.1 数据层

Qlib 的标准数据目录由三部分组成：

- `calendars/day.txt`：交易日历。
- `instruments/all.txt`：股票代码及有效起止日期。
- `features/<symbol>/*.day.bin`：每只股票每个字段的二进制序列。

二进制文件开头保存“该股票第一条数据在全局日历中的下标”，后续是连续
`float32` 值。读取时不需要解析 CSV，因此适合大规模截面数据。数据通过
`qlib.init(provider_uri=...)` 注册，之后 `D.calendar()`、`D.instruments()`、
`D.features()` 使用统一接口访问。

特征不是全部预计算后落盘。基础字段（如 OHLCV）落盘，复杂因子由表达式
引擎在读取时计算，例如：

```text
Mean($close, 20)
Ref($close, 5) / $close
Corr($close, Log($volume + 1), 20)
```

### 2.2 Dataset、Handler 和 Processor

- `DataLoader` 把原始字段和表达式转换成一个二维特征表。
- `DataHandler` 负责股票池、时间区间、特征组和标签组。
- `Processor` 负责缺失值、标准化、截面排序等可学习预处理。
- `Dataset` 把处理后的数据切成训练、验证和测试区间。

这种分层使“数据清洗参数”可以跟随训练集拟合，并在推理阶段复用，减少
未来信息泄漏。

### 2.3 模型和训练

Qlib 包含 LightGBM、线性模型、多层感知机、时序模型、图模型、集成模型、
风险模型及动态市场适应模型等示例。`Model` 定义预测和训练行为，
`Trainer` 管理训练循环、模型保存和实验记录。

### 2.4 回测

回测阶段由以下对象协作：

- `Signal`：把模型预测转换成目标持仓信号。
- `Strategy`：决定每天买入、卖出或持有。
- `Executor`：把目标持仓转换成具体订单。
- `Exchange`：模拟成交价格、涨跌停、交易成本和停牌。
- `Position/Account`：维护现金、持仓、收益和风险暴露。
- `Report`：生成收益、回撤、IC、换手和风险归因。

中国市场默认交易单位为 100 股，涨跌停阈值约为 9.5%。

### 2.5 工作流和实验记录

`qrun` 读取 YAML，通过 `init_instance_by_config()` 按配置实例化对象。
实验记录器保存参数、指标、模型和数据元信息。当前版本对反序列化增加了
受限加载选项，加载不受信任的 pickle、模型或数据集前应启用安全策略。

### 2.6 扩展能力

- 高频数据和订单簿示例。
- 强化学习交易、订单执行和模拟环境。
- 动态市场适应、滚动训练和在线模型更新。
- Qlib Server：客户端/服务端分离、共享缓存和在线预测。
- 风险模型、组合优化和嵌套决策框架。

## 3. 当前项目的边界

仓库内已有 `scripts/get_data.py`，可以下载官方预制的中国和美国 Qlib
数据；也有 Yahoo、CSI 指数、PIT、基金和 5 分钟 Baostock 采集器。但没有
一个同时满足以下条件的现成脚本：

- 全 A 股日线；
- 全量历史与每日增量；
- 原始行情和估值字段入 PostgreSQL；
- 下载过程中同步生成 Qlib 二进制数据。

因此新增 `scripts/ashare_data`，作为与 Qlib 核心解耦的数据接入层。
生产数据源采用 Tushare Pro，历史数据和每日增量使用同一来源、同一复权因子。

## 4. 本地 A 股数据架构

```text
Tushare Pro
  |  daily + adj_factor + daily_basic
  |  按交易日批量获取全市场
  v
PostgreSQL schema qlib
  |  raw / adjusted / valuation / date watermark / audit
  v
CSV export (temporary)
  |  normalized OHLCV + factor + valuation
  v
scripts/dump_bin.py
  |
  v
data/qlib_data/cn/
  calendars/ instruments/ features/
```

PostgreSQL 是事实数据的长期存储，Qlib 目录是研究使用的派生产物。Qlib
文件损坏或有格式调整时，可以从 PostgreSQL 重新导出。

### 4.1 数据表

| 表 | 作用 | 关键字段 |
|---|---|---|
| `qlib.trading_calendar` | 交易所日历 | `trade_date`, `is_trading_day` |
| `qlib.instruments` | 证券主数据 | `symbol`, `name`, `ipo_date`, `out_date`, `is_active` |
| `qlib.daily_bar` | 日行情 | 原始 OHLC、成交量和金额、后复权 OHLC、换手率、涨跌幅 |
| `qlib.daily_valuation` | 日估值 | PE、PB、PS、股息率、股本和市值 |
| `qlib.instrument_sync_state` | 单股增量状态 | 最后交易日、复权基准、Qlib 导出边界 |
| `qlib.sync_runs` | 批次审计 | 类型、状态、成功/失败数、写入行数 |
| `qlib.ingest_watermark` | 全量/增量日期水位 | 可恢复的全量下载和每日增量边界 |
| `qlib.factor_observation` | 原始量化因子和市场事件 | 数据集、证券、交易日、公告日、JSONB payload |

### 4.2 为什么同时保存原始价和后复权价

Tushare 的 `daily` 提供不复权行情，`adj_factor` 提供累计复权因子。
系统保存二者并计算后复权价格。后复权序列适合追加，也不会因为新的除权
事件重写已导出的 Qlib 历史。

导出规则：

```text
normalized_close = hfq_close / first_hfq_close
factor           = normalized_close / raw_close
normalized_volume = raw_volume / factor
```

因此首日收盘价为 1，且 `$close / $factor` 能还原原始收盘价。停牌或无效
交易日导出为 NaN，不用 0 代替“不可获得”。

## 5. A 股数据因子

### 5.1 基础行情因子

| 类别 | 字段 | 说明 |
|---|---|---|
| 价格 | open/high/low/close | 复权后的开高低收 |
| 昨收 | preclose | 判断跳空、涨跌停和收益 |
| 成交量 | volume | 股数，需处理停牌和复权尺度 |
| 成交额 | amount | 当日成交金额 |
| 均价 | vwap | 成交额/成交量，对订单执行和微观结构重要 |
| 复权 | factor | 从复权价还原原始价的尺度 |

### 5.2 交易状态与风险因子

| 字段 | 含义 |
|---|---|
| `trade_status` | 当日是否正常交易 |
| `is_st` | 可空的派生字段；历史 ST 状态以 `factor_observation` 中 `namechange` 名称区间为准，不按当前名称猜测 |
| `pct_chg` | 当日涨跌幅 |
| `turnover_rate` | 换手率 |
| 涨跌停状态 | 可由 `close/preclose` 与板块规则推导 |
| 上市/退市日期 | 避免把上市前或退市后的日期纳入股票池 |

### 5.3 估值因子

当前管道保存：

- `pe`：静态市盈率。
- `pe_ttm`：滚动市盈率。
- `pb`：市净率。
- `pb_mrq`：最近报告期市净率。
- `ps`：市销率。
- `ps_ttm`：滚动市销率。
- `dv_ratio`、`dv_ttm`：股息率。
- `total_share`、`float_share`、`free_share`：股本数据。
- `total_mv`、`circ_mv`：总市值和流通市值。
- `turnover_rate_f`、`volume_ratio`：自由流通换手率和量比。

这些字段适合截面选股。`daily_basic` 的估值字段可直接按交易日使用；
财务报表接口仍需按公告日进行 PIT 处理，不能把尚未公告的财务值提前放入历史。

### 5.4 扩展因子数据

2000 积分可调取的扩展数据按更新方式分为三组：

| 分组 | 接口 | 更新方式 |
|---|---|---|
| 日频市场与事件 | `stk_limit`、`suspend_d`、`moneyflow`、`margin_detail`、`block_trade`、`hsgt_top10` | 按交易日一次拉全市场 |
| 公司公告 | `dividend`、`stk_holdertrade`、`pledge_detail`、`share_float`、`repurchase`、`forecast`、`express`、`top10_holders`、`top10_floatholders`、`stk_holdernumber` | 按 `ann_date` 一次拉全市场 |
| 逐股财务 | `income`、`balancesheet`、`cashflow`、`fina_indicator`、`fina_audit` | 根据 `disclosure_date` 只更新发生披露的股票 |
| 行业与指数 | `index_classify`、`index_member_all`、`index_daily`、`index_dailybasic`、`index_weight` | 指数按日期区间，行业成分按周刷新；同步后导出 `SH000300` 和 `csi300.txt` |

完整返回字段保存在 `qlib.factor_observation.payload`。常规查询键独立成列，
既保留了 Tushare 字段升级时的兼容性，也避免每接入一个接口就修改一次宽表。
`namechange` 数据集保存证券曾用名的 `start_date`、`end_date`、`ann_date` 和
`change_reason`，用于还原历史 ST 区间。
查询示例：

```sql
SELECT symbol, trade_date, payload->>'net_mf_amount' AS net_mf_amount
FROM qlib.factor_observation
WHERE dataset = 'moneyflow'
ORDER BY trade_date DESC, symbol
LIMIT 100;
```

### 5.5 Qlib 沪深 300 基准与股票池

指数同步完成后，导出程序从 `index_daily` 和 `index_dailybasic` 生成
`features/sh000300/*.day.bin`，并写入现有 Qlib 全局日历下的正确起始
偏移，不重写个股日历和 `all.txt`。

`index_weight` 的每月 300 只成分用于生成 `instruments/csi300.txt`。程序
按相邻月度快照比较成分变化，记录纳入、剔除和在时隔一段时间后重新纳入的
多个有效区间；最新快照距离日历末端不超过 45 天时，当前区间延伸到最新
交易日，否则只保留到最后一个可信快照日期，避免把过期成分当成当前股票池。

### 5.6 Qlib Alpha158

Alpha158 由 158 个特征组成：

- 9 个 K 线结构特征：`KMID`、`KLEN`、`KMID2`、`KUP`、`KUP2`、
  `KLOW`、`KLOW2`、`KSFT`、`KSFT2`。
- 4 个当日价格相对收盘价特征：`OPEN0`、`HIGH0`、`LOW0`、`VWAP0`。
- 29 类滚动特征，每类使用 5/10/20/30/60 日窗口，共 145 个：

| 类别 | 因子 | 含义 |
|---|---|---|
| 动量 | `ROC` | 过去 N 日价格变化 |
| 均线 | `MA` | N 日平均价格 |
| 波动 | `STD` | N 日标准差 |
| 趋势 | `BETA` | 价格序列斜率 |
| 趋势质量 | `RSQR` | 线性趋势拟合优度 |
| 残差 | `RESI` | 价格对趋势的偏离 |
| 区间 | `MAX/MIN` | N 日最高/最低价 |
| 分位 | `QTLU/QTLD` | 80%/20% 分位价格 |
| 相对位置 | `RANK/RSV` | 当前价格在历史区间的位置 |
| 高低点时间 | `IMAX/IMIN/IMXD` | 最高/最低价距今天数 |
| 量价相关 | `CORR/CORD` | 价格与成交量、收益与量变的相关性 |
| 上涨/下跌天数 | `CNTP/CNTN/CNTD` | 涨跌日比例及差值 |
| 收益强度 | `SUMP/SUMN/SUMD` | 类似 RSI 的上涨/下跌强度 |
| 量能 | `VMA/VSTD` | 成交量均值和波动 |
| 量价波动 | `WVMA` | 价格变化与成交量加权波动 |
| 量能强度 | `VSUMP/VSUMN/VSUMD` | 成交量方向强度 |

Alpha158 的默认标签是：

```text
Ref($close, -2) / Ref($close, -1) - 1
```

这不是简单的“明日收益”。中国股票在 T 日收盘拿到数据，最早 T+1 买入，
T+2 才能卖出，因此标签从 T+1 到 T+2。

### 5.7 Qlib Alpha360

Alpha360 保存最近 60 个交易日的六个序列：

- `CLOSE`
- `OPEN`
- `HIGH`
- `LOW`
- `VWAP`
- `VOLUME`

共 `6 × 60 = 360` 个特征。价格序列除以当前收盘价，成交量序列除以当前
成交量，使不同价格和股本规模之间可比较。

### 5.8 尚未纳入 Qlib 导出文件的扩展因子

扩展数据已保留在 `qlib.factor_observation`，但不会自动写入 Qlib `.bin`
目录。当前尚未覆盖或未标准化的数据包括：

- 5000 积分以上的龙虎榜、筹码分布和专业版技术因子。
- 8000 积分以上的券商盈利预测正式权限。
- ETF 申赎、基金持仓和分钟级订单簿。
- 逐笔成交、Tick 和交易微观结构。
- 中信行业历史分类。

后续制作 Qlib 特征时，应从原始事实表按公告日和交易日生成稳定的派生因子，
不能把事后修订值或当前快照直接回填历史。

## 6. 数据质量规则

管道采用以下约束：

- 同一 `(symbol, trade_date)` 唯一，更新使用 upsert。
- 价格和成交量必须为正才生成有效 Qlib 行情。
- Tushare `daily` 不返回停牌记录；Qlib 按交易日历对齐后自然形成 NaN。
- 全量按交易日提交，单个日期失败不会推进日期水位。
- `sync_runs` 和 `instrument_sync_state.last_error` 保留失败证据。
- Tushare 默认限制为每分钟 50 次请求，避免触发账户频率限制。
- 不把缺失财务因子写成 0。

## 7. 运行建议

首次使用可先跑少量交易日的冒烟测试，再运行全量。全量按交易日循环，
建议：

- PostgreSQL 数据目录使用 SSD。
- 先执行 `init_db` 并确认 UTF-8 数据库编码。
- 使用 `--skip-export True` 先完成 PostgreSQL 下载，最后执行 `export --mode all`。
- 每日收盘后运行 `incremental`，每周或发现数据修正时运行一次全量。
- 定期执行 `VACUUM (ANALYZE)` 并监控 `daily_bar` 表大小。

默认股票池包括上海、深圳和北京 A 股。Tushare 的财务 VIP 批量接口需要
5000 积分；2000 积分账户可逐股票获取财务数据，但不应混入当前日线增量
流程而没有公告日 PIT 控制。
