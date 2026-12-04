# duckport-binance-listing

把“币安 USDT 永续合约对应的币有没有现货”记成一张事件表 `data.binance_listing`，供回测和实盘按时间对齐使用。只在状态变化时写一行。
另装一个 `LISTING_MARKET=bsc_alpha` 的实例，用同样的表结构记币安 Alpha BSC 名单（`data.binance_alpha`，见下文）。

需要 duckport-server ≥ 1.2.0，并且同一台机器上有 binance-ingestor 在写 `data.exginfo`（合约名单从那里读）。

## 表结构

| 列 | 类型 | 含义 |
|---|---|---|
| `known_at` | TIMESTAMP | 从这一刻起可用：采样到变化的那次采样时刻。按这一列对齐，也是水位的时间列 |
| `event_time` | TIMESTAMP | 实际发生时刻：上架是现货第一根 1 分钟 K 线的开盘时间，下架是最后一根的开盘时间。查不到时为 NULL |
| `market` | VARCHAR | 目前只有 `spot` |
| `symbol` | VARCHAR | USDT 永续合约名，如 `1000SHIBUSDT` |
| `venue_symbol` | VARCHAR | 触发这次变化的现货交易对，如 `SHIBUSDT` |
| `state` | TINYINT | `1` 现货在交易，`2` 现货已下架。没有任何行 = 从没上过现货（`0`，不写行） |
| `source` | VARCHAR | `live`（实盘采样）或 `backfill`（历史重建） |

无主键，按 `(market, symbol, known_at)` 去重。取某一时刻的状态：`known_at <= t` 的最后一行。

**不要给这张表设 retention。** 它是事件表，删掉旧行就丢了状态。

## “有现货”的口径

- 合约的币只要有一个现货交易对在交易就算（任意计价）。只认部分计价时设 `SPOT_QUOTES=USDT`，历史重建和实盘采样要用同一个值。
- 合约和现货按名字对应：同名优先，其次去掉 `1000` / `1000000` / `1M` 前缀，另有少量别名（`LUNA2→LUNA`、`DODOX→DODO`、`RAYSOL→RAY`，在 `mapping.py`）。
- 只按名字对应。名字被新币复用的合约（如 `LITUSDT`）会对到同名的旧现货，表里照实记录。
- TradFi 合约（股票、商品等，`contract_type = TRADIFI_PERPETUAL`）没有现货币，实盘和历史重建都不写。历史重建按 `data.exginfo` 当前的 TradFi 名单排除，所以先当过 crypto 合约、后来名字给了股票的（如 `ANTUSDT`）也没有历史行。

## 实盘采样

每 5 分钟一次，默认在 `hh:02:30`、`hh:07:30`……（`SAMPLE_OFFSET_SECONDS=150`），避开 K 线收盘时刻。每次：

1. 拉现货 `exchangeInfo?symbolStatus=TRADING`（权重 20，每小时 240）。
2. 从 `data.exginfo` 读当前 USDT 永续名单，对应到现货的币。
3. 和表里每个合约的最后一行比较，有变化写一行，`known_at` = 本次采样时刻。
   - 上架（含下架后重新上架）：查一次 1 分钟 K 线填 `event_time`（权重 2）。重新上架从上一行下架的 `known_at` 往后查。
   - 下架：连续两次采样都看不到才写。拉一次 `exchangeInfo?symbolStatus=BREAK`（权重 20），查这个币所有已停交易对的最后一根 1 分钟 K 线（每个权重 2），取最晚的那个填 `event_time` 和 `venue_symbol`，和历史重建一致。
4. 不论有没有变化都推进水位，事件和水位在同一个事务里。

以下情况整次跳过，不写行、不推进水位，下一个 5 分钟再来：

- 现货名单拉不到；
- 原来有现货的合约里，还在名单中的不到 80%（交易所维护、返回被截断）；
- `data.exginfo` 里没有 USDT 永续；
- 采样时刻过去 90 秒还没写完（`known_at` 不能早于真正知道的时间）。

水位长时间不动就是插件没在正常工作，`duckport status` 会按 `WATERMARK_MAX_LAG_SECONDS`（默认 900）报超时。

## 历史重建

```bash
sudo duckport loadhist <实例>      # 会先停实例
sudo duckport start <实例>
```

第一次启动采样前先跑一次，否则现有的现货都会记成“刚刚才知道”。

做的事：取现货全部交易对（含已下架的）、每个交易对的首末 1 分钟 K 线、vision 上出现过的全部 USDT 永续，算出每个合约的上下架事件。`known_at` 模拟实盘：上架取 `event_time` 之后的第一个采样点（10:00 开盘 → 10:02:30），下架再晚一个采样点（最后一根 02:59 → 03:07:30），回测不会比实盘更早知道。

- 可以反复跑：每次把 `backfill` 行整批删掉重写，在一个事务里完成；`live` 行不动。
- 只重建第一次实盘采样（记在 `data.config_dict` 的 `binance_listing:live_since`）之前的历史，之后的归实盘。
- 实盘开始后再重建：实盘第一次采样只在和表里不同时写行，其余合约“实盘当时看到的”就是表在 `live_since` 那一刻的状态。重建的结果在这一刻和它不同的合约，会在 `live_since` 补一行（`source = backfill`）恢复原状态，`live_since` 之后的时间线保持不变。补行会打日志，`--dry-run` 也会列出来。
- `data.exginfo` 里没有 USDT 永续时不重建（分不出 TradFi 合约）。
- 约 2,900 个交易对、5,000 多次权重 2 的请求，经代理约 10 分钟；已用权重过 3000 会等到下一分钟。
- 同一个交易对中途停牌又恢复的空档看不到（只查首末两根 K 线）。
- 同一个币换交易对：新交易对在“实盘确认下架的那次采样”（最后一根 K 线后第二个采样点）之前开盘，就算没断，和实盘一样不写下架。
- 直接运行 `loadhist --dry-run` 只计算并打印，不写入。

## Alpha BSC 名单（`LISTING_MARKET=bsc_alpha`，表 `data.binance_alpha`）

同一个插件另装一个实例，记“哪些 USDT 永续在币安 Alpha 的 BSC 名单上”，替代 aeglos 里定时改写因子文件的
`scripts/n_bscalpha_alphadata_updater.py`。一个实例只记一种名单；Alpha 名单单独一张表，有自己的水位、
`live_since`（`binance_alpha:live_since`）和 backfill 行，Alpha 接口出问题不影响现货那张表，反之亦然。

表结构与上面相同，含义：

| 列 | 含义 |
|---|---|
| `market` | `bsc_alpha` |
| `symbol` | 名单上的 USDT 永续，如 `1000CHEEMSUSDT` |
| `venue_symbol` | 让它上名单的 Alpha 代币的 `alphaId`（如 `ALPHA_1287`；空时用合约地址）。几个代币对上同一个永续时取 listingTime 最早的 |
| `state` | `1` 在名单上，`2` 不在了（代币从接口消失，或永续停止交易）。没有行 = 从没在名单上 |
| `event_time` | 上名单：代币的 Alpha `listingTime`；离开：第一次没采到的采样时刻（历史重建里是永续的 `deliveryDate`） |

名单口径（与原 updater 的 `bscalpha_alphadata` 完全相同）：Alpha 接口 `wallet-direct/buw/wallet/cex/alpha/all/token/list`
里 `chainName == "BSC"`、不是股票代币（`stockState`）、`listingTime` 非空的代币，按名字对到**正在交易的 crypto USDT 永续**
（`data.exginfo` 里 `underlying_type` 为 `COIN` / `INDEX` / 空；TradFi 和 PREMARKET 不算）：先试大写名，再试 `1000` / `1000000` / `1M`
前缀，最后试“名字 + 合约地址末 3 位”。`offline`、`fullyDelisted` 的代币只要还在接口里就仍算在名单上。

实盘采样：与现货同一个 5 分钟网格（`hh:02:30`……），每次拉一次 Alpha 名单（约 170 KB，不计币安 API 权重），与表里每个永续的
最后一行比较：新上名单立刻写；离开要连续两次采样都不在才写。以下情况整次跳过、不推进水位：Alpha 名单拉不到或 `code != 000000`；
一个永续都对不上；原来在名单上的永续里还在的不到 80%；`data.exginfo` 里没有 crypto 永续；采样时刻过去 90 秒还没写完。

历史重建（`sudo duckport loadhist <实例>`，几秒）：

- 今天接口里的每个代币按上面的口径对到今天在交易的永续，写一行 `state = 1`，`event_time` = 上名单时间，`known_at` = 之后的第一个采样点。
  上名单时间默认（`ALPHA_BACKFILL_TIME=id_order`）取 `min(listingTime, 任一 alphaId 编号更大的代币的 listingTime)`：
  alphaId 编号按收录顺序发（688 个代币里相邻倒序只有 83 处），但接口的 listingTime 对一部分代币会被改晚，例如 MYX（ALPHA_171）
  接口写 2025-10-19，编号相邻的代币都在 2025-05 上线，币安 2025-06-18 上线 MYXUSDT 永续的公告里已称它是 Alpha 代币。
  这样估出的时间不早于这个编号发出的时刻，也不晚于接口的 listingTime。`ALPHA_BACKFILL_TIME=listing_time` 直接用接口的值。
  还没到 `listingTime`（预告上线）的代币记在本次重建的采样点上，所以重建完的名单与今天的名单逐个相同。
- 对不上今天在交易的永续的代币，再按同样的顺序去对 fapi `exchangeInfo` 里已停止交易（`SETTLING` 等）的 crypto 永续：
  `listingTime` 早于 `deliveryDate` 的，写 `state = 1`（`listingTime`）和 `state = 2`（`deliveryDate` 之后的第二个采样点，同实盘两次确认）。
  这样已下架的永续在它还在交易、又在名单上的那段时间也在名单上，回测不会只剩活下来的币。
- 看不到的：已经从接口消失的代币、代币第一次出现在接口里的时间（只能用 `listingTime`）。
- 可以反复跑；实盘开始后再跑只重建 `live_since` 之前的历史，规则与现货相同（不同处在 `live_since` 补一行）。

装第二个实例：

```bash
sudo duckport install binance-listing          # 实例名填 binance-alpha，SPOT_QUOTES 留空，PROXY_URL 按本机
echo 'LISTING_MARKET=bsc_alpha' | sudo tee -a /opt/duckport/ingestors/binance-alpha/config.env
sudo duckport loadhist binance-alpha
sudo duckport start binance-alpha
```

## 配置

| 变量 | 默认 | 说明 |
|---|---|---|
| `PROXY_URL` | 空 | HTTP 代理 |
| `LISTING_MARKET` | `spot` | 记哪种名单：`spot`（表 `binance_listing`）或 `bsc_alpha`（表 `binance_alpha`） |
| `ALPHA_API_URL` | 币安 Alpha 名单接口 | 仅 `bsc_alpha` 用 |
| `ALPHA_BACKFILL_TIME` | `id_order` | 历史重建的上名单时间：`id_order` 或 `listing_time`（见上） |
| `SPOT_QUOTES` | 空 | 算“有现货”的计价资产，逗号分隔；空 = 任意 |
| `SAMPLE_OFFSET_SECONDS` | `150` | 采样点相对 5 分钟整点的偏移，1–209：采样最多晚 90 秒写完，这段时间不能跨过 5 分钟收盘 |
| `WATERMARK_MAX_LAG_SECONDS` | `900` | 水位超时阈值 |

## 开发

```bash
PYTHONPATH=. python -m pytest tests
```

测试用进程内的 DuckDB 执行真实的写入 SQL，不连 duckport-server，也不访问币安。
