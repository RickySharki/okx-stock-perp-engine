# Trade for Free

一套纯 Go 的 OKX 股票类永续公开行情引擎。它负责把实时行情、盘口、未平仓量、资金费率、爆仓抽样、现货报价、新闻和宏观广度落进本地 SQLite WAL，命令行输出默认是 JSON，方便脚本和 Agent 直接接。

这里没有交易执行器，也没有账户凭证或交易决策预设。规则怎么写，Webhook 发到哪里，都由使用者自己的配置决定。

## v0.3.0 更新

从空目录启动时，旧版会把所有公开 REST 请求都拦下来，日志里能看到 `unsupported public resource`。这版修好了合约池拉取和历史 K 线预热，接通了低频数据采集，也给空闲的 WebSocket 加了心跳。启动失败会报告具体子系统，初始化事务失败会回滚。

**升级前先检查旧队列。** 旧版只记路由名，无法确认当时的接收地址。请先用旧程序查看 `events --pending`，核对接收端并处理需要保留的投递。停止旧进程，在本机备份数据目录，再用新程序启动。首次启动会把缺少目标身份的待发记录标为 `disabled`，事件原文保留在本地。回退旧版时请恢复升级前的备份，避免旧程序把新队列发往同名路由。

`rule test` 和 `rule add` 都接受 `-s`。测试表达式不会写配置。两个终端同时修改规则或路由时，CLI 会按顺序完成读写。第 65 条规则和第 33 条路由会被拒绝，原文件保持可读。`events --pending` 对每个事件只输出一行。

## v0.2.0 更新

- 全池规则触发时，Webhook 直接携带实际合约、触发时间、事件 ID 和条件涉及的当前 K 线。`rule test` 也会返回 `candles`，可先核对周期和收盘状态。
- 二十档盘口 WebSocket 的断线提示区分 DNS、TLS、超时、连接重置和关闭码。Webhook 请求失败时，日志和重试记录不再写入含有路由地址的底层错误。
- 沿用现有 SQLite 表、规则和路由配置。升级时保留原来的 `TFF_DATA_DIR`，停掉旧进程再切换程序。严格校验 JSON 的接收端需要允许新增字段。

## 先跑起来

需要 Go 1.25 或更新版本。支持 macOS 和 Linux，文件锁依赖 `flock`。原生 Windows 暂不支持，可在 WSL 的 Linux 文件系统中运行。仓库根目录执行下面几行就行。

```sh
export PATH="/opt/homebrew/bin:/usr/local/go/bin:$HOME/go/bin:$PATH"
cd go
go test ./...
go build -o ../tff ./cmd/tff
cd ..
TFF_DATA_DIR=.tff ./tff daemon
```

守护进程只访问 OKX 公开 API 和公开资讯源，不需要 API Key。运行数据默认放在 `.tff/`，也可以把 `TFF_DATA_DIR` 指到别的本地目录。

`./tff daemon --init-only` 会离线初始化或升级数据库，随后退出。`./tff daemon --duration 2m` 可以限时试跑。首次启动要等合约池和 K 线预热完成，`patrol` 里的 `fresh` 可用来判断各路行情有没有跟上。示例里的 `AAPL` 需在当前活跃池中才有实时盘口，实际测试时可从 `top` 选取。

另开一个终端看状态。

```sh
TFF_DATA_DIR=.tff ./tff patrol
TFF_DATA_DIR=.tff ./tff top -n 20
TFF_DATA_DIR=.tff ./tff movers -n 10
TFF_DATA_DIR=.tff ./tff market -s AAPL -b 15m -n 24
TFF_DATA_DIR=.tff ./tff depth -s AAPL
TFF_DATA_DIR=.tff ./tff intel -s AAPL
TFF_DATA_DIR=.tff ./tff news -n 20
TFF_DATA_DIR=.tff ./tff macro
```

合约简称会自动补成 `-USDT-SWAP`。股票类永续池由 OKX `public/instruments` 和 `market/tickers` 动态刷新，程序不会把某几只标的写死成默认交易池。

## 行情怎么进库

`daemon` 会轮换股票类 USDT 永续池，独立维护报价、五档、增量二十档、逐笔成交、OI、标记价、资金费率、K 线、指数、价格限制和爆仓抽样。盘口按交易所序号合并，断序就重订。数据写入 SQLite WAL，连接状态和本地接收时间也会保留。

慢速补充数据包括公开 REST 资源、现货价格、公司行动、资金费率历史、溢价和新闻。外部资讯源限流时可能缺数据。订阅确认期间最多缓存 2,048 帧、16 MiB，超过任一限制就断开重订。盘口断序或损坏后会等待新快照，过期盘口不会用于 `depth` 输出。

## 自定义规则和 Webhook

规则文件和路由文件都在 `TFF_DATA_DIR` 里，由 CLI 加锁并原子替换。只在文件内容变化时重新编译规则。运行期间遇到损坏的规则文件会报告错误，并沿用上次有效规则。删除文件或 `rule clear` 会清空规则。表达式支持价格、标记价、指数、基差、盘口金额、OI、CVD、资金费率、成交量、K 线、EMA、SMA、RSI、ATR、BOLL、VWAP、相对变化和资讯热度。

先测试表达式。

```sh
TFF_DATA_DIR=.tff ./tff rule test \
  -s AAPL \
  --expr 'last > ema("15m", 20) && vol_ratio("15m", 5) > 0'
```

再写一条边沿触发规则。

```sh
TFF_DATA_DIR=.tff ./tff rule add \
  --id price-watch \
  -s AAPL \
  --expr 'last > ema("15m", 20)' \
  --rearm 'last < ema("15m", 20)' \
  --priority high \
  --cooldown 300 \
  --note '公开行情条件'
```

查看、停用和删除规则。

```sh
TFF_DATA_DIR=.tff ./tff rule list
TFF_DATA_DIR=.tff ./tff rule disable --id price-watch
TFF_DATA_DIR=.tff ./tff rule enable --id price-watch
TFF_DATA_DIR=.tff ./tff rule del --id price-watch
```

Webhook 路由由使用者自己添加。URL 和签名密钥只会写进本地运行目录，CLI 列表会主动隐藏密钥。

```sh
TFF_DATA_DIR=.tff ./tff webhook add \
  --id alerts \
  --url https://example.invalid/endpoint \
  --secret change-me-locally
TFF_DATA_DIR=.tff ./tff webhook status
TFF_DATA_DIR=.tff ./tff webhook list
```

### 接收端如何识别事件

同一条 `POOL` 规则可能同时触发多个合约。读取 `symbol` 识别实际合约，使用 `event_id` 去重。`observed_ms` 是规则判定时的 Unix 毫秒时间戳。`candles` 按周期展示当前快照，`Closed` 为 `false` 表示该根仍在变化。快照只包含条件求值时有可用数据的显式周期，可能为空。对于引用前一根 K 线或指标的条件，实际参与比较的数值以 `values` 为准。

新事件会在原有 JSON 字段之外加入以下字段（示意节选）。

```json
{
  "event_id": "example-event-id",
  "kind": "CUSTOM_RULE",
  "symbol": "AAPL-USDT-SWAP",
  "observed_ms": 1800000001234,
  "candles": {
    "1m": {"TS": 1800000000000, "Open": 100, "High": 102, "Low": 99, "Close": 101, "Volume": 520, "Closed": false}
  }
}
```

重试复用原始消息体和 `X-TFF-Event-ID`。签名仅覆盖原始消息体，验签后优先使用消息体内的 ID。接收端可能在确认写回前收到重复请求，应按事件 ID 去重。请用 CLI 增删路由，删除后重建同名路由会取得新身份。修改 URL 也会使原队列失效。请求不跟随 HTTP 重定向。

每个路由只允许一个请求在途，最多同时处理 32 路。单次请求最多 10 秒，失败后等待 1 到 60 秒再试。每路最多积压 4,096 条，满后该路新投递记为 `overflow`，其他路由正常入队。`patrol` 的 `webhooks` 字段显示待发量、正在重试的数量、最长逾期毫秒数以及累计停发和溢出数。队列上限只约束待发量，历史事件仍会占用磁盘。

触发事件会写入本地 `events` 表，再由投递器异步 POST。失败会指数退避，成功后标记为 `sent`。消息体是 JSON，签名头是 `X-TFF-Signature`，算法是 HMAC-SHA256。接收方可以在自己的服务里按这个规则验签。

## Agent-First CLI

`schema` 返回命令、动作、参数和部分示例。每个命令的 `--help` 也返回同样的机器可读定义。`market` 默认读取 24 根 K 线，`journal` 默认读取 50 条。仅接受相应命令声明的选项，`samples --resource` 输出 JSON。

```sh
TFF_DATA_DIR=.tff ./tff schema
TFF_DATA_DIR=.tff ./tff market --help
TFF_DATA_DIR=.tff ./tff events --pending
TFF_DATA_DIR=.tff ./tff rule list
```

查询命令输出一行 JSON。事件列表按 NDJSON 输出，错误统一写到 stderr，字段包含 `ok`、`error`、`code`、`suggestions` 和 `usage`。

## 配置

复制 `.env.example` 只是为了方便管理本地环境变量。程序也可以直接读取 shell 环境，不会读取或生成仓库里的 `.env`。

`TFF_DATA_DIR` 控制 SQLite、规则和 Webhook 路由的目录。`TFF_HTTP_PROXY` 是可选的 HTTP 代理。`TFF_SEC_USER_AGENT` 用于给 SEC 请求设置联系信息，生产环境请换成自己的项目名和可接收邮件地址。

## 目录

`go/internal/live` 放 OKX 公开行情和 SQLite 写入逻辑。`go/internal/contextfeed` 放现货和资讯源。`go/internal/catalyst` 负责事件去重和延迟记录。`go/internal/rules` 是纯 Go 表达式解析器。`go/internal/events` 负责规则状态、事件记录和 Webhook 投递。

## 验证和兼容性

命令冒烟测试需要 Python 3。测试脚本在临时目录建库，直接运行本页的查询、规则和 Webhook 示例。GitHub Actions 在 macOS 和 Linux 上执行竞态检查、基准测试和命令验证。每周、手动运行或推送版本标签时还会跑长回放和重复故障测试。推送 `v*` 标签并通过双平台检查后，工作流发布源码版本。

补丁版本尽量保留 CLI 选项和已有 JSON 字段，接收端应允许新增字段。涉及升级步骤的变化会写在版本说明里。仓库目前没有附带开源许可证，作者尚未声明额外的使用和再分发授权。

```sh
bash scripts/test-cli.sh
cd go
go vet ./...
go test -race ./...
TFF_REPLAY_LONG=1 go test -count=1 -run '^TestReplayLong$' ./internal/live
```
