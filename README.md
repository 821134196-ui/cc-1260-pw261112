# pointwise-delivery-chain

一个**零运行时依赖**的本地 HTTP 中间件链演示（Node.js ≥ 20，ESM；在 Node v24.22.2 上开发验证）。

它把题目中的四个硬要求做成了可运行、可断言的真实 loopback 系统：

1. **前置中间件读请求体首段（路由帧）判定路由**——帧是请求体最前面的一小段文本协议，只读帧、不读整段 body；
2. **后置中间件两种投递策略**——`stream`：把帧之后已读出的残余字节与未读实时流拼接，继续流式转给后端；`spool`：先把完整 payload 流式落临时文件，再从文件重读整段投递（可重放）；
3. **大体积输入不整段进内存**——分块（64 KiB）流转、spool 落盘、`write()` 返回 false 时等 `drain`，背压沿 客户端 → 代理 → 后端 逐跳传播；验证用 32 MiB 载荷测得 RSS 峰值增量仅约 6–15 MiB；
4. **已送出字节后故障不得随意重试**——以 `Expect: 100-continue` 精确划分“0 字节边界”，重试策略输出稳定的**原因码 + 中文说明 + 已发送字节数**；另附**可中止发送的客户端**（外部 `AbortSignal` 与 `--abort-after` 字节阈值）和**两个行为不同的后端**（慢速回声 / 故障注入）。

验证脚本在同一进程内拉起真实 TCP 服务（端口 0），共 **56 项断言，连续多轮全部通过**。

---

## 1. 架构与数据流

```
                         本机进程（scripts/verify.mjs 或 bin/serve.js）
┌──────────────┐   POST + MCHAIN-FRAME/1 首段      ┌─────────────────────────────────────────────┐
│  客户端       │ ───────────────────────────────▶ │  http 代理链 (src/server.js, node:http)      │
│ src/client.js │   frame + payload 分块 + 背压     │                                              │
│ 可中止/可计时  │ ◀─────────────────────────────── │  Chain:                                      │
└──────┬───────┘        响应 / 502 结构化原因        │   ① peekRouting  前置：readFrame 读首段 → 路由 │
       │ AbortSignal / abortAfterBytes              │   ② deliveryRouter 后置分派：                 │
       │                                            │        ├─ stream → passthroughStreamPost      │
       │                                            │        │     remainder + ctx.req 实时流 → 上游       │
       │                                            │        └─ spool  → spoolReplayPost           │
       │                                            │             pipeline → 临时文件 → 每尝试新读流  │
       │                                            │  forwarder：100-continue 边界 + 重试决策       │
       │                                            └───────┬──────────────────────┬──────────────┘
       │                                                    │ POST（带 Expect）     │ POST
       │                                            ┌───────▼────────┐   ┌──────────▼──────────┐
       │                                            │ echo 后端 :9101 │   │ flaky 后端 :9102     │
       │                                            │ 原样流式回显     │   │ ok / fail-once-503   │
       │                                            │ Pacer 定速慢消费 │   │ reset-after-bytes:N  │
       │                                            │ sha256 回执      │   │ （早 503 / 读 N 字节RST）│
       │                                            └────────────────┘   └──────────────────────┘
       │  管理端点（代理自身）：GET /__health、/__admin/metrics、/__admin/spool
       └─ 验证脚本直接读取 metrics / 后端 stats / spool 目录 / RSS 采样做断言
```

- 代理、两个后端都是**真实的 `node:http` 服务器 + 真实 loopback TCP**，不是函数级 mock；
- `scripts/verify.mjs` 用端口 `0`（OS 分配）在进程内装配整套系统；`bin/serve.js` 用固定端口启动独立进程，可用 `bin/client.js` 打真实请求。

## 2. 路由帧协议（请求体首段）

请求体由“路由帧 + 原始 payload”拼接而成，帧是纯文本、以 `\n\n` 结尾，最大 8192 字节：

```
MCHAIN-FRAME/1\n
X-Route: echo | flaky\n
X-Mode: stream | spool        # 可省略，由路由默认值决定（echo=stream, flaky=spool）\n
X-Scenario: ok | fail-once-503 | reset-after-bytes:<N>\n
X-Slow-Ms: <毫秒>             # 仅 echo：每 16KiB 块（或 X-Slow-Block 指定）的延迟\n
X-Slow-Block: <字节>\n
\n
<payload 原始字节……>
```

`src/protocol.js` 的 `readFrame(stream)` 用 paused 模式 `stream.read()` 累积到 `\n\n`：

- 帧与 payload 可能落在同一个 TCP chunk 里——分隔符之后的 `remainder` 字节会被原样保留，投递时作为 payload 的第一块补发，**首段之后一个字节都不丢、不改**；
- 帧超长 / 魔数错误 → `FrameError`，前置模块回 `400 bad_routing_frame`；
- 未知路由 → `404 unknown_route`（带已知路由列表），且**不向任何后端发请求**（验证用后端请求计数证明）。

代理消费帧后会重写 `Content-Length` 为纯 payload 长度，并通过 `X-MChain-*` 头把路由/模式/场景/慢参数传给后端。

## 3. 两种后置投递模式

### 3.1 `stream`：未读部分继续流给下游（不落盘）

`src/middleware/passthrough.js` 构造一次性异步源：

```js
async function* payloadSource() {
  if (ctx.remainder?.length) yield ctx.remainder; // readFrame 同 chunk 带出的尾部
  for await (const chunk of ctx.req) yield chunk; // socket 上的实时剩余流
}
```

该源直接进入 `forwarder` 的背压泵写向上游。全程内存中只有当前块；客户端断开时 `ctx.abortController` 联动销毁上游请求，中间件把该路径记为 `clientAborts` 并安静返回（响应已无法写回），不会让 Node 的 `Error: aborted`(ECONNRESET) 逃逸成链上异常。

### 3.2 `spool`：先整段落盘，再重新读取整段

`src/middleware/spool-replay.js`：

1. `pipeline(source, 计数 Transform, spool.writeStream, { signal })` 把完整 payload 流式写入 `.run/spool*/mchain-spool-<pid>-<rand>.tmp`（`wx` 独占创建）；计数 Transform 统计落盘字节；
2. 落盘完成后调用 `forwardWithRetry({ mode:'spool', openBody: () => spool.createReadStream() })`——**每次上游尝试都打开一个全新读流，从文件头重读整段**；
3. `finally` 中无论成功、上游失败还是客户端在 spool 阶段中止，都 `cleanup()`（destroy + unlink，`ENOENT` 视为已回收）并递增 `filesRemoved`。

验证用 10 ms 轮询的 `SpoolWatcher` 证明传输期间文件确实出现且增长（4 MiB 场景峰值 > 1 MiB；128 MiB 中止场景观察到峰值 24.7 MiB、阈值 > 8 MiB），结束后 `waitForSpoolEmpty` 确认目录清空。

## 4. 背压与内存边界

背压在三个位置显式处理，任一 `write()` 返回 `false` 都等待对应流的 `'drain'`（并以 `'error'/'close'` 竞速，避免对端关闭时永久挂起）：

- **客户端 → 代理**：`src/client.js` 发送泵；
- **代理 → 后端**：`src/forwarder.js` 的 `pumpBody`，记录 `state.drainWaits / pumpMs` 并汇总到 `metrics.counts.drainWaits` 与 `metrics.lastPump`；
- **后端内部**：echo 的 `Pacer extends Transform` 按固定块定速，`_transform` 的回调在当前块批次 pacing 完成后才调用，从而把慢速消费反压到请求读取；响应侧 `push()` 返回 false 时等 Transform `'drain'`，并统计 `pushBlocked/drainWaits`。

实测（`node scripts/verify.mjs` 场景 4，32 MiB、`slowMs=1, slowBlock=16384`，种子 404）：

| 证据 | 实测值 |
|---|---|
| 回显字节数 / sha256 | 33,554,432 B，与发送 payload 完全一致 |
| 客户端 `drainWaits` | **512**（512 个 64 KiB 块每次写入都遭遇背压） |
| 代理→上游泵 `drainWaits / pumpMs` | **511 / ≈1770–1800 ms** |
| echo Pacer 定速块 / 累计 pacing | **2048 块 / 2048 ms**（精确等于 32 MiB ÷ 16 KiB × 1 ms） |
| 端到端 wall | ≈ 2.4 s（≥ 断言 1800 ms） |
| 验证进程 RSS 峰值增量 | **5.9–15.1 MiB**（断言 < 64 MiB；基线约 106 MiB 为 Node 运行时） |
| stream 路径 spool 文件 | 0 个 |

## 5. 重试纪律与原因码

### 5.1 精确的“零字节边界”

代理对所有上游请求统一带 `Expect: 100-continue`，并 `flushHeaders()` 后等上游 `'continue'` 才启动 body 泵（另有 100 ms 兜底，防止不回 100 的对端挂死）。

flaky 后端的 `fail-once-503` 场景在 `server.on('checkContinue')` 中识别“第一次调用”，**不调用 `writeContinue()`，直接回 503**（带 `X-MChain-Retryable: 1`）。因此代理侧 `state.bodyBytesSent === 0` 是可证明的：后端一个 body 字节都没读。验证断言该场景后端 `calls[0] = { outcome:'early-503', bytesRead:0 }`。

### 5.2 决策表（`src/forwarder.js` 的纯函数 `decideRetry`）

| 原因码 | 触发条件 | 是否自动重试 | 含义与处置 |
|---|---|---|---|
| `RETRYABLE_PRE_BODY_FAILURE` | `bodyBytesSent===0` 且 `mode==='spool'`（连接/头/100 阶段失败，或早期可重试 5xx） | **是**（预算内，默认最多 2 次尝试） | 完整 payload 已在临时文件，可从文件头重读；重试不重复发送已处理数据。决策流水 phase=`transport-error` 或 `early-response` |
| `PARTIAL_BODY_FORWARDED_STREAM_UNREWINDABLE` | stream 模式且已发出 ≥1 字节后故障 | **否** | 实时流被消费后无法倒带；后端可能已处理部分字节，重试会重复投递 |
| `PARTIAL_BODY_FORWARDED_SPOOL_REPLAY_UNSAFE` | spool 模式且已发出 ≥1 字节后故障 | **否** | 文件虽可重读，但后端可能已读取/产生副作用；缺少幂等键时重试有重复处理风险，需调用方/人工按后端状态决定 |
| `LIVE_STREAM_NOT_REPLAYABLE` | stream 模式在零字节阶段就失败 | **否** | 代理侧没有完整可重建的请求体 |
| `RETRY_BUDGET_EXHAUSTED` | 已达 `maxAttempts` | **否** | 重试预算用完 |

每次拒绝/允许都写入 `metrics.decisions`（环形 200 条，含 phase、route、mode、attempt、retry、code、中文 reason、`bytesForwarded`、errorCode），并由 `sendDeliveryFailure` 原样透传给客户端：

```json
{
  "ok": false,
  "error": "upstream_delivery_failed",
  "retryable": false,
  "reasonCode": "PARTIAL_BODY_FORWARDED_STREAM_UNREWINDABLE",
  "reason": "故障发生时已向上游转发 196394 字节（错误：ECONNRESET）。stream 投递使用的是来自客户端的实时流，路由帧之后的字节被消费后无法倒带重放；且后端可能已经处理了已送达的字节，自动重试会造成重复投递，因此策略禁止重试。",
  "attempts": 1,
  "bytesForwarded": 196394,
  "upstreamError": "ECONNRESET",
  "requestId": "5ff1494d76e5"
}
```

实测的两个“已发字节后 RST”场景（flaky `reset-after-bytes:131072`，后端读够 128 KiB 后 `socket.resetAndDestroy()` 发 RST）：

- **stream / 8 MiB payload**：客户端收到 502，码 `PARTIAL_BODY_FORWARDED_STREAM_UNREWINDABLE`，`bytesForwarded≈196394`（TCP/泵缓冲使代理计入的字节略多于后端读取阈值），`attempts=1`，决策流水同码同字节数，无 spool 文件；
- **spool / 4 MiB payload**：码 `PARTIAL_BODY_FORWARDED_SPOOL_REPLAY_UNSAFE`，`bytesForwarded=131072`、`attempts=1`，502 正常到达，临时文件在失败后回收；
- **零字节早期 503 / spool / 2 MiB**：自动重试成功，最终 200 且 sha256 与原 payload 一致；后端调用记录恰为两次（第一次 0 字节 early-503，第二次完整 2 MiB ok），`metrics.counts.retries=1`。

## 6. 可中止发送的客户端（`src/client.js` + `bin/client.js`）

- `sendRequest(opts)` 支持 `payload` 为 `Buffer`、`{ size, chunks() }`（验证用确定性 PRNG 生成器，边生成边哈希）或任意异步可迭代对象；
- **字节阈值中止** `abortAfterBytes`：发送量达到阈值时，在写越界块之前 `abort()` 内部控制器并 `req.destroy(ClientAbortError)`；
- **外部信号** `signal: AbortSignal`：联动到同一内部控制器（已 abort 的信号立即失败）；
- 中止分类做了双重保险：用 `abortPromise` 与响应竞速，并以 `userAborted` 标志在所有 catch 路径归一化——即使 Node 的 `Socket.socketCloseListener` 合成出原始 `Error: aborted`（`code:'ECONNRESET'`），调用方拿到的也永远是 `ClientAbortError`（`name='ClientAbortError', code='CLIENT_ABORTED'`），消息带精确字节数；
- 响应头先到、响应体完整读完后，若上传泵仍在跑（典型：代理已回终态 502 而客户端还有剩余 body），客户端主动销毁请求连接并吸收泵错误，不再把剩余字节灌进已放弃读取的连接（CLI reset 场景因此从修复前的 ~11 s 收尾降到 **24 ms**）；
- 返回 `timing: { uploadMs, totalMs, drainWaits }`，`onResponse` 可流式消费响应（背压场景用它边收边算 sha256，不在验证进程缓存 32 MiB 回显）。

CLI 退出码约定：`0` 成功；`2` 收到 5xx（含带原因码的预期故障）；`3` 客户端中止；`1` 其他错误。`--json` 输出结构化结果。

## 7. 两个后端

- **echo（`src/backends/echo-backend.js`，默认 127.0.0.1:9101）**：任意 POST 原样流式回显，增量 sha256 + 字节统计；`x-mchain-slow-ms / x-mchain-slow-block` 驱动 `Pacer` 定速慢消费制造背压；`GET /__stats` 返回累计/最近请求记录（含 blocks、pacedMs、drainWaits 等），`GET /__health` 健康检查。
- **flaky（`src/backends/flaky-backend.js`，默认 127.0.0.1:9102）**，由 `x-mchain-scenario` 驱动：
  - `ok`：读完整个 body，回 `{ ok, bytes, sha256 }` 回执；
  - `fail-once-503`：该场景**第一次**请求在读 body 前回 503 + `x-mchain-retryable:1`（经 `checkContinue` 不发 100，保证 0 字节），第二次起正常；
  - `reset-after-bytes:<N>`：用 `req.read()` 精确读 N 字节（同时哈希）后 `req.socket.resetAndDestroy()` 直接发 TCP RST，不发任何 HTTP 响应，模拟“字节已送达后故障”；
  - `GET /__stats`、`GET /__health`。

## 8. 运行方式

要求 Node.js ≥ 20（无任何依赖，无需 `npm install`）。

```bash
# 1) 一键端到端验证（进程内拉起全部服务，56 项断言；退出码 0/1）
npm run verify
# 或：node scripts/verify.mjs

# 2) 启动独立进程的整套服务（代理 8080 / echo 9101 / flaky 9102）
npm run serve
# 可选：node bin/serve.js --proxy-port 8080 --echo-port 9101 --flaky-port 9102 \
#                     --spool-dir ./.run/spool
# 端口也可用环境变量 PROXY_PORT / ECHO_PORT / FLAKY_PORT / SPOOL_DIR

# 3) 另开终端跑客户端演示
node bin/client.js --route echo --bytes 1048576                      # 普通流式回声 + 哈希校验
node bin/client.js --route echo --bytes 4194304 --slow-ms 1          # 慢速后端 → 背压
node bin/client.js --route flaky --mode spool --scenario fail-once-503 --bytes 2097152
node bin/client.js --route flaky --mode stream --scenario reset-after-bytes:131072 --bytes 8388608
node bin/client.js --route echo --bytes 67108864 --abort-after 8388608   # 发 8MiB 后中止
node bin/client.js --route flaky --mode spool --scenario ok --bytes 16777216 --json

# 4) 管理/观测端点
curl -s http://127.0.0.1:8080/__health
curl -s http://127.0.0.1:8080/__admin/metrics | less
curl -s http://127.0.0.1:8080/__admin/spool
curl -s http://127.0.0.1:9101/__stats
curl -s http://127.0.0.1:9102/__stats
```

`.run/` 是运行期产物目录（spool 临时文件、验证目录 `.run/spool-verify`），已加入 `.gitignore`；所有临时文件在请求结束/中止/失败后都会被删除。

## 9. 验证矩阵（`scripts/verify.mjs`，最近一轮实测）

`node scripts/verify.mjs` 输出 `验证结果：56 通过 / 0 失败 / 共 56 项`（连续多轮稳定；全套约 33 s，主要耗时为 32 MiB 定速背压 ~2.4 s 与 128 MiB spool 中止用例）。

| 分组 | 覆盖点 | 关键断言/实测 |
|---|---|---|
| 启动 | 健康检查 | `/__health` 200 |
| 分流 | 未知路由 | 404 `UNKNOWN_ROUTE` + 中文原因；echo/flaky 计数零增量；无 spool 文件（4 项） |
| 分流 | echo/stream 512 KiB | 200、回显长度与 sha256 一致、后端统计一致、`routedEcho/streamRequests` 计数、无临时文件（5 项） |
| 临时文件 | flaky/spool/ok 4 MiB + Watcher | 200 回执哈希一致；Watcher 见到文件且峰值 > 1 MiB；spool 创建/完成/字节计数；目录清空；`filesRemoved≥1`（7 项） |
| 流式背压 | 32 MiB 慢速 echo | 全链路哈希一致；客户端 512 次 drain；代理 511 次 drain / pump≈1.8 s；后端 2048 块 ×1 ms pacing；wall≥1.8 s；RSS 增量 < 64 MiB（实测 6–15 MiB）；后端哈希一致；无 spool（8 项） |
| 中止发送 | stream 8 MiB 阈值 / 外部 signal / 中止后健康 | 抛 `ClientAbortError`（消息含精确字节数）；代理 `clientAborts` 增量；无残留；预 abort 的 signal 立即失败；随后 128 B 小请求 200（5 项） |
| 临时文件 | spool 阶段 128 MiB、32 MiB 中止 | 客户端中止错误；Watcher 见文件且峰值 > 8 MiB（实测 24.7 MiB）；8 s 内目录清空；`abortDuringSpool` 计数（4 项） |
| 自动重试 | fail-once-503 + spool 2 MiB | 最终 200 哈希一致；`retries+1`；决策 `RETRYABLE_PRE_BODY_FAILURE` 且原因含“临时文件”；后端恰 2 次调用（0 字节早 503 + 完整 ok）；文件回收（7 项） |
| 拒绝重试 | stream + reset-after-bytes:131072 | 502 JSON；码 `PARTIAL_BODY_FORWARDED_STREAM_UNREWINDABLE`；字节数 ≥131072（实测 196394）；文案含“重放/禁止重试”；`attempts=1`、`retryable=false`；后端 RST 记录；决策流水同码；无 spool（9 项） |
| 拒绝重试 | spool + reset-after-bytes:131072 | 502；码 `PARTIAL_BODY_FORWARDED_SPOOL_REPLAY_UNSAFE`；文案含“幂等”；字节=131072、attempts=1；文件回收（4 项） |
| 可观测 | 管理端点 | `/__admin/metrics` 计数+决策流水；`/__admin/spool` 为空（2 项） |

进程级 CLI 冒烟（独立 `bin/serve.js`）同样全部通过：echo 256 KiB 哈希 ✅；fail-once-503 重试 86 ms 哈希 ✅；reset 路径 24 ms 返回带原因码的 502（退出码 2）；64 MiB@8 MiB 中止 55 ms 得到 `CLIENT_ABORTED`（退出码 3）；4 MiB 慢速演示 326 ms 哈希 ✅；`/__admin/metrics` 与 `/__admin/spool` 数据正确、磁盘无残留；服务日志无未处理异常。

## 10. 目录结构

```
bin/serve.js                 独立进程入口（代理 + 两后端，端口/目录可配，SIGINT/SIGTERM 优雅关闭）
bin/client.js               命令行客户端（参数解析、进度、哈希校验、退出码）
scripts/verify.mjs          56 项端到端验证 harness（SpoolWatcher / RssSampler / 断言汇总）
src/
  protocol.js               路由帧编解码 + readFrame（保留分隔符后 remainder）
  chain.js                  极简中间件链（use / run，ctx + next）
  server.js                 代理 HTTP 服务装配 + 管理端点 + 链级兜底
  client.js                 可中止发送客户端（背压、竞速归一化、drain 统计）
  forwarder.js              上游尝试、100-continue 泵、背压、decideRetry 策略与决策记录
  spool.js                  临时文件句柄（计数/背压写/全新读流/清理/目录巡检）
  payload.js                确定性 PRNG 大 payload 生成器 + 增量 sha256（摘要缓存）
  metrics.js                Metrics 计数/决策流水/快照 + silent/console logger
  util.js                   sleep / waitFor / rmrf
  middleware/
    peek-router.js          前置：读帧、校验、路由、模式/场景决策、计数
    passthrough.js          后置 A：stream 透传 + 中止记账与异常 containment
    spool-replay.js         后置 B：落盘 + 重放 + finally 回收
    deliver.js              Context、上游头整理、响应中继、结构化失败响应
  backends/
    echo-backend.js         慢速可测回声后端（Pacer + 统计）
    flaky-backend.js        故障注入后端（早 503 / 读 N 字节 RST / 正常回执）
```

## 11. 设计边界与已知取舍

- 这是**本地验证型**系统：绑定 `127.0.0.1`，无鉴权、无 TLS、无生产级连接池（上游统一 `Connection: close`，每请求新连接，使重试/重置语义清晰）；
- 重试策略是**保守且可审计**的：只有“零字节 + 可回放（spool）”才自动重试；任何部分投递后的故障都把决策权交还调用方，并给出机器可读原因码；
- 原因码是稳定契约（`src/forwarder.js` 的 `ReasonCode`），验证脚本与 CLI 都按码断言；中文 `reason` 面向人，`reasonCode/bytesForwarded/upstreamError/attempts` 面向程序；
- 大 body 的内存占用受块大小与各流 HWM 约束，spool 目录所在磁盘需有足够空间；验证默认把 spool 放在仓库 `.run/spool-verify`（已 gitignore），也可用 `--spool-dir` 指到 tmpfs。
