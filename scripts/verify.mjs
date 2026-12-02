#!/usr/bin/env node
// 端到端验证：在同一进程内启动真实的 loopback HTTP 服务（代理链 + 两种后端），
// 用 src/client.js 的可中止客户端打真实 TCP 请求，验证：
//   1) 首段路由分流（echo / flaky / 未知路由不触达后端）
//   2) 流式背压（慢速后端 + 32MiB，客户端发送被逐跳拖慢、内存不整段膨胀、哈希完整）
//   3) 临时文件回收（spool 中观察到落盘增长；成功 / 失败 / 中止后目录清空）
//   4) 重试边界（零字节早期 503 + spool -> 自动重试成功；已发字节后 reset -> 拒绝并给出具体原因码）
//   5) 客户端中止发送（字节阈值中止 + 外部 AbortSignal）与中止后的服务健康
//
// 退出码：全部通过 0，否则 1。

import crypto from 'node:crypto';
import { rm, readdir, stat } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { createProxyServer } from '../src/server.js';
import { createEchoBackend } from '../src/backends/echo-backend.js';
import { createFlakyBackend } from '../src/backends/flaky-backend.js';
import { sendRequest, ClientAbortError } from '../src/client.js';
import { makePayload } from '../src/payload.js';
import { listSpoolFiles, waitForSpoolEmpty } from '../src/spool.js';
import { silentLogger } from '../src/metrics.js';
import { sleep, waitFor } from '../src/util.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const SPOOL_DIR = path.join(ROOT, '.run', 'spool-verify');

const results = [];
function check(group, name, cond, detail = '') {
  results.push({ group, name, ok: Boolean(cond), detail: String(detail ?? '') });
  const icon = cond ? '✅ PASS' : '❌ FAIL';
  console.log(`${icon}  [${group}] ${name}${detail ? `\n           └─ ${detail}` : ''}`);
}

/** 高频轮询 spool 目录，记录是否出现过文件及最大尺寸。 */
class SpoolWatcher {
  constructor(dir) {
    this.dir = dir;
    this.timer = null;
    this.saw = false;
    this.maxSize = 0;
    this.seenNames = new Set();
  }
  start() {
    this.timer = setInterval(async () => {
      try {
        const names = await readdir(this.dir);
        for (const name of names) {
          if (!name.startsWith('mchain-spool-')) continue;
          this.saw = true;
          this.seenNames.add(name);
          try {
            const st = await stat(path.join(this.dir, name));
            if (st.size > this.maxSize) this.maxSize = st.size;
          } catch {
            // 文件可能正在删除
          }
        }
      } catch {
        // 目录尚未创建
      }
    }, 10);
    this.timer.unref?.();
  }
  stop() {
    if (this.timer) clearInterval(this.timer);
  }
}

/** 采样进程 RSS，返回相对前几个样本基线的峰值增量。 */
class RssSampler {
  constructor(intervalMs = 25) {
    this.samples = [];
    this.timer = setInterval(() => this.samples.push(process.memoryUsage().rss), intervalMs);
    this.timer.unref?.();
  }
  stop() {
    clearInterval(this.timer);
    const head = this.samples.slice(0, 4);
    const base = head.length ? head.reduce((a, b) => a + b, 0) / head.length : process.memoryUsage().rss;
    const peak = this.samples.length ? Math.max(...this.samples) : base;
    return { delta: peak - base, peak, base, samples: this.samples.length };
  }
}

const MiB = 1024 * 1024;
const sha256Hex = (buf) => crypto.createHash('sha256').update(buf).digest('hex');

async function main() {
  console.log('');
  console.log('============================================================');
  console.log(' pointwise-delivery 本地 HTTP 中间件链 — 端到端验证');
  console.log('============================================================');
  console.log(` spool 目录: ${SPOOL_DIR}`);
  console.log('');

  await rm(SPOOL_DIR, { recursive: true, force: true });

  // ---- 启动真实服务（端口 0 由 OS 分配，避免冲突）----
  const echo = await createEchoBackend();
  const flaky = await createFlakyBackend();
  const proxy = await createProxyServer({
    spoolDir: SPOOL_DIR,
    echoUrl: echo.url,
    flakyUrl: flaky.url,
    logger: silentLogger,
  });
  const BASE = proxy.url;
  console.log(` 代理链: ${BASE}`);
  console.log(` echo 后端: ${echo.url}`);
  console.log(` flaky 后端: ${flaky.url}`);
  console.log('');

  const stopAll = async () => {
    await Promise.allSettled([proxy.close(), echo.close(), flaky.close()]);
  };

  try {
    // ============ 0. 健康检查 ============
    {
      const res = await fetch(`${BASE}/__health`);
      const json = await res.json();
      check('启动', '代理 /__health 正常', res.status === 200 && json.ok === true, JSON.stringify(json));
    }

    // ============ 1. 分流：未知路由 -> 404 且不触达后端 ============
    {
      const echoBefore = echo.stats.requests;
      const flakyBefore = flaky.stats.requests;
      const r = await sendRequest({
        baseUrl: BASE,
        route: 'route-not-registered',
        mode: 'stream',
        payload: makePayload(256, 1),
      });
      check('分流', '未知首段路由返回 404', r.status === 404, `status=${r.status}`);
      check('分流', '404 携带稳定原因码 UNKNOWN_ROUTE', r.json?.reasonCode === 'UNKNOWN_ROUTE', r.json?.reason);
      check(
        '分流',
        '未知路由不向任何后端发起请求',
        echo.stats.requests === echoBefore && flaky.stats.requests === flakyBefore,
        `echo 请求增量=${echo.stats.requests - echoBefore}, flaky 请求增量=${flaky.stats.requests - flakyBefore}`,
      );
      check('分流', '未知路由请求不留临时文件', (await listSpoolFiles(SPOOL_DIR)).length === 0);
    }

    // ============ 2. 分流：echo + stream，字节级哈希一致 ============
    {
      const p = makePayload(512 * 1024, 101);
      const r = await sendRequest({ baseUrl: BASE, route: 'echo', mode: 'stream', payload: p });
      const echoHash = r.body ? sha256Hex(r.body) : null;
      check('分流', 'echo/stream 返回 200 且完整回显', r.status === 200 && r.body?.length === p.size, `status=${r.status}, 回显 ${r.body?.length}B`);
      check('分流', '回显字节 sha256 与发送 payload 一致', echoHash === p.digest(), `expected=${p.digest().slice(0, 16)} got=${echoHash?.slice(0, 16)}`);
      check('分流', 'echo 后端统计的哈希/字节一致', echo.stats.last?.sha256 === p.digest() && echo.stats.last?.bytes === p.size, `backend=${echo.stats.last?.bytes}B`);
      check('分流', '代理指标记录 routedEcho/stream', proxy.metrics.counts.routedEcho >= 1 && proxy.metrics.counts.streamRequests >= 1, JSON.stringify(proxy.metrics.counts));
      check('分流', 'stream 模式不创建临时文件', (await listSpoolFiles(SPOOL_DIR)).length === 0);
    }

    // ============ 3. 分流 + 临时文件：flaky + spool/ok，落盘并回收 ============
    {
      const watcher = new SpoolWatcher(SPOOL_DIR);
      watcher.start();
      const p = makePayload(4 * MiB, 202);
      const t0 = Date.now();
      const r = await sendRequest({ baseUrl: BASE, route: 'flaky', mode: 'spool', scenario: 'ok', payload: p });
      const wall = Date.now() - t0;
      watcher.stop();

      check('分流', 'flaky/spool/ok 返回 200 回执', r.status === 200, `status=${r.status} wall=${wall}ms`);
      check('分流', '回执中的 sha256/字节数与 payload 一致', r.json?.sha256 === p.digest() && r.json?.bytes === p.size, JSON.stringify(r.json));
      check('临时文件', '传输期间 spool 目录出现临时文件', watcher.saw, `seen=${[...watcher.seenNames].join(',') || '无'}`);
      check('临时文件', '临时文件尺寸增长到 >1MiB（大输入流式落盘而非整段内存）', watcher.maxSize > MiB, `观察到峰值=${(watcher.maxSize / MiB).toFixed(2)}MiB`);
      check('临时文件', 'metrics 记录 spool 创建/完成/字节数', proxy.metrics.spool.filesCreated >= 1 && proxy.metrics.spool.filesCompleted >= 1 && proxy.metrics.spool.bytesSpooled >= p.size, JSON.stringify(proxy.metrics.spool));
      const empty = await waitForSpoolEmpty(SPOOL_DIR, 5000);
      check('临时文件', '成功投递后临时文件被回收（目录为空）', empty, `残留=${JSON.stringify(await listSpoolFiles(SPOOL_DIR))}`);
      check('临时文件', 'metrics 记录 filesRemoved', proxy.metrics.spool.filesRemoved >= 1, `removed=${proxy.metrics.spool.filesRemoved}`);
    }

    // ============ 4. 流式背压：32MiB + 慢速 echo 后端 ============
    {
      const SIZE = 32 * MiB;
      const p = makePayload(SIZE, 404);
      const mem = new RssSampler();
      const proxyDrainBefore = proxy.metrics.counts.drainWaits;
      const t0 = Date.now();
      const r = await sendRequest({
        baseUrl: BASE,
        route: 'echo',
        mode: 'stream',
        slowMs: 1,
        slowBlock: 16 * 1024,
        payload: p,
        timeoutMs: 60_000,
        // 响应体流式哈希，不在验证进程里缓存 32MiB
        onResponse: async (res) => {
          const h = crypto.createHash('sha256');
          let n = 0;
          for await (const c of res) {
            h.update(c);
            n += c.length;
          }
          return { status: res.statusCode, bytes: n, sha256: h.digest('hex') };
        },
      });
      const wall = Date.now() - t0;
      const rss = mem.stop();
      // 等代理侧泵统计落账（响应结束时泵一定已结束，这里仅兜底微任务时序）
      await waitFor(() => proxy.metrics.lastPump?.bytes === SIZE && proxy.metrics.lastPump?.mode === 'stream', { timeout: 2000 });
      const pump = proxy.metrics.lastPump;

      check('流式背压', '32MiB 经慢速后端全链路传输完整（响应流哈希一致）', r.streamResult?.status === 200 && r.streamResult.bytes === SIZE && r.streamResult.sha256 === p.digest(), `bytes=${r.streamResult?.bytes} wall=${wall}ms`);
      check('流式背压', '客户端写发送遭遇 drain 等待（背压回传到发送方，upload 被拖慢）', r.timing.drainWaits >= 1, `clientDrainWaits=${r.timing.drainWaits} uploadMs=${r.timing.uploadMs} totalMs=${r.timing.totalMs}`);
      check('流式背压', '代理→上游泵同样遭遇 drain 且泵耗时被慢速后端拖长（≥1000ms）', proxy.metrics.counts.drainWaits > proxyDrainBefore && pump?.bytes === SIZE && (pump?.pumpMs ?? 0) >= 1000, `proxyDrainDelta=${proxy.metrics.counts.drainWaits - proxyDrainBefore} pumpMs=${pump?.pumpMs} pumpDrain=${pump?.drainWaits}`);
      check('流式背压', 'echo 后端按 16KiB/1ms 定速节流（≥2000 个定速块、累计 pacing≈2048ms）', (echo.stats.last?.blocks ?? 0) >= 2000 && (echo.stats.last?.pacedMs ?? 0) >= 1800, `blocks=${echo.stats.last?.blocks} pacedMs=${echo.stats.last?.pacedMs} pushBlocked=${echo.stats.last?.pushBlocked} backendDrainWaits=${echo.stats.last?.drainWaits}`);
      check('流式背压', '端到端耗时符合定速节流（wall ≥ 1800ms）', wall >= 1800, `wall=${wall}ms`);
      check('流式背压', '进程 RSS 峰值增量 < 64MiB（32MiB 载荷未整段驻留）', rss.delta < 64 * MiB, `RSS base=${(rss.base / MiB).toFixed(1)}MiB peak=${(rss.peak / MiB).toFixed(1)}MiB delta=${(rss.delta / MiB).toFixed(1)}MiB samples=${rss.samples}`);
      check('流式背压', 'echo 后端按慢节奏读完且哈希一致', echo.stats.last?.bytes === SIZE && echo.stats.last?.sha256 === p.digest() && echo.stats.slowRequests >= 1, `slowRequests=${echo.stats.slowRequests} lastBytes=${echo.stats.last?.bytes}`);
      check('流式背压', 'stream 背压场景全程无临时文件', (await listSpoolFiles(SPOOL_DIR)).length === 0);
    }

    // ============ 5. 客户端中止发送（字节阈值，stream）============
    {
      const abortsBefore = proxy.metrics.counts.clientAborts;
      const p = makePayload(64 * MiB, 505);
      let abortErr = null;
      try {
        await sendRequest({ baseUrl: BASE, route: 'echo', mode: 'stream', payload: p, abortAfterBytes: 8 * MiB, timeoutMs: 20_000 });
      } catch (e) {
        abortErr = e;
      }
      check('中止发送', '客户端在约 8MiB 后主动中止并抛出 ClientAbortError', abortErr instanceof ClientAbortError || abortErr?.code === 'CLIENT_ABORTED', abortErr?.message || '未抛错');
      await sleep(300);
      check('中止发送', '代理感知客户端中止并累加 clientAborts', proxy.metrics.counts.clientAborts > abortsBefore, `delta=${proxy.metrics.counts.clientAborts - abortsBefore}`);
      check('中止发送', 'stream 中止后无临时文件残留', (await listSpoolFiles(SPOOL_DIR)).length === 0);

      // 外部 AbortSignal 路径：已 abort 的 signal 应让请求立即失败
      const ac = new AbortController();
      ac.abort();
      let signalErr = null;
      try {
        await sendRequest({ baseUrl: BASE, route: 'echo', mode: 'stream', payload: makePayload(1024, 506), signal: ac.signal });
      } catch (e) {
        signalErr = e;
      }
      check('中止发送', '外部 AbortSignal 同样可中止发送', signalErr instanceof ClientAbortError || signalErr?.code === 'CLIENT_ABORTED', signalErr?.message || '未抛错');

      // 中止后链路仍健康
      const h = await sendRequest({ baseUrl: BASE, route: 'echo', mode: 'stream', payload: makePayload(128, 507) });
      check('中止发送', '中止事件之后代理+后端仍正常服务小请求', h.status === 200 && h.body?.length === 128, `status=${h.status} body=${h.body?.length}`);
    }

    // ============ 6. 客户端在 spool 阶段中止 -> 临时文件回收 ============
    {
      const watcher = new SpoolWatcher(SPOOL_DIR);
      watcher.start();
      const spoolAbortBefore = proxy.metrics.spool.abortDuringSpool;
      const p = makePayload(128 * MiB, 606);
      let abortErr = null;
      try {
        await sendRequest({ baseUrl: BASE, route: 'flaky', mode: 'spool', scenario: 'ok', payload: p, abortAfterBytes: 32 * MiB, timeoutMs: 30_000 });
      } catch (e) {
        abortErr = e;
      }
      watcher.stop();

      check('临时文件', 'spool 上传被中止时客户端收到中止错误', abortErr instanceof ClientAbortError || abortErr?.code === 'CLIENT_ABORTED', abortErr?.message || '未抛错');
      check('临时文件', '中止窗口内观察到 spool 文件且增长超过 8MiB', watcher.saw && watcher.maxSize > 8 * MiB, `maxObserved=${(watcher.maxSize / MiB).toFixed(1)}MiB`);
      const empty = await waitForSpoolEmpty(SPOOL_DIR, 8000);
      check('临时文件', '客户端中止后 spool 临时文件被回收', empty, `残留=${JSON.stringify(await listSpoolFiles(SPOOL_DIR))}`);
      check('临时文件', '代理记录 abortDuringSpool 指标', proxy.metrics.spool.abortDuringSpool > spoolAbortBefore, `abortDuringSpool=${proxy.metrics.spool.abortDuringSpool}`);
    }

    // ============ 7. 可重试场景：零字节早期 503 + spool 重放 -> 自动重试成功 ============
    {
      const retriesBefore = proxy.metrics.counts.retries;
      const p = makePayload(2 * MiB, 707);
      const r = await sendRequest({ baseUrl: BASE, route: 'flaky', mode: 'spool', scenario: 'fail-once-503', payload: p, timeoutMs: 30_000 });

      check('自动重试', '首次早期 503（未读 body）后自动重试，最终 200', r.status === 200, `status=${r.status} json=${JSON.stringify(r.json)?.slice(0, 180)}`);
      check('自动重试', '重试成功回执哈希与原始 payload 一致（重读的是完整文件）', r.json?.sha256 === p.digest() && r.json?.bytes === p.size, `json=${JSON.stringify(r.json)}`);
      check('自动重试', '代理重试计数 +1', proxy.metrics.counts.retries >= retriesBefore + 1, `retries=${proxy.metrics.counts.retries}`);
      const decision = proxy.metrics.decisions.find((d) => d.code === 'RETRYABLE_PRE_BODY_FAILURE' && d.phase === 'early-response');
      check('自动重试', '决策流水记录“允许重试”及具体原因（零字节+可回放）', Boolean(decision) && decision.retry === true && decision.reason.includes('临时文件'), decision?.reason || '未找到决策记录');
      const calls = flaky.stats.calls.filter((c) => c.scenario === 'fail-once-503');
      check(
        '自动重试',
        'flaky 后端确实收到两次请求：第一次 0 字节早拒，第二次读完整 2MiB',
        calls.length === 2 && calls[0].outcome === 'early-503' && calls[0].bytesRead === 0 && calls[1].outcome === 'ok' && calls[1].bytes === p.size,
        JSON.stringify(calls),
      );
      const empty = await waitForSpoolEmpty(SPOOL_DIR, 5000);
      check('临时文件', '重试流程结束后临时文件回收', empty);
    }

    // ============ 8. 不可重试：stream 模式已发字节后 RST -> 具体原因 ============
    {
      const p = makePayload(8 * MiB, 808);
      let r = null;
      let clientErr = null;
      try {
        r = await sendRequest({ baseUrl: BASE, route: 'flaky', mode: 'stream', scenario: 'reset-after-bytes:131072', payload: p, timeoutMs: 20_000 });
      } catch (e) {
        clientErr = e;
      }

      check('拒绝重试', '客户端收到代理回传的 502 结构化原因（而不是连接裸断）', r?.status === 502 && r.json, clientErr?.message || `status=${r?.status}`);
      if (r?.json) {
        check('拒绝重试', '原因码 = PARTIAL_BODY_FORWARDED_STREAM_UNREWINDABLE', r.json.reasonCode === 'PARTIAL_BODY_FORWARDED_STREAM_UNREWINDABLE', `reasonCode=${r.json.reasonCode}`);
        check('拒绝重试', '原因中给出已转发字节数且 ≥ 后端读取阈值 131072', Number(r.json.bytesForwarded) >= 131072, `bytesForwarded=${r.json.bytesForwarded}`);
        check('拒绝重试', '原因文案说明实时流不可回放 + 重复投递风险', typeof r.json.reason === 'string' && r.json.reason.includes('重放') && r.json.reason.includes('禁止重试'), r.json.reason);
        check('拒绝重试', 'attempts=1：策略没有发起第二次上游尝试', r.json.attempts === 1, `attempts=${r.json.attempts}`);
        check('拒绝重试', 'retryable 明确为 false', r.json.retryable === false);
      }
      const resetCall = flaky.stats.calls.find((c) => c.outcome === 'reset-after-bytes' && c.resetAfter === 131072);
      check('拒绝重试', 'flaky 后端记录在读 131072 字节后 RST', Boolean(resetCall), JSON.stringify(resetCall));
      const decision = proxy.metrics.decisions.find((d) => d.code === 'PARTIAL_BODY_FORWARDED_STREAM_UNREWINDABLE');
      check('拒绝重试', '代理决策流水同码且记录字节数', Boolean(decision) && decision.retry === false && decision.bytesForwarded >= 131072, decision ? `bytesForwarded=${decision.bytesForwarded} error=${decision.errorCode}` : 'missing');
      check('拒绝重试', 'stream 故障路径无临时文件', (await listSpoolFiles(SPOOL_DIR)).length === 0);
    }

    // ============ 9. 不可重试：spool 模式已发字节后 RST -> 仍拒绝（部分投递风险）============
    {
      const p = makePayload(4 * MiB, 909);
      const r = await sendRequest({ baseUrl: BASE, route: 'flaky', mode: 'spool', scenario: 'reset-after-bytes:131072', payload: p, timeoutMs: 20_000 });

      check('拒绝重试', 'spool+部分发送后 RST 同样返回 502', r.status === 502 && r.json, `status=${r.status}`);
      check('拒绝重试', '原因码 = PARTIAL_BODY_FORWARDED_SPOOL_REPLAY_UNSAFE（可重读也不自动重试）', r.json?.reasonCode === 'PARTIAL_BODY_FORWARDED_SPOOL_REPLAY_UNSAFE', `reasonCode=${r.json?.reasonCode}`);
      check('拒绝重试', '原因说明“字节可能已被后端处理/副作用 + 幂等键”', typeof r.json?.reason === 'string' && r.json.reason.includes('幂等'), r.json?.reason);
      check('拒绝重试', '已转发字节计数 ≥ 131072 且 attempts=1', Number(r.json?.bytesForwarded) >= 131072 && r.json?.attempts === 1, `bytes=${r.json?.bytesForwarded} attempts=${r.json?.attempts}`);
      const empty = await waitForSpoolEmpty(SPOOL_DIR, 5000);
      check('临时文件', '上游失败后 spool 临时文件依然被回收', empty, `残留=${JSON.stringify(await listSpoolFiles(SPOOL_DIR))}`);
    }

    // ============ 10. 管理端点可观测 ============
    {
      const m = await (await fetch(`${BASE}/__admin/metrics`)).json();
      const spool = await (await fetch(`${BASE}/__admin/spool`)).json();
      check('可观测', '/__admin/metrics 返回计数与决策流水', typeof m.counts.requests === 'number' && Array.isArray(m.decisions), `requests=${m.counts.requests} decisions=${m.decisions.length}`);
      check('可观测', '/__admin/spool 报告目录为空', Array.isArray(spool.files) && spool.files.length === 0, JSON.stringify(spool.files));
    }
  } catch (err) {
    console.error('\n💥 验证脚本自身发生未预期异常：');
    console.error(err?.stack || err);
    results.push({ group: '脚本', name: '无未预期异常', ok: false, detail: String(err?.stack || err) });
  } finally {
    await stopAll();
  }

  // ---- 汇总 ----
  const passed = results.filter((r) => r.ok).length;
  const failed = results.length - passed;
  console.log('');
  console.log('============================================================');
  console.log(` 验证结果：${passed} 通过 / ${failed} 失败 / 共 ${results.length} 项`);
  console.log('============================================================');
  if (failed > 0) {
    console.log('\n失败项：');
    for (const r of results.filter((x) => !x.ok)) {
      console.log(`  - [${r.group}] ${r.name}${r.detail ? ` :: ${r.detail}` : ''}`);
    }
    process.exitCode = 1;
  } else {
    console.log('\n全部验证通过：分流、流式背压、临时文件回收、中止发送、重试边界与具体原因均符合预期。');
    process.exitCode = 0;
  }
}

main().catch((err) => {
  console.error('verify main crashed:', err);
  process.exit(1);
});
