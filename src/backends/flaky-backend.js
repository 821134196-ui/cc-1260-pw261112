// 后端二：flaky 故障后端（默认 127.0.0.1:9102 可由工厂指定端口 0）。
//
// 由代理透传的 x-mchain-scenario 头驱动行为：
//   - ok                       ：读完整个 body，返回 JSON 回执（字节数 + sha256）；
//   - fail-once-503            ：该场景的第一次请求在读取 body 之前直接回 503
//                                （带 X-MChain-Retryable: 1），第二次起正常；
//                                用于验证“零字节发送 + spool 可回放 -> 自动重试成功”；
//   - reset-after-bytes:<N>    ：精确读取 N 字节后立刻 resetAndDestroy（TCP RST），
//                                模拟“字节已经送达后端后连接故障”，用于验证拒绝重试的
//                                具体原因与已发送字节计数。
//
// 因为代理统一带 Expect: 100-continue，这里显式监听 checkContinue：
// 故障早拒时不发 100，保证代理侧 0 个 body 字节发出；其余情况正常 writeContinue。

import http from 'node:http';
import crypto from 'node:crypto';

/** 从 Readable 精确读 n 字节；流提前结束时返回实际读到的字节数。 */
async function readExactly(req, n, { onChunk } = {}) {
  let got = 0;
  while (got < n) {
    let chunk = req.read(Math.min(64 * 1024, n - got));
    if (!chunk) {
      chunk = await new Promise((resolve, reject) => {
        const onReadable = () => {
          const c = req.read(Math.min(64 * 1024, n - got));
          req.removeListener('readable', onReadable);
          c ? resolve(c) : resolve(null);
        };
        req.once('readable', onReadable);
        req.once('error', reject);
        req.once('end', () => resolve(null));
      });
    }
    if (!chunk) break;
    got += chunk.length;
    onChunk?.(chunk);
  }
  return got;
}

export function createFlakyBackend({ host = '127.0.0.1', port = 0, label = 'flaky' } = {}) {
  const stats = {
    label,
    requests: 0,
    early503: 0,
    resets: 0,
    failOnceCalls: 0,
    calls: [],
    last: null,
  };

  function sendJson(res, status, obj, headers = {}) {
    if (res.writableEnded || res.destroyed) return;
    const body = JSON.stringify(obj);
    res.writeHead(status, {
      'content-type': 'application/json; charset=utf-8',
      'content-length': Buffer.byteLength(body),
      ...headers,
    });
    res.end(body);
  }

  /** 处理一次 POST 注入场景。 */
  async function handleIngest(req, res) {
    const scenario = String(req.headers['x-mchain-scenario'] || 'ok');
    stats.requests += 1;

    // 场景 1：fail-once-503 —— 第一次在读 body 前拒绝
    if (scenario === 'fail-once-503') {
      stats.failOnceCalls += 1;
      if (stats.failOnceCalls === 1) {
        stats.early503 += 1;
        stats.calls.push({ at: new Date().toISOString(), scenario, outcome: 'early-503', bytesRead: 0 });
        sendJson(
          res,
          503,
          { ok: false, error: 'backend_unavailable', scenario, attempt: stats.failOnceCalls, retryable: true },
          { 'x-mchain-retryable': '1', 'x-mchain-retry-reason': 'first-attempt-down-before-body', 'retry-after': '0' },
        );
        return;
      }
      // 第二次起落入正常 ok 流程
    }

    // 场景 2：reset-after-bytes:<N> —— 读够 N 字节后 RST
    const resetMatch = scenario.match(/^reset-after-bytes:(\d+)$/);
    if (resetMatch) {
      const target = Number(resetMatch[1]);
      const hasher = crypto.createHash('sha256');
      let readBytes = 0;
      try {
        readBytes = await readExactly(req, target, { onChunk: (c) => hasher.update(c) });
      } catch {
        // 代理可能先断开，记录后直接返回
      }
      stats.resets += 1;
      stats.calls.push({
        at: new Date().toISOString(),
        scenario,
        outcome: 'reset-after-bytes',
        resetAfter: target,
        bytesRead: readBytes,
        sha256: hasher.digest('hex'),
      });
      stats.last = stats.calls[stats.calls.length - 1];
      // 不发任何 HTTP 响应，直接发 RST（resetAndDestroy 在有未读数据/已连接时发 RST）
      try {
        req.socket.resetAndDestroy();
      } catch {
        req.socket.destroy();
      }
      return;
    }

    // 默认 ok：完整读取并回执
    const hasher = crypto.createHash('sha256');
    let bytes = 0;
    try {
      for await (const chunk of req) {
        hasher.update(chunk);
        bytes += chunk.length;
      }
    } catch (err) {
      stats.calls.push({ at: new Date().toISOString(), scenario, outcome: 'read-error', bytes, error: err?.code || err?.message });
      if (!res.writableEnded && !res.destroyed) sendJson(res, 500, { ok: false, error: 'read_failed', detail: String(err?.message || err) });
      return;
    }

    const digest = hasher.digest('hex');
    const record = {
      at: new Date().toISOString(),
      scenario,
      outcome: 'ok',
      bytes,
      sha256: digest,
    };
    stats.calls.push(record);
    stats.last = record;
    sendJson(res, 200, { ok: true, backend: label, scenario, bytes, sha256: digest });
  }

  const server = http.createServer((req, res) => {
    if (req.method === 'GET' && req.url?.startsWith('/__stats')) {
      sendJson(res, 200, stats);
      return;
    }
    if (req.method === 'GET' && req.url?.startsWith('/__health')) {
      sendJson(res, 200, { ok: true, backend: label });
      return;
    }
    if (req.method !== 'POST') {
      sendJson(res, 405, { ok: false, error: 'method_not_allowed' });
      return;
    }
    handleIngest(req, res).catch((err) => {
      if (!res.writableEnded && !res.destroyed) {
        sendJson(res, 500, { ok: false, error: 'internal', detail: String(err?.message || err) });
      } else {
        res.destroy();
      }
    });
  });

  // 代理总是带 Expect: 100-continue；在这里决定是先 100 还是直接终态响应
  server.on('checkContinue', (req, res) => {
    if (req.url?.startsWith('/__')) {
      // 管理接口不会是 POST Expect，保险起见走普通逻辑
      res.writeContinue();
      return;
    }
    const scenario = String(req.headers['x-mchain-scenario'] || 'ok');
    const isEarlyFail = scenario === 'fail-once-503' && stats.failOnceCalls === 0;
    if (isEarlyFail) {
      // 不调用 writeContinue，直接由 handleIngest 发出 503（0 body 字节）
      handleIngest(req, res).catch(() => res.destroy());
      return;
    }
    res.writeContinue();
    handleIngest(req, res).catch((err) => {
      if (!res.writableEnded && !res.destroyed) sendJson(res, 500, { ok: false, error: 'internal', detail: String(err?.message || err) });
      else res.destroy();
    });
  });

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => {
      const address = server.address();
      resolve({
        server,
        stats,
        url: `http://${host}:${address.port}`,
        close: () =>
          new Promise((resolveClose) => {
            server.close(() => resolveClose());
            server.closeAllConnections?.();
          }),
      });
    });
  });
}
