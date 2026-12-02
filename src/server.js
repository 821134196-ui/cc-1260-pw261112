// 本地 HTTP 中间件链代理。
//
// 装配：
//   请求 -> [admin 端点] -> Chain:
//     1) requestLog（在各模块内部通过 metrics/logger 记录，这里仅占位与兜底）
//     2) peekRouting  前置：读首段路由帧 -> 选后端、定投递模式
//     3) delivery      后置：按模式分派 passthroughStream / spoolReplay
//
// 工厂同时被 scripts/verify.mjs（端口 0、进程内）和 bin/serve.js（固定端口、子进程）复用。

import http from 'node:http';
import { MiddlewareChain } from './chain.js';
import { Metrics, silentLogger } from './metrics.js';
import { createContext, sendJson, logRequestFinish } from './middleware/deliver.js';
import { peekRoutingMiddleware } from './middleware/peek-router.js';
import { passthroughStreamPost } from './middleware/passthrough.js';
import { spoolReplayPost } from './middleware/spool-replay.js';
import { listSpoolFiles } from './spool.js';

/**
 * @param {object} opts
 * @param {string} [opts.host='127.0.0.1']
 * @param {number} [opts.port=0]
 * @param {string} opts.echoUrl   回声后端 base URL
 * @param {string} opts.flakyUrl  故障后端 base URL
 * @param {string} opts.spoolDir  临时文件目录
 * @param {Metrics} [opts.metrics]
 * @param {object} [opts.logger]
 */
export async function createProxyServer(opts) {
  const metrics = opts.metrics || new Metrics();
  const logger = opts.logger || silentLogger;
  const spoolDir = opts.spoolDir;

  const routes = {
    echo: { baseUrl: opts.echoUrl, defaultMode: 'stream', defaultScenario: 'ok' },
    flaky: { baseUrl: opts.flakyUrl, defaultMode: 'spool', defaultScenario: 'ok' },
  };

  const chain = new MiddlewareChain();
  chain.use(peekRoutingMiddleware({ routes, metrics, logger }));
  chain.use(async function deliveryRouter(ctx) {
    if (ctx.deliveryMode === 'spool') {
      await spoolReplayPost(ctx, { spoolDir });
    } else {
      await passthroughStreamPost(ctx);
    }
  });

  const server = http.createServer((req, res) => {
    // 管理端点：不进入中间件链
    if (req.method === 'GET' && req.url?.startsWith('/__admin/metrics')) {
      sendJson(res, 200, metrics.snapshot());
      return;
    }
    if (req.method === 'GET' && req.url?.startsWith('/__admin/spool')) {
      listSpoolFiles(spoolDir)
        .then((files) => sendJson(res, 200, { spoolDir, files }))
        .catch((err) => sendJson(res, 500, { error: 'spool_list_failed', detail: String(err?.message || err) }));
      return;
    }
    if (req.method === 'GET' && (req.url === '/__health' || req.url === '/__health/')) {
      sendJson(res, 200, { ok: true, service: 'mchain-proxy', routes: Object.keys(routes) });
      return;
    }

    const ctx = createContext(req, res, metrics, logger);

    res.on('finish', () => {
      try {
        logRequestFinish(ctx, res.statusCode);
      } catch {
        // 日志失败不影响请求
      }
    });
    res.on('close', () => {
      if (!res.writableEnded) {
        logger.debug?.(`${ctx.id} response closed prematurely`);
      }
    });

    chain.run(ctx).catch((err) => {
      // 客户端中止是预期路径：各后置模块已自行记账；这里只做最后兜底，避免噪声错误日志
      const abortLike =
        ctx.abortController.signal.aborted ||
        req.destroyed ||
        res.destroyed ||
        err?.name === 'AbortError' ||
        err?.code === 'ABORT_ERR' ||
        err?.code === 'ERR_STREAM_PREMATURE_CLOSE' ||
        (err?.code === 'ECONNRESET' && /aborted/i.test(err?.message || ''));
      if (abortLike) {
        metrics.counts.clientAborts += 1;
        logger.warn?.(`${ctx.id} chain terminated by client abort: ${err?.code || err?.message || err}`);
        if (!res.destroyed && !res.writableEnded) res.destroy();
        return;
      }
      logger.error?.(`${ctx.id} chain error:`, err?.stack || err?.message || err);
      if (!res.headersSent) {
        sendJson(res, 500, {
          ok: false,
          error: 'middleware_chain_error',
          reasonCode: err?.code || 'CHAIN_ERROR',
          reason: `中间件链未捕获异常：${err?.message || err}`,
          requestId: ctx.id,
        });
      } else if (!res.destroyed) {
        res.destroy();
      }
    });
  });

  // 大体积流式传输可能持续数秒；放宽服务端超时，避免默认 300s 之外的意外（这里显式关闭请求超时）
  server.requestTimeout = 0;
  server.headersTimeout = 60_000;
  server.keepAliveTimeout = 10_000;

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(opts.port || 0, opts.host || '127.0.0.1', () => {
      const address = server.address();
      resolve({
        server,
        metrics,
        spoolDir,
        routes,
        url: `http://${opts.host || '127.0.0.1'}:${address.port}`,
        close: () =>
          new Promise((resolveClose) => {
            server.close(() => resolveClose());
            server.closeAllConnections?.();
          }),
      });
    });
  });
}
