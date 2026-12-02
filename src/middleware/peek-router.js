// 前置中间件：读取请求体首段（路由帧），判定路由与投递模式。
//
// 它是整条链上唯一“消费”请求体前缀的模块：readFrame 精确读到 \n\n 为止，
// 帧之后若有随同一 chunk 到达的字节，会作为 ctx.remainder 交给后置模块拼回。

import { readFrame, FrameError } from '../protocol.js';
import { sendJson } from './deliver.js';

/**
 * @param {object} opts
 * @param {Record<string, {baseUrl:string, defaultMode?:'stream'|'spool', defaultScenario?:string}>} opts.routes
 * @param {import('../metrics.js').Metrics} opts.metrics
 * @param {object} [opts.logger]
 */
export function peekRoutingMiddleware({ routes, metrics, logger }) {
  return async function peekRouting(ctx, next) {
    let parsed;
    try {
      parsed = await readFrame(ctx.req);
    } catch (err) {
      metrics.counts.badFrames += 1;
      if (err instanceof FrameError && err.code === 'CLIENT_ABORTED') {
        metrics.counts.clientAborts += 1;
        logger?.warn?.(`${ctx.id} client aborted while sending routing frame`);
        return; // 连接已断，无法响应
      }
      logger?.warn?.(`${ctx.id} bad routing frame: ${err?.message}`);
      sendJson(ctx.res, 400, {
        ok: false,
        error: 'bad_routing_frame',
        reasonCode: err.code || 'BAD_ROUTING_FRAME',
        reason: `路由首段无法解析：${err?.message || err}。首段必须是 MCHAIN-FRAME/1 文本帧并以空行结束。`,
        requestId: ctx.id,
      });
      return;
    }

    const { frame, frameLength, desc, remainder } = parsed;
    ctx.frame = frame;
    ctx.routeDesc = desc;
    ctx.remainder = remainder;

    metrics.counts.requests += 1;

    const route = routes[desc.route];
    if (!route) {
      metrics.counts.unknownRoutes += 1;
      logger?.warn?.(`${ctx.id} unknown route ${JSON.stringify(desc.route)}`);
      sendJson(ctx.res, 404, {
        ok: false,
        error: 'unknown_route',
        reasonCode: 'UNKNOWN_ROUTE',
        reason: `路由帧声明的 X-Route=${JSON.stringify(desc.route)} 没有对应的后端；当前已注册路由：${Object.keys(routes).join(', ')}。`,
        knownRoutes: Object.keys(routes),
        requestId: ctx.id,
      });
      return;
    }

    ctx.target = route.baseUrl;
    // 帧里显式 X-Mode 优先；否则用该路由的默认投递模式
    ctx.deliveryMode = desc.mode || route.defaultMode || 'stream';
    ctx.scenario = desc.scenario || route.defaultScenario || null;

    // payload 长度 = 整个 Content-Length 减去路由帧字节数（客户端总是带 Content-Length）
    const declaredLength = Number(ctx.req.headers['content-length']);
    if (Number.isFinite(declaredLength) && declaredLength >= frameLength) {
      ctx.payloadLength = declaredLength - frameLength;
    }

    if (ctx.deliveryMode === 'spool') metrics.counts.spoolRequests += 1;
    else metrics.counts.streamRequests += 1;
    if (desc.route === 'echo') metrics.counts.routedEcho += 1;
    if (desc.route === 'flaky') metrics.counts.routedFlaky += 1;

    logger?.info?.(
      `${ctx.id} route=${desc.route} mode=${ctx.deliveryMode} scenario=${ctx.scenario || '-'} ` +
        `frame=${frameLength}B payload=${ctx.payloadLength ?? 'chunked'}B -> ${ctx.target}`,
    );

    await next();
  };
}
