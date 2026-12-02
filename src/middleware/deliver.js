// 中间件共享：上下文、上游请求头整理、错误响应、上游响应回传。

import crypto from 'node:crypto';
import { pipeline } from 'node:stream/promises';

const HOP_BY_HOP = new Set([
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
  'expect',
]);

export function createContext(req, res, metrics, logger) {
  const id = crypto.randomBytes(6).toString('hex');
  const abortController = new AbortController();
  // 客户端中止 / 连接关闭时，联动取消正在进行的上游转发
  req.on('aborted', () => abortController.abort(new Error('client request aborted')));
  res.on('close', () => {
    if (!res.writableEnded) abortController.abort(new Error('client response closed before end'));
  });
  return {
    id,
    req,
    res,
    metrics,
    logger,
    abortController,
    /** @type {import('../protocol.js').RouteDesc|null} */
    routeDesc: null,
    frame: null,
    remainder: null,
    target: null,
    deliveryMode: null,
    scenario: null,
    payloadLength: undefined,
    startedAt: Date.now(),
  };
}

/**
 * 整理发往后端的请求头。代理已经消费掉路由帧，因此 content-length 改写为
 * payload 长度；Expect 统一使用 100-continue 以获得精确的“零字节发送”重试边界。
 */
export function buildUpstreamHeaders(ctx, bodyLength) {
  const headers = {};
  for (const [key, value] of Object.entries(ctx.req.headers)) {
    const lower = key.toLowerCase();
    if (HOP_BY_HOP.has(lower)) continue;
    if (lower === 'content-length') continue; // 下面按 payload 重算
    headers[key] = value;
  }
  headers['content-type'] = ctx.req.headers['content-type'] || 'application/octet-stream';
  if (bodyLength != null) headers['content-length'] = String(bodyLength);
  headers['x-mchain-request-id'] = ctx.id;
  headers['x-mchain-route'] = ctx.routeDesc.route;
  headers['x-mchain-mode'] = ctx.deliveryMode;
  if (ctx.scenario) headers['x-mchain-scenario'] = ctx.scenario;
  if (ctx.routeDesc.slowMs != null) headers['x-mchain-slow-ms'] = String(ctx.routeDesc.slowMs);
  if (ctx.routeDesc.slowBlock != null) headers['x-mchain-slow-block'] = String(ctx.routeDesc.slowBlock);
  headers['expect'] = '100-continue';
  headers['connection'] = 'close';
  return headers;
}

export function sendJson(res, status, obj, extraHeaders = {}) {
  if (res.writableEnded || res.destroyed) return false;
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
    ...extraHeaders,
  });
  res.end(body);
  return true;
}

/** 把上游响应原样（过滤逐跳头）回传给客户端。 */
export async function relayUpstreamResponse(ctx, attempt) {
  const { ures, bodyPump } = attempt;
  const outHeaders = {};
  for (const [key, value] of Object.entries(ures.headers)) {
    if (HOP_BY_HOP.has(key.toLowerCase())) continue;
    outHeaders[key] = value;
  }
  if (!ctx.res.headersSent) {
    ctx.res.writeHead(ures.statusCode || 502, outHeaders);
  }
  await pipeline(ures, ctx.res);
  // 请求体泵在响应到达后通常已结束；吞掉其已记录的错误（reset 场景会在转发层先失败）
  await bodyPump.catch(() => {});
}

/**
 * 把“不可重试”的投递失败以结构化 JSON 写给客户端。
 * stream 模式下客户端可能仍在发送剩余 body：响应 flush 后销毁客户端请求连接，
 * 避免代理侧悬挂读取；客户端在响应体读完后会自行结束发送方向。
 */
export function sendDeliveryFailure(ctx, outcome) {
  const decision = outcome.decision;
  const body = {
    ok: false,
    error: 'upstream_delivery_failed',
    retryable: false,
    reasonCode: decision.code,
    reason: decision.reason,
    attempts: outcome.attempts,
    bytesForwarded: decision.bytesForwarded ?? outcome.state?.bodyBytesSent ?? 0,
    upstreamError: outcome.error?.code || outcome.state?.errorCode || null,
    requestId: ctx.id,
  };
  const sent = sendJson(ctx.res, decision.status || 502, body);
  if (sent && ctx.deliveryMode === 'stream') {
    ctx.res.once('finish', () => {
      try {
        ctx.req.destroy();
      } catch {
        // ignore
      }
    });
  }
  return body;
}

export function logRequestFinish(ctx, status) {
  const ms = Date.now() - ctx.startedAt;
  ctx.logger?.info?.(
    `${ctx.id} ${ctx.routeDesc?.route || '-'} ${ctx.deliveryMode || '-'} -> ${status} in ${ms}ms`,
  );
  ctx.metrics.recordRequest({
    id: ctx.id,
    route: ctx.routeDesc?.route || null,
    mode: ctx.deliveryMode || null,
    scenario: ctx.scenario || null,
    status,
    ms,
  });
}
