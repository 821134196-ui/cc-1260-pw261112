// 后置投递模块 A：stream 透传。
//
// 把“首段之后已经读出的残余字节 ctx.remainder”作为第一块，
// 再接上 ctx.req 上尚未读取的实时流，组成 payload 源直接泵给后端。
// 全程不整段缓冲、不落地，背压沿 客户端 -> 代理 -> 后端 逐跳传播。
//
// 客户端中途断开时：ctx.abortController 会触发，forwarder 销毁上游请求，
// 这里把该路径统一记为 clientAborts 并安静返回（响应已无法写回），
// 不让 Node 的 `Error: aborted`(ECONNRESET) 逃逸成链上未处理异常。

import { forwardWithRetry } from '../forwarder.js';
import { buildUpstreamHeaders, relayUpstreamResponse, sendDeliveryFailure } from './deliver.js';

/** 客户端侧连接是否已经没了（主动中止 / 对端 RST / 响应关闭）。 */
export function clientConnectionGone(ctx) {
  return Boolean(
    ctx.abortController.signal.aborted ||
      ctx.req.destroyed ||
      ctx.res.destroyed ||
      ctx.req.aborted,
  );
}

function isAbortLikeError(err) {
  return (
    err?.name === 'ClientAbortError' ||
    err?.name === 'AbortError' ||
    err?.code === 'CLIENT_ABORTED' ||
    err?.code === 'ABORT_ERR' ||
    err?.code === 'ERR_STREAM_PREMATURE_CLOSE' ||
    (err?.code === 'ECONNRESET' && /aborted/i.test(err?.message || ''))
  );
}

/**
 * @param {import('./deliver.js').Context} ctx
 */
export async function passthroughStreamPost(ctx) {
  const { req, remainder, metrics, logger } = ctx;

  // 一次性 payload 源：先补发 readFrame 已从 socket 取出的尾部字节，再迭代剩余请求流
  async function* payloadSource() {
    if (remainder && remainder.length) yield remainder;
    for await (const chunk of req) {
      yield chunk;
    }
  }

  const headers = buildUpstreamHeaders(ctx, ctx.payloadLength);

  let outcome;
  try {
    outcome = await forwardWithRetry({
      target: ctx.target,
      headers,
      mode: 'stream',
      route: ctx.routeDesc.route,
      openBody: () => payloadSource(),
      clientSignal: ctx.abortController.signal,
      metrics,
      logger,
      onBodyBytes: (n) => {
        metrics.counts.bytesForwarded += n;
      },
    });
  } catch (err) {
    // forwardWithRetry 自身已兜住传输错误；这里是最后防线
    if (clientConnectionGone(ctx) || isAbortLikeError(err)) {
      metrics.counts.clientAborts += 1;
      logger?.warn?.(`${ctx.id} stream forwarding interrupted by client abort: ${err?.code || err?.message || err}`);
      return;
    }
    throw err;
  }

  if (!outcome.ok) {
    // 上游失败但客户端也已经断开：502 JSON 写不进去，只补中止记账
    if (clientConnectionGone(ctx)) {
      metrics.counts.clientAborts += 1;
      logger?.warn?.(
        `${ctx.id} client gone after upstream failure ${outcome.decision?.code} (bytes=${outcome.decision?.bytesForwarded ?? outcome.state?.bodyBytesSent ?? 0})`,
      );
      return;
    }
    sendDeliveryFailure(ctx, outcome);
    return;
  }

  try {
    await relayUpstreamResponse(ctx, outcome.attempt);
  } catch (err) {
    if (clientConnectionGone(ctx) || isAbortLikeError(err)) {
      metrics.counts.clientAborts += 1;
      logger?.warn?.(`${ctx.id} stream relay interrupted by client disconnect: ${err?.code || err?.message || err}`);
      return;
    }
    throw err;
  }
}
