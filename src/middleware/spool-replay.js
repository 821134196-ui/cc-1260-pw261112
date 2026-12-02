// 后置投递模块 B：spool 重放。
//
// 第一步：把完整 payload（先补发 readFrame 取出的 remainder，再流式接 ctx.req）
// 用 pipeline 写入临时文件，内存里只过当前块；客户端在这一阶段中止会触发清理。
// 第二步：后置模块“重新读取整段”——每次上游尝试都从临时文件打开一个全新读流，
// 因此早期零字节故障可以安全重试；一旦已有字节送出，重试策略仍会拒绝（见 forwarder）。
// 无论成功、上游故障还是客户端中止，finally 都删除临时文件。

import { pipeline } from 'node:stream/promises';
import { Readable, Transform } from 'node:stream';
import { createSpool } from '../spool.js';
import { forwardWithRetry } from '../forwarder.js';
import { buildUpstreamHeaders, relayUpstreamResponse, sendDeliveryFailure } from './deliver.js';

class ClientAbortDuringSpool extends Error {
  constructor() {
    super('client aborted while spooling request body');
    this.name = 'ClientAbortDuringSpool';
    this.code = 'CLIENT_ABORTED';
  }
}

/**
 * @param {import('./deliver.js').Context} ctx
 * @param {{spoolDir:string}} deps
 */
export async function spoolReplayPost(ctx, { spoolDir }) {
  const { req, remainder, metrics } = ctx;
  const spool = await createSpool(spoolDir);
  metrics.spool.filesCreated += 1;
  metrics.spool.active += 1;

  let spoolOk = false;
  try {
    // 组装 payload 源：remainder 在前，随后是 socket 上尚未读取的部分
    const source = Readable.from(
      (async function* () {
        if (remainder && remainder.length) yield remainder;
        for await (const chunk of req) yield chunk;
      })(),
    );

    // 计数 Meter：pipeline 直接写 spool.writeStream，用 Transform 统计落盘字节
    const meter = new Transform({
      transform(chunk, _enc, cb) {
        spool.countBytes(chunk.length);
        cb(null, chunk);
      },
    });

    // 客户端中止时，ctx.abortController 会 abort；pipeline 会销毁源和写流
    await pipeline(source, meter, spool.writeStream, { signal: ctx.abortController.signal });
    await spool.end();
    spoolOk = true;

    metrics.spool.filesCompleted += 1;
    metrics.spool.bytesSpooled += spool.bytes;
    ctx.logger?.debug?.(`${ctx.id} spooled ${spool.bytes} bytes -> ${spool.name}`);

    const headers = buildUpstreamHeaders(ctx, spool.bytes);

    const outcome = await forwardWithRetry({
      target: ctx.target,
      headers,
      mode: 'spool',
      route: ctx.routeDesc.route,
      // 每次尝试都从文件头重新读整段
      openBody: () => spool.createReadStream(),
      clientSignal: ctx.abortController.signal,
      metrics,
      logger: ctx.logger,
      onBodyBytes: (n) => {
        metrics.counts.bytesForwarded += n;
      },
    });

    if (!outcome.ok) {
      sendDeliveryFailure(ctx, outcome);
      return;
    }

    await relayUpstreamResponse(ctx, outcome.attempt);
  } catch (err) {
    // spool 阶段失败：绝大多数是客户端中止上传
    const aborted =
      ctx.abortController.signal.aborted ||
      req.destroyed ||
      ctx.res.destroyed ||
      err?.name === 'AbortError' ||
      err?.code === 'ABORT_ERR' ||
      err?.code === 'ERR_STREAM_PREMATURE_CLOSE' ||
      err?.code === 'CLIENT_ABORTED' ||
      (err?.code === 'ECONNRESET' && /aborted/i.test(err?.message || ''));

    if (aborted) {
      metrics.counts.clientAborts += 1;
      if (!spoolOk) metrics.spool.abortDuringSpool += 1;
      ctx.logger?.warn?.(
        `${ctx.id} client aborted${spoolOk ? ' during replay/relay' : ' during spooling'}; temp file will be reclaimed`,
      );
      // 客户端已断，响应写不进去；finally 会回收临时文件
      return;
    }

    ctx.logger?.error?.(`${ctx.id} spool/replay failed:`, err?.code || err?.message || err);
    if (!ctx.res.headersSent) {
      sendDeliveryFailure(ctx, {
        ok: false,
        attempts: 1,
        decision: {
          retry: false,
          code: 'SPOOL_PIPELINE_FAILED',
          status: 500,
          reason: `请求体落盘/重放阶段失败：${err?.code || err?.message || err}`,
        },
        state: { bodyBytesSent: 0 },
        error: { code: err?.code, message: err?.message },
      });
    } else {
      ctx.res.destroy();
    }
  } finally {
    metrics.spool.active -= 1;
    const removed = await spool.cleanup();
    if (removed) metrics.spool.filesRemoved += 1;
    ctx.logger?.debug?.(`${ctx.id} spool cleanup removed=${removed} ${spool.name}`);
  }
}
