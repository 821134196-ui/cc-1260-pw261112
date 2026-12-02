// 上游转发 + 重试策略。
//
// 关键纪律：
//  1. 只有“请求体任何字节都还没发向上游”的早期故障，且请求体可回放（spool 文件），
//     才允许自动重试；
//  2. 一旦已有请求体字节送出（state.bodyBytesSent > 0）后发生故障，一律不自动重试：
//     - stream 模式：实时流不可回放，重试必然重复发送首段之后的字节；
//     - spool 模式：文件虽然能重读，但后端可能已经读取/处理了部分字节，
//       没有幂等键时重试有重复副作用风险；
//  3. 所有拒绝都返回稳定的 reasonCode + 中文 reason + 已发送字节数，调用方原样透给客户端。

import http from 'node:http';
import { sleep } from './util.js';

export const ReasonCode = Object.freeze({
  /** 早期故障、零字节发送、spool 可回放 -> 允许重试 */
  RETRY_PRE_BODY: 'RETRYABLE_PRE_BODY_FAILURE',
  /** stream 模式下已送出字节后故障 -> 流不可回放，拒绝 */
  DENIED_PARTIAL_STREAM: 'PARTIAL_BODY_FORWARDED_STREAM_UNREWINDABLE',
  /** spool 模式下已送出字节后故障 -> 部分投递可能已生效，拒绝 */
  DENIED_PARTIAL_SPOOL: 'PARTIAL_BODY_FORWARDED_SPOOL_REPLAY_UNSAFE',
  /** stream 模式在零字节阶段就失败 -> 没有完整可回放体，拒绝 */
  DENIED_STREAM_NO_REPLAY: 'LIVE_STREAM_NOT_REPLAYABLE',
  /** 重试预算用完 */
  BUDGET_EXHAUSTED: 'RETRY_BUDGET_EXHAUSTED',
});

/**
 * 判定一次失败是否可重试。纯函数，便于测试与审计。
 *
 * @param {object} p
 * @param {Error & {code?: string}} [p.error]  抛出的传输错误（若有）
 * @param {number} p.bodyBytesSent             已写入上游请求的 body 字节数
 * @param {'stream'|'spool'} p.mode
 * @param {number} p.attempt                   当前是第几次尝试（从 1 开始）
 * @param {number} p.maxAttempts
 * @param {number} [p.status]                   上游早期响应状态码（若有）
 */
export function decideRetry({ error, bodyBytesSent = 0, mode, attempt, maxAttempts, status }) {
  const errLabel = error?.code || error?.message || (status ? `HTTP ${status}` : 'unknown failure');

  if (attempt >= maxAttempts) {
    return {
      retry: false,
      code: ReasonCode.BUDGET_EXHAUSTED,
      status: 502,
      reason: `已达最大尝试次数 ${maxAttempts} 次，最后一次故障：${errLabel}。不再自动重试。`,
    };
  }

  if (bodyBytesSent > 0) {
    if (mode === 'stream') {
      return {
        retry: false,
        code: ReasonCode.DENIED_PARTIAL_STREAM,
        status: 502,
        reason:
          `故障发生时已向上游转发 ${bodyBytesSent} 字节（错误：${errLabel}）。` +
          'stream 投递使用的是来自客户端的实时流，路由帧之后的字节被消费后无法倒带重放；' +
          '且后端可能已经处理了已送达的字节，自动重试会造成重复投递，因此策略禁止重试。',
      };
    }
    return {
      retry: false,
      code: ReasonCode.DENIED_PARTIAL_SPOOL,
      status: 502,
      reason:
        `故障发生时已向上游转发 ${bodyBytesSent} 字节（错误：${errLabel}）。` +
        '虽然完整请求体已保存在临时文件中、技术上可以重读，' +
        '但这些字节可能已被后端读取甚至产生了副作用；在缺少幂等键的情况下自动重试可能导致重复处理，' +
        '因此策略禁止自动重试，需要由调用方/人工根据后端状态决定。',
    };
  }

  // 零 body 字节：故障发生在连接 / 请求头 / 100-continue 等待阶段
  if (mode !== 'spool') {
    return {
      retry: false,
      code: ReasonCode.DENIED_STREAM_NO_REPLAY,
      status: 502,
      reason:
        `上游在请求体发送前失败（错误：${errLabel}）。stream 模式没有完整落盘的请求体，` +
        '客户端实时流无法在代理侧重建，不能安全自动重试。',
    };
  }

  return {
    retry: true,
    code: ReasonCode.RETRY_PRE_BODY,
    status: status && status >= 500 ? status : 502,
    reason:
      `上游在任何请求体字节发出之前失败（错误：${errLabel}）。` +
      '完整 payload 已流式写入临时文件，可从文件头重新读取，重试不会重复发送已处理数据，允许自动重试。',
  };
}

/** 把上游错误响应体排空，保证连接/流正常收尾（本项目每请求使用 connection: close）。 */
function drainUpstreamResponse(ures) {
  return new Promise((resolve) => {
    const done = () => resolve();
    ures.once('end', done);
    ures.once('error', done);
    ures.resume();
    setTimeout(done, 2000).unref?.();
  });
}

/**
 * 执行单次上游尝试。
 *
 * 采用 Expect: 100-continue：请求头发送后等上游 `continue` 再泵 body，
 * 这样上游若想在读 body 之前拒绝（例如 503），代理可以保证 0 字节发出。
 *
 * @returns {Promise<{ureq: http.ClientRequest, ures: http.IncomingMessage, state: AttemptState, bodyPump: Promise<void>}>}
 *          响应头到达即 resolve；body 泵在后台继续，bodyPump 永远不会 reject（错误记到 state.pumpError）。
 */
function runAttempt(opts, state) {
  const { target, headers, openBody, onBodyBytes, clientSignal, logger, metrics } = opts;

  return new Promise((resolve, reject) => {
    let settled = false;
    let pumpStarted = false;
    /** @type {Promise<void>} */
    let bodyPump = Promise.resolve();

    const ureq = http.request(
      target,
      { method: 'POST', headers },
      (ures) => {
        state.responseStatus = ures.statusCode;
        state.stage = 'response';
        if (!settled) {
          settled = true;
          resolve({ ureq, ures, state, bodyPump });
        }
      },
    );

    const fail = (err) => {
      state.stage = 'error';
      state.errorCode = err?.code;
      state.errorMessage = err?.message;
      if (!settled) {
        settled = true;
        reject(err);
      }
    };

    ureq.on('error', fail);

    if (clientSignal) {
      if (clientSignal.aborted) {
        ureq.destroy(new Error('client aborted before upstream attempt'));
      } else {
        clientSignal.addEventListener(
          'abort',
          () => {
            logger?.debug?.('client signal aborted, destroying upstream request');
            ureq.destroy(new Error('client aborted'));
          },
          { once: true },
        );
      }
    }

    /** 带背压的 body 泵：逐块写上游，write 返回 false 时等 drain。 */
    async function pumpBody(source) {
      const pumpStart = Date.now();
      try {
        for await (const chunk of source) {
          if (!chunk || chunk.length === 0) continue;
          state.bodyBytesSent += chunk.length;
          onBodyBytes?.(chunk.length, state);
          const canContinue = ureq.write(chunk);
          if (!canContinue) {
            state.drainWaits += 1;
            await new Promise((resolveDrain, rejectDrain) => {
              const cleanup = () => {
                ureq.removeListener('drain', onDrain);
                ureq.removeListener('error', onError);
                ureq.removeListener('close', onClose);
              };
              const onDrain = () => {
                cleanup();
                resolveDrain();
              };
              const onError = (e) => {
                cleanup();
                rejectDrain(e);
              };
              const onClose = () => {
                cleanup();
                rejectDrain(new Error('upstream request closed while waiting for drain'));
              };
              ureq.once('drain', onDrain);
              ureq.once('error', onError);
              ureq.once('close', onClose);
            });
          }
        }
        state.stage = 'body-sent';
        ureq.end();
      } finally {
        state.pumpMs = Date.now() - pumpStart;
      }
    }

    function startPump() {
      if (pumpStarted) return;
      pumpStarted = true;
      state.stage = 'sending-body';
      let source;
      try {
        source = openBody();
      } catch (e) {
        bodyPump = Promise.reject(e).catch((err) => {
          state.pumpError = err;
        });
        return;
      }
      // 捕获泵错误：响应头可能已到达，不能让它变成 unhandled rejection
      bodyPump = pumpBody(source)
        .then(() => {
          if (metrics) {
            metrics.counts.drainWaits += state.drainWaits || 0;
            metrics.lastPump = {
              at: new Date().toISOString(),
              route: opts.route || null,
              mode: opts.mode,
              attempt: state.attempt,
              bytes: state.bodyBytesSent,
              pumpMs: state.pumpMs,
              drainWaits: state.drainWaits || 0,
              ok: true,
            };
          }
        })
        .catch((err) => {
          state.stage = 'pump-error';
          state.pumpError = err;
          if (metrics) {
            metrics.counts.drainWaits += state.drainWaits || 0;
            metrics.lastPump = {
              at: new Date().toISOString(),
              route: opts.route || null,
              mode: opts.mode,
              attempt: state.attempt,
              bytes: state.bodyBytesSent,
              pumpMs: state.pumpMs || null,
              drainWaits: state.drainWaits || 0,
              ok: false,
              errorCode: err?.code || null,
              errorMessage: err?.message || null,
            };
          }
          logger?.warn?.('upstream body pump failed', err?.code || err?.message);
        });
    }

    ureq.on('continue', startPump);

    // 立即发送请求头（含 Expect: 100-continue）
    ureq.flushHeaders();

    // 兜底：若对端不回 100 也不立即给最终响应，100ms 后开始泵体，避免挂死。
    // 若此时已收到早期最终响应（如 503），ureq 会被重试逻辑销毁，startPump 内写操作会失败并被捕获。
    const fallback = setTimeout(() => {
      if (!pumpStarted && !ureq.destroyed) startPump();
    }, 100);
    fallback.unref?.();

    //  attempt 结束后清掉兜底定时器的引用（定时器自身 unref，不阻止进程退出）
    ureq.once('close', () => clearTimeout(fallback));
  });
}

/**
 * 带策略的转发入口。
 *
 * @param {object} opts
 * @param {string|URL} opts.target          上游 base URL
 * @param {Record<string,string>} opts.headers  已整理好的上游请求头
 * @param {'stream'|'spool'} opts.mode
 * @param {() => AsyncIterable<Buffer>|NodeJS.ReadableStream} opts.openBody 每次尝试重新打开 body
 * @param {number} [opts.maxAttempts=2]
 * @param {AbortSignal} [opts.clientSignal]
 * @param {import('./metrics.js').Metrics} [opts.metrics]
 * @param {(n:number, state:AttemptState)=>void} [opts.onBodyBytes]
 * @param {object} [opts.logger]
 * @param {string} [opts.route]
 */
export async function forwardWithRetry(opts) {
  const maxAttempts = opts.maxAttempts ?? 2;
  const metrics = opts.metrics;

  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    /** @type {AttemptState} */
    const state = {
      attempt,
      stage: 'init',
      bodyBytesSent: 0,
      responseStatus: null,
      errorCode: null,
      errorMessage: null,
      pumpError: null,
      pumpMs: 0,
      drainWaits: 0,
    };
    metrics && (metrics.counts.upstreamAttempts += 1);

    let attemptResult;
    try {
      attemptResult = await runAttempt(opts, state);
    } catch (err) {
      const decision = decideRetry({
        error: err,
        bodyBytesSent: state.bodyBytesSent,
        mode: opts.mode,
        attempt,
        maxAttempts,
      });
      metrics?.recordDecision({
        phase: 'transport-error',
        route: opts.route,
        mode: opts.mode,
        attempt,
        retry: decision.retry,
        code: decision.code,
        reason: decision.reason,
        bytesForwarded: state.bodyBytesSent,
        errorCode: err?.code || null,
        errorMessage: err?.message || null,
      });
      if (decision.retry) {
        metrics.counts.retries += 1;
        opts.logger?.info?.(
          `attempt ${attempt} failed pre-body (${err?.code || err?.message}); retrying from spool`,
        );
        await sleep(25 * attempt);
        continue;
      }
      return { ok: false, attempts: attempt, decision, state, error: { code: err?.code, message: err?.message } };
    }

    const { ures, ureq, bodyPump } = attemptResult;
    state.responseStatus = ures.statusCode;

    // 上游在读 body 之前给出可重试的 5xx（本项目 flaky 后端的 fail-once-503 场景）
    const earlyRetryable =
      ures.statusCode >= 500 &&
      state.bodyBytesSent === 0 &&
      opts.mode === 'spool' &&
      attempt < maxAttempts &&
      (ures.headers['x-mchain-retryable'] === '1' || [502, 503, 504].includes(ures.statusCode));

    if (earlyRetryable) {
      const decision = decideRetry({
        status: ures.statusCode,
        bodyBytesSent: 0,
        mode: opts.mode,
        attempt,
        maxAttempts,
      });
      metrics?.recordDecision({
        phase: 'early-response',
        route: opts.route,
        mode: opts.mode,
        attempt,
        retry: true,
        code: decision.code,
        reason: decision.reason,
        bytesForwarded: 0,
        upstreamStatus: ures.statusCode,
      });
      metrics.counts.retries += 1;
      opts.logger?.info?.(`upstream early ${ures.statusCode} before body; replaying spool (attempt ${attempt + 1})`);
      await drainUpstreamResponse(ures);
      ureq.destroy();
      await sleep(25 * attempt);
      continue;
    }

    // 成功拿到最终响应（2xx/4xx 等都交给上层原样回传；本项目的失败场景以连接重置/503 表达）
    return { ok: true, attempts: attempt, attempt: { ureq, ures, state, bodyPump } };
  }

  // 理论上循环内要么 return 要么 continue；兜底
  const decision = decideRetry({ bodyBytesSent: 0, mode: opts.mode, attempt: maxAttempts, maxAttempts });
  return { ok: false, attempts: maxAttempts, decision };
}

/**
 * @typedef {Object} AttemptState
 * @property {number} attempt
 * @property {string} stage
 * @property {number} bodyBytesSent
 * @property {number|null} responseStatus
 * @property {string|null} errorCode
 * @property {string|null} errorMessage
 * @property {Error|null} pumpError
 * @property {number} pumpMs  发送泵从启动到源耗尽/出错的墙钟毫秒
 * @property {number} drainWaits  等待上游 drain 的次数
 */
