// 可中止发送的本地 HTTP 客户端。
//
// 能力：
//  - 用 node:http 直接发请求，body 可以是 Buffer 或异步块生成器（大体积不整段构造）；
//  - 写入时尊重 drain 背压，并统计 drain 等待次数；
//  - 支持外部 AbortSignal，以及 abortAfterBytes（发够约 N 字节后主动销毁连接）；
//  - 本地中止时用 abortPromise 与响应竞速，无论 Node 内部抛出的是
//    ClientAbortError 还是 socketCloseListener 产生的原始 `Error: aborted`(ECONNRESET)，
//    调用方都只会收到归一化的 ClientAbortError；
//  - 响应头先到也能正确读取响应体；发送泵在响应结束后的报错被吞掉（提前 502/重置场景）。

import http from 'node:http';
import { encodeFrame } from './protocol.js';

export class ClientAbortError extends Error {
  constructor(message = 'client aborted sending') {
    super(message);
    this.name = 'ClientAbortError';
    this.code = 'CLIENT_ABORTED';
  }
}

function isAbortLike(err) {
  return (
    err?.name === 'ClientAbortError' ||
    err?.code === 'CLIENT_ABORTED' ||
    err?.code === 'ABORT_ERR' ||
    err?.name === 'AbortError' ||
    err?.code === 'ERR_STREAM_PREMATURE_CLOSE' ||
    (err?.code === 'ECONNRESET' && /aborted/i.test(err?.message || ''))
  );
}

function toClientAbortError(err) {
  if (err instanceof ClientAbortError) return err;
  return new ClientAbortError(err?.message || 'client aborted sending');
}

/**
 * 读取响应体。默认缓存为 Buffer；传 onResponse 时可流式消费（用于大回显的哈希统计）。
 */
function readResponseBody(res, onResponse) {
  if (typeof onResponse === 'function') {
    return Promise.resolve(onResponse(res)).then((result) => ({ body: null, streamResult: result }));
  }
  return new Promise((resolve, reject) => {
    const chunks = [];
    res.on('data', (c) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
    res.on('end', () => resolve({ body: Buffer.concat(chunks) }));
    res.on('error', reject);
  });
}

/**
 * 发送一次带路由帧的请求。
 * @returns {Promise<{status:number, headers:http.IncomingHttpHeaders, trailers:NodeJS.Dict<string>, body:Buffer|null, json:any, streamResult?:any, timing:{uploadMs:number,totalMs:number,drainWaits:number}}>}
 */
export async function sendRequest(opts) {
  const {
    baseUrl,
    route,
    mode,
    scenario,
    slowMs,
    slowBlock,
    frameExtra,
    payload,
    signal: externalSignal,
    abortAfterBytes,
    onProgress,
    onResponse,
    headers: extraHeaders,
    timeoutMs = 30000,
  } = opts;

  const frame = encodeFrame({ route, mode, scenario, slowMs, slowBlock, extra: frameExtra });

  // 归一化 payload 为 { size?, iterable }
  let payloadSize;
  /** @type {AsyncIterable<Buffer>|Buffer[]} */
  let payloadIterable;
  if (payload == null) {
    payloadSize = 0;
    payloadIterable = [];
  } else if (Buffer.isBuffer(payload) || payload instanceof Uint8Array) {
    payloadSize = payload.length;
    payloadIterable = [Buffer.from(payload)];
  } else if (typeof payload.chunks === 'function') {
    payloadSize = payload.size;
    payloadIterable = payload.chunks();
  } else if (typeof payload[Symbol.asyncIterator] === 'function' || typeof payload[Symbol.iterator] === 'function') {
    payloadIterable = payload;
  } else {
    throw new TypeError('unsupported payload type');
  }

  const totalLength = payloadSize != null ? frame.length + payloadSize : undefined;
  const url = new URL(baseUrl);

  // 本地中止控制器：外部 signal 与 abortAfterBytes 都接到这里
  const controller = new AbortController();
  let userAborted = false;
  const abort = (reason) => {
    userAborted = true;
    if (!controller.signal.aborted) controller.abort(reason);
  };
  if (externalSignal) {
    if (externalSignal.aborted) {
      abort(externalSignal.reason instanceof Error ? externalSignal.reason : new ClientAbortError('external signal already aborted'));
    } else {
      externalSignal.addEventListener(
        'abort',
        () => abort(externalSignal.reason instanceof Error ? externalSignal.reason : new ClientAbortError('external abort signal')),
        { once: true },
      );
    }
  }

  // 中止竞速 promise：控制器一 abort 就以 ClientAbortError 拒绝，
  // 不依赖 Node socket 错误事件的具体形态与时序
  const abortPromise = new Promise((_, reject) => {
    controller.signal.addEventListener(
      'abort',
      () => {
        const reason = controller.signal.reason;
        reject(toClientAbortError(reason instanceof Error ? reason : new ClientAbortError('aborted')));
      },
      { once: true },
    );
  });

  const reqHeaders = {
    'content-type': 'application/octet-stream',
    ...(totalLength != null ? { 'content-length': String(totalLength) } : {}),
    ...(extraHeaders || {}),
  };

  const req = http.request(
    {
      protocol: url.protocol,
      hostname: url.hostname,
      port: url.port || (url.protocol === 'https:' ? 443 : 80),
      path: url.pathname + url.search,
      method: 'POST',
      headers: reqHeaders,
    },
    () => {},
  );

  let responseReceived = false;
  /** @type {(res:http.IncomingMessage)=>void} */
  let resolveResponse;
  /** @type {(e:Error)=>void} */
  let rejectResponse;
  const responsePromise = new Promise((resolve, reject) => {
    resolveResponse = resolve;
    rejectResponse = reject;
    req.on('response', (res) => {
      responseReceived = true;
      resolve(res);
    });
    req.on('error', (err) => {
      // 本地已发起中止时，错误以 abortPromise 的归一化结果为准；这里仅兜底
      if (userAborted || controller.signal.aborted) {
        rejectResponse(toClientAbortError(err));
      } else {
        reject(err);
      }
    });
  });

  const timeoutTimer = setTimeout(() => {
    abort(new ClientAbortError(`client timeout after ${timeoutMs}ms`));
    try {
      req.destroy(new ClientAbortError(`timeout ${timeoutMs}ms`));
    } catch {
      // ignore
    }
  }, timeoutMs);
  timeoutTimer.unref?.();

  const startedAt = Date.now();
  let uploadMs = 0;
  let drainWaits = 0;
  let pumpError = null;
  let pumpSettled = false;

  // 发送泵：帧 + payload 顺序写入，带背压与中止阈值
  const pump = (async () => {
    const pumpStart = Date.now();
    let sent = 0;
    const allChunks = (async function* () {
      yield frame;
      for await (const chunk of payloadIterable) yield chunk;
    })();

    for await (const chunk of allChunks) {
      if (controller.signal.aborted) {
        throw toClientAbortError(controller.signal.reason instanceof Error ? controller.signal.reason : new ClientAbortError('aborted'));
      }
      const len = chunk.length;
      sent += len;
      onProgress?.(Math.max(0, sent - frame.length));

      // 达到中止阈值：在写越界块之前销毁连接
      if (abortAfterBytes != null && sent - frame.length >= abortAfterBytes) {
        const err = new ClientAbortError(`abortAfterBytes reached (payload sent ~${Math.max(0, sent - frame.length)} bytes)`);
        abort(err);
        try {
          req.destroy(err);
        } catch {
          // ignore
        }
        throw err;
      }

      const ok = req.write(chunk);
      if (!ok) {
        drainWaits += 1;
        await new Promise((resolveDrain, rejectDrain) => {
          const cleanup = () => {
            req.removeListener('drain', onDrain);
            req.removeListener('error', onErr);
            req.removeListener('close', onClose);
          };
          const onDrain = () => {
            cleanup();
            resolveDrain();
          };
          const onErr = (e) => {
            cleanup();
            rejectDrain(e);
          };
          const onClose = () => {
            cleanup();
            rejectDrain(new Error('request closed while waiting for drain'));
          };
          req.once('drain', onDrain);
          req.once('error', onErr);
          req.once('close', onClose);
        });
      }
    }
    req.end();
    uploadMs = Date.now() - pumpStart;
  })();

  // 泵错误先存起来：响应可能已经到达（代理回了 502 后拆连接），此时以响应为准
  pump.then(
    () => {
      pumpSettled = true;
    },
    (err) => {
      pumpSettled = true;
      pumpError = err;
    },
  );

  let res;
  try {
    // 响应与“本地中止”竞速
    res = await Promise.race([responsePromise, abortPromise]);
  } catch (err) {
    clearTimeout(timeoutTimer);
    await pump.catch(() => {});
    if (userAborted || controller.signal.aborted || isAbortLike(err)) {
      // 优先保留本地中止时设置的、带字节数的详细原因
      const reason = controller.signal.aborted && controller.signal.reason instanceof Error ? controller.signal.reason : err;
      throw toClientAbortError(reason);
    }
    throw err;
  }

  // 响应头已到：尽快把响应体读完（验证场景需要 502 JSON）
  let body;
  let streamResult;
  try {
    ({ body, streamResult } = await readResponseBody(res, onResponse));
  } catch (err) {
    clearTimeout(timeoutTimer);
    await pump.catch(() => {});
    if (userAborted || controller.signal.aborted || isAbortLike(err)) {
      const reason = controller.signal.aborted && controller.signal.reason instanceof Error ? controller.signal.reason : err;
      throw toClientAbortError(reason);
    }
    throw err;
  }

  // 响应体已完整消费。若上传泵仍在发送（典型：上游故障后代理已回终态 502，
  // 而客户端还有剩余 body 未发），不必把剩余字节灌进一个已放弃读取的连接：
  // 主动销毁请求连接，泵的错误是预期的，吸收即可。
  if (!pumpSettled) {
    try {
      // 带错误销毁：让正在等待 drain 的泵立刻以错误结束（错误被下面的 catch 吸收）
      req.destroy(new ClientAbortError('final response received; abandoning remaining upload'));
    } catch {
      // ignore
    }
    await pump.catch(() => {});
  }
  clearTimeout(timeoutTimer);

  let json = null;
  if (body && body.length) {
    const ct = res.headers['content-type'] || '';
    if (ct.includes('application/json')) {
      try {
        json = JSON.parse(body.toString('utf8'));
      } catch {
        json = null;
      }
    }
  }

  return {
    status: res.statusCode ?? 0,
    headers: res.headers,
    trailers: res.trailers || {},
    body,
    json,
    streamResult,
    timing: { uploadMs, totalMs: Date.now() - startedAt, drainWaits },
    pumpError: pumpError && !responseReceived ? pumpError : null,
  };
}
