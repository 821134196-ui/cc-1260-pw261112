// 路由首段（routing frame）编解码。
//
// 请求体的第一个 segment 是一段 ASCII 控制帧，以空行（\n\n）结束：
//
//   MCHAIN-FRAME/1\n
//   X-Route: echo\n
//   X-Mode: stream\n
//   X-Scenario: reset-after-bytes:131072\n
//   X-Slow-Ms: 1\n
//   X-Slow-Block: 16384\n
//   \n
//   <后续全部字节都是 payload>
//
// 前置中间件只消费这一帧来做路由/投递策略判定；帧之后的字节交给后置模块：
//   - stream 模式：把“帧之后已读出来的残余字节 + socket 上的剩余流”继续透传给后端；
//   - spool  模式：把完整 payload 流式写入临时文件，后置模块再从文件重读整段。

export const FRAME_MAGIC = 'MCHAIN-FRAME/1';
export const FRAME_DELIMITER = Buffer.from('\n\n');
export const FRAME_MAX_BYTES = 8192;

export class FrameError extends Error {
  constructor(message, code = 'BAD_ROUTING_FRAME') {
    super(message);
    this.name = 'FrameError';
    this.code = code;
  }
}

/**
 * @param {{
 *   route: string,
 *   mode?: 'stream' | 'spool',
 *   scenario?: string,
 *   slowMs?: number | string,
 *   slowBlock?: number | string,
 *   extra?: Record<string, string>,
 * }} desc
 * @returns {Buffer} 完整帧字节（含结尾 \n\n）
 */
export function encodeFrame(desc) {
  const lines = [FRAME_MAGIC];
  const put = (key, value) => {
    if (value === undefined || value === null || value === '') return;
    lines.push(`${key}: ${value}`);
  };
  put('X-Route', desc.route);
  put('X-Mode', desc.mode);
  put('X-Scenario', desc.scenario);
  put('X-Slow-Ms', desc.slowMs);
  put('X-Slow-Block', desc.slowBlock);
  if (desc.extra) {
    for (const [k, v] of Object.entries(desc.extra)) put(k, v);
  }
  // 每个头一行（\n），最后再补一个空行（\n）形成 \n\n 分隔符
  return Buffer.from(lines.join('\n') + '\n\n', 'utf8');
}

/**
 * 从一个 Node Readable 流中精确读取路由帧。
 *
 * 关键：帧可能与 payload 落在同一个 chunk 里。这里把分隔符之后的字节作为
 * `remainder` 原样返回——它们已经从 socket 读出但尚未交给下游，调用方必须
 * 把 remainder 拼回 payload 流的最前面，保证字节一个不丢、顺序不变。
 *
 * 读取期间流处于 paused 模式；返回后调用方再以 pipe / async iterator 消费。
 *
 * @returns {Promise<{frame: Buffer, desc: RouteDesc, remainder: Buffer|null, frameLength: number}>}
 */
export function readFrame(stream, { maxBytes = FRAME_MAX_BYTES } = {}) {
  return new Promise((resolve, reject) => {
    let acc = Buffer.alloc(0);
    let settled = false;

    const cleanup = () => {
      stream.removeListener('readable', onReadable);
      stream.removeListener('error', onError);
      stream.removeListener('end', onEnd);
      stream.removeListener('aborted', onAborted);
    };

    const finish = (err, value) => {
      if (settled) return;
      settled = true;
      cleanup();
      if (err) reject(err);
      else resolve(value);
    };

    const onReadable = () => {
      let chunk;
      try {
        // read() 不带参数：读出当前内部缓冲的所有 chunk
        while ((chunk = stream.read()) !== null) {
          acc = acc.length ? Buffer.concat([acc, chunk]) : chunk;
          const idx = acc.indexOf(FRAME_DELIMITER);
          if (idx !== -1) {
            const end = idx + FRAME_DELIMITER.length;
            const frame = Buffer.from(acc.subarray(0, end));
            const tail = acc.subarray(end);
            let desc;
            try {
              desc = parseFrame(frame);
            } catch (e) {
              finish(e);
              return;
            }
            finish(null, {
              frame,
              frameLength: frame.length,
              desc,
              remainder: tail.length ? Buffer.from(tail) : null,
            });
            return;
          }
          if (acc.length > maxBytes) {
            finish(new FrameError(`路由帧超过上限 ${maxBytes} 字节且未遇到分隔符`));
            return;
          }
        }
      } catch (e) {
        finish(e);
      }
    };

    const onError = (err) => finish(err instanceof FrameError ? err : new FrameError(`读取路由帧时流错误: ${err?.message || err}`, 'FRAME_STREAM_ERROR'));
    const onEnd = () => finish(new FrameError('请求体在路由帧结束前中断（缺少 \\n\\n 分隔符）', 'FRAME_TRUNCATED'));
    const onAborted = () => finish(new FrameError('客户端在发送路由帧期间中止连接', 'CLIENT_ABORTED'));

    stream.on('readable', onReadable);
    stream.on('error', onError);
    stream.on('end', onEnd);
    stream.on('aborted', onAborted);

    // 数据可能在监听挂上之前就已缓冲
    onReadable();
  });
}

/**
 * @param {Buffer} frame
 * @returns {{route: string, mode?: 'stream'|'spool', scenario?: string, slowMs?: number, slowBlock?: number, raw: Record<string,string>}}
 */
export function parseFrame(frame) {
  const text = frame.toString('utf8');
  const block = text.endsWith('\n\n') ? text.slice(0, -2) : text.replace(/\n+$/, '');
  const lines = block.split('\n');
  if (lines[0].trim() !== FRAME_MAGIC) {
    throw new FrameError(`路由帧魔数不匹配，期望 ${FRAME_MAGIC}，实际 ${JSON.stringify(lines[0])}`);
  }
  const raw = {};
  for (const line of lines.slice(1)) {
    const sep = line.indexOf(':');
    if (sep === -1) continue;
    const key = line.slice(0, sep).trim().toLowerCase();
    const value = line.slice(sep + 1).trim();
    raw[key] = value;
  }
  const route = raw['x-route'];
  if (!route) throw new FrameError('路由帧缺少 X-Route 字段');
  const mode = raw['x-mode'];
  if (mode !== undefined && mode !== 'stream' && mode !== 'spool') {
    throw new FrameError(`X-Mode 只能是 stream 或 spool，收到 ${JSON.stringify(mode)}`);
  }
  const num = (v) => (v === undefined ? undefined : Number(v));
  return {
    route,
    mode: mode || undefined,
    scenario: raw['x-scenario'] || undefined,
    slowMs: num(raw['x-slow-ms']),
    slowBlock: num(raw['x-slow-block']),
    raw,
  };
}
