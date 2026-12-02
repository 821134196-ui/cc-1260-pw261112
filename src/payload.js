// 大体积 payload 生成器：按需产出确定性的 64KiB 块，同时增量计算 sha256。
// 任何时刻只在内存里保留一个块，验证“大输入不整段进内存”。

import crypto from 'node:crypto';

export const PAYLOAD_CHUNK = 64 * 1024;

/**
 * @param {number} size  payload 总字节数
 * @param {number} seed PRNG 种子
 */
export function makePayload(size, seed = 1) {
  const hasher = crypto.createHash('sha256');
  let generated = 0;
  let blockIndex = 0;
  let cachedDigest = null;

  /** @returns {AsyncGenerator<Buffer>} */
  async function* chunks() {
    while (generated < size) {
      const n = Math.min(PAYLOAD_CHUNK, size - generated);
      const buf = Buffer.allocUnsafe(n);
      // xorshift-ish 确定性填充；每块用 blockIndex 扰动状态，保证块间不同
      let state = (seed * 0x9e3779b9 + blockIndex * 0x85ebca6b) >>> 0;
      let i = 0;
      for (; i + 4 <= n; i += 4) {
        state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
        buf.writeUInt32LE(state, i);
      }
      for (; i < n; i += 1) {
        state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
        buf[i] = state & 0xff;
      }
      hasher.update(buf);
      generated += n;
      blockIndex += 1;
      // 让出事件循环，避免长时间占满 CPU，也让背压/计时更真实
      if ((blockIndex & 0xf) === 0) await new Promise((r) => setImmediate(r));
      yield buf;
    }
  }

  return {
    size,
    chunks,
    /** 必须在 chunks() 被完整消费后调用；结果缓存，可多次读取 */
    digest: () => {
      if (cachedDigest === null) cachedDigest = hasher.digest('hex');
      return cachedDigest;
    },
    get generatedBytes() {
      return generated;
    },
  };
}

/** 把一个响应流完整读入并算 sha256（用于小响应或需要 body 断言的场景）。 */
export async function hashStream(stream) {
  const hasher = crypto.createHash('sha256');
  let bytes = 0;
  for await (const chunk of stream) {
    hasher.update(chunk);
    bytes += chunk.length;
  }
  return { bytes, sha256: hasher.digest('hex') };
}
