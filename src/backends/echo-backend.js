// 后端一：echo 后端（默认 127.0.0.1:9101 可由工厂指定端口 0）。
//
// 行为：
//  - POST /echo（或任意路径）：把收到的 payload 原样流式回显，同时增量算 sha256/字节数；
//  - 若上游请求头带 x-mchain-slow-ms / x-mchain-slow-block，则用 Pacer 按固定块、
//    固定延迟消费，制造慢速消费者，端到端验证背压；
//  - GET /__stats：返回累计请求数、字节数、最近一次哈希（验证脚本也直接读 stats 对象）。
//
// 它是标准 Node http 服务，真实 TCP 回环，不依赖任何框架。

import http from 'node:http';
import crypto from 'node:crypto';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { once } from 'node:events';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * 定速块 Transform：把任意到达的 chunk 切成固定 blockSize 的块，
 * 每块处理前等待 delayMs；同时更新哈希与字节计数。
 * 背压沿 push 返回 false -> await drain -> 暂停从 req 读取 传播。
 */
class Pacer extends Transform {
  constructor({ blockSize = 16384, delayMs = 0, hasher, stats }) {
    super({ highWaterMark: blockSize * 2 });
    this.blockSize = blockSize;
    this.delayMs = delayMs;
    this.hasher = hasher;
    this.stats = stats;
    this.bytes = 0;
    this.blocksEmitted = 0;
    this.pacedMs = 0;
    this.pushBlocked = 0;
    this.drainWaits = 0;
    this.drainWaitMs = 0;
    this._tail = Buffer.alloc(0);
    this._pacing = false;
  }

  _transform(chunk, _encoding, callback) {
    this._tail = this._tail.length ? Buffer.concat([this._tail, chunk]) : chunk;
    this._emitBlocks(callback);
  }

  async _emitBlocks(callback) {
    if (this._pacing) return; // 防御：不会并发（Transform 等上一个 callback 才调下一个 _transform）
    this._pacing = true;
    try {
      while (this._tail.length >= this.blockSize) {
        const block = this._tail.subarray(0, this.blockSize);
        this._tail = this._tail.subarray(this.blockSize);
        this.hasher.update(block);
        this.bytes += block.length;
        this.stats.bytesReceived += block.length;
        this.blocksEmitted += 1;
        if (this.delayMs > 0) {
          await sleep(this.delayMs);
          this.pacedMs += this.delayMs;
        }
        if (!this.push(Buffer.from(block))) {
          // 响应侧背压：消费者（代理->验证客户端）来不及读，等待 drain
          this.pushBlocked += 1;
          const t0 = Date.now();
          await once(this, 'drain').catch(() => {});
          this.drainWaits += 1;
          this.drainWaitMs += Date.now() - t0;
        }
      }
      callback();
    } catch (err) {
      callback(err);
    } finally {
      this._pacing = false;
    }
  }

  _flush(callback) {
    try {
      if (this._tail.length) {
        this.hasher.update(this._tail);
        this.bytes += this._tail.length;
        this.stats.bytesReceived += this._tail.length;
        this.blocksEmitted += 1;
        this.push(this._tail);
        this._tail = Buffer.alloc(0);
      }
      callback();
    } catch (err) {
      callback(err);
    }
  }
}

export function createEchoBackend({ host = '127.0.0.1', port = 0, label = 'echo' } = {}) {
  const stats = {
    label,
    requests: 0,
    bytesReceived: 0,
    slowRequests: 0,
    last: null,
    history: [],
  };

  const server = http.createServer((req, res) => {
    if (req.method === 'GET' && req.url?.startsWith('/__stats')) {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(stats));
      return;
    }
    if (req.method === 'GET' && req.url?.startsWith('/__health')) {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, backend: label }));
      return;
    }

    stats.requests += 1;
    const slowMs = Math.max(0, Number(req.headers['x-mchain-slow-ms'] ?? 0) || 0);
    const slowBlock = Math.max(256, Number(req.headers['x-mchain-slow-block'] ?? 16384) || 16384);
    if (slowMs > 0) stats.slowRequests += 1;

    const hasher = crypto.createHash('sha256');
    const pacer = new Pacer({ blockSize: slowBlock, delayMs: slowMs, hasher, stats });

    res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'x-echo-backend': label,
      'x-slow-ms': String(slowMs),
    });

    pipeline(req, pacer, res)
      .then(() => {
        const record = {
          at: new Date().toISOString(),
          bytes: pacer.bytes,
          sha256: hasher.digest('hex'),
          slowMs,
          slowBlock,
          blocks: pacer.blocksEmitted,
          pacedMs: pacer.pacedMs,
          pushBlocked: pacer.pushBlocked,
          drainWaits: pacer.drainWaits,
          drainWaitMs: pacer.drainWaitMs,
        };
        stats.last = record;
        stats.history.push(record);
        if (stats.history.length > 50) stats.history.shift();
      })
      .catch((err) => {
        // 客户端/代理中止或 reset 都会走到这里，属于验证中的预期路径
        stats.lastError = { code: err?.code || null, message: err?.message || String(err), at: new Date().toISOString() };
        if (!res.writableEnded && !res.destroyed) {
          try {
            res.destroy();
          } catch {
            // ignore
          }
        }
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
            // 强制关闭保活连接
            server.closeAllConnections?.();
          }),
      });
    });
  });
}
