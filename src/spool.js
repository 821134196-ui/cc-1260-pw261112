// 临时文件 spool：把大体积请求体以流式方式落盘，内存中只保留当前块。
// 生命周期与一次请求绑定：成功、上游故障、客户端中止都会在 finally 中回收。

import { createWriteStream, createReadStream } from 'node:fs';
import { mkdir, unlink, readdir, stat } from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';
import { once } from 'node:events';

export const SPOOL_PREFIX = 'mchain-spool-';

/**
 * 创建一个 spool 文件（独占创建，避免碰撞）。
 * @param {string} dir
 */
export async function createSpool(dir) {
  await mkdir(dir, { recursive: true });
  const name = `${SPOOL_PREFIX}${process.pid}-${crypto.randomBytes(8).toString('hex')}.tmp`;
  const filePath = path.join(dir, name);
  const ws = createWriteStream(filePath, { flags: 'wx' });
  await once(ws, 'open');

  let bytes = 0;
  let endCalled = false;

  /** 供 pipeline 中的计数 Transform 调用（pipeline 直接写 writeStream）。 */
  function countBytes(n) {
    bytes += n;
  }

  /** 写入一块，自动处理背压；ws 出错时 reject。 */
  async function write(buf) {
    if (!buf || buf.length === 0) return;
    bytes += buf.length;
    if (ws.write(buf)) return;
    await new Promise((resolve, reject) => {
      const onDrain = () => {
        ws.removeListener('error', onError);
        resolve();
      };
      const onError = (err) => {
        ws.removeListener('drain', onDrain);
        reject(err);
      };
      ws.once('drain', onDrain);
      ws.once('error', onError);
    });
  }

  /**
   * 结束写入并等待 finish。注意 stream.pipeline 会自行 end 写流，
   * 因此这里必须识别 ws 已经 finished 的情况，不能再等一次 'finish'。
   */
  async function end() {
    if (ws.writableFinished) return;
    if (endCalled) {
      await once(ws, 'finish').catch(() => {});
      return;
    }
    endCalled = true;
    ws.end();
    await once(ws, 'finish');
  }

  /** 中止写入流（客户端中断/异常路径）。 */
  function destroy() {
    if (!ws.destroyed) ws.destroy();
  }

  /** 每次重放都返回一个全新的读流（重试场景可多次打开）。 */
  function createReadStream$1() {
    return createReadStream(filePath);
  }

  /** 删除临时文件；文件已不存在视为成功。 */
  async function cleanup() {
    destroy();
    try {
      await unlink(filePath);
      return true;
    } catch (e) {
      if (e.code === 'ENOENT') return false;
      throw e;
    }
  }

  return {
    dir,
    name,
    path: filePath,
    writeStream: ws,
    get bytes() {
      return bytes;
    },
    countBytes,
    write,
    end,
    destroy,
    createReadStream: createReadStream$1,
    cleanup,
  };
}

/** 列出 spool 目录中当前残留的临时文件及大小（验证/管理端点用）。 */
export async function listSpoolFiles(dir) {
  let names;
  try {
    names = await readdir(dir);
  } catch (e) {
    if (e.code === 'ENOENT') return [];
    throw e;
  }
  const out = [];
  for (const name of names) {
    if (!name.startsWith(SPOOL_PREFIX)) continue;
    try {
      const st = await stat(path.join(dir, name));
      out.push({ name, size: st.size });
    } catch {
      // 文件可能正在被删除
    }
  }
  return out;
}

/** 等待 spool 目录被清空（验证回收用）。 */
export async function waitForSpoolEmpty(dir, timeoutMs = 5000, intervalMs = 20) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const files = await listSpoolFiles(dir);
    if (files.length === 0) return true;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  return false;
}
