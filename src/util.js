// 通用小工具：休眠、轮询等待、目录清理。全部零依赖。

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * 轮询直到 predicate 为真或超时。
 * @param {() => (boolean|Promise<boolean>)} predicate
 * @param {{timeout?: number, interval?: number}} [opts]
 */
export async function waitFor(predicate, { timeout = 3000, interval = 20 } = {}) {
  const deadline = Date.now() + timeout;
  // 先立即试一次，多数情况下无需等待
  while (Date.now() <= deadline) {
    try {
      if (await predicate()) return true;
    } catch {
      // 目录可能尚未创建等，继续轮询
    }
    await sleep(interval);
  }
  return false;
}

/** 安全删除目录（递归、强制）。 */
export async function rmrf(target) {
  const { rm } = await import('node:fs/promises');
  await rm(target, { recursive: true, force: true });
}
