// 进程内指标：计数、重试决策流水、spool 生命周期计数。
// 验证脚本直接读这个对象做断言；同时代理暴露 /__admin/metrics 供 curl 观察。

export class Metrics {
  constructor() {
    this.startedAt = new Date().toISOString();
    this.counts = {
      requests: 0,
      routedEcho: 0,
      routedFlaky: 0,
      unknownRoutes: 0,
      badFrames: 0,
      clientAborts: 0,
      upstreamAttempts: 0,
      retries: 0,
      retryDenied: 0,
      streamRequests: 0,
      spoolRequests: 0,
      bytesForwarded: 0,
      // 上游发送泵在 ureq.write 返回 false 后等待 drain 的总次数（背压证据）
      drainWaits: 0,
    };
    /** 最近一次上游 body 泵的耗时/drain 统计（验证背压用） */
    this.lastPump = null;
    this.spool = {
      filesCreated: 0,
      filesCompleted: 0,
      filesRemoved: 0,
      bytesSpooled: 0,
      active: 0,
      abortDuringSpool: 0,
    };
    /** @type {Array<Record<string, unknown>>} 每次重试决策（含被拒绝的原因码） */
    this.decisions = [];
    /** 最近的请求摘要，便于排障 */
    this.recent = [];
  }

  recordDecision(decision) {
    this.decisions.push({ at: new Date().toISOString(), ...decision });
    if (this.decisions.length > 200) this.decisions.shift();
    if (decision.retry === false) this.counts.retryDenied++;
  }

  recordRequest(summary) {
    this.recent.push({ at: new Date().toISOString(), ...summary });
    if (this.recent.length > 50) this.recent.shift();
  }

  snapshot() {
    return {
      startedAt: this.startedAt,
      counts: { ...this.counts },
      spool: { ...this.spool },
      lastPump: this.lastPump ? { ...this.lastPump } : null,
      decisions: this.decisions.slice(-30),
      recent: this.recent.slice(-20),
    };
  }
}

/** 静默 logger，验证脚本用；bin/serve 用 console。 */
export const silentLogger = {
  info() {},
  warn() {},
  error() {},
  debug() {},
};

export const consoleLogger = {
  info: (...a) => console.log('[chain]', ...a),
  warn: (...a) => console.warn('[chain:warn]', ...a),
  error: (...a) => console.error('[chain:error]', ...a),
  debug: (...a) => {
    if (process.env.DEBUG_CHAIN) console.debug('[chain:debug]', ...a);
  },
};
