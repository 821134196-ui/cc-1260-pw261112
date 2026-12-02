#!/usr/bin/env node
// 本地启动整套链：代理(默认 8080) + echo 后端(9101) + flaky 后端(9102)。
// 用法：node bin/serve.js [--proxy-port 8080] [--echo-port 9101] [--flaky-port 9102] [--spool-dir ./.run/spool]

import path from 'node:path';
import os from 'node:os';
import { fileURLToPath } from 'node:url';
import { createProxyServer } from '../src/server.js';
import { createEchoBackend } from '../src/backends/echo-backend.js';
import { createFlakyBackend } from '../src/backends/flaky-backend.js';
import { consoleLogger } from '../src/metrics.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');

function parseArgs(argv) {
  const args = {
    proxyPort: Number(process.env.PROXY_PORT || 8080),
    echoPort: Number(process.env.ECHO_PORT || 9101),
    flakyPort: Number(process.env.FLAKY_PORT || 9102),
    spoolDir: process.env.SPOOL_DIR || path.join(ROOT, '.run', 'spool'),
  };
  for (let i = 2; i < argv.length; i += 1) {
    const a = argv[i];
    const next = argv[i + 1];
    if (a === '--proxy-port') args.proxyPort = Number(next);
    else if (a === '--echo-port') args.echoPort = Number(next);
    else if (a === '--flaky-port') args.flakyPort = Number(next);
    else if (a === '--spool-dir') args.spoolDir = next;
    else if (a === '--help' || a === '-h') {
      console.log(`用法: node bin/serve.js [选项]
  --proxy-port   代理监听端口（默认 8080）
  --echo-port    echo 后端端口（默认 9101）
  --flaky-port   flaky 故障后端端口（默认 9102）
  --spool-dir    临时文件目录（默认 ${path.join(ROOT, '.run', 'spool')}；也可用 os.tmpdir）
`);
      process.exit(0);
    }
  }
  return args;
}

const args = parseArgs(process.argv);
const logger = consoleLogger;

const echo = await createEchoBackend({ port: args.echoPort, logger });
const flaky = await createFlakyBackend({ port: args.flakyPort });
const proxy = await createProxyServer({
  port: args.proxyPort,
  echoUrl: echo.url,
  flakyUrl: flaky.url,
  spoolDir: args.spoolDir,
  logger,
});

console.log('');
console.log('=== pointwise-delivery 中间件链已启动 ===');
console.log(`  代理链      : ${proxy.url}`);
console.log(`  echo 后端   : ${echo.url}  (慢消费由帧内 X-Slow-Ms/X-Slow-Block 控制)`);
console.log(`  flaky 后端  : ${flaky.url}  (场景 ok / fail-once-503 / reset-after-bytes:<N>)`);
console.log(`  spool 目录  : ${args.spoolDir}`);
console.log('  管理端点    : GET /__admin/metrics  GET /__admin/spool');
console.log('');
console.log('示例：');
console.log(`  node bin/client.js --route echo --mode stream --bytes 1048576`);
console.log(`  node bin/client.js --route flaky --mode spool --scenario fail-once-503 --bytes 1048576`);
console.log(`  node bin/client.js --route flaky --mode stream --scenario reset-after-bytes:131072 --bytes 4194304`);
console.log(`  node bin/client.js --route echo --mode stream --bytes 67108864 --abort-after 2097152`);
console.log('');
console.log('Ctrl+C 退出。');

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`\n收到 ${signal}，正在关闭...`);
  await Promise.allSettled([proxy.close(), echo.close(), flaky.close()]);
  console.log('已关闭，spool 残留检查：', path.join(os.tmpdir(), 'mchain-spool-*'));
  process.exit(0);
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
