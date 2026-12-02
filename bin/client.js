#!/usr/bin/env node
// 命令行客户端：构造路由帧 + 确定性 payload 发送给代理，打印结果/原因。
// 用法见 `node bin/client.js --help`。

import crypto from 'node:crypto';
import { sendRequest, ClientAbortError } from '../src/client.js';
import { makePayload } from '../src/payload.js';

function parseArgs(argv) {
  const args = {
    url: process.env.PROXY_URL || 'http://127.0.0.1:8080',
    route: 'echo',
    mode: undefined, // 不指定则由代理按路由默认
    scenario: undefined,
    bytes: 256 * 1024,
    seed: 1,
    abortAfter: undefined,
    slowMs: undefined,
    slowBlock: undefined,
    timeoutMs: 60_000,
    asJson: false,
  };
  for (let i = 2; i < argv.length; i += 1) {
    const a = argv[i];
    const v = argv[i + 1];
    const need = () => {
      if (v === undefined || v.startsWith('--')) throw new Error(`参数 ${a} 缺少值`);
      i += 1;
      return v;
    };
    switch (a) {
      case '--url': args.url = need(); break;
      case '--route': args.route = need(); break;
      case '--mode': args.mode = need(); break;
      case '--scenario': args.scenario = need(); break;
      case '--bytes': args.bytes = Number(need()); break;
      case '--seed': args.seed = Number(need()); break;
      case '--abort-after': args.abortAfter = Number(need()); break;
      case '--slow-ms': args.slowMs = Number(need()); break;
      case '--slow-block': args.slowBlock = Number(need()); break;
      case '--timeout-ms': args.timeoutMs = Number(need()); break;
      case '--json': args.asJson = true; break;
      case '-h':
      case '--help':
        console.log(`用法: node bin/client.js [选项]
  --url <url>              代理地址（默认 http://127.0.0.1:8080，或 PROXY_URL）
  --route <echo|flaky>     路由（默认 echo）
  --mode <stream|spool>    投递模式（默认由路由决定：echo=stream, flaky=spool）
  --scenario <name>        flaky 场景：ok | fail-once-503 | reset-after-bytes:<N>
  --bytes <n>              payload 字节数（默认 262144）
  --seed <n>               确定性 PRNG 种子（默认 1）
  --abort-after <n>        发送约 n 字节后主动中止连接
  --slow-ms <ms>           echo 后端每块延迟（背压演示）
  --slow-block <n>         echo 定速块大小（默认 16384）
  --timeout-ms <n>         超时（默认 60000）
  --json                   只输出 JSON 结果
`);
        process.exit(0);
      default:
        throw new Error(`未知参数 ${a}`);
    }
  }
  return args;
}

const args = parseArgs(process.argv);
const payload = makePayload(args.bytes, args.seed);
const started = Date.now();

try {
  const result = await sendRequest({
    baseUrl: args.url,
    route: args.route,
    mode: args.mode,
    scenario: args.scenario,
    slowMs: args.slowMs,
    slowBlock: args.slowBlock,
    payload,
    abortAfterBytes: args.abortAfter,
    timeoutMs: args.timeoutMs,
    onProgress: args.asJson ? undefined : (sent) => {
      if (sent % (4 * 1024 * 1024) < 64 * 1024) {
        process.stderr.write(`\r  已发送 payload ${(sent / 1048576).toFixed(1)} MiB / ${(args.bytes / 1048576).toFixed(1)} MiB`);
      }
    },
  });

  if (!args.asJson) process.stderr.write('\n');

  // 校验回显/回执哈希（若响应体是 octet-stream 回显）
  let bodySha = null;
  if (result.body && result.headers['content-type']?.includes('application/octet-stream')) {
    bodySha = crypto.createHash('sha256').update(result.body).digest('hex');
  }

  const out = {
    ok: result.status >= 200 && result.status < 300,
    status: result.status,
    timing: { ...result.timing, wallMs: Date.now() - started },
    responseJson: result.json,
    bodyBytes: result.body?.length ?? 0,
    echoedSha256: bodySha,
    expectedPayloadSha256: payload.digest(),
    hashMatch: bodySha ? bodySha === payload.digest() : (result.json?.sha256 ? result.json.sha256 === payload.digest() : null),
    reasonCode: result.json?.reasonCode || null,
    reason: result.json?.reason || null,
    bytesForwarded: result.json?.bytesForwarded ?? null,
  };

  if (args.asJson) {
    console.log(JSON.stringify(out, null, 2));
  } else {
    console.log(`状态: ${result.status}  耗时: wall=${out.timing.wallMs}ms upload=${result.timing.uploadMs}ms`);
    if (result.json) console.log('响应 JSON:', JSON.stringify(result.json, null, 2));
    if (bodySha) console.log(`回显哈希: ${bodySha}${out.hashMatch ? '  ✅ 与发送 payload 一致' : '  ❌ 不一致'}`);
    if (out.reasonCode) console.log(`\n无法重试原因码: ${out.reasonCode}\n具体原因: ${out.reason}`);
  }

  // 502 且带 reasonCode 属于“预期的故障验证结果”，退出码用 2 便于脚本判断
  if (result.status >= 500) process.exit(2);
  process.exit(0);
} catch (err) {
  if (!args.asJson) process.stderr.write('\n');
  const aborted = err instanceof ClientAbortError || err?.code === 'CLIENT_ABORTED' || err?.name === 'AbortError';
  const out = {
    ok: false,
    aborted,
    error: err?.name || 'Error',
    code: err?.code || null,
    message: err?.message || String(err),
    wallMs: Date.now() - started,
  };
  if (args.asJson) console.log(JSON.stringify(out, null, 2));
  else console.error(aborted ? `客户端已中止发送: ${out.message}` : `请求失败: ${out.code || ''} ${out.message}`);
  process.exit(aborted ? 3 : 1);
}
