/**
 * Smoke-test script: sends 77 log entries across all log levels and edge cases
 * against a running Logira API instance.
 *
 * Usage:
 *   API_KEY=lgr_sandbox_<64hex> npx ts-node scripts/consume-test.ts
 *
 * Optional env vars:
 *   ENDPOINT   — API base URL (default: http://localhost:3000)
 *   BATCH_SIZE — entries per batch (default: 10)
 */

import { Logger } from '../src/index';

const apiKey = process.env['API_KEY'];
if (!apiKey) {
  console.error('[consume-test] Set API_KEY=lgr_sandbox_<64hex> before running.');
  process.exit(1);
}

const endpoint = process.env['ENDPOINT'];
const batchSizeStr = process.env['BATCH_SIZE'];
const batchSize = batchSizeStr && /^\d+$/.test(batchSizeStr) ? parseInt(batchSizeStr, 10) : 10;

const logger = new Logger({
  apiKey,
  ...(endpoint ? { endpoint } : {}),
  batchSize,
  flushInterval: 2000,
  service: 'consume-test',
  onError: (msg) => console.error('[sdk]', msg),
});

// 77 entries total: 70 standard + 7 edge cases
console.log(`[consume-test] sending 77 entries (batchSize=${batchSize}) …`);

(async () => {
  // --- standard levels ---
  for (let i = 0; i < 20; i++) {
    logger.info(`info entry ${i}`, { index: i, run: 'standard' });
  }
  for (let i = 0; i < 20; i++) {
    logger.warn(`warn entry ${i}`, { index: i, run: 'standard' });
  }
  for (let i = 0; i < 20; i++) {
    logger.error(`error entry ${i}`, { index: i, run: 'standard' }, `trace-${i}`);
  }
  for (let i = 0; i < 10; i++) {
    logger.debug(`debug entry ${i}`, { index: i, run: 'standard' });
  }

  // --- edge cases ---
  logger.custom('verbose', 'custom level entry', { custom: true });
  logger.info('entry with nested metadata', { nested: { a: 1, b: { c: 2 } } });
  logger.info('entry with unicode message — 日本語テスト 🎉');
  logger.warn('entry with no metadata');
  logger.error('entry with trace id only', undefined, 'trace-edge-1');

  // metadata with pollution keys — these should be stripped by the SDK
  logger.info('metadata pollution test', {
    safe: 'value',
    __proto__: { injected: true } as unknown as string,
    nested: { __proto__: { injected: true } as unknown as string, real: 42 },
  });

  // long message to exercise the enqueue path (not near the 64 KB truncation threshold)
  const longMsg = 'x'.repeat(1000);
  logger.info(`long message: ${longMsg}`);

  await logger.shutdown();
  console.log('[consume-test] done — all entries flushed.');
})().catch(err => { console.error(err); process.exit(1); });
