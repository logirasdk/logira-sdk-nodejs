# logira-sdk

Official Node.js SDK for [Logira](https://logirasdk.com) — structured, per-project log ingestion.

## Installation

```bash
npm install logira-sdk
```

## Quick start

```typescript
import { Logger } from 'logira-sdk';

const logger = new Logger({
  apiKey: process.env.LOGIRA_API_KEY!,
});

logger.info('Server started', { port: 3000 });
logger.warn('Slow query', { table: 'orders', duration: 1843 });
logger.error('Payment failed', { orderId: 'ord_456', code: 402 });
logger.debug('Cache miss', { key: 'user:123' });
```

## Configuration

| Option          | Type                       | Default                  | Description                                                                |
|-----------------|----------------------------|--------------------------|----------------------------------------------------------------------------|
| `apiKey`        | `string`                   | **required**             | API key from your Logira project (sandbox or live)                         |
| `service`       | `string`                   | —                        | Service name attached to every log entry                                   |
| `batchSize`     | `number`                   | `20`                     | Flush when the queue reaches this many entries                             |
| `flushInterval` | `number`                   | `5000`                   | Interval between automatic flushes (ms)                                    |
| `endpoint`      | `string`                   | `https://api.logirasdk.com` | Logira API base URL                                                        |
| `environment`   | —                          | `process.env.NODE_ENV`   | Stamped once at construction; changing `NODE_ENV` after construction has no effect |
| `onError`       | `(message: string) => void`| —                        | Callback for SDK diagnostics; replaces `console.error` for operational messages |

## Log levels

```typescript
logger.info(message, metadata?, traceId?)
logger.warn(message, metadata?, traceId?)
logger.error(message, metadata?, traceId?)
logger.debug(message, metadata?, traceId?)
logger.custom(level, message, metadata?, traceId?)
```

Each call accepts a required `message` string, an optional `metadata` plain object, and an optional `traceId` string (capped at 200 characters, non-printable characters stripped). `custom()` also takes a leading `level` string for arbitrary log levels beyond the four named helpers.

## Service tagging

Tag all logs from an instance with a service name:

```typescript
const logger = new Logger({
  apiKey: process.env.LOGIRA_API_KEY,
  service: 'payments-api',
});

logger.error('Charge failed', { customerId: 'cus_abc' });
// stored with service: "payments-api"
```

## Batching and flushing

Logs are buffered locally and shipped to the API in batches. A flush is triggered:
- automatically every `flushInterval` ms (default 5s)
- when the queue reaches `batchSize` entries (default 20)
- on `beforeExit` (graceful process drain)
- on `SIGINT` (Ctrl+C)
- on `SIGTERM` (Docker, Kubernetes, systemd, PM2)

If a flush fails (network error or non-2xx response), the batch is put back at the front of the queue and retried on the next flush. **Failed batches during `shutdown()` are permanently dropped** — the SDK does not guarantee delivery when the endpoint is unreachable at exit time.

The SDK also handles HTTP 429 responses: it reads the `Retry-After` header (defaulting to 5 s) and skips sends until the window expires, capped at 60 s.

## Graceful shutdown

For long-running servers the automatic handlers cover most cases. For short-lived scripts or serverless environments, call `shutdown()` explicitly:

```typescript
await logger.shutdown(); // clears the timer and flushes remaining entries
```

Container runtimes (Docker, Kubernetes, systemd, PM2) send `SIGTERM` before killing a process. The SDK handles this automatically, but if you call `process.exit()` directly you must flush first:

```typescript
process.on('SIGTERM', async () => {
  await logger.shutdown();
  process.exit(0);
});
```

## Raw HTTP API

The SDK wraps these two endpoints. You can call them directly from any language:

```bash
# single log
curl -X POST http://localhost:3000/v1/logs/create \
  -H "x-api-key: lgr_live_..." \
  -H "Content-Type: application/json" \
  -d '{"level":"error","message":"Payment failed","metadata":{"code":402}}'

# batch (up to 100 entries)
curl -X POST http://localhost:3000/v1/logs/batch \
  -H "x-api-key: lgr_live_..." \
  -H "Content-Type: application/json" \
  -d '{"logs":[{"level":"info","message":"start"},{"level":"info","message":"done"}]}'
```
