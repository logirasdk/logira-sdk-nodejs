# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

`logira-sdk` is the official Node.js client library for Logira. It wraps the Logira HTTP API with a batching logger that buffers entries locally and flushes them in batches.

## Commands

```bash
npm run build                    # tsc → dist/  (outputs .js + .d.ts + .d.ts.map + .js.map files)
API_KEY=lgr_sandbox_<64hex> npm run consume-test   # send 77 test logs against a running API
```

`consume-test` requires `ts-node` (`npm install` installs it as a devDependency). Optional env vars: `ENDPOINT` (default `http://localhost:3000`) and `BATCH_SIZE` (default 10).

## Architecture

Three source files:

- `src/types.ts` — `LogLevel`, `LoggerConfig`, `LogEntry` interfaces
- `src/logger.ts` — `Logger` class (the only public export that matters)
- `src/index.ts` — `export * from './logger'` + `export type * from './types'`

### Logger lifecycle

1. Constructor validates `apiKey` format (`lgr_(sandbox|live)_<64 hex>`), parses and scheme-checks `endpoint`, clamps `batchSize` and `flushInterval`, stamps and sanitizes `hostname` (via `os.hostname()`) and `environment` (via `process.env.NODE_ENV`) once — both receive the same non-printable stripping and 200-char cap applied to `service`.
2. A `setInterval` timer fires `flush()` every `flushInterval` ms (default 5000, minimum 100). The timer is `.unref()`'d so it does not keep the process alive.
3. Each `info/warn/error/debug/custom` call pushes a `LogEntry` onto `this.queue`. If the queue reaches `batchSize` (default 20), `flush()` is triggered immediately.
4. `flush()` is non-async and returns a `Promise<void>`. It coalesces concurrent calls: if `activeFlush` is already set, the existing promise is returned. On completion `.finally()` clears `activeFlush = null`.
5. A successful flush POSTs `{ logs: batch }` to `POST /v1/logs/batch`. Permanent HTTP errors (400/401/403/404/413/422) drop the batch. Transient errors prepend the batch back onto the queue up to `maxQueueSize`.
6. `shutdown()` sets `isShutdown = true`, clears the timer, sets `_retryBlockedUntil = 0`, awaits any in-flight `activeFlush` (capped at `FETCH_TIMEOUT_MS + 500 ms`), then drains the queue in a loop bounded by `SHUTDOWN_DRAIN_DEADLINE_MS` (30 s). A `deadlineExpired` boolean (set synchronously in the `setTimeout` callback) guards the loop condition to avoid an extra flush after the deadline fires.

### Process-level handlers

`Logger` maintains a static `Set<WeakRef<Logger>>` of all live instances. Process handlers (`beforeExit`, `SIGINT`, `SIGTERM`) are registered once via `registerProcessHandlers()` and iterate this set to call `shutdown()` on each instance. Dead `WeakRef` shells are pruned when the set exceeds 1000 entries. `sigintInProgress` prevents a double-SIGINT from firing `process.exit` while a drain is still running.

### Key conventions

- **No `projectId`** — the API key identifies the project. Never add `project_id` to any request body.
- **`response.ok` must be checked** — `fetch` does not throw on 4xx/5xx.
- **Response body always cancelled** — `void response.body?.cancel()` is called unconditionally before `if (!response.ok)`, not only on error responses. Skipping the cancel on 2xx holds the undici socket open and exhausts the connection pool under high throughput. Never move this call inside the error branch.
- **No client-side timestamp** — the backend generates `created_at` via Mongoose timestamps. `LogEntry` has no `timestamp` field.
- **`service`, `hostname`, and `environment` are stamped at construction** — `service` comes from `LoggerConfig`; `hostname` from `os.hostname()`; `environment` from `process.env.NODE_ENV`. All three are sanitized identically: whitespace trimmed (`service` only), non-printable ASCII stripped via `PRINTABLE_ASCII_RE`, length capped at `MAX_SERVICE_LENGTH = 200`. After stripping, all remaining characters are single-byte ASCII — this invariant means `.length === byte count` and `.slice(0, N)` is correct for subsequent length operations on these fields. No per-call override for any of them.
- **`metadata` serialized at enqueue time** — `serializeMetadata()` does `JSON.parse(JSON.stringify(metadata), reviver)` per entry with a reviver that strips `__proto__`, `constructor`, and `prototype` keys at every nesting depth. When any such key is actually stripped, a diagnostic is emitted via `_diag()`. Non-serializable values inject `{ _logira_sdk_error: string }` rather than failing the whole batch.
- **Message length cap uses bytes, not characters** — `Buffer.byteLength(message, 'utf8')` is compared against `MAX_MESSAGE_LENGTH` (65,536). Truncation calls `truncateToUtf8Bytes()` which walks back past UTF-8 continuation bytes to avoid splitting multi-byte characters. The final message is at most 65,536 bytes including the `' [truncated]'` suffix. Never revert to `.length`-based comparison.
- **`custom()` level param** — typed as `unknown`; null/undefined drops the entry. Conversion to string uses `typeof level === 'symbol' ? level.toString() : String(level)` inside a try/catch (a throwing `toString()` or `[Symbol.toPrimitive]` drops the entry). The result is stripped of non-ASCII-printable chars and capped at 50 chars. Note: `String(symbol)` does not throw in Node.js — only template literals and `+` concatenation do — but the explicit Symbol path and try/catch are kept for future-proofing.
- **`traceId` coercion in `createEntry` is wrapped in try/catch** — `String(traceId)` can throw if the value has a throwing `toString()` or `[Symbol.toPrimitive]`. On failure the trace ID is dropped and a `_diag` warning is emitted, but the log entry is still sent. Never unwrap this try/catch — an unhandled throw here would propagate out of `enqueue()` to the caller, making `logger.info()` etc. throw unexpectedly.
- **`onError` receives all construction warnings** — every diagnostic emitted during construction, including the `/v1` double-prefix check, routes through `config.onError` (checked directly before `this.onError` is assigned). The only fallback is `console.warn` for the `/v1` warning and `console.error` for all others when `onError` is not provided.
- **SSRF guard** — `endpoint` is validated against `ALLOWED_SCHEMES = new Set(['http:', 'https:'])`. Any other scheme throws at construction. A warning is emitted if the path contains `/v1` (the SDK appends `/v1/logs/batch` itself).
- **`_retryBlockedUntil` must be cleared in `shutdown()`** — if not cleared, a 429 rate-limit window active at shutdown time causes the drain loop to spin in a tight microtask loop burning CPU until `SHUTDOWN_DRAIN_DEADLINE_MS` expires and all queued entries are dropped. The field is always reset to `0` at the top of `shutdown()`.
- **`Retry-After` header supports both RFC 7231 formats** — the 429 handler detects delta-seconds (`/^\d+(\.\d+)?$/` → `parseFloat * 1000`) vs HTTP-date (falls back to `Date.parse(header) - Date.now()`). The strict regex rejects values like `"30abc"` and `"30 60"`; decimals are accepted. Both formats are capped at `MAX_RETRY_AFTER_MS` (60 s); past-dated HTTP-dates and negative deltas fall back to `DEFAULT_RETRY_AFTER_MS` (5 s). The 429 path emits one specific diagnostic in `.then()` and does NOT emit a second generic one in `.catch()` — the `.catch()` block suppresses its log when `error.message === 'HTTP 429'` to avoid duplicate messages.
- **`safeFiniteInt(value, fallback)`** — used for all numeric config fields. Rejects non-numbers, `NaN`, and `Infinity`; truncates floats via `Math.trunc`.
- **`LogLevel` ties named methods to the type** — `info/warn/error/debug` use `'level' satisfies LogLevel` so the compiler enforces the string is a valid `LogLevel`. Do not change the level literals without updating `types.ts`.
- **`module: Node16` / `target: ES2021`** — required for `WeakRef` and `moduleResolution: Node16`. Do not downgrade either.
- **`declarationMap: true`** — `.d.ts.map` files are emitted alongside `.d.ts` so IDEs navigate to the original `.ts` source rather than generated declarations.
- **`consume-test.ts` uses a CJS-safe async IIFE** — `package.json` declares `"type": "commonjs"` so top-level `await` is not allowed in `.ts` scripts. The entire async body is wrapped in `(async () => { ... })().catch(...)`.

## API endpoint reference

Both endpoints require `x-api-key` header. No JWT.

| Method | Path | Body |
|--------|------|------|
| `POST` | `/v1/logs/create` | `{ level?, message, metadata?, environment?, service?, hostname? }` |
| `POST` | `/v1/logs/batch`  | `{ logs: [...] }` — 1 to 100 entries |
