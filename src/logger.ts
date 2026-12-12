import os from 'os';

import { LoggerConfig, LogEntry, LogLevel } from './types';

const PERMANENT_STATUS_CODES = new Set([400, 401, 403, 404, 413, 422]);
const FETCH_TIMEOUT_MS = 10_000;
const SIGINT_HARD_TIMEOUT_MS = 15_000;
const SHUTDOWN_FLUSH_WAIT_MS = FETCH_TIMEOUT_MS + 500;
// Maximum wall-clock time shutdown() will spend draining before giving up.
const SHUTDOWN_DRAIN_DEADLINE_MS = 30_000;
const MIN_BATCH_SIZE = 1;
const MAX_BATCH_SIZE = 100; // matches the backend's POST /v1/logs/batch limit
const MIN_QUEUE_SIZE = 100;
const MAX_LEVEL_LENGTH = 50;
// MAX_MESSAGE_LENGTH is a byte limit (UTF-8 encoded), not a character count.
const MAX_MESSAGE_LENGTH = 65_536; // 64 KB — prevents 413 infinite-retry on very large messages
const MAX_TRACE_ID_LENGTH = 200;
const MAX_SERVICE_LENGTH = 200;
const TRUNCATION_SUFFIX = ' [truncated]';
// Pre-compute byte length so the truncation path avoids a redundant Buffer allocation.
const TRUNCATION_SUFFIX_BYTES = Buffer.byteLength(TRUNCATION_SUFFIX, 'utf8');
// Shared regex for stripping non-printable ASCII from custom levels and trace IDs.
// Both fields use the same allowed set; a single constant avoids silent divergence.
const PRINTABLE_ASCII_RE = /[^\x20-\x7E]/g;
// Prune dead WeakRef shells from the instances Set when it exceeds this size.
const INSTANCES_PRUNE_THRESHOLD = 1_000;
// Allowed URL schemes — restricts SSRF to intended HTTP(S) endpoints.
const ALLOWED_SCHEMES = new Set(['http:', 'https:']);
// Keys that must be stripped from metadata to prevent prototype-pollution vectors
// reaching the backend or any downstream consumer that uses Object.assign/spread.
const PROTO_POLLUTION_KEYS = new Set(['__proto__', 'constructor', 'prototype']);
// 429 rate-limit handling: cap Retry-After at 1 minute; default to 5 s when header absent.
const MAX_RETRY_AFTER_MS = 60_000;
const DEFAULT_RETRY_AFTER_MS = 5_000;

function safeFiniteInt(value: unknown, fallback: number, warn?: (msg: string) => void): number {
  const emit = warn ?? console.warn;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    if (value !== undefined && value !== null) {
      emit(`[logira-sdk] config value ${String(value)} is not a finite number — using default ${fallback}`);
    }
    return fallback;
  }
  const truncated = Math.trunc(value);
  if (truncated !== value) {
    emit(`[logira-sdk] config value ${value} is not an integer — truncated to ${truncated}`);
  }
  return truncated;
}

// Truncate a string so its UTF-8 byte length does not exceed maxBytes, without
// splitting a multi-byte character. Buffer.toString('utf8') replaces incomplete
// sequences with the replacement character (U+FFFD); walking back past continuation
// bytes (10xxxxxx) avoids that by landing on a clean character boundary.
function truncateToUtf8Bytes(str: string, maxBytes: number): string {
  const buf = Buffer.from(str, 'utf8');
  if (buf.length <= maxBytes) return str;
  let end = maxBytes;
  while (end > 0 && (buf[end]! & 0xc0) === 0x80) end--;
  return buf.slice(0, end).toString('utf8');
}

/**
 * Batching logger for the Logira structured-logging platform.
 *
 * **Lifecycle:** Call `shutdown()` before your process exits to flush the
 * remaining queue. The SDK registers `beforeExit`, `SIGINT`, and `SIGTERM`
 * handlers automatically. For direct `process.exit()` calls, also wire up
 * your own handler:
 *
 * ```ts
 * process.on('SIGTERM', async () => {
 *   await logger.shutdown();
 *   process.exit(0);
 * });
 * ```
 *
 * **Batching:** Entries are buffered locally and sent in batches of up to
 * `batchSize` entries. A batch is sent when the queue reaches `batchSize` or
 * when `flushInterval` elapses, whichever comes first.
 *
 * **`flush()`:** Calling `flush()` while a batch is already in-flight joins
 * the in-flight promise rather than starting a new send. `flush()` never
 * rejects.
 */
export class Logger {
  // --- static registry: one set of process handlers shared across all instances ---
  private static readonly instances = new Set<WeakRef<Logger>>();
  private static handlersRegistered = false;
  // Prevents a double-SIGINT/SIGTERM from firing process.exit(0) while the first
  // handler is still draining, which would silently drop in-flight batches with a
  // clean exit code. Reset before process.exit so a future refactor that removes
  // the exit call does not leave the flag permanently set.
  private static sigintInProgress = false;
  // Stored so deregisterProcessHandlers() can remove them exactly — prevents
  // listener accumulation across module reloads (e.g. Jest resetModules).
  private static _beforeExitHandler: (() => void) | null = null;
  private static _signalHandler: (() => void) | null = null;

  private static registerProcessHandlers(): void {
    if (Logger.handlersRegistered) return;
    Logger.handlersRegistered = true;

    Logger._beforeExitHandler = () => {
      for (const ref of Logger.instances) {
        const instance = ref.deref();
        if (instance) {
          instance.onBeforeExit();
        } else {
          Logger.instances.delete(ref);
        }
      }
    };

    // Shared handler for both SIGINT and SIGTERM — both are graceful-shutdown signals.
    // SIGTERM is used by Docker, Kubernetes, systemd, and PM2; SIGINT by Ctrl+C.
    Logger._signalHandler = () => {
      if (Logger.sigintInProgress) return;
      Logger.sigintInProgress = true;

      // Keep the timer ref'd so the event loop stays alive until it fires,
      // guaranteeing the hard exit fires even if all other work completes first.
      const hardExit = setTimeout(() => process.exit(1), SIGINT_HARD_TIMEOUT_MS);

      const liveInstances: Logger[] = [];
      for (const ref of Logger.instances) {
        const inst = ref.deref();
        if (inst) liveInstances.push(inst);
      }

      // shutdown() never rejects (flush() swallows all errors), so .catch is a
      // last-resort safety net for unexpected throws.
      Promise.all(liveInstances.map(i => i.shutdown()))
        .then(() => { Logger.sigintInProgress = false; clearTimeout(hardExit); process.exit(0); })
        .catch(() => { Logger.sigintInProgress = false; process.exit(1); });
    };

    process.on('beforeExit', Logger._beforeExitHandler);
    process.on('SIGINT', Logger._signalHandler);
    process.on('SIGTERM', Logger._signalHandler);
  }

  // Called when the last instance shuts down so listeners do not accumulate
  // across module reloads (e.g. Jest test suites using jest.resetModules()).
  private static _deregisterProcessHandlers(): void {
    if (!Logger.handlersRegistered) return;
    if (Logger._beforeExitHandler) {
      process.removeListener('beforeExit', Logger._beforeExitHandler);
      Logger._beforeExitHandler = null;
    }
    if (Logger._signalHandler) {
      process.removeListener('SIGINT', Logger._signalHandler);
      process.removeListener('SIGTERM', Logger._signalHandler);
      Logger._signalHandler = null;
    }
    Logger.handlersRegistered = false;
  }

  private static pruneDeadRefs(): void {
    for (const ref of Logger.instances) {
      if (!ref.deref()) Logger.instances.delete(ref);
    }
  }

  // --- instance state ---
  private readonly apiKey: string;
  private readonly endpoint: string;
  private readonly batchSize: number;
  private readonly maxQueueSize: number;
  private readonly service?: string;
  private readonly hostname?: string;
  private readonly environment?: string;
  private readonly onError?: (message: string) => void;
  // Store the WeakRef as an instance field so shutdown() can remove this instance
  // from the registry in O(1) rather than scanning the entire set.
  private readonly _instanceRef: WeakRef<Logger>;
  private queue: LogEntry[] = [];
  private timer: NodeJS.Timeout;
  // Stores the active flush Promise so shutdown() can await it directly instead of
  // polling a boolean flag, eliminating the concurrent-flush window that a force-clear
  // of a boolean would create.
  private activeFlush: Promise<void> | null = null;
  private isShutdown = false;
  // beforeExitAttempted stays true once set to prevent an infinite beforeExit loop:
  // if the flush re-queues entries (network error), the queue is non-empty and Node.js
  // would re-emit beforeExit, causing an endless cycle. The trade-off is that if the
  // process survives the failed flush and exits later, the queue is not retried.
  // Callers that need a guaranteed drain must call shutdown() explicitly.
  private beforeExitAttempted = false;
  // Epoch ms before which flush() should skip sending — set after a 429 response
  // to honour the server's Retry-After window without busy-retrying.
  private _retryBlockedUntil = 0;

  constructor(config: LoggerConfig) {
    if (!/^lgr_(sandbox|live)_[0-9a-f]{64}$/.test(config.apiKey)) {
      throw new Error('[logira-sdk] invalid apiKey — expected format: lgr_(sandbox|live)_<64 hex chars>');
    }

    const rawEndpoint = config.endpoint ?? 'http://localhost:3000';
    let parsedEndpoint: URL;
    try {
      parsedEndpoint = new URL(rawEndpoint);
    } catch {
      // Strip credentials from the displayed URL to avoid leaking them to stderr/APM.
      const safe = rawEndpoint.replace(/:\/\/[^@]+@/, '://***@');
      throw new Error(`[logira-sdk] invalid endpoint "${safe}" — must be a valid URL`);
    }
    if (!ALLOWED_SCHEMES.has(parsedEndpoint.protocol)) {
      throw new Error(`[logira-sdk] endpoint scheme "${parsedEndpoint.protocol}" is not allowed — use http: or https:`);
    }
    // Reconstruct from parsed components to strip any embedded credentials
    // (user:pass@host) so they are never leaked in error log output.
    const cleanPath = parsedEndpoint.pathname.replace(/\/+$/, '');
    this.endpoint = `${parsedEndpoint.origin}${cleanPath}`;
    // Warn if the path already contains /v1 — the SDK appends /v1/logs/batch
    // automatically, so including it in the endpoint causes a double prefix.
    if (cleanPath.endsWith('/v1') || cleanPath.includes('/v1/')) {
      // onError hasn't been stored yet, so use it directly from config with a try/catch.
      const earlyWarn = config.onError ?? console.warn;
      try { earlyWarn('[logira-sdk] endpoint path appears to include a "/v1" prefix — the SDK appends "/v1/logs/batch" automatically. Remove "/v1" from your endpoint to avoid a doubled path.'); } catch { /* swallow */ }
    }
    this.apiKey = config.apiKey;
    this.onError = config.onError;

    if (config.endpoint === undefined && process.env.NODE_ENV === 'production') {
      this._diag('[logira-sdk] endpoint is using the development default (http://localhost:3000) — set the endpoint option in production.');
    }

    const rawBatchSize = safeFiniteInt(config.batchSize, 20, msg => this._diag(msg));
    this.batchSize = Math.min(Math.max(rawBatchSize, MIN_BATCH_SIZE), MAX_BATCH_SIZE);
    if (config.batchSize !== undefined && this.batchSize !== rawBatchSize) {
      // Show the original user-supplied value so the message is actionable even when
      // safeFiniteInt truncated a float (e.g. 0.9 → 0) before the range clamp.
      this._diag(`[logira-sdk] batchSize ${config.batchSize} (resolved to integer ${rawBatchSize}) out of range [${MIN_BATCH_SIZE}, ${MAX_BATCH_SIZE}] — clamped to ${this.batchSize}`);
    }
    // Enforce a minimum queue size independent of batchSize so small batchSize values
    // (e.g. batchSize: 1) don't create an aggressively tiny buffer that drops entries
    // almost immediately.
    this.maxQueueSize = Math.max(this.batchSize * 5, MIN_QUEUE_SIZE);
    const trimmedService = config.service?.trim();
    if (config.service !== undefined && config.service !== trimmedService && !trimmedService) {
      this._diag('[logira-sdk] service name contained only whitespace — ignoring');
    }
    let svc = trimmedService || undefined;
    if (svc) {
      // Apply the same non-printable sanitization as custom levels and trace IDs.
      const stripped = svc.replace(PRINTABLE_ASCII_RE, '');
      if (stripped !== svc) {
        this._diag('[logira-sdk] service name contained non-printable characters — stripped');
        svc = stripped || undefined;
      }
      if (svc && svc.length > MAX_SERVICE_LENGTH) {
        this._diag(`[logira-sdk] service name exceeds ${MAX_SERVICE_LENGTH} characters — truncated`);
        svc = svc.slice(0, MAX_SERVICE_LENGTH);
      }
    }
    this.service = svc;
    // Sanitize hostname the same way as service: strip non-printable ASCII and cap
    // length. os.hostname() is OS-controlled and typically safe, but no external
    // value should bypass the payload-size guard applied to other string fields.
    // Omit entirely rather than sending a misleading sentinel for empty strings
    // (some minimal container environments return "").
    let rawHostname: string | undefined = os.hostname() || undefined;
    if (rawHostname) {
      const strippedHostname = rawHostname.replace(PRINTABLE_ASCII_RE, '');
      if (strippedHostname !== rawHostname) {
        this._diag('[logira-sdk] hostname contained non-printable characters — stripped');
        rawHostname = strippedHostname || undefined;
      }
      if (rawHostname && rawHostname.length > MAX_SERVICE_LENGTH) {
        this._diag(`[logira-sdk] hostname exceeds ${MAX_SERVICE_LENGTH} characters — truncated`);
        rawHostname = rawHostname.slice(0, MAX_SERVICE_LENGTH);
      }
    }
    this.hostname = rawHostname;
    // Sanitize NODE_ENV the same way as service: strip non-printable ASCII and cap
    // length. The value is developer-controlled but should not reach the backend
    // with arbitrary content. Stamp once at construction — changing process.env
    // after construction has no effect on this logger.
    let rawEnvironment: string | undefined = process.env.NODE_ENV;
    if (rawEnvironment) {
      const strippedEnv = rawEnvironment.replace(PRINTABLE_ASCII_RE, '');
      if (strippedEnv !== rawEnvironment) {
        this._diag('[logira-sdk] NODE_ENV contained non-printable characters — stripped');
        rawEnvironment = strippedEnv || undefined;
      }
      if (rawEnvironment && rawEnvironment.length > MAX_SERVICE_LENGTH) {
        this._diag(`[logira-sdk] NODE_ENV exceeds ${MAX_SERVICE_LENGTH} characters — truncated`);
        rawEnvironment = rawEnvironment.slice(0, MAX_SERVICE_LENGTH);
      }
    }
    this.environment = rawEnvironment;

    const resolvedFlushInterval = safeFiniteInt(config.flushInterval, 5000, msg => this._diag(msg));
    const clampedFlushInterval = Math.max(resolvedFlushInterval, 100);
    if (resolvedFlushInterval < 100) {
      this._diag(`[logira-sdk] flushInterval ${resolvedFlushInterval} ms is below the minimum of 100 ms — clamped to 100 ms`);
    }
    this.timer = setInterval(() => void this.flush(), clampedFlushInterval);
    this.timer.unref();

    this._instanceRef = new WeakRef(this);
    Logger.instances.add(this._instanceRef);
    // Opportunistically prune dead WeakRef shells so the Set does not grow
    // unboundedly in long-running processes that create many short-lived loggers.
    if (Logger.instances.size > INSTANCES_PRUNE_THRESHOLD) {
      Logger.pruneDeadRefs();
    }
    Logger.registerProcessHandlers();
  }

  // Route all SDK diagnostic messages through the caller-supplied onError callback
  // when present, falling back to console.error. The try/catch prevents a throwing
  // onError from disrupting the logger's own control flow.
  private _diag(message: string): void {
    if (this.onError) {
      try { this.onError(message); } catch { /* swallow */ }
    } else {
      console.error(message);
    }
  }

  // One best-effort flush on normal exit; no retry (see beforeExitAttempted comment above).
  private onBeforeExit(): void {
    if (this.queue.length > 0 && !this.activeFlush && !this.beforeExitAttempted && !this.isShutdown) {
      this.beforeExitAttempted = true;
      void this.flush();
    }
  }

  // Serialize metadata at enqueue time so failures are isolated per-entry, not per-batch.
  // The SDK may inject { _logira_sdk_error: string } when metadata fails serialization.
  private serializeMetadata(metadata?: Record<string, unknown>): Record<string, unknown> | undefined {
    if (metadata == null) return undefined;
    try {
      // The JSON reviver strips prototype-pollution keys at every nesting level.
      // JSON.parse itself is immune to __proto__ pollution in V8, but passing these
      // keys through to backend storage or any downstream consumer that spreads
      // metadata objects could still trigger pollution.
      let pollutionKeyStripped = false;
      const parsed: unknown = JSON.parse(
        JSON.stringify(metadata),
        (key, value) => {
          if (PROTO_POLLUTION_KEYS.has(key)) { pollutionKeyStripped = true; return undefined; }
          return value;
        },
      );
      if (pollutionKeyStripped) {
        this._diag('[logira-sdk] metadata contained a reserved key (__proto__, constructor, or prototype) — it was stripped before sending');
      }
      if (typeof parsed !== 'object' || Array.isArray(parsed) || parsed === null) {
        return { _logira_sdk_error: 'metadata must be a plain object' };
      }
      return parsed as Record<string, unknown>;
    } catch {
      return { _logira_sdk_error: 'metadata contained a non-serializable value and was dropped' };
    }
  }

  private createEntry(level: string, message: string, metadata?: Record<string, unknown>, traceId?: unknown): LogEntry {
    let safeTraceId: string | undefined;
    if (traceId != null) {
      // Coerce to string, strip non-printable chars, and cap length to prevent
      // oversized trace IDs from causing 413 errors (same treatment as custom levels).
      // Wrap in try/catch — a traceId with a throwing toString() / [Symbol.toPrimitive]
      // must not propagate out of enqueue() to the caller (same defensive pattern as
      // custom() level coercion). On failure the trace ID is silently dropped; the
      // log entry is still sent.
      try {
        const coerced = String(traceId).replace(PRINTABLE_ASCII_RE, '').slice(0, MAX_TRACE_ID_LENGTH);
        safeTraceId = coerced || undefined;
      } catch {
        this._diag('[logira-sdk] traceId could not be converted to a string — trace ID dropped from entry');
      }
    }
    return {
      level,
      message,
      metadata: this.serializeMetadata(metadata),
      environment: this.environment,
      service: this.service,
      hostname: this.hostname,
      trace_id: safeTraceId,
    };
  }

  private enqueue(level: string, message: string, metadata?: Record<string, unknown>, traceId?: unknown): void {
    if (this.isShutdown) {
      this._diag('[logira-sdk] log entry dropped — logger has already been shut down');
      return;
    }

    // Coerce and validate message.
    const safeMessage = typeof message === 'string' ? message : String(message);
    if (typeof message !== 'string') {
      this._diag('[logira-sdk] message must be a string — coerced automatically');
    }
    // Check byte length, not character count — the backend enforces a byte limit and
    // multi-byte Unicode characters (emoji, CJK) can push a string over 64 KB even
    // when its .length is within range.
    const truncatedMessage = Buffer.byteLength(safeMessage, 'utf8') > MAX_MESSAGE_LENGTH
      ? truncateToUtf8Bytes(safeMessage, MAX_MESSAGE_LENGTH - TRUNCATION_SUFFIX_BYTES) + TRUNCATION_SUFFIX
      : safeMessage;

    if (this.queue.length >= this.maxQueueSize) {
      // Trigger a flush before dropping so the queue has a chance to drain
      // rather than unconditionally evicting the oldest entry. Skip if a flush
      // is already in-flight — calling flush() again would be a no-op and the
      // entry would be dropped while that flush is still running anyway.
      if (!this.activeFlush) void this.flush();
      this.queue.shift();
      this._diag(`[logira-sdk] queue full (limit: ${this.maxQueueSize}) — oldest log entry dropped. Consider increasing batchSize or flushInterval.`);
    }
    this.queue.push(this.createEntry(level, truncatedMessage, metadata, traceId));
    if (this.queue.length >= this.batchSize) void this.flush();
  }

  public info(message: string, metadata?: Record<string, unknown>, traceId?: string): void {
    this.enqueue('info' satisfies LogLevel, message, metadata, traceId);
  }

  public warn(message: string, metadata?: Record<string, unknown>, traceId?: string): void {
    this.enqueue('warn' satisfies LogLevel, message, metadata, traceId);
  }

  public error(message: string, metadata?: Record<string, unknown>, traceId?: string): void {
    this.enqueue('error' satisfies LogLevel, message, metadata, traceId);
  }

  public debug(message: string, metadata?: Record<string, unknown>, traceId?: string): void {
    this.enqueue('debug' satisfies LogLevel, message, metadata, traceId);
  }

  public custom(level: unknown, message: string, metadata?: Record<string, unknown>, traceId?: string): void {
    if (level == null) {
      this._diag('[logira-sdk] custom() level must not be null or undefined — entry dropped');
      return;
    }
    // String(symbol) throws TypeError — use symbol.toString() instead, which returns 'Symbol(description)'.
    // Any other exotic toString failure is also caught and results in an entry drop.
    let levelStr: string;
    try {
      levelStr = typeof level === 'symbol' ? level.toString() : String(level);
    } catch {
      this._diag('[logira-sdk] custom() level could not be converted to a string — entry dropped');
      return;
    }
    const safeLevel = levelStr.replace(PRINTABLE_ASCII_RE, '').slice(0, MAX_LEVEL_LENGTH);
    if (!safeLevel) {
      this._diag('[logira-sdk] custom() level resolved to an empty string after sanitization — entry dropped');
      return;
    }
    this.enqueue(safeLevel, message, metadata, traceId);
  }

  /** Flush the queue immediately. Returns a promise that resolves when the
   *  current batch is delivered (or permanently dropped). If a flush is already
   *  in-flight, returns the existing promise — it does not start a second send.
   *  Outside of shutdown, skips sending if a 429 Retry-After window is active.
   *  Never rejects. */
  public flush(): Promise<void> {
    if (this.activeFlush) return this.activeFlush;
    // Bypass the rate-limit window during shutdown so the drain loop can attempt
    // to send remaining entries rather than spinning at microtask speed until the
    // 30 s deadline expires. The rate-limit window is still respected during normal
    // (non-shutdown) operation to avoid hammering a rate-limited endpoint.
    if (!this.isShutdown && Date.now() < this._retryBlockedUntil) return Promise.resolve();
    if (!this.queue.length) return Promise.resolve();

    const batch = this.queue.splice(0, this.batchSize);

    let body: string;
    try {
      body = JSON.stringify({ logs: batch });
    } catch (serializeError) {
      // metadata was already serialized per-entry in createEntry; this branch is unreachable
      // in practice. Re-queue the batch so entries are not silently dropped.
      const action = this.isShutdown ? 'entries dropped (shutdown in progress)' : 're-queuing entries';
      this._diag(`[logira-sdk] failed to serialize batch, ${action}: ${serializeError}`);
      if (!this.isShutdown) {
        this.queue = [...batch, ...this.queue].slice(0, this.maxQueueSize);
      }
      return Promise.resolve();
    }

    const controller = new AbortController();
    const fetchTimeout = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);

    this.activeFlush = fetch(`${this.endpoint}/v1/logs/batch`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': this.apiKey,
      },
      body,
      signal: controller.signal,
    })
      .then(response => {
        // Always cancel the body so undici can return the socket to its pool promptly,
        // regardless of status code. Failing to do so on 2xx responses causes connection
        // pool exhaustion under high-throughput logging workloads.
        void response.body?.cancel();
        if (!response.ok) {
          if (PERMANENT_STATUS_CODES.has(response.status)) {
            this._diag(`[logira-sdk] permanent error HTTP ${response.status} — dropping batch of ${batch.length} entries`);
          } else {
            if (response.status === 429) {
              // Honour Retry-After to avoid hammering a rate-limited endpoint.
              // RFC 7231 allows either a delta-seconds integer ("30") or an HTTP-date
              // ("Wed, 20 Nov 2024 00:00:00 GMT"). Parse both formats.
              // Cap at MAX_RETRY_AFTER_MS to prevent a server from blocking the SDK
              // indefinitely with a very large header value.
              const retryAfterRaw = response.headers.get('Retry-After');
              let delayMs = DEFAULT_RETRY_AFTER_MS;
              if (retryAfterRaw != null) {
                let parsed: number;
                if (/^\d+(\.\d+)?$/.test(retryAfterRaw)) {
                  // delta-seconds format — strict pattern rejects "30abc" and "30 60"
                  parsed = parseFloat(retryAfterRaw) * 1000;
                } else {
                  // HTTP-date format
                  const targetMs = Date.parse(retryAfterRaw);
                  parsed = Number.isNaN(targetMs) ? DEFAULT_RETRY_AFTER_MS : targetMs - Date.now();
                }
                delayMs = Number.isFinite(parsed) && parsed > 0
                  ? Math.min(parsed, MAX_RETRY_AFTER_MS)
                  : DEFAULT_RETRY_AFTER_MS;
              }
              this._retryBlockedUntil = Date.now() + delayMs;
              this._diag(`[logira-sdk] HTTP 429 — retry blocked for ${Math.round(delayMs / 1000)} s`);
            }
            throw new Error(`HTTP ${response.status}`);
          }
        }
      })
      .catch(error => {
        if ((error as { name?: string })?.name === 'AbortError') {
          this._diag(`[logira-sdk] fetch timed out after ${FETCH_TIMEOUT_MS} ms — batch will be re-queued`);
        } else if ((error as { message?: string })?.message !== 'HTTP 429') {
          // 429 already has its own specific message emitted in .then(); skip the generic log
          // to avoid printing two diagnostics for a single rate-limit response.
          this._diag(`[logira-sdk] ${error}`);
        }
        // When shutting down, skip the queue rebuild: re-inserting the failed batch could
        // cause duplicate sends if the drain loop has already moved past these entries.
        // Consequence: failed batches during shutdown are permanently dropped — shutdown()
        // does not guarantee delivery when the endpoint is unavailable.
        if (!this.isShutdown) {
          const rebuilt = [...batch, ...this.queue];
          if (rebuilt.length > this.maxQueueSize) {
            this._diag(`[logira-sdk] queue overflow after failed flush — ${rebuilt.length - this.maxQueueSize} entries dropped`);
          }
          this.queue = rebuilt.slice(0, this.maxQueueSize);
        }
      })
      .finally(() => {
        clearTimeout(fetchTimeout);
        this.activeFlush = null;
      });

    return this.activeFlush!;
  }

  /** Drain the queue and release resources. Safe to call multiple times.
   *  Blocks for at most `SHUTDOWN_DRAIN_DEADLINE_MS` (30 s). Failed batches
   *  during shutdown are permanently dropped — this method does not guarantee
   *  delivery when the endpoint is unreachable. */
  public async shutdown(): Promise<void> {
    this.isShutdown = true;
    clearInterval(this.timer);
    // Clear any active rate-limit window as a defensive reset. flush() already
    // bypasses _retryBlockedUntil when isShutdown is true, but resetting here
    // keeps the state tidy and covers the in-flight flush await below.
    this._retryBlockedUntil = 0;
    // O(1) removal using the stored WeakRef rather than scanning the entire set.
    Logger.instances.delete(this._instanceRef);
    // Deregister process listeners when the last instance shuts down so they do not
    // accumulate across module reloads (e.g. Jest test suites using jest.resetModules()).
    if (Logger.instances.size === 0) {
      Logger._deregisterProcessHandlers();
    }

    // Await the in-flight flush directly rather than polling a flag, so the drain loop
    // starts only after the previous fetch has fully resolved or been aborted.
    // Race against SHUTDOWN_FLUSH_WAIT_MS so a stalled socket cannot block indefinitely.
    if (this.activeFlush) {
      let deadlineHandle: ReturnType<typeof setTimeout> | null = null;
      const deadline = new Promise<void>(r => { deadlineHandle = setTimeout(r, SHUTDOWN_FLUSH_WAIT_MS); });
      await Promise.race([this.activeFlush, deadline]);
      // Always clear the deadline timer so it does not hold the event loop open
      // when activeFlush resolved first.
      if (deadlineHandle !== null) clearTimeout(deadlineHandle);
    }

    // Drain the full queue up to SHUTDOWN_DRAIN_DEADLINE_MS total wall time.
    // isShutdown prevents new enqueue() calls from extending the queue.
    // Note: failed batches are dropped (not re-queued when isShutdown is true).
    // If the endpoint is unavailable, each timed-out flush takes FETCH_TIMEOUT_MS
    // and the drain deadline may be reached before the queue is fully emptied.
    // For SIGINT/SIGTERM-driven shutdowns the SIGINT_HARD_TIMEOUT_MS (15 s) also
    // applies. Call shutdown() proactively before signals are expected for a
    // guaranteed drain.
    let deadlineExpired = false;
    let drainDeadlineHandle: ReturnType<typeof setTimeout> | null = null;
    const drainDeadline = new Promise<void>(r => {
      drainDeadlineHandle = setTimeout(() => {
        deadlineExpired = true;
        if (this.queue.length > 0) {
          this._diag(`[logira-sdk] shutdown drain deadline reached — ${this.queue.length} entries dropped`);
          this.queue = [];
        }
        r();
      }, SHUTDOWN_DRAIN_DEADLINE_MS);
    });

    while (this.queue.length > 0 && !deadlineExpired) {
      await Promise.race([this.flush(), drainDeadline]);
    }

    if (drainDeadlineHandle !== null) clearTimeout(drainDeadlineHandle);
  }
}
