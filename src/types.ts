/** The four built-in log levels accepted by the named logger methods. */
export type LogLevel = 'info' | 'warn' | 'error' | 'debug';

export interface LoggerConfig {
  /** API key for the target project. Format: `lgr_(sandbox|live)_<64 hex chars>`. */
  apiKey: string;
  /**
   * Base URL of the Logira API. Defaults to `http://localhost:3000`.
   *
   * The SDK appends `/v1/logs/batch` to this value automatically — do **not**
   * include the `/v1` path segment in the endpoint. For reverse-proxy deployments
   * with a custom path prefix (e.g. `https://proxy.example.com/logira`), include
   * the prefix but omit `/v1`.
   *
   * @example 'https://api.logirasdk.com'
   * @example 'https://proxy.example.com/logira'  // proxy strips /logira prefix
   */
  endpoint?: string;
  /**
   * Number of log entries to accumulate before sending a batch.
   * Clamped to [1, 100]. Defaults to 20.
   */
  batchSize?: number;
  /**
   * Interval in milliseconds between automatic flushes.
   * Minimum 100 ms. Defaults to 5000.
   */
  flushInterval?: number;
  /** Service name stamped on every log entry produced by this logger. */
  service?: string;
  /**
   * Optional callback for SDK diagnostic messages (dropped entries, fetch
   * errors, queue overflow, etc.). When provided, replaces `console.error`
   * for operational messages so host applications can suppress or redirect
   * SDK noise. All construction-time warnings are also routed through this
   * callback, including out-of-range numeric options, whitespace service name,
   * default endpoint in production, and the double `/v1` prefix check.
   * The callback receives a human-readable message string.
   */
  onError?: (message: string) => void;
}

/**
 * A single log entry sent to the Logira ingest API.
 * The SDK constructs these internally — do not build them manually.
 * When metadata fails serialization the SDK injects `{ _logira_sdk_error: string }`
 * in place of the original value.
 */
export interface LogEntry {
  level: string;
  message: string;
  metadata?: Record<string, unknown>;
  environment?: string;
  service?: string;
  hostname?: string;
  trace_id?: string;
}
