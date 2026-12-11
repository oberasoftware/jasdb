# JasDB Logging Guidance

## Purpose

JasDB logs should help an operator understand database lifecycle, storage and index failures, REST activity, security outcomes, and recovery behavior without exposing stored documents or authentication material. The codebase uses SLF4J; keep logging independent of a concrete backend.

## Levels

- `ERROR`: an unexpected failure prevents an operation or leaves a component unable to continue safely. Include the exception once at the boundary that handles or terminates the operation.
- `WARN`: a rejected or degraded operation that an operator may need to investigate, such as invalid configuration, denied authentication, recoverable corruption, failed cleanup, or retry exhaustion.
- `INFO`: low-frequency lifecycle and operational milestones such as instance start/stop, service enablement, storage open/close, index rebuild completion, cluster membership changes, and significant recovery actions.
- `DEBUG`: request flow, authorization decisions, selected query/index strategy, cache decisions, and detailed state transitions useful during investigation.
- `TRACE`: per-record, per-key, per-block, or tight-loop detail. Keep it disabled in normal operation and guard expensive argument construction.

Do not use `INFO` for every entity, block, query result, or HTTP request in a hot path. High-volume operations should emit summaries with counts and durations rather than one message per item.

## Message Style

- Use SLF4J placeholders instead of string concatenation.
- Start with the operation or outcome and follow it with stable `key={}` fields.
- Include identifiers needed to correlate behavior, but only when they are not secret or full user payloads.
- Use consistent units: `durationMs`, `sizeBytes`, `offsetBytes`, `count`, `limit`, and `attempt`.
- Include the exception as the final logging argument when its stack trace adds value.
- Avoid logging the same exception at every layer. A lower layer may add context by wrapping it; the handling boundary should normally own the stack trace.

Example:

```java
long startedAt = System.nanoTime();
LOG.info("Index rebuild started instance={} bag={} index={}", instanceId, bagName, indexName);

try {
    int indexedRecords = rebuildIndex();
    LOG.info("Index rebuild completed instance={} bag={} index={} count={} durationMs={}",
            instanceId, bagName, indexName, indexedRecords, elapsedMillis(startedAt));
} catch (JasDBStorageException e) {
    LOG.error("Index rebuild failed instance={} bag={} index={}", instanceId, bagName, indexName, e);
    throw e;
}
```

## Useful Context by Area

For database and storage lifecycle, prefer safe fields such as:

- `instance`, `bag`, `index`, `writer`, and a sanitized relative file name.
- `count`, `sizeBytes`, `offsetBytes`, `durationMs`, and recovery phase.
- Whether an operation was create, open, close, flush, compact, rebuild, commit, rollback, or recover.

For REST and connector operations, prefer:

- HTTP method and route template rather than a full URI containing query data.
- Response status, result count, `durationMs`, and safe instance/bag/index identifiers.
- A request or correlation ID if one is introduced consistently.
- Remote host only when needed for security or network diagnostics and after considering privacy and proxy behavior.

For security operations, prefer:

- Outcome (`succeeded`, `denied`, `expired`, `invalid`) and safe username when operationally necessary.
- Requested object path and `AccessMode`, provided the object path contains no user payload or secret.
- Never emit credential values or material from a `UserSession`.

## Sensitive and High-Volume Data

Never log:

- Passwords, password hashes, password salts, client secrets, or credentials objects.
- Access tokens, session IDs paired with tokens, authorization headers, cookies, or token response bodies.
- Encrypted content keys, decrypted content keys, encryption keys, IV material, or decrypted user/grant metadata.
- Raw entities, complete entity JSON, property values, query values, full request/response bodies, or database file contents.
- Full filesystem paths when they reveal deployment layout or user-controlled path data.

Session IDs and usernames can still be sensitive. Use them only when required for diagnosis, never alongside a token or secret, and avoid them in routine success logs.

The repository contains legacy debug statements that may print tokens, sessions, users, entities, or request context. Treat these as debt, not as examples to follow. When modifying such a flow, remove or redact unsafe logging within the touched scope and add a focused test if practical.

## Performance and Reliability

- Do not serialize an entity, materialize an iterator, or build a large collection only to log it.
- Guard expensive debug or trace argument construction with `LOG.isDebugEnabled()` or `LOG.isTraceEnabled()`.
- Keep logging outside critical sections when possible.
- A logging failure or formatting choice must not change database correctness.
- Use monotonic time (`System.nanoTime()`) for elapsed durations and wall-clock time only for timestamps supplied by the logging backend.
- Aggregate repeated retry, corruption, or cache messages to prevent log flooding.

Logs support investigation; they are not a substitute for `StatisticsMonitor` measurements or future metrics. Keep existing statistics instrumentation intact when changing nearby logging.

## Review Checklist

Before adding a log statement, ask:

1. Will this message help diagnose an operator-visible state or failure?
2. Is the level appropriate for its expected frequency?
3. Could any argument contain credentials, document content, query values, cryptographic material, or an unsafe path?
4. Are field names and units consistent?
5. Is the exception logged once at the right boundary?
6. Does argument construction add work in a hot path?
