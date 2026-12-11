# JasDB Coding Guide

## Purpose

This guide defines the baseline for new and changed code in JasDB. The repository contains long-lived code with mixed formatting and conventions. Improve the lines needed for the task, but do not reformat unrelated files or turn a focused fix into a broad modernization.

Clarity, correctness, compatibility, and diagnosability matter more than reducing line count.

## Java and Build Baseline

- Use Java 25 language and library features only when they fit the affected modules and do not break a documented public contract.
- Build with Maven from the repository root so inter-module dependencies resolve consistently.
- Use the versions managed by the parent POM. Do not declare a second version in a child module without a specific compatibility reason.
- Before adding a dependency, check whether the parent or another internal module already provides the capability.
- Keep dependency direction aligned with the module map in [agent-descriptor.md](agent-descriptor.md); avoid cycles and presentation-layer dependencies in core APIs.

## General Readability

- Use four spaces, never tabs, in new or changed lines.
- Use braces for every `if`, `else`, `for`, `while`, and `do` body, including single statements.
- Put one statement on each line and keep non-empty blocks multi-line.
- Keep lines within the configured Checkstyle maximum of 180 characters.
- Prefer guard clauses when they make invalid or exceptional cases obvious.
- Extract complex boolean expressions into well-named predicates or local variables.
- Avoid nested ternaries, assignments in conditions, and hidden side effects.
- Use explicit imports and do not introduce wildcard or unused imports.
- Comments explain reasons, invariants, format choices, or compatibility constraints; they should not narrate obvious code.

Example:

```java
if (requestContext.getUserSession() == null) {
    throw new JasDBSecurityException("Unable to authorize request without a session");
}

for (IndexField indexField : indexFields) {
    validate(indexField);
}
```

## Naming and APIs

- Classes and interfaces use nouns that describe a responsibility; methods use verbs or verb phrases.
- Boolean names read as predicates, such as `enabled`, `hasGrant`, `isClientRequest`, or `canWrite`.
- Include units in names such as `timeoutMillis`, `pageSizeBytes`, or `durationNanos`.
- Use established JasDB vocabulary consistently: instance, bag, entity, property, index, record, grant, session, and request context.
- Avoid generic names such as `data`, `object`, `item`, or `manager` when a more precise domain name is available.
- Preserve source and binary compatibility for published APIs unless the task explicitly authorizes a breaking change.
- Prefer adding behavior behind an existing interface boundary. When changing an interface, inspect embedded, REST, connector, console, cluster, and test implementations and callers.
- Do not expose internal persistence classes through `jasdb_api` or REST DTOs.

## Classes and Methods

- Keep a method at one level of abstraction and focused on one coherent operation.
- Separate validation, authorization, format parsing, storage mutation, and response mapping when combining them obscures failure behavior.
- Prefer constructor injection for required collaborators in new code. Match framework constraints when changing legacy Spring XML or component wiring.
- Make mutable state private and minimize its scope.
- Use immutable values for keys, descriptors, configuration snapshots, and command inputs where practical.
- Document thread-safety expectations for shared components, caches, iterators, writers, and background services.
- Do not catch an exception only to ignore it. Translate it at a boundary, add useful context, or allow it to propagate according to the public contract.
- Catch the narrowest practical exception. Preserve the cause when translating failures.
- Close streams, channels, iterators, locks, and other resources deterministically, preferably with try-with-resources or an explicit `finally` where required.

## Storage, Index, and Transaction Code

Storage changes require extra care because a small error can corrupt durable user data.

- Preserve record, block, metadata, and index format invariants. State byte order, sizes, offsets, and sentinel values explicitly when they are not self-evident.
- Validate lengths, offsets, counts, identifiers, and checksums before allocation or file access.
- Never trust a value read from disk merely because JasDB wrote it previously; corrupted or partial files must fail in a controlled way.
- Avoid integer overflow when calculating positions, sizes, page boundaries, or buffer capacities.
- Do not publish partially initialized state to caches or concurrent readers.
- Keep lock acquisition order stable and minimize work while holding locks.
- Make ownership of buffers and streams clear. Do not reuse or mutate values after handing them to another component unless that contract is explicit.
- Define what happens when a write, flush, index update, or metadata update fails partway through an operation.
- Keep index and record mutations consistent. Add a recovery or rollback path when atomicity cannot be guaranteed by the current layer.
- Avoid unbounded reads, result accumulation, recursion, or caches based on user-controlled data.
- Treat rebuild, truncate, remove, and cleanup paths as destructive operations and test their exact scope.

## Queries and Entity Mapping

- Keep query construction independent of storage execution so conditions remain testable.
- Preserve ordering, limit, and iterator semantics across local and remote APIs.
- Validate field names, operators, sort input, limits, and parsed path conditions at the boundary.
- Do not silently coerce an unsupported property type. Return or throw a clear contract-level error.
- Maintain round-trip behavior for IDs, embedded entities, collections, nulls, and value types.
- Avoid reflection that bypasses access, type, or annotation checks. Cache reflection metadata only when cache invalidation and class-loader behavior are understood.

## REST, Connectors, and Console

- Controllers handle transport concerns: parse and validate input, obtain the authenticated request context, call the owning service, and map results or errors.
- Keep business, authorization, query, and persistence decisions outside templates and frontend JavaScript.
- Use DTOs from `jasdb_restmodel` for wire contracts; do not serialize internal engine state accidentally.
- Keep the REST service and `jasdb-restclient` compatible. Change and test both sides when a path, header, parameter, status, or JSON shape changes.
- Return consistent HTTP status codes without exposing stack traces, storage paths, credentials, or internal object contents.
- Treat all path variables, query expressions, headers, and JSON fields as untrusted input.
- Avoid state-changing `GET` routes in new code. When touching a legacy route that mutates state, do not copy that pattern.
- Keep the console disabled by default and preserve its deployment/configuration gate.

## Concurrency and Background Work

- Prefer established concurrency primitives over hand-rolled synchronization.
- State whether a collection or component is thread-safe and use atomic compound operations where needed.
- Do not hold a storage or index lock while making remote calls or performing slow, unrelated work.
- Restore interrupt status when catching `InterruptedException`, unless the method contract explicitly propagates it.
- Background loops must have a clear stop mechanism, bounded waits, and failure handling that does not spin or silently die.
- Make shutdown idempotent and release resources in reverse ownership order.

## Logging and Security

Follow [logging-guidance.md](logging-guidance.md) and [security.md](security.md).

In particular:

- Use SLF4J parameterized messages.
- Never log credentials, access tokens, session tokens, authorization headers, content-encryption keys, raw entity payloads, or decrypted grant/user metadata.
- Pass `RequestContext` and `UserSession` only through APIs that require them; do not stringify them for convenience.
- Authorization must happen before protected data is read, changed, serialized, or used to select a filesystem resource.

## Tests

- Use JUnit 4 conventions already present in the repository unless the build is deliberately migrated.
- Name tests for observable behavior and the relevant condition.
- Keep arrange, act, and assert phases easy to recognize.
- Test both success and failure paths, especially storage failure, missing data, invalid input, and denied authorization.
- Prefer deterministic tests. Do not depend on wall-clock timing, test order, external services, fixed ports, or a developer's home directory.
- Use temporary directories and unique names for filesystem or instance tests.
- Close database sessions and other resources even when an assertion fails.
- Add concurrency tests only with explicit coordination primitives; avoid tests that rely on arbitrary sleeps.
- Do not weaken an assertion or disable a test to accommodate a change without explaining the changed contract.

## Formatting and Checkstyle

The Checkstyle rules are packaged by `jasdb_buildtools` in `jasdb_checkstyle.xml`. They include import, naming, brace, whitespace, line-length, method-length, parameter-count, and common correctness checks. The profile is opt-in and runs at Maven's `install` phase:

```bash
mvn -Pdev-checkstyles install
```

Because `jasdb_buildtools` is not part of the default reactor, the profile may require that artifact to be installed first:

```bash
mvn -f jasdb_buildtools/pom.xml install
mvn -Pdev-checkstyles install
```

Run focused tests while iterating:

```bash
mvn -pl <module> -am test
```

Then broaden validation according to risk. If an existing repository-wide failure is unrelated to the task, record the exact command and failure; do not reformat or change unrelated code merely to obtain a clean run.

## Review Checklist

Before handing off a code change, verify:

1. The change lives in the correct module and preserves dependency direction.
2. Public API, REST, configuration, and on-disk compatibility were considered.
3. Failure, cleanup, concurrency, and partial-write behavior are explicit.
4. Security checks happen before protected operations and no sensitive values are logged.
5. Focused tests cover the behavior and relevant edge cases.
6. The final diff contains no generated output, real database files, credentials, or unrelated formatting.
