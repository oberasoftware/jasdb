# JasDB Security Guide

## Scope

This guide applies to embedded sessions, the REST service and client, the console, ACL and grant handling, cryptography, configuration, storage paths, entity/query input, cluster communication, and administrative operations.

JasDB can operate with security features controlled by configuration. A disabled security mode is not permission to weaken the secured path or make remote services public by accident. Changes must preserve fail-closed behavior whenever security is enabled.

## Trust Boundaries

Treat all of the following as untrusted:

- REST paths, headers, parameters, JSON bodies, query expressions, sort fields, limits, and entity properties.
- Console form fields and browser-originated requests.
- Remote connector responses and cluster messages.
- Configuration files and environment values supplied at deployment time.
- Database, metadata, record, and index files, which may be stale, truncated, or corrupted.
- Instance IDs, bag names, index names, entity IDs, user names, allowed-host values, and any value used to construct an object or filesystem path.

Validate at the boundary and repeat critical invariants in the layer that performs the protected operation.

## Authentication and Sessions

- Credentials are verified through `CredentialsProvider`/`UserManager`; do not authenticate by trusting client-supplied user identity.
- The REST token flow must require a secure transport. Do not relax `request.isSecure()` checks without replacing them with an equally strong, proxy-aware transport guarantee.
- Preserve the separation between a session ID and access token. Possession of one alone must not authenticate a request.
- Generate credentials, tokens, salts, and other security-sensitive random values with a cryptographically secure generator.
- Session lookup, expiry, revocation, and termination must fail closed. Unknown, missing, ended, or malformed sessions must not produce an authenticated `RequestContext`.
- Never put tokens in URLs or query strings. Prefer the existing headers only for compatibility; any new authentication contract should use a standard `Authorization` header and an explicit migration plan.
- Do not return secrets in error messages or include them in logs, exceptions, metrics, or `toString()` output.
- Do not persist plaintext passwords or access tokens.

The current implementation has legacy logging around token and session processing. It must not be used as precedent. When changing those classes, remove or redact sensitive statements in the affected flow.

## Authorization and Grants

- Authentication is not authorization. Every protected operation requires the appropriate object-path grant and `AccessMode`.
- Preserve `RequestContext` and `UserSession` from the entry point through the storage operation. Never replace the authenticated identity with a username or owner supplied in a request body.
- Authorize before reading, mutating, deleting, serializing, or revealing whether a protected object exists.
- Keep authorization enforcement below the controller layer so embedded, REST, console, and future entry points receive consistent protection.
- Preserve the grant hierarchy semantics implemented by `UserManager`: `/` is the root, more specific grants may override inherited access, and `AccessMode.NONE` is an explicit denial.
- Administrative user and grant operations require their existing `/Users` or `/Grants` permissions. Do not infer administration rights from ordinary read/write access to a bag.
- Any cache of grants must be invalidated on grant or user changes and must not leak decrypted grant data across users or sessions.
- Missing session, missing grant, unknown access mode, parse failure, or metadata failure must deny access rather than fall back to an unauthenticated operation.

Add tests for the allowed case and for absent sessions, invalid credentials, wrong host, insufficient access, inherited access, explicit denial, and revoked access whenever the affected operation supports them.

## Cryptography and Credential Storage

- Do not invent new cryptographic algorithms or compose primitives ad hoc. Use a well-reviewed, authenticated encryption and password-hashing design for new formats.
- Existing encryption engine descriptors and ciphertext formats are persistent compatibility contracts. A crypto upgrade needs explicit versioning, migration, rollback, and legacy-read tests.
- Do not silently change iteration counts, encodings, salt handling, key length, or descriptor strings for existing encrypted data.
- Clear or tightly scope plaintext password, key, and decrypted metadata values. Never retain them in static state or general-purpose caches.
- Compare authentication material using a constant-time operation supplied by a reviewed library where applicable.
- An empty/default administrative password is unsafe for remote deployment. Do not add new defaults, bypasses, or automatic privileged accounts without a forced secure bootstrap process.
- Never expose crypto failures in enough detail to distinguish password correctness or reveal plaintext structure to a remote caller.

## REST and Console Security

- Keep the REST service and console disabled unless explicitly enabled by configuration.
- The token endpoint is the only endpoint that may be reached without an established session when REST security is enabled; additions require an explicit security review.
- Build `RequestContext` from server-verified request attributes, never directly from client JSON or arbitrary headers.
- Validate and bound request bodies, query depth, result limits, collection sizes, string lengths, and numeric values before expensive parsing or allocation.
- Return controlled `4xx` responses for invalid or unauthorized requests and generic `5xx` responses for internal failures. Never return stack traces or local paths.
- Do not add state-changing `GET` endpoints. Protect browser mutations against CSRF if session or cookie authentication is introduced or used.
- CORS must use an explicit deployment policy for authenticated endpoints. Do not combine credentialed requests with a wildcard origin.
- Treat proxy headers as untrusted unless the deployment explicitly configures trusted proxies.
- For remote error responses, distinguish authentication (`401`) from authorization (`403`) consistently without leaking protected object details.

## Input, Filesystem, and Data Safety

- Normalize and validate any identifier used in a path. Resolve it under the configured JasDB data root and verify the resolved path remains within that root before file access.
- Reject traversal components, absolute paths, unsafe separators, NUL characters, and ambiguous encoded forms.
- Do not deserialize arbitrary Java objects or load classes named by remote input.
- Bound file sizes, record sizes, offsets, page counts, query complexity, sort work, and result counts to reduce denial-of-service risk.
- Validate on-disk lengths and offsets before allocating buffers or seeking.
- Create files with the least required permissions and avoid following attacker-controlled symbolic links.
- Keep delete, truncate, rebuild, and cleanup operations scoped to a validated instance, bag, or index. Never recursively delete an unresolved or broad path.
- Avoid partial security metadata writes. User and grant updates need failure behavior that does not accidentally grant broader access.

## Dependencies and Configuration

- Review security advisories and project compatibility before upgrading Spring, Jackson, Guava, Copycat, frontend packages, or cryptographic dependencies.
- Do not commit credentials, private keys, production certificates, real access tokens, or populated production configuration.
- Test fixtures must use obvious non-production values and temporary directories.
- Do not weaken TLS, hostname verification, certificate validation, allowed-host checks, or secure defaults merely to simplify a test.
- Do not expose management, statistics reset, grant, user, instance, or destructive endpoints without explicit authentication and authorization coverage.

## Required Security Review

For every new or changed endpoint or protected operation, answer:

1. What data and operation are being protected?
2. Where is identity authenticated, and how is the verified session propagated?
3. Which object path and `AccessMode` authorize the operation?
4. Can a client-controlled identifier change the authorization target or filesystem target?
5. Are request size, query complexity, allocation, and result size bounded?
6. Could a response, exception, or log reveal credentials, tokens, document contents, internal paths, or protected object existence?
7. Does a missing configuration, session, grant, or metadata record fail closed?
8. Are embedded and REST entry points protected consistently?

Security-sensitive changes require focused regression tests. For REST behavior, include unauthenticated, malformed-token, authorized, insufficient-grant, and secure-transport cases as applicable. For ACL behavior, include grant inheritance, explicit denial, revocation/cache invalidation, and cross-session isolation.

## Known Legacy Risks to Avoid Extending

Some existing code predates current guidance. In particular, legacy flows may log session or token-bearing objects, expose broad CORS defaults, use old cryptographic formats, create a bootstrap administrator with an empty password, or perform mutations through `GET` console routes. These are not approved patterns for new code.

When a task touches one of these areas, improve the unsafe behavior within the authorized scope and preserve compatibility deliberately. Larger migrations should be isolated, documented, and tested rather than slipped into an unrelated change.
