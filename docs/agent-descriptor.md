# JasDB Agent Descriptor

This document is the starting point for coding agents and contributors working in JasDB. It describes what to read, where code belongs, and how to validate a change without making assumptions from a single module.

## Required Reading

Before editing code, read:

- [Coding Guide](coding-guide.md) for Java style, compatibility rules, and build commands.
- [Logging Guidance](logging-guidance.md) when a change affects logs, error handling, service boundaries, storage, networking, or background work.
- [Security Guide](security.md) when a change handles credentials, sessions, grants, cryptography, HTTP input, configuration, file paths, persisted data, or administration.
- The root [readme](../readme.md) for the public product description and usage examples.
- The root `pom.xml` and the `pom.xml` of every affected module before adding dependencies or changing build behavior.
- [Jenkins development releases](jenkins.md) before changing CI or release behavior. Preserve the Orchestrator request parameters, exact-source checks and artifact receipt contract when adding checks to the Jenkinsfile.

Also inspect the tests and neighboring implementation classes in the affected package. JasDB contains legacy and newer conventions; nearby code is useful context, but it does not override these guides or current security practice.

## Repository Overview

JasDB is a Java 25, Maven-based, multi-module document database. It can run embedded in a Java application or expose remote access through its REST service. The parent build currently uses Spring Boot 4.1.1, JUnit 4, Mockito, and SLF4J.

The principal modules are:

- `jasdb_api`: public API contracts, query types, security interfaces, exceptions, and model types. Changes here can affect embedded and remote clients.
- `jasdb_core`: shared entities, storage primitives, caching, configuration utilities, serialization, crypto implementations, indexes, and statistics.
- `jasdb_index_btreeplus`: B-tree index implementation and index persistence.
- `jasdb_transwriter` and `jasdb_memorywriter`: record-writer implementations and transactional or cached persistence behavior.
- `jasdb-engine`: database engine, metadata, storage services, indexing orchestration, query execution, and instance lifecycle.
- `jasdb-service`: embedded/local session implementations and application composition.
- `jasdb_acl`: credentials, sessions, grants, and the authorization aspect.
- `jasdb_entity`: annotated Java-object mapping.
- `jasdb_connector` and `jasdb_apiconnector`: connector abstractions and remote-facing API adapters.
- `rest/jasdb_restmodel`: REST DTOs and model mappers.
- `rest/jasdb_restservice`: HTTP controllers, request parsing, token filter/endpoint, and service configuration.
- `rest/jasdb-restclient`: Java REST client implementation.
- `jasdb_console`: server-rendered web console and its static frontend assets.
- `jasdb_assembly`: distribution packaging.
- `jasdb-cluster`: experimental/distributed node, lock, map, and partition code based on Copycat.
- `testing/jasdb_testframework`: reusable test support.
- `testing/jasdb-integration-test`: cross-module integration tests.
- `testing/jasdb_ent_integration`: additional entity/REST integration support; it is not currently listed in the parent reactor modules.
- `jasdb_buildtools`: Checkstyle configuration artifact; it is not currently listed in the parent reactor modules.

Respect these boundaries. Public contracts belong in `jasdb_api`; REST wire models belong in `jasdb_restmodel`; transport behavior belongs in the REST service or client; storage and query behavior belongs in the engine/core/index/writer layers; authorization belongs in the ACL layer and must be enforced below presentation-only code.

## Change Workflow

1. Check `git status --short` and preserve existing modifications and untracked files.
2. Identify the affected public contract, implementation module, transport adapters, and tests. Search all modules for callers before changing a signature or serialized shape.
3. Read the relevant module POMs and adjacent tests.
4. Make the smallest coherent change. Avoid repository-wide formatting or opportunistic cleanup.
5. Add or update focused tests in the module that owns the behavior. Add integration coverage when behavior crosses embedded, REST, persistence, or security boundaries.
6. Run the narrowest useful test command, followed by broader reactor validation when the risk justifies it.
7. Review the final diff for generated files, secrets, binary fixtures, compatibility changes, and unrelated edits.

## Validation Commands

Run a module and its required reactor dependencies:

```bash
mvn -pl <module> -am test
```

Examples:

```bash
mvn -pl jasdb-engine -am test
mvn -pl rest/jasdb_restservice -am test
mvn -pl testing/jasdb-integration-test -am test
```

Run all reactor unit tests:

```bash
mvn test
```

Build all artifacts when packaging or cross-module compatibility is affected:

```bash
mvn clean install
```

The optional Checkstyle profile is `dev-checkstyles` and executes during `install`:

```bash
mvn -Pdev-checkstyles install
```

The profile depends on the `jasdb_buildtools` artifact even though that module is excluded from the normal reactor. If it is unavailable locally, build that module first or report the limitation; do not silently claim lint passed.

Documentation-only changes do not require a full Maven build. Verify their links, commands, spelling, and repository-specific claims.

## Test Expectations

- Storage changes: cover create/open/reopen, updates, deletes, iteration, corruption or partial data where relevant, and persistence across restart.
- Index/query changes: cover exact, range, composite, ordering, limit, duplicate, missing-value, and removal behavior as applicable.
- Transaction/writer changes: cover commit, rollback or failure, resource cleanup, flush behavior, and concurrent access where applicable.
- Entity mapping changes: cover round trips, annotations, embedded objects, collections, nulls, IDs, and type conversion.
- REST/client changes: cover request parsing, status mapping, serialization compatibility, authentication context, and client/server agreement.
- ACL changes: cover absent sessions, bad credentials, host restrictions, inherited grants, explicit denial, and every affected `AccessMode`.

Use temporary directories for storage tests and clean them through the test lifecycle. Never point tests at a developer's real JasDB data directory.

## Compatibility and Data Safety

Treat the following as compatibility-sensitive:

- Types and methods in `jasdb_api`.
- REST paths, headers, request/response JSON, and status codes.
- Serialized entities, metadata, index pages, record formats, and configuration XML.
- Encryption engine descriptors and encrypted user/grant metadata.
- Maven artifact IDs and module dependency direction.

Do not alter an on-disk or wire format accidentally. If a format must change, document the versioning or migration strategy and add tests that demonstrate the intended compatibility behavior.

Database code is destructive by nature. Resolve and validate paths before deleting, truncating, rebuilding, or replacing files. Keep cleanup narrowly scoped, and do not use broad recursive deletion in production code or tests.
