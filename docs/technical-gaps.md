# JasDB technical gap analysis and distributed-HA plan

Status: repository assessment, 2026-09-23
Scope: the complete Maven reactor, with emphasis on storage consistency, B-tree indexes, query correctness, recovery, and the experimental cluster module

## Executive summary

JasDB has a useful modular shape and a substantial functional test suite, but the current storage path is not yet a safe foundation for an advertised highly available distributed document database. The most important reason is not the absence of a cluster protocol. It is that a successful local mutation is not one atomic, durable event: record data, the primary ID index, secondary indexes, and metadata are updated separately, often in place, and several error paths log and continue. A process or disk failure can therefore leave mutually inconsistent states that startup recovery does not fully detect or repair.

The recommended product sequence is:

1. Make one node crash-consistent and define its guarantees.
2. Make indexes derived, verifiable state with atomic online rebuilds.
3. Replicate one logical database over three nodes with Raft.
4. Add sharding, routing, distributed query merge, and rebalancing.
5. Pass sustained fault-injection, security, backup/restore, and rolling-upgrade gates before calling the system generally available.

The first distributed release should be a simple three-node, single-shard HA mode. That gives users automatic failover and zero loss of acknowledged writes without immediately introducing all of the failure modes of a sharded database. Scale-out can follow using the same replicated state-machine boundary.

The existing `jasdb-cluster` module should be treated as a prototype, not as the production data plane. It uses Copycat 1.2.8 only for an in-memory metadata map and lock, does not replicate document mutations, and contains unimplemented membership/partition paths. The upstream Copycat repository has been archived and explicitly says it is no longer maintained. A current, maintained Raft library should be evaluated instead; Apache Ratis is a strong first candidate because it is a Java Raft library with pluggable state machines, logs, transports, snapshots, and metrics. This is a recommendation for a time-boxed proof of concept, not a dependency decision made by this document.

## What was examined

The assessment covered all 20 modules in the parent Maven reactor:

- public API and core storage primitives;
- transactional and B-tree-backed record writers;
- B-tree+ index implementation and persistence;
- engine CRUD, query planning, index management, recovery, and metadata;
- ACL/session behavior and REST exposure;
- connectors, client, console, service assembly, and configuration;
- test framework, integration tests, and the experimental cluster module.

The review traced insert, update, remove, lookup, scan, flush, close, unclean-start recovery, index rebuild, cluster bootstrap, and join paths. It also ran the complete reactor with `mvn test`: all 20 modules built successfully in 1 minute 53 seconds. The integration module reported 141 tests with 13 skipped, and the cluster module ran only four `HexRangeTest` cases. Passing this suite is a good regression baseline, but it is not evidence of crash safety or distributed correctness because the suite does not inject torn writes, `fsync` failures, process death at mutation boundaries, network partitions, clock changes, or replica lag.

This is a source-level engineering assessment, not a formal proof. Findings marked P0 are blockers for durable or HA claims; P1 items should be closed before a production preview; P2 items affect operability, scalability, or maintainability.

## Current architecture and consistency boundary

The important local write path is:

```text
REST/API request
  -> LocalStorageServiceImpl
  -> BagInsert/Update/RemoveOperation
  -> TransactionalRecordWriter
       -> append/update record file (.pjs)
       -> mutate primary ID B-tree (.idx)
  -> mutate each secondary B-tree
  -> return to caller
```

There is no transaction or commit record spanning these steps. Despite its name, `TransactionalRecordWriter` coordinates two stores but does not provide an atomic transaction, rollback log, write-ahead log (WAL), or forced durable commit. The index files and record file are distinct failure domains. Secondary indexes add more independently mutable state.

The intended future consistency boundary should instead be:

```text
request ID + expected document revision
  -> validate command and unique constraints
  -> append one checksummed mutation to the authoritative log
  -> quorum commit (HA mode) and configured durable flush
  -> deterministic state-machine apply
       -> document state
       -> primary key state
       -> secondary derived indexes
  -> acknowledge exactly one committed revision
```

In this model, a document mutation has one authoritative order and identity. Indexes carry an applied-log position and can be rebuilt; they are not separately committed sources of truth.

## Prioritized gap register

| ID | Priority | Area | Gap and consequence | Required outcome |
|---|---:|---|---|---|
| CONS-01 | P0 | Atomicity | Record, primary ID index, secondary indexes, and metadata commit separately. Failures leave partial mutations. | One durable commit record and deterministic replay for each mutation. |
| CONS-02 | P0 | Durability | Record writes and the global header are not forced; `flush()` only flushes the ID index. Acknowledged data can be lost or reordered on crash. | Explicit `SYNC`/group-commit contract; force the authoritative log before success. |
| CONS-03 | P0 | Error handling | Remove/update/index failures are sometimes logged and swallowed, so success can be returned after partial state changes. | Propagate failure, mark storage unhealthy when outcome is uncertain, and recover by operation ID. |
| CONS-04 | P0 | Recovery | Startup verification only adds some missing ID pointers. It does not detect stale/extra pointers, duplicate active records, corrupt payloads, invalid headers, partial tails, or secondary-index extras. | Checksummed recovery, safe tail truncation, bidirectional verification, and offline scrub/repair. |
| CONS-05 | P0 | Concurrency | CRUD and index lifecycle operations use shared bag locks; compound read/modify/write and index rebuilds can race. | A serialized mutation/apply boundary per shard and explicit snapshot epochs for readers/builders. |
| IDX-01 | P0 | B-tree persistence | Structural edits are multiple in-place page writes without WAL or copy-on-write root publication. A crash during split/merge can corrupt the tree. | WAL-protected pages or copy-on-write generations with atomic root/manifest switch. |
| IDX-02 | P0 | Leaf persistence | Several leaf mutations do not mark pages modified; merged keys and neighbor links may not be persisted. | Fix dirty tracking and add reopen-after-every-structural-operation tests. |
| IDX-03 | P0 | Query correctness | Per-index limiting before AND/OR merge and global sort can omit valid results; pagination before distinct can shift pages. | Apply limits only after logically complete merge, distinct, and global sort. |
| IDX-04 | P0 | Key semantics | `CompositeKey.equals` and `hashCode` use different components; composite support detection always returns false. | Define and test a single key equality/order/serialization contract. |
| IDX-05 | P1 | Rebuild | Rebuild deletes/recreates the live index in place and validates only one direction. Failure can remove the last usable copy. | Side-build, catch up, fully validate, and atomically switch an index generation. |
| IDX-06 | P1 | Resource management | Deleted pages are not reused; record tombstones are not compacted; iterators and mapped blocks can leak resources. | Compaction, free-space accounting, bounded caches, deterministic iterator close. |
| FMT-01 | P0 | File format | Files/pages have weak headers and no checksums, generations, or atomic manifests. Some descriptor text uses the platform charset. | Versioned, checksummed, endian/charset-defined formats and migration tooling. |
| META-01 | P0 | Metadata | Catalog updates and files are not atomic; string-concatenated keys can collide; identifiers reach filesystem paths without a central validation boundary. | Transactional versioned catalog, canonical IDs, and validated path resolution. |
| HA-01 | P0 | Replication | No document mutation is replicated. Current cluster state is memory-backed control metadata only. | Replicated mutation state machine with quorum durability and failover. |
| HA-02 | P0 | Consensus | Copycat dependency is archived; the current distributed lock has no owner, lease, fencing token, or durable snapshot semantics. | Replace the prototype lock/data plane; use maintained consensus and fencing epochs. |
| HA-03 | P0 | Semantics | No declared consistency, conflict, retry/idempotency, quorum-loss, or cross-shard transaction contract. | Publish an executable consistency contract and enforce it in clients and servers. |
| SEC-01 | P0 | Network exposure | Empty-password bootstrap admin, token/session logging, permissive CORS, and non-expiring in-memory sessions are incompatible with production clustering. | Secure bootstrap, secret-safe logs, expirations/revocation, mTLS, and least-privilege defaults. |
| OPS-01 | P1 | Operations | No supported backup/restore, point-in-time recovery, scrub, repair, node drain, or rolling-upgrade workflow. | Operational APIs/CLI with tested recovery objectives and compatibility gates. |
| TEST-01 | P0 | Verification | No crash matrix, disk-fault suite, linearizability history checker, or network-partition tests. | Deterministic fault hooks plus model-based and chaos acceptance suites. |

## Storage and data-consistency findings

### 1. A write is not atomic or durably committed (P0)

[`FSWriter`](../jasdb_transwriter/src/main/java/com/oberasoftware/jasdb/writer/transactional/FSWriter.java) appends a compressed record, updates an in-memory append position and record count, rewrites the file header, and only then invokes the primary-index callback. File-channel writes are not retried until the buffers are fully consumed, and neither record data nor the header is explicitly forced to stable storage.

[`TransactionalRecordWriter`](../jasdb_transwriter/src/main/java/com/oberasoftware/jasdb/writer/transactional/TransactionalRecordWriter.java) then mutates the ID B-tree. Its `flush()` flushes only that index, not the record file. Important failure modes follow:

- Insert writes the record first. If the ID-index insert fails, the attempted rollback looks up the ID that was never installed, leaving an active orphan record.
- Update marks/decrements the old record and appends the new one before the ID pointer is changed. An exception or crash can expose the old pointer, no pointer, or an orphan new version.
- Remove changes the record before removing the ID key. An index failure is logged rather than made an unambiguous failed operation.
- The engine then updates secondary indexes one at a time in [`BagInsertOperation`](../jasdb-engine/src/main/java/com/oberasoftware/jasdb/engine/operations/BagInsertOperation.java), [`BagUpdateOperation`](../jasdb-engine/src/main/java/com/oberasoftware/jasdb/engine/operations/BagUpdateOperation.java), and [`BagRemoveOperation`](../jasdb-engine/src/main/java/com/oberasoftware/jasdb/engine/operations/BagRemoveOperation.java). There is no rollback when the third of several indexes fails.

An HA layer cannot repair this by copying the files: it would faithfully replicate ambiguous and partially applied local state. The prerequisite is a single append-only, checksummed logical mutation log. The response may be acknowledged only after the log entry satisfies the selected durability policy. Applying that committed entry to document and index state must be deterministic and idempotent.

### 2. Recovery cannot establish consistency (P0)

Unclean shutdown is inferred from a global `metadata.pid` marker in [`JasDBMetadataStore`](../jasdb-engine/src/main/java/com/oberasoftware/jasdb/engine/metadata/JasDBMetadataStore.java). The marker contains a constant value rather than a process/node identity. On an unclean start, [`LocalStorageServiceImpl`](../jasdb-engine/src/main/java/com/oberasoftware/jasdb/engine/LocalStorageServiceImpl.java) asks the record writer to verify its ID index and then scans/rebuilds secondary indexes.

The primary verification only walks active records and inserts a pointer when no ID key exists. It does not prove that an existing pointer targets the right active version, remove index entries for deleted/nonexistent records, find duplicate active versions, validate compressed payloads, check header/count/append-position invariants, or safely identify a torn tail. It catches broad exceptions and prints a stack trace rather than producing a structured recovery result.

[`IndexScanner`](../jasdb_core/src/main/java/com/oberasoftware/jasdb/core/index/IndexScanner.java) likewise checks only that each scanned document has at least one equal index key. It does not detect extra/stale keys, exact multiplicity for multivalue fields, wrong payload fields, broken ordering, invalid parent/child links, leaf-chain corruption, or a wrong index count. Consequently “recovery completed” is not a strong integrity statement.

Required recovery design:

- validate a magic value, format version, generation, length, and checksum before trusting any record/page;
- scan the authoritative log to the last complete checksummed frame and truncate only the incomplete tail;
- replay committed operations by operation ID and revision;
- compare index-to-record and record-to-index, including multiplicity and payload;
- persist recovery progress and never serve a bag whose outcome is uncertain;
- provide read-only `check` and explicit `repair` commands, with a report and backup precondition.

### 3. File formats do not provide corruption containment (P0)

The record reader trusts persisted sizes/reserved lengths and accepts a short fixed header as long as the channel did not immediately return EOF. It has no record checksum or bounded decompression policy. A corrupt length can cause excessive allocation/work, cross-record reads, or a misleading parse failure. The global header is a single in-place copy.

[`DataBlockFactoryImpl`](../jasdb_core/src/main/java/com/oberasoftware/jasdb/core/storage/DataBlockFactoryImpl.java) derives the next page position from raw file length without validating page alignment or a file manifest. Loading a block memory-maps the requested location; an invalid persisted pointer can therefore extend a file. [`DataBlockImpl`](../jasdb_core/src/main/java/com/oberasoftware/jasdb/core/storage/DataBlockImpl.java) stores streams across multiple mutable pages without checksums or atomic publication.

The next format should have:

- fixed byte order and UTF-8 for all textual descriptors;
- file and frame magic, explicit version, header length, payload length, generation, and CRC32C or stronger checksum;
- two-slot or append-only manifests so a root/generation is published atomically;
- hard upper bounds before allocation/decompression;
- backward readers and a resumable copy-and-verify migration tool;
- a version compatibility matrix for mixed-version rolling upgrades.

### 4. Concurrency control does not protect compound mutations (P0)

CRUD methods in `LocalStorageServiceImpl` obtain a shared resource lock. Index create/remove/rebuild paths also use a shared lock. That permits writes, index lifecycle changes, and rebuild scans to overlap even though they mutate common files and metadata. `BagPersistOperation` performs a read-then-insert/update decision without a compare-and-set revision, so concurrent persistence of one ID is a time-of-check/time-of-use race.

[`ResourceLockManager`](../jasdb_core/src/main/java/com/oberasoftware/jasdb/core/concurrency/ResourceLockManager.java) is a hand-built semaphore/read lock, not a transaction manager. Invalidation is checked before a potentially blocking acquire, allowing a waiter to proceed after invalidation.

The replacement should serialize committed command application per shard while allowing immutable snapshot reads. Each document must carry a monotonic revision. Update/delete APIs should accept an optional expected revision, and retried write requests must carry an idempotency key.

### 5. Metadata and lifecycle operations are partial (P0/P1)

Metadata records, in-memory maps, index files, and bag files change in separate steps. A failure during create or remove can leave an artifact without a catalog entry or a catalog entry without a usable artifact. Index metadata is recorded before an initial rebuild has succeeded. Live index rebuild removes/recreates the current file rather than building a replacement generation.

Metadata bag keys are constructed by concatenating instance and bag names with `_`, which is not collision-safe, and bag listing uses prefix matching on that key. Instance, bag, and index identifiers also contribute to local filesystem paths without one canonical validation/resolution layer. Besides correctness ambiguity, this becomes a path traversal and cross-tenant isolation risk when exposed remotely.

The catalog should be versioned replicated state, not inferred from files. Every artifact should use opaque internal IDs; display names remain data. File paths must be resolved under a configured root after strict identifier validation, with symlink/canonical-path defenses. Create/rebuild should publish a ready generation only after validation; delete should first tombstone the catalog object and garbage-collect artifacts later.

### 6. Space and resource behavior is unbounded (P1)

Records are append-only with tombstones/updated copies and no compactor. B-tree deletion does not implement reusable-page tracking (`BtreePlusBlockPersister.markDeleted` is empty). Page allocation consequently grows files even when live data shrinks. Some iterators swallow errors/return `null`, and mapped block/reference lifetimes are not consistently released.

Add generation-based compaction with a snapshot watermark, free-page accounting, disk-space admission control, configurable retained-log limits, and deterministic `AutoCloseable` iterators. Compaction must write a side generation, validate it, atomically publish it, and delete the old generation only when no reader/snapshot references it.

## Index and query findings

### 1. B-tree structural durability is unsafe (P0)

[`BTreeIndex`](../jasdb_index_btreeplus/src/main/java/com/oberasoftware/jasdb/core/index/btreeplus/BTreeIndex.java) and its block persister update tree pages in place. Split and merge touch several pages, links, parent keys, and sometimes the root. Individual mapped-buffer forcing does not make that group atomic. A crash can expose half a structural change.

In addition, [`LeaveBlockImpl`](../jasdb_index_btreeplus/src/main/java/com/oberasoftware/jasdb/core/index/btreeplus/LeaveBlockImpl.java) delegates neighbor changes to [`LeaveBlockProperties`](../jasdb_index_btreeplus/src/main/java/com/oberasoftware/jasdb/core/index/btreeplus/LeaveBlockProperties.java), but those setters do not mark the page modified. Bulk `addKeys` also does not mark it modified. Merge contents or neighbor relinks can therefore remain only in memory. Tests must reopen the index after every split/merge variation; in-memory assertions are insufficient.

The persisted index count is updated on close rather than normal flush, so an abrupt stop can leave `count()` stale even when some pages were written. `BTreeIndex.removeIndex()` also takes the full lock in its `finally` block instead of releasing it, which can permanently retain the lock.

Recommended implementation choices, in order of preference:

1. Treat indexes as replayable derived state and use copy-on-write pages with a checksummed generation manifest/root pointer.
2. If in-place pages remain, log page intentions/after-images in the same durable WAL and recover them before opening the index.
3. Never expose a rebuilding generation until full validation and catch-up have completed.

### 2. Concurrent block caching can return the wrong object (P0)

On a concurrent cache miss, [`BtreePlusBlockPersister`](../jasdb_index_btreeplus/src/main/java/com/oberasoftware/jasdb/core/index/btreeplus/persistence/BtreePlusBlockPersister.java) may discover that another block was installed, register the cached entry, but return its newly created non-cached block. Callers can then mutate different Java objects for the same on-disk page under different locks; the non-cached mutation may never be flushed. `DataBlockFactoryImpl` has an analogous ignored cache-insertion race.

Cache insertion must atomically return the canonical object for a page identity. Cache region keys also need database/bag/index/generation identity, not only an index key name, to prevent cross-resource collisions in the shared cache manager.

### 3. Composite key contracts are inconsistent (P0)

[`CompositeKey.equals`](../jasdb_core/src/main/java/com/oberasoftware/jasdb/core/index/keys/CompositeKey.java) ignores components after its value marker, while `hashCode` includes the whole component list. Equal keys can therefore have unequal hashes, breaking `HashSet`/`HashMap` behavior used by update-key difference logic. [`CompositeKeyFactory.supportsKey`](../jasdb_core/src/main/java/com/oberasoftware/jasdb/core/index/keys/factory/CompositeKeyFactory.java) falls through to `false` even after all component types are supported.

There is also a semantic mismatch between [`KeyUtil`](../jasdb_core/src/main/java/com/oberasoftware/jasdb/core/index/keys/KeyUtil.java), which treats any present composite component as indexable, and the rebuild scanner, which expects all fields. A live index and a rebuilt index can therefore represent the same documents differently.

Define separate, documented concepts for lookup key, uniqueness key, sort key, and covering payload. Give each a compatible comparator/equality/hash/serialization contract, property-test those contracts, and make normal mutation and rebuild call exactly the same key projection function.

### 4. Query transformations can change results (P0)

[`BuilderTransformer`](../jasdb-engine/src/main/java/com/oberasoftware/jasdb/engine/query/BuilderTransformer.java) merges same-field ranges by taking broad outer bounds without respecting whether predicates are AND or OR. For AND it can widen instead of intersecting; for disjoint OR it can incorrectly include the gap.

[`QuerySearchOperation`](../jasdb-engine/src/main/java/com/oberasoftware/jasdb/engine/search/QuerySearchOperation.java) pushes the final limit into individual index searches before AND/OR merging and before final sort. A qualifying record outside one branch's early limit can disappear from the result, and top-N is selected before global ordering. Pagination is applied before distinct, so duplicate entries from multivalue indexes can shrink or shift a page. [`AndBlockMerger`](../jasdb-engine/src/main/java/com/oberasoftware/jasdb/engine/query/operators/mergers/AndBlockMerger.java) merges using the probe document key rather than the matching collection key, potentially losing covering payload.

Correct execution order should be logically complete predicate evaluation, merge, distinct by document identity, global order, then offset/limit. Optimizations may push bounds down only when a planner rule proves semantic equivalence. Add differential tests that compare every optimized plan with a table scan/reference evaluator over generated data.

### 5. Index declarations and verification are misleading (P1)

`BTreeIndex.hasUniqueConstraint()` always reports true even though non-unique logical indexes are represented by augmenting keys with document ID. API metadata can therefore misstate a schema constraint. The planner has no cardinality/statistics-based cost model, and several range/not-equals paths materialize results or retain iterator resources longer than necessary.

Separate physical uniqueness needed by a B-tree from user-declared logical uniqueness. Store index state (`BUILDING`, `CATCHING_UP`, `READY`, `FAILED`, `DROPPING`), generation, snapshot/applied log positions, document/key counts, and basic selectivity statistics in the catalog.

## Broader production gaps

### Security and tenant isolation (P0 before networked preview)

The existing local/default posture becomes much riskier once multiple remotely reachable nodes are introduced:

- [`LocalCredentialsProvider`](../jasdb_acl/src/main/java/com/oberasoftware/jasdb/acl/LocalCredentialsProvider.java) can bootstrap an `admin` user for `localhost` with an empty password.
- [`OAuthTokenFilter`](../rest/jasdb_restservice/src/main/java/com/oberasoftware/jasdb/rest/service/security/OAuthTokenFilter.java) and client/session paths log token or session material; [`EntityController`](../rest/jasdb_restservice/src/main/java/com/oberasoftware/jasdb/rest/service/controllers/EntityController.java) logs raw document bodies.
- [`CorsFilter`](../rest/jasdb_restservice/src/main/java/com/oberasoftware/jasdb/rest/service/CorsFilter.java) permits every origin.
- [`SessionManagerImpl`](../jasdb_acl/src/main/java/com/oberasoftware/jasdb/acl/SessionManagerImpl.java) keeps sessions in memory without the expiration behavior implied by the token endpoint.
- Authentication depends on transport security checks that require an explicit trusted-proxy policy when TLS terminates upstream.

Production cluster mode needs a one-time bootstrap secret or explicit initial-admin command, no default credential, password rotation, session expiry/revocation, safe comparison, rate limiting, configurable exact CORS origins, mTLS for node-to-node traffic, separate client and internode trust domains, certificate rotation, and audit events. Logs must never contain tokens, credentials, raw documents, queries with values, or untrusted filesystem paths.

### API and lifecycle contracts (P1)

Several iterator implementations return `null` from `next()` on exhaustion or deserialization/storage failure, rather than following the Java iterator contract and surfacing the error. Some `close`/`isClosed` implementations are stubs. This makes corruption look like end-of-results and complicates cancellation in distributed fan-out. Define typed error codes, iterator/cursor ownership, cancellation, deadlines, and backpressure before implementing distributed queries.

Storage service shutdown currently stops its executor but does not itself establish a durable checkpoint and close every writer/index resource. The background flush thread stops after its first storage exception, without retry policy or a health-state transition visible to clients. Flushing is disabled in the default configuration, and enabling it still does not flush record bytes. Replace background best-effort durability with an explicit commit/checkpoint subsystem and readiness state.

### Module and maintenance debt (P2)

The reactor is modular, but assembly concerns leak into service dependencies, old package-name remnants remain, and some excluded/ignored integration coverage is stale. Broad dependency management places web dependencies at the parent level. These are not the primary correctness risks, but they raise upgrade and release costs. Tighten module boundaries after the commit-log interfaces are defined; do not perform a broad package cleanup in the same change set as storage correctness work.

## Assessment of `jasdb-cluster`

The cluster module currently demonstrates a replicated map and bootstrap idea, not a distributed database:

- `ClusterManagerImpl.getPartitions()` returns `null`.
- `JoinClusterProcess` is effectively unimplemented.
- `replicationFactor` exists in configuration but is not applied to partition placement.
- Bootstrap assigns every generated partition to one node; there are no replica sets, placement epochs, failure domains, migrations, or routing.
- Copycat storage is configured as memory-only, so consensus metadata/log state is not durable across restart.
- Document CRUD, indexes, metadata, and queries never pass through the cluster state machine.
- `MapClientImpl.remove()` does not await completion, so the caller cannot know that removal committed.
- The replicated lock stores a JVM `ReentrantLock` in the state machine. It has no client ownership, session lease, fencing token, or snapshot/restart semantics, and blocking a consensus apply thread can stop progress.
- Node identity is not robustly persisted; equality paths can dereference a missing grid ID.
- Join failure can terminate the JVM from a component, and successful-join logging uses an error level.

Copycat's official repository was archived in 2017 and states that it is no longer maintained: <https://github.com/atomix/copycat>. Retaining it for a production data plane would create an unnecessary security, compatibility, and operability burden. Preserve useful domain ideas such as partition descriptions, but replace rather than incrementally extend the prototype implementation.

## Target distributed architecture

### Product contract

The recommended default is CP behavior:

- one leader per Raft group accepts writes;
- a write succeeds only after quorum commit and the configured local durability barrier;
- a minority partition cannot accept writes;
- linearizable leader/read-index reads are the default;
- optional follower reads are explicitly named bounded-stale reads and accept a minimum commit/applied token;
- v1 atomicity is one document or one batch within one shard;
- cross-shard transactions and global unique secondary constraints are not claimed in v1.

This favors data integrity over write availability during quorum loss, which is the appropriate default for document storage. “Exactly once” should not be claimed at the network layer. Transport is at least once; observable mutation is idempotent within a documented request-ID retention window.

### Components and data flow

```text
Clients (seed endpoints, deadlines, request IDs, topology cache)
                 |
          API/routing layer
          /              \
 metadata Raft group     shard Raft groups
 cluster UUID            leader + 2 followers (RF=3)
 nodes/epochs            ordered mutation log
 bags/schema/indexes     deterministic state machine
 shard assignments         -> document store
 security metadata         -> local derived indexes
```

Use one small metadata Raft group for cluster UUID, stable node IDs, node/failure-domain membership, topology epoch, bag schemas, index definitions and generations, shard assignments, and security metadata. Do not place user documents in this group.

Each data shard is an independent Raft group. Start the first HA milestone with one data group. Later, choose a fixed number of virtual shards at bag creation (for example 64 or 128) using a stable hash of document ID or an explicit immutable shard key. Replication factor defaults to three, with replicas placed across distinct configured failure domains where possible.

Write sequence:

1. Router resolves topology epoch and shard, then sends to the known leader.
2. Leader authenticates/authorizes, validates size/schema, expected revision, idempotency key, and shard-local unique constraints.
3. Leader proposes a canonical mutation command containing operation ID, bag/internal ID, document ID, old/new revision, mutation/tombstone, schema/index generation, and safe audit context.
4. Raft replicates and commits the command to a quorum.
5. Every replica applies it in log order. Apply is deterministic and idempotent; no wall clock, random ID, filesystem enumeration, or node-local decision affects state.
6. Leader responds with revision, commit index, topology epoch, and durability mode.

Replicate logical commands, not B-tree pages or live database files. Page layouts are local implementation details; logical replication permits local index rebuild, compaction, and future format migration without consensus divergence.

### Consensus library decision

Do not implement Raft in JasDB. Run a focused bake-off with a maintained library. Apache Ratis should be the first candidate: its official site describes a pluggable Java Raft log/state machine, gRPC/Netty transports, snapshots, and metrics, and lists active 3.x releases: <https://ratis.apache.org/> and <https://ratis.apache.org/downloads.html>.

The proof of concept must validate, rather than assume:

- Java 25 and Spring lifecycle compatibility;
- durable log and snapshot behavior under kill/restart and disk-full faults;
- linearizable reads/read-index behavior;
- membership changes and leader transfer;
- TLS and certificate rotation;
- bounded retry cache/idempotency integration;
- metrics, tracing, thread/memory footprint, and operational debuggability;
- license and vulnerability-management suitability.

The library owns consensus ordering, not JasDB storage correctness. The JasDB state machine must still be crash-safe, snapshot-capable, deterministic, and capable of rejecting/isolating corrupt local state.

### Indexes in a replicated system

Secondary indexes should be local derived state keyed by a committed log index:

- apply the same projection on every replica;
- retain `lastAppliedIndex` in an atomic index-generation manifest;
- on mismatch/corruption, mark the index unavailable and rebuild from a consistent document snapshot, then replay the retained log tail;
- build a new generation beside the current one, validate both directions, catch up to a barrier, and atomically swap the catalog pointer;
- allow reads to fall back to a correct scan or return an explicit “index unavailable” error; never silently return incomplete results;
- enforce a unique index synchronously in the authoritative shard state-machine apply path.

Global uniqueness across shards is deliberately excluded initially. A unique constraint is supported only when its key includes the shard key, unless a later dedicated globally coordinated index service is designed.

### Distributed reads and queries

Point reads route to one shard. A query without a shard key fans out to all relevant shards at a declared consistency watermark. Each shard returns an ordered stream plus cursor metadata. The coordinator performs a k-way global merge, distinct by document ID/revision, final sort, and only then offset/limit.

Distributed cursors must include cluster/topology epoch, query-plan/index generations, consistency watermark, and per-shard continuation state. They need expiry, server-side resource limits, cancellation, and a clear behavior when a shard moves or its index generation changes. Prefer keyset continuation to large offsets.

### Snapshots, backup, and recovery

Raft snapshots are for replica catch-up, not automatically a user backup. For each group:

- take a storage snapshot at a known applied index;
- write it to a new checksummed directory/generation;
- atomically publish its manifest;
- transfer in chunks with checksums and resume support;
- install only after full validation;
- retain enough log to bridge active snapshot/index builds.

A cluster backup needs a metadata manifest and per-shard snapshot/commit watermarks. Define whether the first release provides a coordinated barrier or only per-shard consistency. Encrypt backups, sign/checksum manifests, and regularly restore them into an isolated cluster. Point-in-time recovery replays retained archived logical logs to chosen shard watermarks.

### Membership, routing, and rebalance

Persist a generated node ID in the node data directory; addresses are attributes and may change. Join uses a one-time token plus mTLS and returns the cluster UUID/configuration. Membership changes must use the consensus library's safe configuration-change protocol. Removal is drain, leadership transfer, replica replacement, quorum verification, then membership removal—not deleting a directory.

Topology records carry a monotonically increasing epoch. Routers reject or redirect stale-epoch writes. Rebalance adds a learner/new replica, transfers snapshot and log tail, verifies catch-up, promotes it, then removes the old replica. Enforce movement concurrency and bandwidth limits.

### Easy-to-use operator and client experience

Standalone remains the zero-configuration default. Cluster mode should require explicit secure initialization but be simple to operate:

```yaml
jasdb:
  cluster:
    enabled: true
    node-id: auto            # generated once and persisted
    bind: 0.0.0.0:7050
    advertise: db1.example.net:7050
    seeds:
      - db1.example.net:7050
      - db2.example.net:7050
      - db3.example.net:7050
    replication-factor: 3
    shard-count: 64
    consistency: LINEARIZABLE
    tls:
      certificate: /run/secrets/node.crt
      private-key: /run/secrets/node.key
      trust-store: /run/secrets/cluster-ca.p12
```

Provide:

- `jasdb cluster init`, `join`, `status`, `health`, `drain`, `remove`, and `rebalance`;
- a supported three-node Docker Compose example with persistent volumes and certificates;
- client configuration with several seeds, topology caching, redirect/leader retry, exponential backoff, deadlines, and stable request IDs;
- a dry-run mode for drain/rebalance/upgrade and clear quorum-impact warnings;
- diagnostics that identify the exact unavailable shard/group rather than returning a generic 500.

### Observability and failure behavior

Liveness should mean only that the process is running. Readiness should fail for the affected service when metadata quorum is unavailable, required shard leadership/quorum is unavailable, recovery is incomplete, a required index is invalid, disk admission thresholds are exceeded, or apply lag exceeds policy.

Export at least node/group/shard role, leader, term, configuration/topology epoch, commit index, applied index, follower lag, pending proposals, quorum/contact health, WAL append/fsync latency and failures, snapshot progress, recovery state, index generation/state/lag, compaction debt, disk free/reserved bytes, query fan-out latency, and rebalance progress.

Structured logs should carry cluster, node, group, shard, term, commit/applied index, topology epoch, and request/operation IDs where relevant. Do not log documents, credentials, tokens, or full user queries. Consensus, storage, and security events need separate rate limits and audit treatment.

## Delivery roadmap and gates

Dates should be estimated only after Phase 0 benchmarks and proof work. Each phase has an exit gate; later phases should not hide an unmet earlier gate.

### Phase 0 — contracts, models, and deterministic fault harness

Deliver:

- ADRs for durability, consistency levels, mutation atomicity, ID/revision/idempotency, file format, index derivation, and v1 transaction scope;
- a small reference state-machine model for insert/update/remove/query semantics;
- fault injection around every write/force/rename/apply boundary;
- compatibility fixtures containing existing on-disk data;
- workload and latency/durability baselines.

Exit gate: the team can state precisely when an operation is successful and automatically test that statement after a crash at every boundary.

### Phase 1 — single-node durable mutation log

Deliver:

- checksummed, framed WAL with operation ID, revisions, schema generation, and safe tail recovery;
- short-write loops, explicit force policy, group commit, and disk-full/I/O-error state transitions;
- one mutation coordinator for document, ID, unique constraint, and secondary-index apply;
- startup replay/checkpoint and a read-only integrity checker;
- safe shutdown that closes and checkpoints all resources.

Exit gate: kill-after-every-I/O tests show either the old revision or the fully committed new revision—never a partial combination—and no acknowledged `SYNC` write is lost.

### Phase 2 — resilient storage and index generations

Deliver:

- versioned checksummed record/page formats and migration tooling;
- fixed B-tree dirty tracking, cache identity/races, count, lock release, and key contracts;
- side-by-side index build/catch-up/validate/swap;
- compaction and page reuse;
- corrected query merge/range/distinct/sort/limit semantics;
- backup/restore and scrub/repair commands.

Exit gate: property/differential tests match a reference evaluator; random page corruption is detected; failed rebuild leaves the prior generation queryable; migrated fixtures preserve results.

### Implementation status after the Phase 1/2 foundation increment

This section records implementation evidence rather than changing the exit gates above. Phase 1 and Phase 2 remain **in progress**: the current increment materially improves the standalone durability boundary, but the exhaustive crash matrix, checksummed record/page migration, compaction, and operational recovery tooling required by the gates are not complete.

| Deliverable | Status | Implementation evidence | Remaining gap |
|---|---|---|---|
| Framed mutation WAL | Implemented foundation | `MutationLog` uses a magic/version header, length-delimited PREPARED/COMMITTED frames, CRC32C, bounded decoding, full-write loops, `force(true)`, incomplete-tail truncation, and fail-closed checksum handling. | No retained-log/PITR policy, directory fsync abstraction, or exhaustive kill-after-every-I/O harness. |
| Document + primary mutation recovery | Implemented foundation | `TransactionalRecordWriter` serializes apply, logs before mutation, forces commit, replays/rolls back idempotently, removes unreachable physical orphans, checkpoints on flush/close, and disables itself after uncertain failures. | Legacy record frames do not carry mutation IDs/revisions or per-record checksums; orphan cleanup is a compatibility bridge based on reachability and payload equality. |
| Secondary/unique-index coordination | Implemented foundation | `DurableMutationCoordinator` now wraps the engine mutation operation, record/primary writer, unique constraints, and every secondary index. Success is returned only after record and index flush followed by durable COMMIT. PREPARED recovery restores the old document; COMMITTED recovery restores the new document; derived indexes are rebuilt before recovery checkpoint. | The coordinator is per bag and single-process. Index pages still update in place, so the recovery proof relies on authoritative document replay plus generation rebuild rather than atomic page groups. |
| Durable revision and idempotency | Implemented foundation | A versioned CRC32C state sidecar persists per-document revisions and operation UUID/fingerprint completions using a forced temporary file and atomic replace when the filesystem supports it. `RequestContext.operationId`, `StorageService.getRevision`, and `StorageService.isHealthy` are backward-compatible additions. | Public local and REST APIs do not yet expose stable operation IDs, revisions, or expected-revision CAS; completion retention is currently unbounded and has no published retry-window policy. |
| Explicit unhealthy state and deterministic faults | Partial | Record and bag coordinators reject subsequent work after uncertain apply/durability failures. WAL fault hooks cover pre-write, post-write/pre-force, force, and checkpoint boundaries; tests cover write failure, fsync failure, corruption, incomplete tails, and reopen recovery. | Fault hooks are not yet present around every record/page write, rename, index apply, and response boundary; no process-kill matrix, stale-force model, permission fault, or disk quota harness. |
| Durability policy and throughput | Partial | `SYNC` is the effective default and acknowledgement waits for the authoritative force barriers. | Safe group commit is not implemented; the current double-WAL/sidecar path has measurable synchronous-force overhead and needs benchmark-driven batching. |
| Record safety and compatibility | Partial | Reads enforce bounded compressed/uncompressed sizes, complete headers/data, valid pointers, and known record flags; writes reject documents that the reader cannot accept. Existing version-1 record files remain readable. | Record frames and the global record header are not checksummed/version-migrated to a new format; no copy-and-verify migration command or compatibility fixture matrix. |
| B-tree correctness and generations | Implemented foundation | Dirty tracking, count persistence, key equality/hash/support, lock release, canonical cache insertion, bidirectional scan checks, version-5 checksummed index header with version-4 compatibility, side-generation rebuild, backup restoration, and failed-rebuild retention are covered by reopen tests. | Individual pages and multi-page structural changes are not checksummed/COW/WAL protected; catch-up watermarks and reader generation pinning are not implemented. |
| Query correctness | Partial | Range transformation, premature limit/pagination behavior, iterator contracts, and AND covering-payload merging have targeted fixes/tests. | A generated table-scan differential suite covering every predicate, null/missing/multivalue case, distinct, sort, and pagination combination is still required. |
| Lock/resource/cache safety | Implemented foundation | Resource invalidation rechecks waiters, interrupts preserve status, nested/shared ownership no longer leaks semaphore access, block streams release internally retained blocks, and cache insertion returns one canonical page object with atomic reference counters. | Longer-running concurrent eviction/mutation histories and cancellation/resource-leak soak tests remain. |
| Compaction and page reuse | Not implemented | — | Tombstone compaction, persistent free-page accounting/reuse, snapshot watermarks, and generation reclamation are still required. |
| Backup/restore and scrub/repair | Not implemented | Startup generation fallback and index rebuild are recovery primitives only. | Supported online/offline backup, restore verification, read-only scrub report, explicit repair, and CLI/API workflows are still required. |

Current validation for this increment includes deterministic WAL/recovery/failure tests, generation corruption and fallback tests, cache/lock/resource regressions, coordinator ordering/idempotency tests, managed-shutdown/restart tests, and the complete engine dependency reactor. The bounded service reopen/index-rebuild set also passes. The pre-existing 10,000-record service concurrency soak did not finish its setup within a two-minute bounded run and was stopped without reaching an assertion; it is therefore not counted as a pass. These tests are necessary evidence, but they do not satisfy the Phase 1 kill-after-every-I/O exit gate or the Phase 2 property/corruption/migration exit gate.

### Phase 3 — three-node replicated HA, one data group

Deliver:

- time-boxed consensus-library spike and ADR;
- durable metadata group and one replicated document state machine;
- stable identity, secure bootstrap/join, mTLS, leader routing, request deduplication, linearizable reads, snapshots, restore, and metrics;
- three-node Compose example and client failover behavior.

Exit gate: repeated leader kill, follower kill/restart, packet loss, delay, duplication, asymmetric partition, and disk faults preserve linearizable history and RPO 0 for acknowledged synchronous writes. A minority cannot write.

### Phase 4 — sharding and distributed query

Deliver:

- immutable shard-key policy and virtual-shard creation;
- replica placement across failure domains;
- topology epochs, routing, safe movement/rebalance;
- fan-out query streams, global merge/distinct/order/limit, and resilient cursors;
- explicit limits on cross-shard operations and uniqueness.

Exit gate: shard movement under load produces neither missing nor duplicate committed revisions; reference queries match distributed results through topology changes.

### Phase 5 — production hardening and GA

Deliver:

- automated chaos/soak, linearizability history checking, large-data upgrade/restore/rebalance tests;
- rolling-upgrade protocol, format/protocol feature gates, downgrade limits, and compatibility matrix;
- capacity planning, SLO dashboards/alerts, runbooks, audit/security review, dependency/SBOM/vulnerability process;
- documented backup RPO/RTO and regularly timed restore drills.

Exit gate: defined SLOs and recovery objectives are met in an environment resembling production for an agreed soak period, with no unresolved P0/P1 correctness or security defects.

## Verification programme

The current suite should remain as regression coverage and be extended with these layers:

1. **Storage model/property tests:** generated operation sequences compared with an in-memory reference; key comparator/equality/serialization laws; open/close/reopen after every mutation.
2. **Crash matrix:** deterministic process termination before/after each log append, force, page write, manifest rename, index apply, snapshot publication, and response.
3. **Faulty filesystem:** short writes, partial reads, stale/failed force, disk full, permission changes, corrupted bytes, lost directory entries, and slow I/O.
4. **Query differential tests:** every planner/index combination compared with a table-scan evaluator, including null/missing/multivalue composites, duplicates, range combinations, sort, and pagination.
5. **Concurrency histories:** many writers/readers plus CAS revisions and request retries, checked against the declared single-node model.
6. **Distributed histories:** a linearizability checker for point operations and a documented weaker model checker for any stale-read mode.
7. **Network nemeses:** partitions, asymmetric reachability, delay, reorder, duplicate, connection churn, node pause, and simultaneous leader/disk failures.
8. **Operational tests:** snapshot install, backup restore, PITR, certificate rotation, node replacement, rebalance, quorum loss/recovery, and rolling mixed-version upgrades.

Do not market “high availability” based only on happy-path leader election. Publication gates should include data history checking and restored-data verification.

## Proposed service objectives (to validate, not promises)

| Scenario | Initial target |
|---|---|
| Acknowledged `SYNC` write | RPO 0 after any single-node loss with RF=3 and healthy quorum |
| Single leader loss | automatic election/routing recovery; select an RTO only after benchmark, initially aim below 30 seconds |
| One failure-domain loss | continued reads/writes when a majority remains and replicas were correctly placed |
| Quorum loss | no acknowledged writes; explicit unavailable response, never split-brain success |
| Replica corruption | detect, quarantine, and replace from a verified snapshot/log without serving corrupt state |
| Backup | configurable RPO; restore is an automated, regularly tested operation with reported watermarks |

Latency targets, maximum document size, dataset size, shard count, follower lag, snapshot duration, and rebalance bandwidth require measured product requirements. They should not be invented in configuration defaults.

## Recommended immediate backlog

The first implementation sprint should not start in `jasdb-cluster`. It should produce small, reviewable changes in this order:

1. Write the consistency/durability ADR and executable mutation model.
2. Add deterministic I/O hooks and reproduce insert/update/remove failures between record, ID index, and secondary-index steps.
3. Fix known correctness defects that can invalidate tests: composite hash/equality and support detection, leaf dirty marking, cache canonicalization, `removeIndex` unlock, and query limit/range semantics.
4. Specify and prototype the checksummed mutation-log frame and recovery scanner without yet changing the public API.
5. Add revisions and idempotent operation IDs to an internal mutation command.
6. Route single-node mutations through the command/apply boundary and make ambiguous I/O failures fail readiness.
7. Implement generation-based index rebuild and full bidirectional verification.
8. Only then run the Apache Ratis integration spike using the same deterministic command/apply interface.

This order preserves the existing standalone product while building the exact seam needed by HA. It also prevents consensus from becoming a veneer over a locally inconsistent storage engine.

## Decisions still required

- Is the product priority HA/failover first, horizontal capacity first, or both? This plan recommends HA first.
- What is the maximum document size and expected working-set/data-set size per node?
- Is an immutable explicit shard key acceptable, or must document ID always determine placement?
- Are multi-document atomic batches required, and can they be constrained to one shard?
- Which read modes must be public: linearizable only, bounded stale, or snapshot-at-watermark?
- Must a secondary unique constraint ever span shards?
- What backup RPO/RTO and regional failure model are required?
- Which existing on-disk versions must upgrade in place versus through export/import?

Until those are answered, the architecture should keep policy explicit and avoid irreversible public guarantees.

## Bottom line

JasDB can evolve into an easy-to-operate distributed document store, but the shortest credible route is **local correctness -> replicated HA -> sharded distribution**. The existing module boundaries and append-oriented record concept are useful starting points. The current “transactional” writer, in-place B-tree persistence, limited recovery, and cluster prototype are not sufficient for durable or HA claims. Building a checksummed authoritative mutation stream and deterministic state machine first solves the root consistency problem and creates the clean integration point for maintained Raft consensus, online index rebuilds, snapshots, and later sharding.
