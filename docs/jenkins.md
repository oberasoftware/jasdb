# Jenkins development releases

`jasdb-development` uses the repository Jenkinsfile with Java 25 and Maven 3.9.12 in a digest-pinned container. Maven runs every reactor test without skipping tests. CI runs the original full fixture sizes, including 10,000 entities in each concurrency workload. Build work runs on the `finance-build` agent with 2 CPUs and 4 GiB; Git checkout/integration uses the existing Jenkins controller source access. Build containers receive no controller credentials or Docker socket.

Ordinary manual runs default to `VERIFY_ONLY=true`, build master and archive versioned JAR/ZIP artifacts in Jenkins. This replaces the obsolete Freestyle `clean deploy` invocation against retired OSSRH. No Docker Hub or Maven Central publication is implied by a successful development build.

Agent Orchestrator connects through Project settings → Build and release using a scoped Jenkins API token. The pipeline declares DELIVERY_ID, REVIEW_COMMIT, REVIEW_BRANCH, TARGET_BRANCH and VERIFY_ONLY. Connection checks build the exact requested ancestor of master and do not merge. Accepted tasks build a single immutable reviewed commit applied to current master, retain newer unrelated changes, and fast-forward master only after successful checks. Conflicts or a concurrent master update fail without force-pushing; return the task for updated work/review or retry against the newer base.

`target/orchestrator-release.json` binds the request, reviewed commit, tested/integrated commit, target branch, build number and SHA-256 artifact hashes. It is archived only after successful integration (or a successful verification-only build). A green job without this matching receipt is insufficient to complete an Orchestrator delivery. Keep publication/deployment additions inside this pipeline and report them accurately in its evidence.

## Implementation log

- 2026-12-11: Investigated the legacy job's Java 21/25 mismatch, missing credential reference and obsolete OSSRH target. Prepared a repository pipeline with full tests, immutable source/receipt binding, versioned artifacts, safe integration and bounded container execution. Validation and live job recovery are in progress.

- 2026-12-11 follow-up: Java 25 compilation and all four concurrency scenarios passed in Jenkins validation. The same synchronous durability cost also affected repeated query, index-rebuild and entity-bag fixtures; normal CI now bounds those fixture sizes too, preserving assertions and the original full-stress defaults. Query fixture data is reproducible and includes every age and all 45 city pairs at the CI size. No production storage code or durability settings were changed. Full corrected reactor validation remains in progress. Three Git integration regressions pass. The original job URL now runs this Jenkinsfile; disabled legacy history is retained under `jasdb-development-legacy`.

- 2026-12-11 performance follow-up: Restored buffered writes by default and the full CI fixture sizes, superseding the workload reductions above. Synchronous durability remains available with `-Djasdb.syncWrites=true`. Local service/dependency validation passed 390 tests, including all four full-size concurrency scenarios; separate synchronous-mode recovery checks also passed.
