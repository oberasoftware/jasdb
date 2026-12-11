# Jenkins development releases

`jasdb-development` uses the repository Jenkinsfile with Java 25 and Maven 3.9.12 in a digest-pinned container. Maven runs every reactor test without skipping tests. Normal CI sets `jasdb.test.entities=500` for the four concurrency scenarios, preserving their reader/writer/updater/remover counts and assertions. `FULL_STRESS=true` restores the original 10,000-entity workload (also the default outside this pipeline). Recent synchronous durability/checkpoint changes make that large workload take substantially longer; it is a separate stress run, not the normal release gate. Build work runs on the `finance-build` agent with 2 CPUs and 4 GiB; Git checkout/integration uses the existing Jenkins controller source access. Build containers receive no controller credentials or Docker socket.

Ordinary manual runs default to `VERIFY_ONLY=true`, build master and archive versioned JAR/ZIP artifacts in Jenkins. This replaces the obsolete Freestyle `clean deploy` invocation against retired OSSRH. No Docker Hub or Maven Central publication is implied by a successful development build.

Agent Orchestrator connects through Project settings → Build and release using a scoped Jenkins API token. The pipeline declares DELIVERY_ID, REVIEW_COMMIT, REVIEW_BRANCH, TARGET_BRANCH and VERIFY_ONLY. Connection checks build the exact requested ancestor of master and do not merge. Accepted tasks build a single immutable reviewed commit applied to current master, retain newer unrelated changes, and fast-forward master only after successful checks. Conflicts or a concurrent master update fail without force-pushing; return the task for updated work/review or retry against the newer base.

`target/orchestrator-release.json` binds the request, reviewed commit, tested/integrated commit, target branch, build number and SHA-256 artifact hashes. It is archived only after successful integration (or a successful verification-only build). A green job without this matching receipt is insufficient to complete an Orchestrator delivery. Keep publication/deployment additions inside this pipeline and report them accurately in its evidence.

## Implementation log

- 2026-12-11: Investigated the legacy job's Java 21/25 mismatch, missing credential reference and obsolete OSSRH target. Prepared a repository pipeline with full tests, immutable source/receipt binding, versioned artifacts, safe integration and bounded container execution. Validation and live job recovery are in progress.
