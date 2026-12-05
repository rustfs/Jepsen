# RustFS Jepsen workload coverage

`--suite all` registers 47 runnable workloads across core (5), storage (6), enterprise (12), scanner (9), composite (2), advanced/upgrade (10), and identity/encryption (3) checks. Two additional workloads (`expansion-gate`, `degraded-put-register`) require explicit CLI configuration via `-w` and are excluded from `--suite all`, and 7 unimplemented enterprise stub workloads are separated into `unimplemented-enterprise-stubs` (excluded from `--suite enterprise` and `--suite all`, callable only explicitly via `-w`). The tables describe checker targets. Live coverage depends on the fixture and on evidence recorded during the run.

## Identity and encryption histories (`--suite identity-encryption`)

| Workload | Required observations |
|---|---|
| `encrypted-version-history` | Two acknowledged SSE-KMS versions, a load sample, and exact full/range/current reads on every configured node after recovery. |
| `encrypted-tier-history` | The old version is observed on the named remote tier before overwrite, the transition is retried, and post-recovery historical reads still return those bytes. |
| `oidc-jwks-rotation` | Per-node issuance checks across JWKS rotation, discovery outage and recovery. |

See [encrypted history requirements](encrypted-history.md) and [OIDC rotation](oidc-rotation.md).

## Core Workloads (`--suite core`)

| Workload | Engine / Checker | Verified Invariants |
|---|---|---|
| `register` | Bounded Knossos per key | Linearizable PUT / GET / DELETE and conditional CAS, strict HTTP 200 payload corruption detection, explicit success and conflict samples |
| `append` | Elle `list-append` + `append-coverage-checker` | Strict serializability (G0, G1a, G1b, G1c, G-single, G2-item), non-vacuous append coverage, strict HTTP 200 payload parsing |
| `versioned` | `versioned-checker` | Non-empty unique `VersionId`, zero lost/resurrected versions, single `isLatest`, exact SHA-256 (including `:info` PUTs), hard version delete, cross-node `ListObjectVersions` convergence |
| `multipart` | `multipart-checker` | ≥5 MiB out-of-order multipart all-or-nothing visibility, explicit `AbortMultipartUpload` non-visibility, mid-run real-time freshness, cross-node post-heal SHA-256 |
| `list` | `list-consistency-checker` | Complete cross-node `ListObjectsV2` convergence over overwrites & nested prefixes, zero deleted resurrections, zero phantom or duplicate keys |

## Storage Engine Chaos Workloads (`--suite storage`)

| Workload | Checker | Verified Invariants |
|---|---|---|
| `crash-recovery` | `crash-recovery-checker` | 100% survival of acknowledged inline and non-inline EC-striped writes across simultaneous full-cluster `SIGKILL` (`:crash-all`), cross-node bit-exact SHA-256 |
| `bitrot-heal` | `bitrot-heal-checker` | Non-inline `part.*` bit-flip, 1-byte tail truncation (`#8005`), and `xl.meta` corruption (`#5837`), byte-`Range` parity reconstruction, verified physical on-disk deep heal (`POST /rustfs/admin/v3/heal/{bucket}`, `scanMode=2`) |
| `batch-delete` | `batch-delete-checker` | S3 batch `DeleteObjects` atomicity, zero resurrection of reported-deleted keys, strict WORM COMPLIANCE+LegalHold protection inside mixed batches |
| `dlock-cache-coherence` | `dlock-cache-coherence-checker` | `HeadObject`/`GetObject`/`Range` ETag & length coherence, cross-node overwrite cache convergence, zero orphaned distributed locks in `/rustfs/admin/v3/top/locks` |
| `bucket-lifecycle` | `bucket-lifecycle-checker` | `BucketNotEmpty` rejection, zero deleted-bucket resurrection (`#9647`), clean bucket recreate without stale object ghosting, cross-node `ListBuckets` convergence |
| `hdd-slow-disk` | `hdd-slow-disk-checker` | Single-drive HDD gray-failure (`:slow-disk`) zero-loss durability, read/write forward progress & latency percentiles, and Scanner `disk_io_budget` / concurrency recovery |

## Enterprise Workloads (`--suite enterprise`, 12 Workloads)

| # | Workload | Checker | Key Distributed & Chaos Invariants |
|---:|---|---|---|
| 1 | `site-replication` | `site-replication-checker` | Active-active multi-site convergence across IAM/policies/buckets/objects; zero loops |
| 2 | `bucket-replication` | `bucket-replication-checker` | Cross-cluster version & delete-marker replication; out-of-order stale-gen rejection; `REPLICA` loop guard |
| 3 | `worm` | `worm-checker` | `COMPLIANCE` / `GOVERNANCE` / Legal Hold enforcement against bypass & clock-skew attacks |
| 4 | `lifecycle-transition` | `lifecycle-transition-checker` | Cold-tier transition never clobbers newer client overwrite or loses data on tier outage |
| 5 | `lifecycle-expiration` | `lifecycle-expiration-checker` | Accurate age expiration without premature deletion or WORM-locked expiry |
| 6 | `lifecycle-tag` | `lifecycle-tag-checker` | `Prefix + Tag` AND-rules & TOCTOU safety when objects are re-tagged mid-scan |
| 7 | `decommission-safety` | `decommission-safety-checker` | Concurrent overwrite & delete barriers, WORM retention preservation, crash durability |
| 8 | `rebalance-safety` | `rebalance-safety-checker` | Source-shard bitrot healing, destination-durable-before-source-delete, zero duplicate listings |
| 9 | `oidc` | `oidc-checker` | Fail-closed rejection of forged/expired/wrong-aud/revoked/retired-kid tokens; JWKS rotation & outage caching |
| 10 | `notification` | `notification-checker` | At-least-once event delivery per prefix/suffix filter; S3 data path never blocked by target outage |
| 11 | `quota` | `quota-checker` | `HARD` quota limit enforced across PUT/CopyObject/multipart; zero byte leaks; WORM-safe `FIFO` eviction |
| 12 | `on-demand-migration` | `on-demand-migration-checker` | Bit-exact lazy pull-through; local overwrite & delete tombstones strictly shadow legacy source (zero resurrection) |

## Explicitly Configured Workloads (explicit `-w` only, excluded from `--suite all`, 2 Workloads)

| Workload | Checker | Required Configuration & Verified Invariants |
|---|---|---|
| `expansion-gate` | `expansion/checker` | Requires pinned `--local-binary` + `--candidate-sha256`, `--pools 2`, `--expansion-mode hot\|cold`, `--expansion-scenario`, and `--concurrency >= 2`. Gates live hot/cold pool expansion, persisted format membership, versioned reads, paginated listings, and decommissioned pool removal. |
| `degraded-put-register` | Knossos + `degraded-put-admission-checker` | Requires `--topology 4x4 --pools 1 --faults kill --concurrency >= 4 --request-timeout-ms >= 15000`. Verifies single-node outage write admission, MRF drain, and second-outage reduced-quorum readback (`rustfs#9933`). |

## Unimplemented Enterprise Stubs (explicit `-w` only, excluded from `--suite enterprise` / `--suite all`, 7 Workloads)

These stub workloads currently emit `{:unconfigured? true :unimplemented-stub? true :reason :feature-evidence-not-collected}` during final verification and unconditionally evaluate to `:valid? :unknown`. Their checkers remain unit-tested, and they are excluded from `--suite enterprise` and `--suite all` so suite counts reflect only runnable workloads:

| Workload | Checker | Notes / Runnable Replacement |
|---|---|---|
| `pool-expansion` | `pool-expansion-checker` | Stub — use `expansion-gate` or `--suite composite` (`expansion-*-all-features`) |
| `pool-decommission` | `pool-decommission-checker` | Stub — use `decommission-safety`, `expansion-decommission-all-features`, or `expansion-gate` |
| `pool-rebalance` | `pool-rebalance-checker` | Stub — use `rebalance-safety` or `expansion-rebalance-all-features` |
| `audit` | `audit-checker` | Stub — requires external audit sink evidence collection |
| `tiering` | `tiering-checker` | Stub — see `lifecycle-transition` and `encrypted-tier-history` for runnable tier coverage |
| `tiered-restore` | `tiered-restore-checker` | Stub — requires cold-tier restore/TTL evidence collection |
| `s3-tables` | `s3-tables-checker` | Stub — use `s3-tables-rename-chaos` (`--suite advanced`) for runnable Iceberg/S3 Tables rename + snapshot CAS coverage |

## Scanner-Centric Issue-Driven Workloads (`--suite scanner`, 9 Workloads)

The scanner checkers evaluate observed scanner and data-plane evidence. Admin HTTP success alone does not demonstrate a scan, failover, recovery or repair.

| # | Workload | Checker | Upstream Issues & Verified Invariants |
|---:|---|---|---|
| S1 | `scanner-checkpoint-failover` | `scanner-checkpoint-failover-checker` | `#7108`, `#8494`, `#7964`, `#8461`, `#8457`, `#8618`, `#8141`, `#8297`, `#8888`: SATB convergence under writes, checkpoint survival across leader failover & lock timeouts, `scanner_cycle_mismatch` self-recovery, retryable follower recovery |
| S2 | `scanner-usage-convergence` | `scanner-usage-convergence-checker` | `#9520`, `#9471`, `#9664`, `#9672`, `#8478`, `#9543`, `#8670`, `#6958`, `#8106`, `#8924`: exits `usage_not_durable`/`Partial`, observes follower dirty marks, zero `ENOENT` debt, read-only `/tmp` restore, ILM usage decrement, zero cluster-wide quota 503 |
| S3 | `scanner-mrf-discharge` | `scanner-mrf-discharge-checker` | `#9629`, `#9370`, `#8192`, `#5950`, `#7951`, `#7997`, `#8590`, `#8608`, `#9671`, `#9154`: discharges healthy/legacy/absent MRF entries, prevents MRF Normal bursts from starving scanner/read-repair heals, converges stranded `xl.meta.bkp` |
| S4 | `scanner-deep-bitrot` | `scanner-deep-bitrot-checker` | `#5821`, `#5837`, `#8005`, `#8007`, `#5863`, `#8015`, `#8377`, `#8764`: in-place bitrot heal without `EEXIST`, `xl.meta` corruption & 1-byte tail truncation repair, stale delete-marker rejoin reconciliation, bounded Deep cadence |
| S5 | `scanner-delete-recovery` | `scanner-delete-recovery-checker` | `#9517`, `#9560`, `#8464`, `#8666`, `#9673`, `#9594`, `#9461`, `#9647`, `#9015`: zero phantom keys or resurrected buckets, outdated-gen heal, ignores `.rustfs`, bounded legacy-residue quarantine, `DeleteObject` succeeds under `ENOSPC`, cleans sub-quorum MPUs |
| S6 | `scanner-ilm-repl-coupling` | `scanner-ilm-repl-coupling-checker` | `#8620`, `#8454`, `#8768`, `#9354`, `#9670`, `#8834`, `#8758`, `#9434`, `#8321`, `#7959`: deleted ILM stays stopped after restart, benign already-deleted expiry, replication backfill & zero HEAD-405 heal loops, atomic restore copy-back, tierless no-op & corrupt skip |
| S7 | `scanner-pool-fence` | `scanner-pool-fence-checker` | `#8456`, `#8961`, `#8477`, `#9469`, `#7967`, `#8667`, `#7968`, `#9196`, `#8564`: bounded cache working set, dynamic concurrency recovery, transient drive recovery, non-blocking status reads, >64 part probe, zero decommission `FileCorrupt` / cleanup orphans |
| S8 | `scanner-all-responsibilities` | `scanner-all-responsibilities-checker` | Concurrent all-6 `ScannerWorkSource` duties on `dual-3x2` (usage, ILM, bucket replication, site replication, autonomous bitrot heal, foreground traffic) |
| S9 | `scanner-foreground-sla` | `foreground-sla-checker` | 4-phase foreground latency/throughput isolation (`baseline` -> `scanner-active` -> `scanner-fault` -> `recovery`) |

## Advanced & Upgrade Chaos Workloads (`--suite advanced` / `--suite upgrade`, 10 Workloads)

| # | Workload | Checker | Upstream Issues & Verified Invariants |
|---:|---|---|---|
| 1 | `rolling-upgrade-rollback` (`--suite upgrade`) | `rolling-upgrade-rollback-checker` | `#6747`, `#5922`, `#8003`, `#9815`: continuous GET/PUT/DELETE + `/minio/health/cluster` probes across mixed-version `old -> new -> old` rolling transitions; 0 GET 503 on surviving nodes, 100% SHA-256 preservation, health 200 while quorum holds |
| 2 | `cross-pool-lock-and-dual-commit` | `cross-pool-lock-and-dual-commit-checker` | `#9081`, `#9821`, multi-pool (`--pools >= 2` enforced): concurrent cross-pool PUT, GET, `If-Match` Multipart Complete, and WORM + Rebalance under partitions/kills; real per-pool `xl.meta` + `ListObjectVersions` duplicate detection, 0 orphan WRITE/READ locks and 0 READ locks persisting past TTL (`elapsed_secs > ttl_secs`) in `/rustfs/admin/v3/top/locks` |
| 3 | `ec1-rejoin-and-double-fault` | `ec1-rejoin-and-double-fault-checker` | `#9480`, `#8953`, `#9474`, `#9815`: `3x1` degraded non-existent `DELETE` never returns 500, `/minio/health/cluster` returns 200 during 1-node loss, stale `pool.bin` rejoin + second drive replacement recovery, bit-exact post-heal readback |
| 4 | `donor-shard-provenance` | `donor-shard-provenance-checker` | Equal-length (>=256 KiB) non-inline target/donor `part.1` swap at identical coding index; `GetObject` never returns HTTP 200 with donor bytes, deep heal (`scanMode=2`) never marks swapped shards `verified_healthy` without repairing them, and SSH `sha256sum` verifies the physical swapped `part.1` on `target-node` was actually repaired (failing closed if donor bytes remain even when S3 GET reconstructs via EC parity) |
| 5 | `quota-v2-sharded-chaos` | `quota-v2-sharded-chaos-checker` | `#9807`: sharded v2 hard quota under high-concurrency PUT + `UploadPart` + trailing-slash keys + deletes + explicit `:over-quota-probe? true` writes exceeding bucket quota; 0 false `QuotaExceeded` below 50% limit, 0 admitted over-quota writes, all-node (`gen/each-node`) convergence, and bounded `\|reported - live\|` drift |
| 6 | `slow-lock-rpc-h2-chaos` | `slow-lock-rpc-h2-chaos-checker` | `#7962`, `#9811`, `#8843`: `:slow-lock-peer` (>3s RPC latency) with 4 KiB PUTs and 16 MiB streaming GETs; 0 `ENHANCE_YOUR_CALM` GOAWAY storms, 0 `internode body stalled`, bounded lock timeouts, and quorum forward progress |
| 7 | `s3-tables-rename-chaos` | `s3-tables-rename-chaos-checker` | `#9421`, `#8993`: concurrent cross-namespace `RenameTable` + real Iceberg/S3 Tables `:table-snapshot-commit` CAS updates under kills; zero dual-commits on the same `versionToken`, clean restart recovery without permanent 503 `active_rename_id` wedge, and matching cross-node catalog metadata |
| 8 | `versioned-site-repl-bulk-purge` | `versioned-site-repl-bulk-purge-checker` | `#9068`, `#9670`, `dual-3x2`: bulk `DeleteObjects` (up to 1,000 keys, with/without `VersionId`) + force-delete under WAN faults; 0 `ServiceUnavailable` batch failures, identical `ListObjectVersions` on Site A & Site B, and Site B disk space reclamation |
| 9 | `worm-adversarial-chaos` | `worm-adversarial-chaos-checker` | S3 Object Lock immutability under chaos against forged replication headers, multipart overwrites, self-`CopyObject`, batch null-version deletes, and `PutObjectRetention` downgrades; 0 unauthorized mutations/deletes and intact retention/bytes |
| 10 | `fresh-cluster-mrf-no-legacy-storm` | `fresh-cluster-mrf-no-legacy-storm-checker` | `#9810`, `#9790`: fresh cluster under `:slow-disk` + `:packet` write stalls and `.usage-cache.bin.bkp` corruption; `held_unverified_legacy == 0` and scanner completes cycles without `RetryBucket` stall |

## Live fixtures

| Workload | Required evidence |
|---|---|
| `site-replication` | Configure replication and a separate S3 peer in advance. Set `--site-peer-endpoint` and `--site-peer-bucket` with access for the test credentials. The harness compares acknowledged object digests on both sites. |
| `on-demand-migration` | Configure and enable migration for the test bucket. Supply `--migration-fixture-key` and `--migration-fixture-sha256` for an object present only on the source. The harness checks an increase in inline or background pull counters and an exact read of that fixture. |
| `lifecycle-transition` | Configure a transition rule and provide `--transition-storage-class`. Evidence includes a matching storage class and the acknowledged payload. |
| `decommission-safety`, `rebalance-safety` | The fixture must expose the active and completed states of the same movement. The test verifies acknowledged object payloads after completion. |
| `expansion-decommission-all-features`, `expansion-rebalance-all-features` | Provide two pools and a client thread for each node. A passing run requires active movement around successful S3 operations, matching terminal movement with positive progress and final checks from every endpoint. |

Other enterprise cases can require an external replicator, notification sink, audit sink, identity provider, licensed feature or tier fixture. An available Admin route alone yields an inconclusive result when the workload lacks the feature-specific observation.
