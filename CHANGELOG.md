# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Versioning starts at v0.3.0 to reflect the three POC iterations that produced
the current design. Nothing before v1.0 carries API-stability guarantees.

## [Unreleased]

### Changed

- Project logo moved from `icon.svg` to `docs/assets/logo.svg`; its animation is now CSS and
  stops under `prefers-reduced-motion` (the static frame is the resting state).
- README (English and Chinese): anchor navigation in the header, a patch-size badge, and two new
  arcflow diagrams with light/dark variants — `docs/assets/architecture.svg` (RF4 production
  topology) and `docs/assets/failover-flow.svg` (AZ loss → promotion → demotion). Their specs
  (`*.yaml`) sit next to the SVGs.
- Every release entry below starts with a one-sentence summary.

### Added

- `.gitlab-ci.yml`: shellcheck over the shell scripts and a relative-link check of both READMEs,
  each producing a JUnit report.

## [0.8.1] - 2026-12-19

> Kafka 4.3.2 and 4.4.0 join the real-machine matrix, the 4.x KRaft build script works again, and every timing is stated the same way everywhere.

### Added

- **Kafka 4.3.2 and 4.4.0 (KRaft), real-machine S1–S8** — `patches/kafka-4.3.2-kraft/`,
  `patches/kafka-4.4.0-kraft/`. The 4.3.1 patch applies to both with hunk offsets only
  (the changed lines are identical; two `ReplicationControlManager` hunks moved ~30 lines on 4.4.0).
  Both compiled and passed all eight scenarios (2026-12-16, Graviton m7g.2xlarge, us-east-1,
  same single-host harness). Raw output: `evidence/version-matrix/kraft-4.3.2.txt`, `kraft-4.4.0.txt`.
  Matrix is now 22 builds (13 ZooKeeper + 9 KRaft), Kafka 2.7 → 4.4.
- `tools/gen-timing.sh` — generates `evidence/version-matrix/timing-data.txt` from the raw
  evidence files; `--check` exits 1 when the table is stale.
- Docs: KIP-1279 (Cluster Mirroring) positioned in README, FAQ, industry comparison,
  EOS semantics and ROADMAP — accepted upstream, still in development (KAFKA-20186),
  asynchronous and without cross-cluster EOS; complementary to observers.

### Changed

- Version matrix and docs (English and `docs/zh/`) now state **Kafka 2.7 → 4.4**, 22 builds.
- One wording per number across README, `docs/`, `docs/zh/` and diagrams: S4 promotion
  (file edit → observer is leader) is **~10–11 s** (all 22 matrix builds measure 10.3–10.6 s;
  an early single run measured 9.4 s); demotion out of ISR is **≤20 s** (was "≤10–20 s" in places).
- Demotion in the README state diagram and capability table (English and Chinese), the
  scenario playbook, design story, testing guide and ROADMAP now reads "measured ≤10 s,
  upper bound ≤20 s" instead of a bare "≤10 s".
- P1 alert on `ObserversInIsrCount` has one threshold everywhere: `> 0` sustained longer than
  **2 × `replica.lag.time.max.ms`** (the measured demotion transition window is ~5 s). New FAQ
  entry is the single source; `docs/monitoring-alerting.md` ("> 5 min") and the
  `kafka-3.7.1-kraft-v07` patch README ("> 0, alert immediately") now match it.
- README, `docs/version-matrix.md` and the version-matrix evidence README note that the 4.3.2 and
  4.4.0 runs were done in `us-east-1` on the same single-host topology, so region does not
  affect the timings (the text previously said every number was measured in Tokyo).
- README (English and Chinese) links the presentation slides at https://decks.aws.xin/kafka-observer/.

### Fixed

- `tools/compile-one.sh` requested `:metadata:copyDependantLibs` for KRaft builds, a task the
  `:metadata` project does not have (checked on 4.3.1, 4.3.2, 4.4.0) — the shipped script could
  not build any 4.x KRaft version. Now builds `:metadata:jar` only, matching the documented recipe.
- `evidence/version-matrix/timing-data.txt` still carried the first-pass KRaft timings after all
  seven KRaft builds were re-run; every KRaft row disagreed with its own evidence file. Regenerated.
- 0.8.0 entry below said "12 ZooKeeper + 7 KRaft" — the matrix has 13 ZooKeeper builds (20 total).

## [0.8.0] - 2026-07-23

> Every Kafka minor line from 2.7 to 4.3 now has a matching patch, and all 20 builds were compiled and taken through all eight failure scenarios on real machines.

### Added

- **Full version matrix — Kafka 2.7 → 4.3, real-machine S1–S8.** Extended the
  supported range from "3.6–4.1" to the entire 2.7 → 4.3 line and verified it
  the hard way: **20 builds (13 ZooKeeper + 7 KRaft) each compiled, deployed,
  and taken through the complete S1–S8 failure suite on real EC2 (Tokyo m7g)**,
  all green. New per-version patches under `patches/` (2.7.2, 2.8.x, 3.0.2,
  3.1.2, 3.2.3, 3.4.1, 3.5.2, 3.6.2, 3.7.2, 3.8.1, 3.9.2 ZK; 3.7.2–4.3.1 KRaft),
  raw evidence in `evidence/version-matrix/` and
  `evidence/old-versions-real-machine/`, full write-up in
  [`docs/version-matrix.md`](docs/version-matrix.md). Scenario harnesses shipped:
  `tools/zk-scenario-test.sh` and `tools/kraft-scenario-test.sh`.
- **Documented support floor = Kafka 2.7**, with the structural reason: the core
  gate `canAddReplicaToIsr` was introduced by KIP-497 (AlterIsr) in 2.7; real-machine
  probing confirmed 2.4/2.5/2.6 lack the method entirely (leader-writes-ZK model),
  so they are structurally incompatible, not merely un-adapted.
- **Per-version patch families explained**: one patch per source-structure generation
  (not one universal patch); byte-identical within a minor line (2.8.1 == 2.8.2).
  4.2/4.3 required re-anchoring `getOutOfSyncReplicas` for the Scala→Java ISR
  collection change (`.asScala.map(_.toInt)`); observer hook logic unchanged.
- **Tunable-timing reference** in README and `docs/version-matrix.md`:
  `replica.lag.time.max.ms` (failover), `observer.ids` cache TTL (5 s, promotion
  latency), isr-expiration period (= lag/2), auto-promoter scan interval (`-i`).
- GitHub community-health files: `CODEOWNERS`, structured bug-report issue
  template, pull-request template with a verification checklist.

### Changed

- README production-topology guidance clarified: the recommended production
  layout is **RF4 = 3 ISR members across 3 AZs + 1 observer in a remote
  AZ/DC** with `min.insync.replicas=2` — losing 1 AZ leaves ISR 3→2 ≥ minISR
  so **writes continue without promoting the observer**; promotion is needed
  only when 2+ AZs are lost (ISR 1 < minISR → fail-stop). This is the
  topology the S1–S8 scenario matrix actually ran
  (`--replica-assignment 3:1:2:4`, 4 brokers + 3 dedicated controllers).
  The minimum verified topology (RF3 = 2 ISR + 1 observer) remains fully
  tested and documented as a footnote.
- KRaft scenario harness now forces leadership off the observer during recovery
  before demoting it (`ensure_observer_demoted`). The first KRaft matrix pass
  left the observer stuck as leader after the S4/S5 promotion cycle (KRaft won't
  hot-demote a leader observer — a real, documented limitation), which
  contaminated the S6–S8 preconditions; all seven KRaft versions were re-run
  with the fix and the corrected evidence confirms observer-free S6/S7/S8
  preconditions.

### Planned (v0.8 outlook)

- Topic-level observer config (`observer.replicas`) or a
  metadata-log-propagated marker as the file-distribution successor
- Upstream KIP tracking (KIP-966 / KIP-929)
- Long-running soak test of the auto-promoter daemon mode (see ROADMAP.md)

## [0.7.1] - 2026-07-21

> A complete set of 17 animated diagrams, plus a plain answer to how long failover takes and whether promotion is automatic.

Complete animated-SVG collection (17 diagrams, looping SMIL — GitHub renders
them natively) plus the timing-and-automation analysis that answers the two
most-asked questions: "what is the actual downtime?" and "is promotion
automatic or manual?".

### Added

- **11 new animated SVGs** in `docs/diagrams/` (total now 17): lifecycle
  stories (`story-promotion` — 4–10 s measured; `story-demotion` — 9–12 s
  measured; `story-observer-crash` — zero write impact, acks=all latency
  unchanged at ~2.0 ms), failure stories (`story-az-loss` — writes resume
  ~9 s after the file edit, RPO = 0; `story-total-loss` — `Leader: none`
  until explicit promote, then leader elected in 9.4 s;
  `story-file-failsafe` — three injections against `observer.ids`, zero
  broker casualties, controller fence self-heals in 5.8 s), automation
  stories (`story-auto-promoter` — fault → detect → promote → writes
  resumed ≤ 14 s total, demotes only what it promoted;
  `story-three-modes` — Manual/Auto/Hybrid; `story-dryrun`), plus
  `perf-latency-panorama` and `verification-map`.
- **docs/visual-guide.md** — every diagram indexed in one place, each with a
  "how to read it" explanation and a deep-dive link.
- **docs/timing-and-automation.md** — failure-to-recovery summary table for
  all 8 scenarios with measured times (S1 leader crash ~10.4 s automatic;
  S2 follower crash: zero write interruption, rejoin 3.9 s; S4 dual-primary
  loss: ~9 s from operator action; S4b with auto-promoter: ≤ 14 s total;
  S5 lagging-observer catch-up 5.4 s for 30K records; S8 controller
  failover 3.7 s), the key timing relationships
  (`replica.lag.time.max.ms` / 5 s file cache / scan interval), and the
  Manual vs Auto vs Hybrid operating-mode design.

### Changed

- `docs/scenario-playbook.md` and both runbooks now embed the story-level
  animations next to the raw evidence they visualize.

### Fixed

- One stale measurement reference in `evidence/v07_operability_evidence.md`.

## [0.7.0] - 2026-07-20

> You can now see observers in JMX and the audit log, and optionally let a watchdog promote and demote them; replication behavior is unchanged.

Operability layer: JMX metrics, structured audit log, and an opt-in
auto-promotion watchdog — all verified end-to-end on a real patched KRaft
cluster (Tokyo; JMX readings + fault injection). Functional observer hooks
are byte-identical to v0.6 (zero behavior change — v0.7 only adds the
ability to observe and to automate). Raw evidence in
`evidence/metrics_patch_evidence.md` (build) and
`evidence/v07_operability_evidence.md` (runtime).

### Added

- **Canonical patch** `patches/kafka-3.7.1-kraft-v07/observer.patch` —
  combined ZK+KRaft patch (v0.6 hooks, 12 `OBSERVER PATCH` markers verified
  byte-identical) plus the v0.7 observability layer (6 files, +384/−8):
  **7 JMX gauges**, all reusing native `KafkaMetricsGroup` registration
  (lock-free reads of existing volatile state, no extra IO):
  - `kafka.observer:type=ObserverMetrics,name=ObserverCount` — this node's
    view of the observer set size (detects file drift across nodes;
    lazily registered — absent on a broker leading no partitions)
  - `kafka.server:type=ReplicaManager,name=ObserversInIsrCount` — steady
    state 0; measured non-zero only in the demotion transition window
    (~5 s at `replica.lag.time.max.ms=10s`) or on a real gate bypass /
    file inconsistency. Recommended alert: `> 0` sustained beyond
    2× `replica.lag.time.max.ms`
  - `kafka.server:type=ReplicaManager,name=ObserverCaughtUpCount` /
    `ObserverLagMessages` — observer catch-up status using the native
    `isCaughtUp` function (same semantics as the ISR check)
  - per-partition `kafka.cluster:type=Partition,name={ObserversInIsrCount,
    ObserverCaughtUpCount,ObserverLagMessages},topic=…,partition=…` —
    parity with the isObserver/isCaughtUp/lag fields of Confluent's
    `kafka-replica-status.sh`
- **Structured audit log** (WARN, default-visible): every observer-set change
  emits a broker/controller pair — `OBSERVER AUDIT (broker)` /
  `OBSERVER AUDIT (controller)` — with
  `before/after/added/removed/source/epochMs` fields (`removed` non-empty =
  promotion, `added` non-empty = demotion; `source` distinguishes file vs
  env fallback). Measured file-change → first audit line: 3–6 s.
- **Auto-promotion watchdog** `scripts/observer-auto-promoter.sh`
  (`under-min-isr` policy, **default OFF** with an explicit `-e` interlock)
  + systemd unit template `deploy/observer-auto-promoter.service` (never
  auto-installed) + design/risk/SOP doc `docs/auto-promotion.md`.
  Safety: caught-up gate, anti-flap cooldown, max one action per scan,
  scoped ownership (only auto-demotes brokers it promoted), audit-or-die.
- **docs/monitoring-alerting.md** updated from design names to the shipped,
  measured metric semantics and alert thresholds.

### Verified (real cluster, JMX readings + fault injection)

- All 7 gauges read via JmxTool on a live cluster; steady state with a
  caught-up observer reads `ObserverCount=1 / ObserversInIsrCount=0 /
  ObserverCaughtUpCount=1 / ObserverLagMessages=0`.
- `ObserversInIsrCount` semantics confirmed in both directions: a promoted
  (delisted) broker in ISR counts 0; the demotion window shows a ~5 s
  `Value=1` transition (1 s sampling: `8×0 → 5×1 → 27×0`).
- Broker kill → `DETECT` → automatic promotion: scan→PROMOTE-OK **12 s**;
  ISR restored to ≥ minISR, zero restart, zero data movement.
- Broker recovery → double-confirmed automatic demotion: scan→DEMOTE-OK
  **31 s** (incl. 5 s double-check + preferred-election check); file
  change → ISR shrink ≤ 9 s; ownership state file correctly cleared.
- Dry-run mode (`-n`) logs the full decision path
  (`DETECT` → `PROMOTE-DRYRUN … no action taken`) while mutating nothing.

### Known boundaries (measured, not hidden)

- The `kafka.observer` ObserverCount MBean is lazily registered; monitoring
  must tolerate its absence on brokers leading no partitions (or use the
  ReplicaManager gauges).
- Per-partition lag is an LEO message count, not a time lag; the
  `lastCaughtUpLagMs` equivalent is derivable from caught-up counts (no
  per-replica MBean — avoids MBean-cardinality explosion).
- The demotion transition shows `ObserversInIsrCount=1` for roughly the
  native shrink latency (longer at the default 30 s
  `replica.lag.time.max.ms`) — alert rules need a duration condition.
- Auto-promoter daemon mode (`-i` loop) shares the verified single-scan
  logic, but cooldown/anti-flap behavior under long sustained operation has
  not been soak-tested (v0.8 item).

## [0.6.0] - 2026-07-20

> Observers now work on Kafka 4.0 and 4.1, where KRaft is the only mode.

Kafka 4.0 / 4.1 support (pure KRaft — ZooKeeper is removed upstream in 4.0),
verified end-to-end on real EC2 clusters (Tokyo, 3 controller-only + 3 broker
nodes). Raw evidence in `evidence/kafka40_port_evidence.md` and
`evidence/elr_verification_evidence.md`.

### Added

- **Canonical patch** `patches/kafka-4.0.0-kraft/observer.patch` — port of the
  3.7.1 combined patch to Kafka 4.0.0: all 8 usable hunks applied with
  line-number drift only (zero hand edits); the 2 ZK-controller hunks
  (`PartitionStateMachine.scala`) are dropped because Kafka 4.0 deleted the
  ZooKeeper controller. Compiles on JDK 17 / Scala 2.13 / Gradle 8.10.2.
- **Canonical patch** `patches/kafka-4.1.0-kraft/observer.patch` — byte-identical
  patch content to the 4.0.0 one (hunk offsets only); compiles cleanly on 4.1.0.
- **CI matrix extended to 7 legs** (`.github/workflows/build-verify.yml`):
  3.6.2 / 3.7.1 / 3.8.1 / 3.9.1 ZK + 3.7.1 KRaft-combined + 4.0.0 / 4.1.0
  KRaft, using per-version `include:` triples (version + patch path + gradle
  tasks); KRaft legs also compile `:metadata:compileJava` and check the
  controller-side patch markers.
- **`tools/check-anchors.sh` extended**: new KRaft controller anchors K1–K3
  (`ReplicationControlManager` initial-ISR / AlterPartition gate /
  LeaderAcceptor); ZK anchors A4–A5 auto-skip on 4.x (file removed upstream);
  default matrix now covers 3.6.2–4.1.0.
- **docs/multi-version.md**: Kafka 4.x differences section (hunk-by-hunk port
  analysis, ELR compatibility, version guidance).

### Verified (Kafka 4.0.0 real cluster)

- Initial-ISR filtering (controller log
  `Filtered observers [3] from initial ISR [1, 2, 3] -> [1, 2]`)
- Full sync, byte-identical observer data under acks=all traffic
- Promotion ~4 s / follower demotion ~12 s, zero restart
- Preferred election after promotion; promoted observer serves writes
- Unclean election refusal: kill all ISR members → `Leader: none` (the
  surviving observer is never elected, even with
  `unclean.leader.election.enable=true`); recovery with zero data loss
- **ELR (KIP-966) compatibility — verified, no code needed**: observers
  structurally never enter ELR or LastKnownElr (the ELR candidate set is
  `ELR ∪ ISR` and observers never enter the ISR). Verified on real clusters
  on both 4.0.0 (ELR manually enabled via `kafka-features.sh upgrade
  --feature eligible.leader.replicas.version=1`) and 4.1.0 (ELR default-on
  for new clusters at 4.1-IV1). The planned `maybePopulateTargetElr` hook
  from the v0.4 design is therefore unnecessary — the patch touches no ELR
  code. ELR is complementary: non-observer ISR members that crash enter ELR
  and recover with a clean election (zero data loss), stacking with the
  observer's never-unclean-elected guarantee.

### Fixed

- The suspected missing negation in
  `PartitionChangeBuilder.canElectLastKnownLeader` (recorded in v0.4 source
  verification) is a **confirmed upstream bug**, fixed upstream in 4.1.0
  (KAFKA-19522). It has no observer-election pathway (observers never appear
  in LastKnownElr); on 4.0.0 with ELR enabled it can mis-elect a fenced
  ordinary broker. Guidance: use 4.1.0 if you want ELR; keep ELR at its
  default (off) on 4.0.0, where behavior is equivalent to 3.7.1.

## [0.5.0] - 2026-07-20

> Observers now work in KRaft mode on Kafka 3.7.1, with the same jars serving both ZooKeeper and KRaft clusters.

KRaft mode support for Kafka 3.7.1 — combined ZK+KRaft canonical patch: the
same jar set now carries full observer capability in both modes. Full 8-item
capability matrix passed on real machines in both combined and
controller-only topologies. Raw evidence in
`evidence/kraft_controller_patch_evidence.md`.

### Added

- **Canonical patch** `patches/kafka-3.7.1-kraft/observer.patch` — combined
  ZK+KRaft patch (5 files, +271/−6): broker-side hooks unchanged, new
  controller-side support in the `metadata` module:
  - `ObserverReplicas.java` (new, 157 lines) — pure-Java twin of
    `ObserverIds.scala`: reads `observer.ids` (path overridable via
    `KAFKA_OBSERVER_IDS_FILE`), 5 s time cache, env-var fallback, fail-safe
    reads (keep last value + WARN, never throw)
  - `ReplicationControlManager.buildPartitionRegistration` — initial-ISR
    filtering (fail-open: if filtering empties the ISR, keep original + WARN)
  - `ReplicationControlManager$LeaderAcceptor.test` — one gate covering all
    **7 election entry points, including unclean election**
  - `ReplicationControlManager.ineligibleReplicasForIsr` — AlterPartition
    second line of defense (`IneligibleReplica(brokerId, "observer")`)
- **CI matrix** (3.6.2 / 3.7.1 / 3.8.1 / 3.9.1 ZK) with a weekly
  version-drift sentinel; `tools/check-anchors.sh` offline anchor
  verification.
- **Deployment requirement documented**: KRaft needs 3 patched jars
  (`core` + `metadata` + `storage`), and controller nodes must also carry
  the patched jars + `observer.ids` (verified: a controller-only process
  filters the initial ISR).

### Verified (8-item capability matrix, real machines, two independent runs)

- Initial ISR excludes the observer at topic creation — even when the
  assignment lists it first (`Replicas: 3,1,2` → `Isr: 1,2`); controller
  log `Filtered observers [3] from initial ISR [1, 2, 3] -> [1, 2]`
- Full sync: 5000 records, observer LEO = 5000, all three data dirs
  byte-identical (~21 MB per partition)
- Never enters ISR: constant through active writes and a 12 s
  (> `replica.lag.time.max.ms=10s`) wait
- Promotion: clear the file → in ISR at **t+4 s** (all partitions, 5 s
  cache + already-caught-up AlterPartition immediate admit)
- Demotion (follower): write the id back → out of ISR at **t+9 s**
- **Promoted observer serves as leader**: preferred election → `Leader: 3`,
  200 writes ack'd through it, then survives killing a further non-observer
  broker (`Leader: 3, Isr: 2,3`, writes continue)
- **Kill all ISR members → un-promoted observer refuses leadership**:
  `Leader: none` even with `unclean.leader.election.enable=true` and the
  observer alive with complete data — the promote-then-lead path is what
  disaster recovery relies on
- Controller-only separation topology: observer filtering works when the
  controller runs as a dedicated process (observer.ids on controller nodes
  is a real requirement)
- KRaft bonus: a running observer fetches **new** topics immediately
  (partition dir appears at t+1 s) — the ZK-mode new-topic gap does not
  exist in KRaft

### Fixed / clarified

- **KRaft behavioral difference discovered**: demoting a broker that is
  currently **leader** never converges hot (KRaft ISR shrink is
  leader-initiated and a leader never removes itself; observed stable for
  85 s+; ZK mode has a controller-driven re-election path with no KRaft
  equivalent). Correct SOP: write `observer.ids`, then rolling-restart that
  broker → leadership moves immediately and it returns as a gated observer.
  Follower demotion stays hot (~9 s), no restart.

## [0.3.0] - 2026-07-20

> First public release: replicas that copy every message but never slow writes or become leader, promotable in seconds by editing one file.

First public release: Observer/Learner replicas for Apache Kafka (ZooKeeper
mode), verified end-to-end on real EC2 clusters (Tokyo, 3 brokers across 3 AZs,
m7g.large). Raw evidence in `evidence/`.

### Added

- **Canonical patch** `patches/kafka-3.7.1-zk/observer.patch` — 151-line diff,
  ~60 lines of Scala across 5 hook points, all reusing Kafka's native ISR
  expansion/shrink machinery:
  1. `Partition.canAddReplicaToIsr` — promotion gate: observers never enter ISR
  2. `Partition.getOutOfSyncReplicas` — demotion hook: in-ISR observer treated
     as lagging, native `isr-expiration` shrinks it out
  3. `Partition.maybeIncrementLeaderHW` — high-watermark never waits for
     observers (structural guarantee, not just empirical)
  4. `ZkPartitionStateMachine` initial ISR — observers excluded at topic
     creation, leader chosen from non-observers (fail-open if all live
     replicas are observers)
  5. `PartitionLeaderElectionAlgorithms` unclean election — observers excluded
     even in last-resort election (prefer no leader over losing consistency)
- **Dynamic observer list** `kafka.observer.ObserverIds` — file-driven
  (`/opt/kafka/observer.ids`, 5 s cache, fail-safe reads, env-var fallback);
  promotion/demotion by editing the file, **zero restart, zero data movement**,
  both ≤ 10 s in real-cluster measurements
- **Operational scripts** `scripts/observer-promote.sh` / `observer-demote.sh`
- **Build tooling** `tools/apply-and-build.sh` (clone → `git apply --3way` →
  marker check → gradle build) and `tools/generate-patch.py`
- **Documentation**: architecture, multi-version hook matrix
  (`docs/multi-version.md`), deployment guide, failure runbooks
  (Scenario A: one primary AZ down; Scenario B: total primary loss)
- **Evidence** (5 real-machine reports): observer lifecycle, byte-level EOS
  preservation (per-batch CRC identical; txn markers copied verbatim),
  `read_committed` equivalence, MM2 duplicate control group (20,000 duplicates
  under the same failure that the observer survives with zero), KRaft probe
- **License hygiene**: Apache-2.0 + NOTICE; patches are the canonical
  distribution artifact (no pre-built jars); redistributed binaries must be
  marked as modified and not labeled "Apache Kafka"

### Verified (real EC2 clusters, 3 AZs)

- Sync all data, never join ISR (`Isr: 2,3` while `Replicas: 2,3,1`)
- Never drag the high-watermark (acks=all 2.04–2.35 ms with observer in the
  slowest AZ)
- Never become leader, including unclean election (kill all ISR → `Leader: none`)
- Promote observer → elected leader, serves reads/writes (RPO = 0)
- Exactly-once semantics preserved through replication (impossible for any
  consume-then-produce replicator by construction)

### Known limitations

- ZK-mode controller only notifies ISR members on topic creation → an observer
  discovers a **new** topic's assignment only after a broker restart or
  controller failover. Existing topics are unaffected. (KRaft mode does not
  have this issue — brokers read the metadata log.)
- The observer list file must be identical on all brokers; the inconsistency
  window is bounded (rollout + 5 s) but distribution should be handled by a
  single script with checksum verification.
- Demoting a broker that is currently leader requires moving leadership first
  (the native shrink path never removes the leader itself — a safety property,
  not a bug).

[Unreleased]: https://github.com/aws-samples/sample-kafka-observer/compare/v0.8.1...HEAD
[0.8.1]: https://github.com/aws-samples/sample-kafka-observer/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/aws-samples/sample-kafka-observer/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/aws-samples/sample-kafka-observer/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/aws-samples/sample-kafka-observer/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/aws-samples/sample-kafka-observer/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/aws-samples/sample-kafka-observer/compare/v0.3.0...v0.5.0
[0.3.0]: https://github.com/aws-samples/sample-kafka-observer/releases/tag/v0.3.0
