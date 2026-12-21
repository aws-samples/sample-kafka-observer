# FAQ

**Q: How does this relate to KIP-966 (Eligible Leader Replicas)?**
KIP-966 is upstream's own admission that "ISR membership" and "leader eligibility" should be separable — the same conceptual direction as observers. But ELR solves election *safety* (avoiding data loss on unclean election), not the observer use case (a replica that syncs without affecting latency). The two compose: observers never enter ISR ⇒ never enter ELR (`maybePopulateTargetElr` candidates = current ELR ∪ current ISR), so the designs don't conflict — verified on real clusters on both 4.0 (ELR manually enabled) and 4.1 (ELR default-on), see [evidence](../evidence/elr_verification_evidence.md).

**Q: Why not wait for upstream?**
There is no upstream observer KIP with content. KIP-929 "Observer Replicas" exists as a wiki page with a **zero-length body** (verified via Confluence API) — a placeholder, not a plan. Users who need this capability today have three options: buy Confluent MRC, fork, or use a maintained patch set like this one.

**Q: Doesn't upstream KIP-1279 (Cluster Mirroring) make this unnecessary?**
No — it solves the cross-cluster tier, not this one. KIP-1279 (accepted 2026) replicates byte-identical batches between *clusters*, asynchronously: RPO > 0 and, per the KIP, no exactly-once across clusters. An observer is a replica *inside* one cluster: acknowledged writes have RPO = 0, EOS survives, and failover is a promotion with no client reconfiguration. They compose (observers in-region, mirroring cross-region). As of 2026-12-16 KIP-1279 is still being implemented (KAFKA-20186 In Progress, no release), so for cross-region DR today the options remain MM2-class tools or Confluent Cluster Linking.

**Q: How is this different from Confluent MRC Observers?**
Same core semantics (sync without ISR membership, controlled promotion). Differences: MRC is a supported commercial product with topic-level placement config (`confluent.placement.constraints`) and automatic promotion policies; this project is a minimal open reference (~60–115 lines) with file-driven identity and deliberately **manual** promotion (determinism first — appropriate for financial workloads; an auto-promotion policy is on the roadmap as an opt-in, default off).

**Q: Is redistribution of patched brokers legal?**
Apache License 2.0 permits modified redistribution with conditions: mark the artifact as modified (see our NOTICE), retain licenses, and do not call the result "Apache Kafka" (trademark). This project distributes **patches**, not binaries, which keeps the compliance surface minimal. If you distribute built jars internally, keep the NOTICE with them.

**Q: What is the maintenance cost across Kafka upgrades?**
Lower than expected: the three broker-side anchors are **byte-identical across 3.6.2 → 4.1.0** (six versions, verified by source comparison), and the two ZK controller anchors are identical across 2.8.2 → 3.9.1. The patch script fails loudly (`exact-match count == 1`) on any drift, and CI re-verifies apply+compile weekly against every supported tag. When an anchor finally moves, that version gets its own patch directory.

**Q: Does the observer slow down producers at all?**
No — structurally. The HW gate (hook 2b) means the high-watermark calculation never waits for observers even inside the replica-lag window. Measured: acks=all latency with an observer in the slowest AZ equals the fast-pair baseline (2.04–2.35 ms in our reference topology).

**Q: What happens if the observer.ids file is lost or corrupted?**
The broker keeps running. The loader treats a missing file as "fall back to the env var, else empty set," and an unreadable/corrupt file as "keep the last cached value + WARN." A lost file therefore means observers may gradually promote (fail-open toward availability) — monitor the WARN log line. This trade-off is deliberate: a config file must never take a broker down.

<a id="p1-alert-threshold"></a>
**Q: What threshold should the P1 alert on `ObserversInIsrCount` use?**
Alert when `ObserversInIsrCount > 0` is sustained for longer than **2 × `replica.lag.time.max.ms`** (20 s at the 10 s value used in our tests, 60 s at the 30 s upstream default). The gauge is 0 in steady state, but a normal demotion reads 1 for a short window until the native ISR shrink removes the broker — measured at about 5 s with `replica.lag.time.max.ms=10000` ([evidence](../evidence/v07_operability_evidence.md)). A shorter threshold, or alerting on any non-zero sample, pages on every normal demotion. A value that stays non-zero past the threshold means a gate bypass or inconsistent `observer.ids` files. This entry is the single source for the threshold; other docs link here.

**Q: Can I run multiple observers?**
Yes — the file takes multiple ids. Typical layouts: fast-pair primaries + one observer in a third AZ; 3-AZ primaries + a remote-site observer; several observers where promotion picks the least-lagged. Promotion choice is explicit (an operator decision), not automatic.

**Q: ZooKeeper mode or KRaft?**
Both are supported (asymmetric strategy): ZK mode serves existing fleets (verified **2.7 → 3.9**); KRaft is the mainline — broker-side hooks plus a controller-side Java patch in the `metadata` module, verified **3.7 → 4.4**. As of v0.8.1 every build in that range was compiled, deployed, and taken through the complete S1–S8 failure suite on real EC2 ([version matrix](version-matrix.md)). Observer semantics, file format, and runbooks are identical across modes, so the capability survives a ZK→KRaft migration with no gap. See [multi-version.md](multi-version.md).
