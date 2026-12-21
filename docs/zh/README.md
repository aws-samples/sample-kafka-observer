<p align="center">
  <img src="../assets/logo.svg" width="128" height="128" alt="sample-kafka-observer —— 一个 leader 并行复制给两个 ISR follower 和一个位于 ISR 之外的 observer，可秒级晋升"/>
</p>

<h1 align="center">sample-kafka-observer（中文版）</h1>

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](../../LICENSE)
[![CI](https://img.shields.io/badge/CI-build--verify%20%C3%97%207%20legs-success)](../../.github/workflows/build-verify.yml)
[![Version](https://img.shields.io/badge/release-v0.8.1-informational)](../../CHANGELOG.md)
[![Kafka](https://img.shields.io/badge/Kafka-2.7%20%E2%80%93%204.4%20%C2%B7%20ZK%20%2B%20KRaft-231F20?logo=apachekafka)](../version-matrix.md)
[![Matrix](https://img.shields.io/badge/S1%E2%80%93S8%20matrix-22%20builds%20%C2%B7%20all%20green-30a14e)](../version-matrix.md)
[![Patch](https://img.shields.io/badge/patch-~60%20lines%20ZK%20%C2%B7%20~115%20KRaft-6f42c1)](../multi-version.md)

[架构](#架构) · [快速开始](#快速开始) · [故障演练手册](#故障演练手册) · [版本支持](#版本支持--完整真机矩阵) · [运维能力](#运维能力) · [FAQ](#faq)

**Apache Kafka 的 Observer/Learner 副本 —— 开源参考实现。**

给开源 Apache Kafka 加上第三种副本状态：**全量同步数据、但永不加入 ISR** 的副本 —— 它不拖高水位（HW）、不参与选主，并且可以在数秒内**晋升为完全可选举的副本，零重启、零数据搬迁**。

> 本仓库中的每一个数字都在真实 EC2 实例上测得（东京，3 broker 跨 3 AZ，m7g.large）。版本矩阵中 4.3.2 与 4.4.0 两轮在 `us-east-1` 测得，与矩阵其余版本同为单机拓扑，区域不影响这些耗时。含原始命令输出的证据文件在 [`evidence/`](../../evidence/)。设计如何经过三轮 POC 迭代演化而来：[design-story.md](../design-story.md)（英文）。

**演示幻灯片**：讲解设计与证据的 HTML 幻灯片在线地址 <https://decks.aws.xin/kafka-observer/>。

## 为什么会有这个项目

交易所、支付账本、订单簿这类业务，需要在**慢 AZ 或异地放一个强一致、字节级一致的备份副本**，但绝不能让它拖慢主写入链路。原生 Kafka 只给两个选择：

- 把远端副本**放进 ISR** → `acks=all` 要等它，高水位由最慢的 ISR 成员决定，主链路直接继承跨 AZ 延迟。（我们先实测了纯配置方案：一致性达标，但 HW 被拖累。）
- 把它放到**集群之外**，走跨集群复制（MirrorMaker 2 等）→ *消费 → 再生产*：目标集群重新分配 offset，exactly-once 结构上不可能，客户端切换还要做 offset 翻译。同样的故障下（offset 刷盘窗口内一次 `kill -9`），我们的 MM2 对照组重复投递了 **20,000 条消息**（[证据](../../evidence/mm2_duplicate_evidence.md)）。

业界的答案是第三种副本状态 —— 同步一切、但对 acks/HW/选举完全隐身的副本：

- **Confluent Multi-Region Clusters（MRC）Observers** —— 商业闭源方案。
- 某些大型科技公司内部的 **Learner 副本** —— 内部 fork，未开源。
- **Apache Kafka 上游** —— 没有。KIP-929 "Observer Replicas" 是一个**正文长度为零**的 wiki 页面（经 Confluence API 验证）：占位符，不是计划。（2026 年通过、仍在开发中的 KIP-1279 Cluster Mirroring 是*跨集群*的异步复制 —— 与本项目互补，不是替代；见 [FAQ](../faq.md)。）

所以今天需要这个能力的用户只有三条路：买 Confluent、自己维护 fork、或者用一套持续维护、可审计的 patch —— 本项目就是第三条路：**约 60 行 Scala、5 个 hook 点**（ZooKeeper 模式；加上 KRaft controller 侧约 115 行），全部复用 Kafka 原生的 ISR 扩缩机制，每一条声明都有原始证据文件背书。同集群 observer 是*复制日志*而非*消费再生产*：不存在第二个 offset 空间，所以 exactly-once 天然免费保留 —— 见 [eos-semantics.md](../eos-semantics.md) 与[业界方案对比](../industry-comparison.md)。

## 你得到什么

| 能力 | 机制 | 已验证 |
|---|---|---|
| 全量同步、永不进 ISR | `canAddReplicaToIsr()` 闸门 | ✅ `Replicas: 2,3,1` 而 `Isr: 2,3` |
| 永不拖高水位 | `maybeIncrementLeaderHW` 闸门 | ✅ observer 在最慢 AZ 时 acks=all 仍为 2.04–2.35 ms |
| 永不当 leader（含 unclean 选举） | 初始 ISR 排除 + unclean 选举排除 | ✅ kill 全部 ISR → `Leader: none` |
| **晋升**（observer → 可选举） | 从 `/opt/kafka/observer.ids` 删除 id → 下一次 fetch 通过闸门 → 原生 ISR 扩张 | ✅ ≤10 s，零重启 |
| **降级**（可选举 → observer） | 把 id 加回文件 → 原生 `isr-expiration` 任务将其收缩出 ISR | ✅ 实测 ≤10 s，上限 ≤20 s，零重启 |
| 晋升后的副本可当 leader 并服务 | 完整恢复选举资格 | ✅ kill 全部 ISR → `Leader: 1`，读写正常 |
| Exactly-once 保留 | `appendAsFollower` 字节级复制 leader batch —— offset、PID、epoch、sequence、事务 marker | ✅ 逐 batch CRC 一致；`read_committed` 视图一致；MM2 对照组在相同故障下产生 20,000 条重复 |

## 架构

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../assets/architecture-dark.svg">
    <img src="../assets/architecture.svg" alt="生产推荐拓扑 —— RF4：broker 1 为 AZ-a 的 leader，AZ-b、AZ-c 各一个 ISR follower，observer broker 4 位于远端 AZ/DC；acks=all 只计 ISR" width="640">
  </picture>
</p>

Observer 走原生 follower fetch 协议，持有字节级一致的日志副本，但 ISR 边界上的闸门把它挡在外面 —— 因此它不拖 `acks=all`、不计入 `min.insync.replicas`、永不当选 leader（连 unclean 选举也不行）。晋升与降级只需改一行文件，热生效：

```mermaid
stateDiagram-v2
    direction LR
    Observer: Observer<br/>（同步一切，不在 ISR，永不当 leader）
    Electable: 可选举副本<br/>（在 ISR，具备 leader 资格）
    Observer --> Electable: 晋升 —— 从 observer.ids 删除 id<br/>（原生 ISR 扩张，≤10 s，零重启）
    Electable --> Observer: 降级 —— 把 id 加回去<br/>（原生 ISR 收缩，实测 ≤10 s，<br/>上限 ≤20 s，零重启）
```

"不在 ISR" 为什么能推导出其余一切、5 个 hook 点、晋升/降级时序图：[architecture.md](../architecture.md) · 监控告警指引：[monitoring-alerting.md](../monitoring-alerting.md)。

## 快速开始

```bash
# 1. 获取干净的 Kafka 源码（此处以 3.7.1 为例；其他版本用与你确切版本匹配的
#    patch 目录 —— 支持 2.7 → 4.4，见 docs/version-matrix.md）
git clone --depth 1 --branch 3.7.1 https://github.com/apache/kafka.git kafka-src

# 2. 应用 patch（仅 ZK：kafka-3.7.1-zk；ZK+KRaft 合并版：kafka-3.7.1-kraft；
#    Kafka 4.x 为 KRaft-only：kafka-4.0.2-kraft … kafka-4.4.0-kraft）
cd kafka-src && git apply --3way ../patches/kafka-3.7.1-zk/observer.patch

# 3. 编译（需要带 javac 的 JDK 17；4 vCPU 约 1–3 分钟）
./gradlew :core:jar -x test          # 仅 ZK patch
# ./gradlew :core:jar :metadata:jar :storage:jar -x test   # KRaft / 合并版 patch

# 4. 部署：替换每台 broker 上的 kafka_2.13-3.7.1.jar 和 kafka-storage-3.7.1.jar
#    （KRaft：还有 kafka-metadata-*.jar，controller 节点也要），
#    创建 /opt/kafka/observer.ids 写入 observer broker id，滚动重启。

# 5. 验证
kafka-topics.sh --describe --topic your_topic   # Isr 中不含 observer id
```

想在本机体验？`cd docker && docker compose up -d && ./demo.sh` 在本地 3-broker 集群上走完整生命周期（[docker/README.md](../../docker/README.md)）。完整部署指南（含滚动替换 SOP）：[deployment.md](../deployment.md)。

## ZooKeeper vs KRaft

两种模式都支持，observer 语义、文件格式、runbook 完全一致 —— ZK→KRaft 迁移期间能力无缝衔接。差异只在控制面不同的地方：

| | ZooKeeper 模式（2.7–3.9） | KRaft 模式（3.7 → 4.4） |
|---|---|---|
| Broker 侧 hook | `Partition.scala` × 3（晋升闸门、降级钩子、HW 闸门） | **完全相同** —— 两种模式共享同一文件；锚点代码 3.6.2 → 4.1.0 逐字一致 |
| Controller 侧 hook | `PartitionStateMachine.scala` × 2（Scala：初始 ISR、unclean 选举） | `ObserverReplicas.java` + `ReplicationControlManager` 3 处 hook（Java，`metadata` 模块）；`LeaderAcceptor.test` **一行覆盖全部 7 个选举入口** |
| Patch 规模 | ~60 行 | ~115 行 |
| 需部署的 jar | `core` + `storage` | `core` + `storage` + `metadata` —— **controller quorum 节点也要** |
| `observer.ids` 分发 | 所有 broker（controller 就是某台 broker） | 所有 broker **加** controller 节点；晋升时**先更新 controller**（broker 先开闸会被拒 `INELIGIBLE_REPLICA`，直到 controller 文件一致 —— 方向安全，但增加时延） |
| 新建 topic 的坑 | 运行中的 observer 收不到新 topic 的分配（controller 只通知 ISR 成员）—— 建完跨 observer 的 topic 后重启该 observer 一次 | **没有此限制** —— broker 从 metadata log 读取全部分配（探针实证） |
| 降级"当前是 leader"的 observer | 先迁移 leadership（原生收缩路径不会移除 leader 自己） | **更严格**：leader 的热降级永不生效（无 ZK 式重选举路径）—— 先迁 leadership 或重启该 broker 一次 |
| 额外防御 | — | controller 侧直接拒绝 observer 的 AlterPartition（`INELIGIBLE_REPLICA "observer"`），即使 broker 侧闸门缺失也兜底 |
| ELR（KIP-966） | 不适用 | Observer 结构性地永不进 ELR（候选集 = `ELR ∪ ISR`）；4.0（手动开启）与 4.1（默认开启）均真机验证。要用 ELR 请上 4.1.0（含 KAFKA-19522 修复） |

完整 hook 矩阵、4.x 逐 hunk 移植分析、以及发现 controller 侧缺口的 KRaft 探针：[multi-version.md](../multi-version.md)。

## 故障演练手册

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../assets/failover-flow-dark.svg">
    <img src="../assets/failover-flow.svg" alt="故障切换路径 —— AZ 丢失；ISR 仍不低于 min.insync.replicas 则写入继续，否则写入 fail-stop，从 observer.ids 删除 observer id，observer 在 10 秒内加入 ISR，客户端继续；AZ 恢复后把 id 加回，observer 退出 ISR" width="420">
  </picture>
</p>

以下每个场景都在真实集群上执行过 —— 演练台账（做了什么、看到了什么、原始输出在哪）见 [scenario-playbook.md](../scenario-playbook.md)：

- **场景 A —— 一个主 AZ 挂掉**：写入 fail-stop（`NOT_ENOUGH_REPLICAS`）→ 从文件删除 observer id → observer ≤10 s 进入 ISR → 写入恢复。零数据搬迁（数据本来就字节级一致）。RPO = 0。[runbook](../runbooks/scenario-a-az-loss.md)
- **场景 B —— 全部主副本挂掉**：未晋升的 observer *永不*当选（即使 unclean 选举开启也是 `Leader: none`）→ 晋升后当选 leader 并提供读写。[runbook](../runbooks/scenario-b-total-loss.md)
- 前置检查、多 observer 布局、KRaft 专属规则：[runbooks/](../runbooks/)

## 版本支持 —— 完整真机矩阵

**下表每个版本都在真实 EC2 上编译、部署，并跑完完整的 S1–S8 故障场景套件**（东京
`ap-northeast-1`，Graviton `m7g`；4.3.2 与 4.4.0 在 `us-east-1`，同一单机拓扑，区域不影响耗时），不只是"patch 能 apply"。每个格子都有
[`evidence/version-matrix/`](../../evidence/version-matrix/) 里的原始证据文件支撑。
完整矩阵说明与逐场景耗时表：[version-matrix.md](../version-matrix.md)。

**支持下限是 Kafka 2.7**，这是结构性边界（KIP-497），不是打包缺失 —— 理由见下方[为什么 2.7 是最早支持的版本](#为什么-27-是最早支持的版本)。

### ZooKeeper 模式（2.7 → 3.9）

| Kafka | Patch | 编译 | S1–S8 真机 | 证据 |
|---|---|---|---|---|
| 2.7.2 | [`kafka-2.7.2-zk`](../../patches/kafka-2.7.2-zk/) | ✅ | ✅ **8/8** | [zk-2.7.2](../../evidence/old-versions-real-machine/scenario-2.7.2.txt) |
| 2.8.1 / 2.8.2 | [`kafka-2.8.1-zk`](../../patches/kafka-2.8.1-zk/) · [`2.8.2`](../../patches/kafka-2.8.2-zk/) | ✅ | ✅ **8/8** | [2.8.1](../../evidence/old-versions-real-machine/scenario-2.8.1.txt) · [2.8.2](../../evidence/old-versions-real-machine/scenario-2.8.2.txt) |
| 3.0.2 | [`kafka-3.0.2-zk`](../../patches/kafka-3.0.2-zk/) | ✅ | ✅ **8/8** | [zk-3.0.2](../../evidence/version-matrix/zk-3.0.2.txt) |
| 3.1.2 | [`kafka-3.1.2-zk`](../../patches/kafka-3.1.2-zk/) | ✅ | ✅ **8/8** | [zk-3.1.2](../../evidence/version-matrix/zk-3.1.2.txt) |
| 3.2.3 | [`kafka-3.2.3-zk`](../../patches/kafka-3.2.3-zk/) | ✅ | ✅ **8/8** | [zk-3.2.3](../../evidence/version-matrix/zk-3.2.3.txt) |
| 3.3.2 | [`kafka-3.3.2-zk`](../../patches/kafka-3.3.2-zk/) | ✅ | ✅ **8/8** | [zk-3.3.2](../../evidence/old-versions-real-machine/scenario-3.3.2.txt) |
| 3.4.1 | [`kafka-3.4.1-zk`](../../patches/kafka-3.4.1-zk/) | ✅ | ✅ **8/8** | [zk-3.4.1](../../evidence/version-matrix/zk-3.4.1.txt) |
| 3.5.2 | [`kafka-3.5.2-zk`](../../patches/kafka-3.5.2-zk/) | ✅ | ✅ **8/8** | [zk-3.5.2](../../evidence/version-matrix/zk-3.5.2.txt) |
| 3.6.2 | [`kafka-3.6.2-zk`](../../patches/kafka-3.6.2-zk/) | ✅ | ✅ **8/8** | [zk-3.6.2](../../evidence/version-matrix/zk-3.6.2.txt) |
| 3.7.2 | [`kafka-3.7.2-zk`](../../patches/kafka-3.7.2-zk/) | ✅ | ✅ **8/8** | [zk-3.7.2](../../evidence/version-matrix/zk-3.7.2.txt) |
| 3.8.1 | [`kafka-3.8.1-zk`](../../patches/kafka-3.8.1-zk/) | ✅ | ✅ **8/8** | [zk-3.8.1](../../evidence/version-matrix/zk-3.8.1.txt) |
| 3.9.2 | [`kafka-3.9.2-zk`](../../patches/kafka-3.9.2-zk/) | ✅ | ✅ **8/8** | [zk-3.9.2](../../evidence/version-matrix/zk-3.9.2.txt) |

### KRaft 模式（3.7 → 4.4）

| Kafka | Patch | 编译 | S1–S8 真机 | 证据 |
|---|---|---|---|---|
| 3.7.2 | [`kafka-3.7.2-kraft`](../../patches/kafka-3.7.2-kraft/) | ✅ | ✅ **8/8** | [kraft-3.7.2](../../evidence/version-matrix/kraft-3.7.2.txt) |
| 3.8.1 | [`kafka-3.8.1-kraft`](../../patches/kafka-3.8.1-kraft/) | ✅ | ✅ **8/8** | [kraft-3.8.1](../../evidence/version-matrix/kraft-3.8.1.txt) |
| 3.9.2 | [`kafka-3.9.2-kraft`](../../patches/kafka-3.9.2-kraft/) | ✅ | ✅ **8/8** | [kraft-3.9.2](../../evidence/version-matrix/kraft-3.9.2.txt) |
| 4.0.2 | [`kafka-4.0.2-kraft`](../../patches/kafka-4.0.2-kraft/) | ✅ | ✅ **8/8** | [kraft-4.0.2](../../evidence/version-matrix/kraft-4.0.2.txt) |
| 4.1.2 | [`kafka-4.1.2-kraft`](../../patches/kafka-4.1.2-kraft/) | ✅ | ✅ **8/8** | [kraft-4.1.2](../../evidence/version-matrix/kraft-4.1.2.txt) |
| 4.2.1 | [`kafka-4.2.1-kraft`](../../patches/kafka-4.2.1-kraft/) | ✅ | ✅ **8/8** | [kraft-4.2.1](../../evidence/version-matrix/kraft-4.2.1.txt) |
| 4.3.1 | [`kafka-4.3.1-kraft`](../../patches/kafka-4.3.1-kraft/) | ✅ | ✅ **8/8** | [kraft-4.3.1](../../evidence/version-matrix/kraft-4.3.1.txt) |
| 4.3.2 | [`kafka-4.3.2-kraft`](../../patches/kafka-4.3.2-kraft/) | ✅ | ✅ **8/8** | [kraft-4.3.2](../../evidence/version-matrix/kraft-4.3.2.txt) |
| 4.4.0 | [`kafka-4.4.0-kraft`](../../patches/kafka-4.4.0-kraft/) | ✅ | ✅ **8/8** | [kraft-4.4.0](../../evidence/version-matrix/kraft-4.4.0.txt) |

> KRaft 没有 ZooKeeper（上游 4.0 已移除），所以 4.x 仅 KRaft。3.7–3.9 **两种模式都支持** —— 按你的集群选。
> S1–S8 套件：**S1** leader 崩溃 · **S2** ISR follower 崩溃 · **S3** observer 崩溃（逐段 md5 证明日志字节级一致）· **S4** 全主副本挂掉 → 晋升 · **S5** 滞后 observer 晋升（HW 永不回退）· **S6** `observer.ids` 节点不一致（fail-safe）· **S7** 文件损坏/权限/删除（broker 永不崩溃）· **S8** controller 故障切换。各版本耗时一致：leader 故障切换 ~9–12 s（`≈ replica.lag.time.max.ms` + 选举）、晋升约 10–11 s（早期版本的单次结果为 9.4 s）、滞后追平 ~3–7 s。

### 需要每个版本一个不同的 patch 吗？

**是 —— 每个源码结构代际一个 patch 家族，而非一个 patch 通吃。**
patch 是带上下文锚点的 diff，而 Kafka 源码被重构过数次（KIP-497 在 2.7 引入
AlterIsr；4.0 删除 ZK controller；4.2 把 partition state 迁到 Java）。**5 个 hook
点在所有版本上语义完全相同** —— 只有行号/上下文漂移 —— 所以每个版本有各自重新锚定
的 patch，均已生成并验证于 [`patches/`](../../patches/)。同一 minor 线内 patch 逐字复用
（例如 2.8.1 与 2.8.2 字节级一致）。**直接下载与你的确切版本匹配的 patch 目录即可。**

### 可调时序（全部为默认值，均可配置）

| 参数 | 默认 | 影响 | 位置 |
|---|---|---|---|
| `replica.lag.time.max.ms` | 10000 ms（我们用的）/ 上游 30000 | leader 故障切换时间 ≈ 此值 + 选举；同时决定降级速度 | broker 配置 |
| `observer.ids` 缓存 TTL | 5 s（硬编码） | 编辑文件后晋升/降级的生效延迟 | `ObserverIds.scala` 的 `CacheTtlNanos` —— 改需重新编译 |
| isr-expiration 周期 | `replica.lag.time.max.ms / 2` | 被降级的 broker 多快离开 ISR | 派生值 |
| auto-promoter 扫描间隔 | 10 s | 无人值守晋升的自动检测延迟（S4b） | `observer-auto-promoter.sh -i` |

### 为什么 2.7 是最早支持的版本

patch 的核心闸门是 leader 侧方法 `canAddReplicaToIsr`。它**随 KIP-497（AlterIsr）
在 Kafka 2.7 引入** —— 该 KIP 把 ISR 管理从"leader 直接写 ZooKeeper"改为"leader 通过
AlterIsr API 请求 controller"。2.7 之前该方法根本不存在，patch 的中心 hook 无处可挂 ——
这是**结构性不兼容，不是缺少适配**。真机函数探测确认：

| Kafka | `canAddReplicaToIsr` | ISR 模型 | 结论 |
|---|---|---|---|
| 2.4.1 / 2.5.1 / 2.6.3 | ❌ 不存在 | leader 直写 ZK（旧） | **不支持** —— 无 hook 挂载点 |
| **2.7.x** 及以后 | ✅ 存在 | AlterIsr / KRaft | ✅ 支持（已验证至 4.4） |

更早的版本（≤ 2.6）需要一套根本不同的机制，不在本项目范围内。

完整 hook 矩阵与逐 hunk 移植分析：[multi-version.md](../multi-version.md)。

## 运维能力

v0.7 交付并在活的 patched KRaft 集群上端到端验证（JMX 读数 + 故障注入）—— 原始输出见 [v07_operability_evidence.md](../../evidence/v07_operability_evidence.md)。完整监控指引：[monitoring-alerting.md](../monitoring-alerting.md)。

**JMX 指标** —— 7 个 gauge，叠加在 v0.6 combined patch 之上，位于 [`patches/kafka-3.7.1-kraft-v07/`](../../patches/kafka-3.7.1-kraft-v07/)（功能 hook 与 v0.6 逐字节一致；v0.7 只增加"看"的能力，不改行为）：

| MBean | 层级 | 语义（实测） |
|---|---|---|
| `kafka.observer:type=ObserverMetrics,name=ObserverCount` | broker | 本节点 `observer.ids` 视图的大小 —— 跨节点比对可发现文件漂移。惰性注册：不 lead 任何 partition 的 broker 上不存在 |
| `kafka.server:type=ReplicaManager,name=ObserversInIsrCount` | broker（leader 视角） | **稳态为 0**。仅在降级过渡期（实测约 5 s 窗口）或真实闸门失效 / 文件不一致时非零 —— **告警价值最高的指标**。持续 > 0 超过 2× `replica.lag.time.max.ms` 即告警（[原因](../faq.md#p1-alert-threshold)，英文） |
| `kafka.server:type=ReplicaManager,name=ObserverCaughtUpCount` | broker | 所 lead partition 上已追平的 observer 数（用原生 `isCaughtUp` —— 与 ISR 检查同一函数） |
| `kafka.server:type=ReplicaManager,name=ObserverLagMessages` | broker | 所 lead partition 上 observer LEO 最大滞后之和 |
| `kafka.cluster:type=Partition,name={ObserversInIsrCount, ObserverCaughtUpCount, ObserverLagMessages},topic=…,partition=…` | 每 partition | 同样三项的分区级视图 —— 与 Confluent `kafka-replica-status.sh` 的 isObserver / isCaughtUp / lag 字段对等 |

**结构化审计日志**：每次 observer 集合变更都产生一对 WARN —— `OBSERVER AUDIT (broker)` + `OBSERVER AUDIT (controller)` —— 含 `before/after/added/removed/source/epochMs` 字段（`removed` 非空 = 晋升，`added` 非空 = 降级）。完整的 observer 集合变更史仅凭日志即可重建。

**晋升 / 降级脚本**：[`scripts/observer-promote.sh`](../../scripts/observer-promote.sh) / [`scripts/observer-demote.sh`](../../scripts/observer-demote.sh) —— 原子文件写入 + 前置检查。

**可选的自动晋升守护进程**（`under-min-isr` 策略，**默认关闭** —— 金融类负载推荐确定性的人工操作）：[`scripts/observer-auto-promoter.sh`](../../scripts/observer-auto-promoter.sh) + [systemd 单元](../../deploy/observer-auto-promoter.service)。已用真实故障注入端到端验证：broker kill → 检测 → 自动晋升（扫描→OK **12 s**）→ 恢复 → 自动降级（**31 s**，含 5 s 二次确认），dry-run 模式不改动任何东西。设计、风险边界与启用 SOP：[auto-promotion.md](../auto-promotion.md)。

## 项目结构

```
patches/     每个 Kafka 版本的 canonical observer.patch；archive/ 保留 v0.1/v0.2/v0.3 三轮 POC 迭代
docs/        架构 · 设计故事 · 部署 · runbook · 演练台账 · 多版本 · FAQ · 中文文档 (zh/)
evidence/    真机验证原始报告 —— README 中每一条声明都可追溯到其中一份
scripts/     observer-promote / observer-demote / 可选 auto-promoter
tools/       apply-and-build.sh · generate-patch.py · check-anchors.sh（离线锚点漂移哨兵）
docker/      本地 3-broker 验证环境（从源码构建 patched Kafka）
terraform/   evidence/ 中数字所用的东京 3-AZ POC 拓扑（4.3.2/4.4.0 矩阵轮次：us-east-1，单机）
test/        对活集群运行的 pytest 集成测试
deploy/      systemd 单元
```

## 证据驱动开发

本仓库只有一条纪律：**没有原始证据文件就没有声明。** 上面表格里的每项能力都链接到 [`evidence/`](../../evidence/) 中的一份报告，内含真实 EC2 集群上执行的命令与原始输出 —— 包括不好看的结果（MM2 的重复条数、证明两个 hook 在 KRaft 下*不*生效的探针、leader 降级限制、一个确认的上游 bug）。报告中的陈述区分"事实"与"推断"，负面结果照发不藏。当一条声明升级时（例如从"锚点看起来一致"升到"patch 在每个版本上都能 apply 并编译"），证据是重新采集的，不是外推的。产生这套设计的三轮迭代 —— 包括途中发现并修复的两个漏洞 —— 作为一篇"如何做系统研究"的示范写在 [design-story.md](../design-story.md)。最初的东京 POC 中文报告：[POC验证报告.md](POC验证报告.md)。

## FAQ

与 KIP-966 的关系、为什么不等上游、与 Confluent MRC 的差异、再分发的合规性、跨版本维护成本、多 observer 布局：[faq.md](../faq.md)。

## 项目状态与版本

当前版本：**v0.8.1**（完整版本矩阵：**Kafka 2.7 → 4.4**，ZooKeeper + KRaft —— 22 个 build 逐个编译、部署，并在真实 EC2 上跑完完整 S1–S8 故障套件，全绿；逐版本 patch 见 [`patches/`](../../patches/)，原始证据见 [`evidence/version-matrix/`](../../evidence/version-matrix/)）。v0.7 的运维能力 —— JMX 指标、结构化审计日志、可选自动晋升 —— 原样延续。v0.8.1 把 **4.3.2 与 4.4.0（KRaft）** 加入矩阵（见 [CHANGELOG](../../CHANGELOG.md#081---2026-12-19)）。到 v1.0 的路线图（topic 级配置、上游 KIP 跟踪、长时间 soak 测试）见 [ROADMAP.md](../../ROADMAP.md)。变更历史：[CHANGELOG.md](../../CHANGELOG.md)。英文版 README：[README.md](../../README.md)。

## 许可与商标说明

Patch 以 Apache License 2.0 提供。用这些 patch 构建的二进制是 **Apache Kafka 的修改版** —— 若再分发，必须标注为修改版（NOTICE），且不得称其为 "Apache Kafka"。本项目与 Apache 软件基金会、Confluent 均无关联。
