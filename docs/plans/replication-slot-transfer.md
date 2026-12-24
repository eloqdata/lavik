<!--
Copyright (C) 2026 EloqData Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Lavik 原生主从复制与 Slot 迁移的复制组件复用计划

基线为 `ddb425651`，对应 PR #612 的快照与增量交错发送版本。本文记录拟议改动与验收方法。当前实现以源码、测试和[复制架构](../architecture/05-replication.md)为准。

## 兼容边界

遵循[扩缩容规格](../design-docs/slot-migration/README.md#版本兼容边界)。只要求新版本读取已发布的 `v0.8.0` 状态。开发提交之间无需互相兼容。首次发布前统一使用 `LSLOT1`，直接更新未发布的迁移格式。原生主从复制保持现有协议。

## 当前实施记录

本地分支 `refactor/slot-replication-reuse` 从 #612 的 `ddb425651` 开始。这里的 PR 编号表示计划中的工作项。勾选表示对应代码或验证已经落地，尚未提交远端 PR。架构说明以 [复制](../architecture/05-replication.md#slot-migration-source) 和 [存储](../architecture/04-storage-and-recovery.md#source-slot-capture) 为准。

| 范围 | 已落地 | 待验证或后续工作 |
|---|---|---|
| 1–3 | 已记录改造前 Debug 正确性基线。FULL、ONLINE、迁移共用 `ReadExact`、`FrameBatch` 和分片边界计算。原生收 ACK 和推进 LSN 的流程保留 | 尚无同负载前后性能测量，不能据此判定吞吐或尾延迟 |
| 4A–4D | 默认使用 FULL 的分区扫描、Key 覆盖、替换记录、值固定和集合解码。目标限定预留分区。固定时刻的快照仅按会话显式选用。已覆盖单字段 Hash 和 Set 变更可走确定性字段操作 | 其他更新与同槽事务仍按完整逻辑后像处理。普通 String 的接收和事务要满足暂存、日志预算 |
| 5–6 | 队列独占帧，`SendWindow` 在独立协程接收 ACK。窗口内可并行发送分片和多个已就绪事件。断线时保留未确认窗口，按原序重传。接收端保留有界摘要，幂等返回 ACK | 目前整窗确认后统一回收逻辑帧。发布、发送和确认各自的进度由 Flow 所有。单事件 `SendNext` 保留作对照 |
| 7–8 | 共用超时判定，支持主动撤销、停写期限、积压和在途统计。SnapshotEnd、EndCut 和 Seal 继续要求全 Flow 完成 | 停写前的自动收敛估算、调度接入和多机压测尚未完成 |
| 9 | 保持现有单成员限制 | 多成员导入、持久化证明和故障切换准入仍需控制面配套。单目标上的 Seal 不授权切换 |

本地 Debug 验证通过 62 项 Slot 测试、1,329 项单元测试、737 项 Meta 测试和 56 项 Operator 测试和 56 项复制管理集成测试。另已回归原生 ACK、REPLICAOF、复制日志、可观测性和 RDB 备份。[验收记录](../design-docs/slot-migration/verification.md#复制引擎复用分支)列出覆盖范围。新增的滚动扫描模型检查 381 个状态、686 条转移，稳定阶段最长剩余路径为 26 步。九个独立模型共检出 35 个预设错误。

## 1. 目标和边界

**普通主从复制保持现有行为。** Native FULL 与迁移共用分区扫描、Key 覆盖、增量发布和大值读写组件。Native ONLINE、FULL 与迁移共用适用的网络读写、组包和进度判定。三条路径各自决定会话何时开始、等待什么 ACK、如何结束或恢复。每次提取都要保留原生调用顺序、线协议和资源释放时机，验证后再接入迁移。

- [Native FULL](../architecture/05-replication.md#full-sync-lifecycle) 仍重建整个目标数据集，按原有流程进入 ONLINE。原生 LSN、续传、事务、故障切换与 `WAIT` 语义不变。公共函数不查询 Meta、不判断是否迁移，原生热路径不为迁移分配窗口或复制 Payload。
- 迁移只订阅 Claim 选中的 DB0 分区 S，按会话隔离队列、进度、额度和摘要。目标只写入[预留的隐藏分区](../architecture/04-storage-and-recovery.md#target-slot-imports)。禁止重置原有分区、全局 `LOADING`、替换目录、改写原生历史或将迁移确认计入 `WAIT`。
- 区分扫描中的单 Key 覆盖、某个分区完成和整批 Slot 交接。只有最后一次交接需要整批停止源端服务。初始安装仍有短时的 S 入口排空。无关 Slot 的普通读写和原有 ONLINE 继续，涉及全库或动态访问范围的命令保留现有限制。
- 迁移按源 Worker 平分带宽。重传也按实际带长度前缀的分片计费。允许窗口和异步 ACK 的前提是重传幂等、事务完整、内存有界、可撤销。
- 本计划到 `Prepared` 为止，包含多成员持久化证明。Meta 的归属提交、撤权与激活、复制历史切换、旧数据清理留给后续协议。后续 PR 以 `eloqdata/lavik:feat/online-resize` 为目标。

## 2. 三条路径的关键差异

| 路径 | 基线行为 | 整合时必须保留 |
|---|---|---|
| Native ONLINE | 每批目标 2 MiB，最多 128 帧，可接收首个超预算大帧。独立协程收 ACK，连续完成的最多 128 个事件可合并确认 | 允许跨批发送。沿用 Socket 反压、Backlog 保留和进度检测，不增加固定的在途 ACK 上限，避免跨 Worker 事务等待后续参与者时卡住 |
| Native FULL | 独立协程收 ACK，普通记录按批等待，部分增量使用 `WriteAllV`。分区 Handoff 最多 64 个在途请求 | 保留各阶段的等待条件、分区交接顺序和最终 Cut。64 只适用于 Handoff |
| Slot Migration | 按 Key 覆盖交错发送，独占有界窗口。每个分片的 ACK 归还网络额度，整窗完成后回收逻辑帧 | 保留分区快照边界、事务原子性、重传幂等、独立额度、按序摘要和每个 Flow 的 EndCut |

批次限制决定一次组装多少数据。在途窗口限制已经发出但尚未确认的数据量。两者分别配置、分别计量。独立接收 ACK 的协程也不意味着发送端一定允许跨批发送。

## 3. 代码组织与所有权

优先从已有代码提取窄接口。存储状态保留在 `src/storage/engine/`，网络工具可放在 `src/net/transfer/`。由调用者提供会话、已选分区、预算、目标写入事务和完成条件。每个组件都要在生产调用链上被复用，测试替身和重复实现同一算法不能作为复用证据。

| 复用来源 | 公共能力 | 迁移调用方负责 |
|---|---|---|
| [分区复制](../../src/storage/engine/replication.cpp) | `BeginPartitionReplication`、`SnapshotPartition`、替换记录、覆盖、固定与释放值、分区完成判定 | Claim 范围、DB0、捕获代次、分区和整批屏障 |
| [写入发布](../../src/storage/engine/write.cpp)与[复制日志](../../src/storage/engine/replication_log.cpp) | 已提交变更的分类、队列、额度与 ACK 回收 | 只让涉及 S 的命令等待迁移额度，封装完整同槽事务，过滤无关写入 |
| [集合读取](../../src/storage/engine/grouped/replication_source.cpp)与[集合导入](../../src/storage/engine/replica_collection.cpp) | 固定不可变版本、按页读写、长度校验、提交和取消 | 只允许写入当前 Claim 的预留代次，目标按本地 Worker 布局分发 |
| [复制调度](../../src/replication/replication.cpp) | 分批发送、交错排空、进度记录与错误传递 | 独立的发送窗口、限速、重试、迁移摘要和 `EndCut` |

原生 `BeginFullSyncSession` 与迁移互斥。提取其内部可复用的会话资源管理，保留原生入口的互斥检查。迁移不向原生副本注册表登记，不直接调用全库重置、主从提升或对外的命令分发入口。

| 组件 | 职责 | 保留在调用方的逻辑 |
|---|---|---|
| [`ReadExact`](../../src/net/transfer/stream.h) | 向调用方提供的缓冲区读满指定长度，处理短读、EOF 和错误 | 帧长校验、内存准入、错误映射 |
| [`FrameBatch`](../../src/net/transfer/stream.h) | 借用 Header 与 Payload，复用 iovec 容器，调用 `WriteAllV` | Header 编码、校验和、Payload 所有权和首帧例外 |
| [`FragmentSize`](../../src/net/transfer/batch_limits.h) | 计算偏移、长度、首尾边界并检查溢出 | 分片大小、事件编号、事务边界 |
| [`StallWatchdog`](../../src/net/transfer/progress.h) | 记录每个 Flow 的有效进度，区分自身停滞与等待其他 Flow | 超时阈值、取消、重试和 Abort 决策 |
| 双向收发与窗口 | 复用已有发送、收 ACK、取消和协程退出的组织方式。确认有共同需求后再提取小型辅助函数 | ONLINE 的 LSN 队列、FULL 的 Handoff 窗口、迁移的重传记录和额度均独立 |

每个 Flow 在所属 Worker 上管理资源。热路径优先使用普通函数和借用视图，必要时使用模板。避免进程级阻塞锁、逐帧虚调用、额外协程切换和 Payload 副本。已共享的 [PublisherHasCapacity](../../src/storage/engine/publisher_capacity.h) 继续复用。

下表列出本地分支上的实际调用点，便于核对两种会话是否经过相同的实现。

| 共同实现 | 原生复制的入口 | 迁移的入口 |
|---|---|---|
| `BeginPartitionReplication`、`SnapshotPartition`、`ReadPartitionFullSyncOverrides` | [RunMasterFullSync](../../src/replication/replication.cpp) | [SlotCaptureFlow::ReadBaseline](../../src/storage/engine/slot_capture.cpp) |
| `FullSyncCaptureOnCommit` | [写入及事务发布](../../src/storage/engine/write.cpp) | [SlotCaptureFlow::Fold](../../src/storage/engine/slot_capture.cpp) 在未覆盖 Key 的替换路径调用。已覆盖 Key 使用迁移顺序队列 |
| `ReadFullSyncValueChunk`、`ValueStreamRecord` | [RunMasterFullSync](../../src/replication/replication.cpp) | [SlotCaptureFlow::ReadBaseline](../../src/storage/engine/slot_capture.cpp) |
| `StageReplicaValue` | [存储副本应用](../../src/storage/engine/replication.cpp) | [SlotTransfer::Receive](../../src/storage/engine/slot_transfer.cpp) 核验隐藏分区后调用 |
| `ReadExact`、`BatchLimits`、`FrameBatch` | [ReadExact、RunMasterFullSync 和 RunMasterFlowBacklog](../../src/replication/replication.cpp) 以及 [ReadReplicationLog](../../src/storage/engine/replication_log.cpp) | [ReadPacketBytes、FillWindow、SendChannel::ReadAcks 和 Flush](../../src/storage/engine/slot_transfer.cpp) |
| `StallWatchdog` | [FullSyncStallWatchdog](../../src/replication/full_sync_stall.h) | [SlotTransfer::Send](../../src/storage/engine/slot_transfer.cpp) 按 Flow 建立，观察新确认的分片位置 |

### 3.1 Slot 迁移帧的所有权与回收

源端的采集、发送、ACK 处理和重传都在 Flow 所属 Worker 上执行。发送与 ACK 接收使用不同协程。跨 Worker 协调只传递会话标识、进度或控制消息，源端的 `Buffered` 及其借用视图留在所属 Worker。

| 对象 | 计划采用的所有权 | 生命周期 |
|---|---|---|
| `SlotCaptureState` | 保留会话级 `shared_ptr` | 多个 Worker 共享会话状态和额度 |
| `SlotCaptureFlow` | 保留 Flow 级 `shared_ptr` | 允许未退出的异步任务在撤销后安全收尾 |
| `Buffered` | 由队列独占，优先按值存放，需稳定地址时使用 `unique_ptr<Buffered>` | 事务提交后进入等待覆盖或可发送队列，发送时移交在途窗口。大值帧持有稳定的读取引用 |
| `InflightFrame` | 由所属 Worker 的窗口独占 | 发送协程借用数据，ACK 协程按会话、Flow 和帧号定位条目并标记确认 |

基线的 [`Peek()`](../../include/lavik/storage/slot_capture.h) 返回共享所有权，调用者可在 Cancel 后仍持有旧帧。改造时先迁移调用者，再移除逐帧 `shared_ptr`。需要跨取消保留的帧号、Token 或摘要按值复制。发送与重传借用不可变视图，在构建 iovec 前登记借用，直到写操作返回或底层确认取消完成才解除。窗口扩容、出队和重试期间不得移动或覆盖仍被借用的数据。

正常完成时，只有帧进入连续确认前缀、所有写入借用结束且无需重传，窗口才能回收该帧。ACK 和写完成可能以任意顺序到达，两条路径都调用同一个 Worker 本地回收函数。该函数只释放一次内存及对应额度。分片 ACK 释放的网络额度与实际持有的帧内存分别计量。

取消时先撤销会话并阻止新借用，再中断网络等待、唤醒并等待收发协程退出，最后销毁窗口并归还剩余额度。取消不依赖对端返回 ACK。仅断线重试时保留未确认帧，旧连接的延迟回调不得修改新连接的状态。

## 4. 实施顺序

PR 1 建立基线后，传输提取（PR 2、3）和存储复用（PR 4A–4D）可以并行。PR 5、6 在两条路径都可验证后扩展窗口，PR 7、8 完成停滞检测和追尾，PR 9 验证多成员。编号表示评审范围。每步先保证普通复制回归通过，再交付迁移改动。

### PR 1 · 建立可重复的性能基线

- [ ] 固定构建类型、机器、Worker 数、网络 RTT 和数据集，记录基线提交、命令及原始结果。预热后重复运行，记录中位数和波动范围。
- [ ] 分别测 FULL、ONLINE、迁移单独运行和迁移与原生 ONLINE 并发运行，另测同节点 FULL 与迁移的互斥。覆盖 100 B、1 KiB、64 KiB、1 MiB、16 MiB，混合类型、跨 Worker 事务及多副本。
- [ ] 记录吞吐量、前台 QPS、P50/P99/P99.9、每 GiB CPU、内存峰值、发送次数、ACK 次数、复制滞后和断线续传结果。
- [ ] 迁移额外记录基线耗时、各 Flow 的积压峰值、反压时长、重传字节、无关 Slot 的 P99 和暂停时长。分开测量建快照、停止到封存、封存后等待控制面三个时间段。

验收要求为同一版本重复运行能解释波动。没有稳定基线时不宣称性能无回退。

### PR 2 · 提取基础读写、分片与批次组装

涉及 [原生复制](../../src/replication/replication.cpp) 的 `ReadExact` 和[迁移传输](../../src/storage/engine/slot_transfer.cpp) 的 `ReadPacketBytes`。

- [x] 提取接收 `std::span<std::byte>` 的读满函数。保留调用方的分配策略和错误类型，覆盖普通 TCP 和 TLS。
- [x] [`BatchLimits::CanAppend`](../../src/net/transfer/batch_limits.h) 检查分片和批次边界，`FrameBatch` 按调用方的协议组装、写出并重用 iovec。
- [x] Header 地址稳定后再构造 iovec。Payload 借用至异步写完成。需要重传或确认后才回收的所有权由上层继续持有。
- [ ] 覆盖空批、单帧、边界值、超大帧、短读、断连、写失败、取消和内存预算耗尽。

验收要求为相同输入生成逐字节一致的协议数据，不增加往返次数。避免为了复用引入新的整帧拷贝。

### PR 3 · 接入 Native ONLINE 与 FULL

- [x] `RunMasterFlowBacklog` 和 FULL 的 `drain_fullsync_publish_queue` 共用批次组装。性能验收见第 5 节。
- [x] 保留 ONLINE 的 `TrackMasterFlowBacklogAcks`。在可能挂起的写操作前登记预期 ACK，写失败时终止对应会话，不能把未完成写入当成可续传的位置。
- [x] 保留 FULL 的 `ReceiveFullSyncAcks`、`WaitFullSyncRequest` 和分区窗口。只有在对应 ACK 到达后才释放借用的命令及队列额度。
- [x] 保留 FULL 普通记录和屏障请求现有的等待策略，不强行将全部消息改为异步发送。

验收覆盖 FULL、ONLINE、CONTINUE、Range ACK、WAIT、跨批次跨 Worker 事务、慢副本、Backlog 淘汰和连接恢复。两条路径均通过性能门槛后再接入迁移。

### PR 4A · 共享分区扫描和 Key 覆盖

- [x] 在源端抽出 Worker 本地的捕获、扫描和覆盖状态。普通 FULL 沿用现有 DB 范围和入口。迁移绑定不可变的 S、DB0、Token 和预算，保持原有主从注册表与迁移会话的生命周期隔离。排空已获准但未提交的写入后才能从未扫描转入扫描，空分区也要检查。
- [x] 复用 FULL 的扫描阶段判定。尚未扫描的分区由后续扫描覆盖已提交状态。扫描中尚未覆盖的 Key 合并最新后像或删除，已覆盖 Key 的更新进入有序队列。旧 ACK 不能清除更新的替换记录。按键锁顺序确定覆盖，区分已读取、已发送与已确认。已在排队的基线必须先于同 Key 增量应用。
- [x] 同步修改迁移接收端。#612 的 `snapshot_limit_` 只允许已交接分区的增量，`baseline_` 是固定快照的上界。按 Key 交错须证明每个依赖的前序版本已覆盖。新的会话格式显式标识所用语义，保留单调分区进度，拒绝伪造覆盖、乱序帧和迟到基线。禁止直接放宽旧版校验。原生协议不变。
- [x] 在升级期间固定每个会话的捕获策略。替换固定时刻的 RDB 基线时，明确写入由扫描、替换记录或有序增量中的哪条路径覆盖，不能同时把同一效果计入多条路径。未发出的合并记录不能在传输位置留下缺口。

验收在同一大 Slot 内持续更新已读 Key，未读 Key 重复改写、过期、删除再创建。即使扫描未结束，已覆盖 Key 的增量也能提前确认。空分区、稀疏范围、索引扩缩和扫描中取消均不漏数据。

### PR 4B · 共享增量发布和事务处理

- [x] 复用 `FullSyncCaptureOnCommit` 的分类和发布组件，按实际作用的 DB 和 Key 过滤，不能把事务头中的 Worker 编号当作 Slot。迁移沿用独立的额度和确认前缀。发布前不得等待对端或在持锁时等额度。与原生发布的接纳顺序和失败语义保持一致。
- [x] 同槽事务一笔确认。在部分 Key 已覆盖时，按事务整体处理其依赖。未覆盖的 Key 要有可验证的初始版本或同笔事务的完整后像。阻止迟到的扫描结果覆盖事务，禁止单独提交已覆盖的那部分。失败命令按检查点回滚，整笔撤销不发布。
- [x] 分组 Hash 和 Set 的单字段设置与删除按已提交效果传输，其余场景使用完整后像。只能在目标隐藏分区上应用，对缺少前序版本的命令拒绝执行。无法确定重放时使用逻辑后像、绝对 TTL 或墓碑。禁用脚本原文、Pub/Sub、阻塞等待和其他客户端副作用。资源超限只使迁移失败。

验收同一执行序列下分别运行 FULL 与迁移，比较 S 的逻辑值、类型、过期与删除结果。包含两键事务跨扫描游标、命令级错误、整笔回滚、后台过期和未迁移 Slot 的写入。更新大型 Hash 的一个字段时测量实际读取和发送字节。

### PR 4C · 大值端到端流式读写

- [x] 复用 `ReadFullSyncValueChunk` 和集合页遍历，固定源版本直到安全回收。重传能从稳定版本重新读取相同片段，分片序号、长度和内容可校验。限制临时缓冲、引用和重试元数据。
- [x] 目标在分区所属 Worker 增量解码及写入，复用已有的分组值导入事务。仅在结束帧、总长度、摘要及类型校验通过后提交。部分结果不可见，丢失上下文后中止旧尝试。保留现有普通值的整值暂存上限，明确哪些类型能超过该上限。
- [x] 将逻辑事件、流式片段和网络分片分开计量。支持流式的值可超过单次暂存额度，禁止发送前或接收后重新拼出完整大值。中途失败、重复片段和取消均须释放固定引用与临时数据。

验收覆盖外部 String、各集合、Stream 消费组与 PEL。分别在首片、中间片和结束片断线，重试后核对目标内容及两端内存峰值。

### PR 4D · 基于公共扫描路径的预取与调度

- [x] 每个 Flow 首次发送时计算并缓存 `Identity`。后续发送复用摘要，省去会话位图转字符串、序列化和 SHA-256 计算。每次仍校验会话绑定、存活状态、Token 和 Flow。
- [ ] **P3 · 衡量缓存命中后的会话比较成本。** [SlotTransfer::Send](../../src/storage/engine/slot_transfer.cpp#L563) 在 `Peek` 前比较一次完整的 `SlotTransferSession`。位图固定为 16,384 位，`slots_` 和 `baseline_` 在会话相等时的比较成本随迁移 Slot 数线性增长。`SendWindow` 每窗比较一次，重试和空轮询也会比较。
  - 固定小 Key 的数量和总字节数，改变迁移 Slot 数。分别测量 `SendNext`、`SendWindow` 的单帧与多帧窗口、空轮询和丢 ACK 重试。记录实际每窗帧数、比较耗时和 CPU 占比、每帧 CPU、吞吐量及前台 P99。
  - 仅在重复测量显示比较开销显著影响端到端性能时再优化。任何改动都必须继续拒绝过期会话和被修改的计划或基线。
- [x] 在公共分区扫描路径上有界预取，初始测试值为 64 个 Key、2 MiB，受会话剩余额度约束。保留每条记录的分区、版本和依赖。读取游标不能直接用作 ACK 边界。逐步移除迁移对 `ReadRdbSnapshotBatch` 的依赖，公开 RDB 导出行为保持不变。
- [x] 借鉴 `drain_interleaved_publish_queue` 的交错排空策略，持续写入时给基线保留进度。完成交接前确认基线、替换记录与分块写入，释放覆盖额度供下一分区使用。目标 Worker 数允许不同。

验收核对每个阶段的队列峰值与额度归还、单个热点 Slot 的基线完成时间、跨分区无关写入延迟和大批量小 Key 的 CPU 开销。

### PR 5 · 单个逻辑事件内的分片 Pipeline

- [x] 按第 3.1 节先在单帧窗口实现独占所有权。同步迁移事务暂存、待发送队列、`outstanding_` 和 `Peek()` 的调用者。确认撤销与在途 IO 的借用契约可执行后，再移除每帧的共享引用。
- [x] 拆分当前 `Exchange(packet) -> ACK` 接口，提供批量发送和独立 ACK 接收。保留单请求适配器作为窗口为 1 时的回归对照。
- [x] 单个事件可有多个分片同时在途，按发送顺序记录预期分片摘要。所有分片均确认后才推进逻辑事件位置。
- [x] 保留 64 KiB 分片。只组装当前限速策略已允许发送的分片，不允许攒满 2 MiB 后瞬时发送。按实际长度对每次尝试计费，保留重传和取消检查。
- [x] 对端持续读取并确认，确保在双向 Socket 反压下不互相等待。连接出错时先取消并回收旧收发协程，再重试，避免旧连接 ACK 推进新窗口。

验收覆盖大 Value 跨窗口发送、首中末分片 ACK 丢失、半断开、限速取消和重传。单个事件超过网络窗口时须能逐片推进。流式值只保留已获准的分块与必要引用。

### PR 6 · 多个逻辑事件同时在途

涉及 [slot_capture.h](../../src/storage/engine/slot_capture.h)、[slot_transfer.h](../../src/storage/engine/slot_transfer.h) 和 [slot_seal.cpp](../../src/storage/engine/slot_seal.cpp)。

- [x] 将单帧窗口扩展为有界的 `outstanding_` 队列，沿用第 3.1 节的借用与回收规则。发送中的帧以窗口、已登记的分片序号和连续确认点表示，满足 `acknowledged ≤ sent ≤ produced`。快照、Skip 和 EndCut 单独追踪帧号。
- [x] 区分网络在途字节、未确认事件保留内存和接收端重组内存。分别受 Flow 窗口与会话总预算限制。分片 ACK 可以释放网络额度，只有完整事件确认才能释放增量日志和推进传输摘要。
- [x] 接收端先保留按序应用。维护覆盖合法重试范围的帧号、分片摘要和确认记录。双方约定窗口大小与回收边界，保证最早未确认帧仍可重传。相同帧重试复用 ACK，内容冲突或缺口使本次迁移失效。
- [x] 保留跨连接重试所需的会话状态，进程丢失必要上下文后走现有 Abort 和新基线流程。校验 `LSLOT1` 和会话身份，拒绝未知格式，不协商开发版本。原生复制线协议保持不变。
- [x] 多个小事件通过 Batch Writer 合并发送。先保留逐分片 ACK，测出 ACK 确为瓶颈后再单独评估合并确认。

验收必须覆盖后续事件已应用、最早 ACK 丢失、重连后重复发送整个窗口，验证只应用一次、只计费一次逻辑额度、所有实际发送均计入带宽。窗口为 1 时与原始行为一致。

### PR 7 · 统一进度检测与取消

- [x] 从 [FullSyncStallWatchdog](../../src/replication/full_sync_stall.h) 提取通用的进度和等待判定。保留 FULL 等待其他 Flow、ONLINE 等待 ACK 的不同计时规则。
- [x] 区分主动限速、等待对端和无可发送数据。重复发送同一帧不能无限刷新有效 ACK 进度。
- [x] 源端撤销时中断专用 TCP 连接，并等待窗口读写任务收尾。单请求适配器的外部回调仍由调用者负责中断。
- [x] 迁移停止后的网络等待受剩余暂停预算约束。超时交给控制面决定重试或合法 Abort，不能仅凭本地计时器解除持久化停写。

验收覆盖单 Flow 卡住、其他 Flow 正常推进、低带宽限速、对端不回 ACK、取消与断线同时发生。

### PR 8 · 整批交接与尾部增量

- [x] 所有 Flow 确认 SnapshotEnd 后继续在线追赶。提供每个 Flow 的积压和在途统计，避免把同一日志与在途副本重复计入剩余量。
- [ ] 在控制面提交 `StoppingA` 前评估整批追尾时间。预留持久化与网络时间。不能收敛时按策略停止本次尝试，避免无限等待。
- [ ] 源端关闭本批 Slot 入口并排空在途业务后复核尾部。已提交停写意图的失败路径必须遵循 Meta 状态机，持久化结果不确定时保持隔离。
- [x] 排空待发送、延迟和在途事件。每个 Flow 都必须确认最终位置的 EndCut，包括空尾流。无未完成事务、无未确认帧、两端位置与摘要匹配后才能完成 Seal。
- [ ] 测量存储刷盘、系统状态持久化和网络追尾分别占用的时间。保持未迁移 Slot 的正常服务。

当前 PR #612 的控制面范围到 Prepared。可以先交付进度接口和存储层校验，自动决策与调度在控制面接入时完成。参见 [Meta 控制面](../architecture/08-meta-control-plane.md) 和[持久化屏障](../architecture/04-storage-and-recovery.md#slot-transfer-barriers)。

### PR 9 · 多成员持久化与准备证明

- [ ] 当前只支持每组一份证明。扩展前保留 Meta 的拒绝条件。按 A、B 各自的副本要求绑定成员身份、存储集、代次和历史，先验证每个必需成员可以独立恢复。对多成员分发按会话汇总限速和内存，慢成员不得提前释放其他成员仍需的内容。
- [ ] 每个必需的 B 成员同时具有原有数据和同一迁入终点的隐藏数据。逐成员核对持久化回执。普通 ONLINE 追平或单个 Owner 的 Seal 无法替代其他成员的证明。缺失、伪造、过期或跨尝试回执均阻止 `Prepared`。封存后的原有写入仍由后续撤权协议核实。
- [ ] 要求 B 两份数据时，在 B1 封存前后杀进程，让 B2 仅追平原生流、收到部分迁入数据或完成全部持久化。验证未就绪成员无法按新清单提供读取或被提升。重启、取消和重试都要保留 B 原有 Slot 9000 的并发写入。

## 5. 参数与验收门槛

以下为本次迁移实现的限制。原生复制保留原来的批次和窗口配置。

| 参数 | 当前上限 | 用途 |
|---|---:|---|
| 分片有效载荷 | 64 KiB | 保留现有迁移粒度 |
| 网络分片窗口 | 16 个分片 | 缓冲区到达上限、进入限速等待或结束本轮时发送 |
| 每 Flow 逻辑事件窗口 | 2 MiB、32 帧 | 仅对已准备好的同页快照或连续增量扩窗。单个超窗口事件独占一窗，仍受审批预算约束 |
| 快照预取 | 64 个 Key、2 MiB | 不越过未确认的分区交接边界 |

建议性能门槛按相同负载下的重复测量结果判断。原生复制吞吐量和业务 QPS 回退不超过 3%，业务 P99、每 GiB CPU 消耗和峰值内存增加不超过 5%。若波动覆盖门槛，补测后再决定。迁移必须展示小 Key 吞吐量、大 Value 传输时间和最终停写时长的前后对比，不能只报告均值。

## 6. 回归测试与交付

- [x] 对每个共享组件记录原生和迁移的实际调用点，见第 3 节。
- [ ] 同一输入下比较原生编码字节、发送与等待顺序、分区交接、事务决定、历史、续传和 `WAIT`。迁移需逐键回读并核对业务可见性，不能仅以摘要相同判定成功。

- [ ] 公共层新增边界、错误、生命周期和取消测试。测试异步发送期间底层缓冲区仍有效，失败后无悬挂视图或额度泄漏。
- [ ] 迁移测试分别模拟 ACK 先到、写完成先到、写入挂起时取消、窗口扩容和旧连接迟到的 ACK。验证帧始终在所属 Worker 回收、无提前析构、无重复释放。保留 `OldAcksCannotConsumeANewCut` 的旧会话隔离断言，取消前复制帧号。用 AddressSanitizer 检查借用生命周期，并对比小 Key 场景下的每帧分配次数和 CPU 开销。
- [x] 原生复制运行 [replication_log_e2e_test](../../tests/replication_log_e2e_test.cpp)、[full_sync_handoff_test](../../tests/full_sync_handoff_test.cpp)、[full_sync_stall_test](../../tests/full_sync_stall_test.cpp) 和 [replication_manager_integration_test](../../tests/cluster/replication_manager_integration_test.cpp) 等相关套件。
- [x] 迁移在 [storage_slot_capture_test](../../tests/storage_slot_capture_test.cpp)、[storage_slot_transfer_test](../../tests/storage_slot_transfer_test.cpp)、[storage_slot_import_test](../../tests/storage_slot_import_test.cpp) 中补充窗口、重传、交错发送、崩溃恢复、Abort 和无关 Slot 并发读写测试。
- [x] 每个 PR 更新受影响的架构说明。若引入新的长期模块，更新[架构索引](../architecture/README.md)。基准结果、命令和回退决策保存在对应 PR。
- [ ] 先验证窗口为 1，再启用更大窗口。只在新会话选择传输模式。已开始的会话按原有约定完成或安全中止，不能中途切换协议。

已有 Debug 构建重新编译后，可用以下命令复跑迁移与 Meta 相关测试。原生复制测试与性能基准另行执行。

```bash
ctest --test-dir build_debug --output-on-failure -R 'lavik_slot_(transfer|capture|import)$|SlotMove'
```
