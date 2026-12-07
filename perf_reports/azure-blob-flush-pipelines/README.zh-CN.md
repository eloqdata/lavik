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

# 2 vCPU、100 GiB 数据下的 Azure Blob 归档性能

[English](README.md)

在同一台机器上，每个 worker 的普通记录从一条 flush pipeline 增加到三条后，
固定请求数的纯 SET 测试中，开启 Blob 的 QPS 提升了 90.7%。
下表是三条 pipeline 时、本地 NVMe 开关 Blob 的持续负载对照。QPS 和延迟都在 Redis
客户端测量，命令可能在对应的存储 flush 完成前收到应答。
持续纯写的吞吐变化为 -41.5%，同起点的九读一写负载为 +5.5%。
混合负载两组的吞吐范围有重叠，短窗口的变化方向也不同。这些结果不足以得出开启 Blob
有固定 10% 的开销，或能提高读性能。

| 负载 | Pipeline 数 | 本地 QPS | Blob QPS | 变化 | 本地 p99.9（ms） | Blob p99.9（ms） |
|---|---:|---:|---:|---:|---:|---:|
| 100% SET | 3 | 132,352 | 77,394 | -41.5% | 5.89 | 69.12 |
| 90% GET / 10% SET | 3 | 124,318 | 131,134 | +5.5% | 5.12 | 2.10 |

![本地 NVMe 开关 Azure Blob 时的吞吐和 p99.9](comparison.svg)

纯 SET 每组持续 125 秒；混合负载每组跑三轮，每轮 8,388,608 条命令。两组从字节相同的盘副本开始，使用相同的请求数和键生成规则。表中吞吐和 p99.9 分别取各自的中位数。
图中竖线表示三轮的最小值到最大值。混合负载本地三轮为 121,942–132,518 QPS，
开启 Blob 为 130,167–137,895 QPS。每轮的 p50、p99 和 p99.9 见[原始窗口数据](windows.csv)。

## 一条和三条 pipeline 的差别

每个窗口完成 1,048,576 个请求。纯 SET 每组跑三轮取中位数，混合负载每组跑两轮取中位数，
纯 GET 是单窗口对照。在两组各自演化的副本上还跑了三轮 75 秒的混合负载，吞吐变化为
+6.0%；上面的同盘副本结果控制了定时压测会留下不同更新量的问题。纯 GET 的吞吐变化为 -0.2%，开启归档后业务读仍访问本地存储。

| 负载 | Pipeline 数 | 本地 QPS | Blob QPS | 变化 | 本地 p99.9（ms） | Blob p99.9（ms） |
|---|---:|---:|---:|---:|---:|---:|
| 100% SET | 1 | 132,501 | 41,913 | -68.4% | 8.64 | 84.48 |
| 100% SET | 3 | 132,731 | 79,929 | -39.8% | 13.89 | 66.05 |
| 90% GET / 10% SET | 1 | 145,026 | 134,361 | -7.4% | 2.75 | 4.17 |
| 90% GET / 10% SET | 3 | 138,933 | 134,730 | -3.0% | 3.06 | 1.47 |
| 100% GET | 3 | 147,780 | 147,463 | -0.2% | 1.38 | 1.52 |

## 纯写时增加 write buffer

每格为**实测 SET/s / 客户端 p99.9 毫秒数**。这次单独开机，沿用上文的二进制、Azure 机型、数据量和 64 条连接，每条连接同时只发一个命令。每个 worker 设三条 flush pipeline。8、16、32 个写缓冲分别对应 96、160、288 MiB 注册内存，始终在写缓冲之外留出 32 MiB。两个 worker 从 8 调到 32 合计多用 384 MiB 注册内存。

在 7 万 SET/s 的发送上限下，三组实测都约为 6.9 万 SET/s，p99.9 在 1.75–2.08 ms 之间。每组共执行 6,291,456 次 SET，8 个 buffer 共发生 31 次写缓冲区等待，16 和 32 个均为零。取消限速后，从 8 加到 32 个 buffer 仍未把 p99.9 降到 10 ms 以内。

| 目标 SET/s | 8 个 buffer | 16 个 buffer | 32 个 buffer |
|---|---:|---:|---:|
| 49,984 | 49,169 / 1.55 | 49,170 / 1.42 | 49,167 / 1.42 |
| 60,032 | 59,562 / 1.47 | 59,566 / 1.63 | 59,579 / 1.69 |
| 70,016 | 68,909 / 2.08 | 68,809 / 2.06 | 68,960 / 1.75 |
| 不限速，固定请求数 | 68,568 / 104.96 | 69,001 / 95.23 | 66,711 / 106.50 |
| 不限速，125 秒 | 64,951 / 103.42 | 67,212 / 98.81 | 61,756 / 105.98 |

![不同 write buffer 数量下的纯写 p99.9，对数纵轴](write-buffer-latency.svg)

图中竖线表示三轮固定请求数测量的最小值和最大值。

三组都从同一次干净停机的本地盘复制，Blob 容器在服务端复制并核对对象名、长度及 `CURRENT`。运行顺序为 16、8、32。每组先预热 1,048,576 次 SET，再按三个不同顺序轮换测试各速率，每档每轮完成 2,097,152 次 SET。前四行均为三轮中位数，125 秒持续写为每组单窗口。使用下文的 memtier 客户端配置，固定请求数纯写设置 `--ratio=1:0 --requests=32768`，每条连接的 `--rate-limiting` 分别为 781、938、1094。限速值是发送上限，接近饱和时请以表内的实测吞吐为准。

| 每 worker 写缓冲数 | 125 秒：写缓冲等待次数/百万 SET | 125 秒：持久化等待次数/百万 SET | 30 秒：采中慢 SET 数 | 含追加容量计时的 SET 数 | 已观测的追加容量平均耗时（ms） |
|---:|---:|---:|---:|---:|---:|
| 8 | 140 | 0 | 461 | 461 | 67.21 |
| 16 | 123 | 0 | 389 | 389 | 78.92 |
| 32 | 134 | 0 | 535 | 535 | 55.78 |

等待计数包含后台维护，同一条请求也可能多次等待。每组 125 秒的计时窗口结束后，另跑 30 秒不限速纯写，每 32 条命令抽样一条，保留服务端耗时达到 10 ms 的 SET。追加容量阶段覆盖取得暂存容量及相关的 flush 等待，表中平均值取自观测到该阶段的慢样本。[每轮吞吐、延迟、等待与主机计数](write-buffer-windows.csv) · [慢请求各阶段的采样总数及耗时](write-buffer-traces.csv)

## Blob 增加的工作量

普通 flush 先在本地写入并同步数据和块头。开启 Blob 后，还要把本次新增数据和块头
上传到 Azure，收到 PUT 应答后这条 pipeline 才能完成这次 flush。一个暂存在写缓冲区的
块首次 flush 时可能要创建远端写入标记。清理标记、列举和删除退役块也会产生请求。
多条 pipeline 让不同分区能利用等待远端应答的时间，每个分区内部仍保持原有顺序。
[flush 实现](../../src/storage/engine/flush.cpp) · [归档生命周期](../../docs/architecture/16-record-block-objects.md)

| 负载 | 存储 | 服务端 CPU µs/操作 | 服务端 CPU % | 网卡发送 B/操作 | NVMe 写入 B/操作 | 压测机 CPU 忙碌 % |
|---|---|---:|---:|---:|---:|---:|
| SET | NVMe | 14.07 | 185.9 | 137 | 4,231 | 76.1 |
| SET | NVMe + Blob | 17.79 | 137.4 | 4,358 | 4,205 | 44.5 |
| 90/10 | NVMe | 14.45 | 170.1 | 3,768 | 832 | 79.1 |
| 90/10 | NVMe + Blob | 14.73 | 186.5 | 4,225 | 526 | 85.9 |

即便从相同盘副本运行相同数量的混合请求，本地组和 Blob 组每条命令的 NVMe 写入量
中位数仍分别为 832 和 526 字节。两组计时窗口里的实际刷盘和后台工作量有差异。

服务端 CPU 统计包含 worker 轮询，在这台机器上满载为 200%。网卡和 NVMe 字节数是计时
窗口前后的整设备计数。持续纯写时，开启 Blob 后每条命令用的 CPU 时间增加，服务端整体
CPU 占用却更低，与单次操作工作量增加、pipeline 需要等待上传这两种因素都吻合。在独立
的 30 秒纯写 CPU 采样中，OpenSSL 的 AVX-512 AES-GCM 加密函数占 Blob 组采样 CPU 的
1.7%。这能验证加密有成本，无法据此把整个吞吐差额归因给 TLS。[CPU 采样摘要](cpu-profile.txt)

| 阶段 | SET 条数 | PutBlob | DeleteBlob | ListBlobs | PUT 入站 GiB | 入站 B/SET | PUT E2E ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 首轮矩阵 | 19,581,986 | 35,406 | 27,738 | 5,648 | 76.76 | 4,209 | 27.5 |
| 90/10 复测 | 6,131,412 | 192,264 | 84,373 | 4,140 | 27.63 | 4,838 | 6.2 |

Azure Monitor 按专用存储账户汇总，计入各阶段的预热、对账、清理和少量测试控制请求。
统计边界在压测前后留出空闲时间，以覆盖分钟聚合的延迟。PUT E2E 是 Azure 按成功请求
数量加权、从存储服务端观测的端到端耗时，Lavik 准备请求的时间计在此指标之外。
数据、元数据和写入标记的 PUT 共用一个 API 名称，不能靠这个
计数拆开。一次上传可以包含多条 Redis 写入。[Azure 分阶段计数和 UTC 时间](azure-metrics.json)

## 复现条件

- **版本与日期。** 2026 年 12 月 7 日，测试二进制使用 Release 构建，
  [b5467769c](https://github.com/thweetkomputer/lavik/commit/b5467769c4689b8ddecc32124814a5c2d2cf68ed)
  已 rebase 到 [e28c57cd2](https://github.com/eloqdata/lavik/commit/e28c57cd2e481610cd09f6fd7dc4ffbcc88e823d)。
- **机器。** East US 可用区 3 的两台 `Standard_L2aos_v5`，每台 2 vCPU，为 AMD EPYC 9V45
  一个物理核心的两个 SMT 线程，标称内存 16 GiB。服务端用一块 1.44 TB 本地 NVMe 和 XFS，
  独立压测机通过私网连接。归档使用同区域 Standard LRS Azure Blob 和 HTTPS。
- **数据。** 从 `bench:0` 到 `bench:26214399` 每个键写一次，value 均为 4,096 字节，
  合计 107,374,182,400 字节。预装载用 v0.3.2；正常停机后，从同一个 416 GiB 稀疏文件
  用 XFS reflink 得到两份测试盘。用其中一份首次发布归档，从启动到校验及干净停机
  共 18 分 15 秒，未计入压测窗口。每组计时前检查 `DBSIZE` 并抽查 `STRLEN`。
  所有计时窗口的 miss 和连接错误均为零。
- **负载。** memtier 2.4.3，64 条独立连接，每条连接同时只发一个请求。对整个已有键范围
  均匀随机访问，每条连接使用不同的固定随机种子。固定请求数的顺序为本地/1、Blob/1、
  Blob/3、本地/3，每次重启后先预热。较长的混合负载复测先跑本地/3，再跑 Blob/3，
  两边都用混合负载预热。定时运行会在两份盘上留下不同数量的旧记录。主表的混合对照在
  归档端干净停机后重新复制一份数据盘，先在原盘上跑 Blob/3，再在相同副本上跑本地/3。
  两组均用 1,048,576 条混合命令预热，每轮执行相同请求数。压测使用闭环并发，未限制发送速率。
- **命令。** 下方使用三条 pipeline，做单条对照时省略 `--flush-pipeline=3`。
  `HOST` 填写服务端私网地址，两个副本变量填写预置的文件路径。归档模式通过服务端环境变量
  `AZURE_STORAGE_ACCOUNT` 和 `AZURE_STORAGE_KEY` 提供凭证。

```bash
opts=(--bind="$HOST" --threads=2 --metrics-port=9398
      --storage-write-buffers-per-worker=8 --registered-buffer-mb-per-worker=96)
lavik "${opts[@]}" --data-file="$LOCAL_CLONE" --flush-pipeline=3
# 单独启动归档副本，并在环境变量中提供 Azure Shared Key。
lavik "${opts[@]}" --data-file="$BLOB_CLONE" --flush-pipeline=3 --object-store=azure \
  --object-endpoint="https://${AZURE_STORAGE_ACCOUNT}.blob.core.windows.net" \
  --object-container="$CONTAINER"
```

```bash
args=(--server="$HOST" --threads=2 --clients=32 --data-size=4096
      --key-prefix=bench: --key-maximum=26214399 --distinct-client-seed)
memtier_benchmark "${args[@]}" --ratio=1:0 --test-time=125 --json-out-file=set.json
memtier_benchmark "${args[@]}" --ratio=1:9 --requests=131072 --json-out-file=mixed.json
```

短窗口使用 `--requests=16384`；按时间的混合负载复测使用 `--test-time=75`。
