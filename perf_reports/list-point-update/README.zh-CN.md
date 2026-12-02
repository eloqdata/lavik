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

# 500 万元素 List 的并发 LSET

测试日期为 2026-12-03（北京时间）。基线 `f0788dd` 已包含 #527，候选版本 `a403b1d` 为独立的等长 LSET 增加页级并发准备。两个版本使用相同的 Release 配置。

| 负载 | 基线 QPS | 候选 QPS | 吞吐变化 | 基线 p99 | 候选 p99 |
|---|---:|---:|---:|---:|---:|
| 不同排名区间 | 7,045 | 13,898 | +97.3% | 7.34 ms | 3.20 ms |
| 同一个排名 | 23,248 | 22,556 | -3.0% | 0.90 ms | 0.91 ms |

服务端为 Azure Standard_L2aos_v5（2 vCPU、本地 NVMe、XFS、io_uring），客户端为 Standard_D4s_v7（4 vCPU）。一个无过期时间的 key 存放 500 万个互异的 16 字节元素。16 个 TCP 连接，每个连接收到应答后才发下一条请求。不同页负载在每个连接独占的排名区间内均匀随机取样，区间之间至少留出 1,024 个排名。同位置负载始终写排名 0。新值都是 16 字节。每种负载先预热 1,024 次，再计时 32,768 次。

每轮从同一份正常关闭的种子镜像创建 reflink 副本，启动独立进程，先测不同页，再测同位置。两个版本按 A/B/B/A/A/B 排列。QPS 按完成请求数除以总耗时计算，p99 由客户端记录。表中各项分别取每个版本三轮的中位数。[逐轮数据](runs.csv)

## 锁等待与正确性

另起一轮不同页负载，每八条命令采样一次，诊断阈值为 1 µs。两个版本各保留 4,113 条计时窗口内的 LSET 记录。基线的 key 锁阶段中位耗时为 1,216 µs，候选版本按微秒记录为 0 µs。这个指标只覆盖 key 锁，页锁和根目录提交锁的等待另计。

独立校验轮执行了 16,384 次不同排名区间的写入，并检查每个被修改位置的最终值。另有 100 次 LSET 与 LPUSH 或 LPOP 的并发测试，逐次检查结果是否对应合法的串行顺序。运行中和正常停机重启后均核对了全部 500 万个位置及列表长度，两次均与预期一致。

## 复现

两个版本均使用 Clang 18 和 Release 构建，配置为 `-DLAVIK_ENABLE_OPT=OFF -DBUILD_TESTING=ON -DLAVIK_ENABLE_TEST_FAULTS=ON`。服务端启动参数为 `--bind=SERVER_IP --port=6416 --shutdown-checkpoint --tomb-raider-interval-ms=0 --data-file=/absolute/path/list.img`。先在新的 8 GiB 文件中加载种子并正常停机，每次测试从该镜像的新副本启动。以下命令在客户端执行。

```sh
go build -o list-load load.go
./list-load -addr SERVER_IP:6416 -mode seed
```

```sh
for mode in disjoint hot; do
  ./list-load -addr SERVER_IP:6416 -mode "$mode" -requests 1024
  ./list-load -addr SERVER_IP:6416 -mode "$mode"
done
```
