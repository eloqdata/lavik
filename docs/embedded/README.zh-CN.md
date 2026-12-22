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

# Lavik 嵌入式模式使用指南

[English](README.md) · 简体中文

在 C++ 应用中链接 `lavik::embedded`，就能在进程内执行命令，无需启动 Redis
服务器或 Meta 服务。应用自行管理网络端点和信号。Lavik 使用专用工作线程提供本地存储，
嵌入式模式不提供复制功能。每个进程同时只能打开一个 `lavik::DB` 实例。
多个应用线程可以共享这个实例，每次调用时指定逻辑数据库编号即可隔离键空间。

## 运行示例

先确认 Linux 环境满足[内核要求](../operations/building-and-packaging.md#kernel-requirements)，
并按[本地构建说明](../operations/building-and-packaging.md#local-builds)安装依赖。
嵌入式目标无需 Go。在 Ubuntu 24.04 上可运行
`./scripts/install_build_deps.sh --without-go`。如需 SPDK，给安装脚本加上
`--with-bypass`，初始化[额外子模块](../operations/building-and-packaging.md#experimental-dpdk-networking)，
并在配置示例时传入 `-DLAVIK_KERNEL_BYPASS=ON`。

在仓库根目录编译[示例程序](../../examples/embedded/main.cpp)，
在支持直接 I/O 的文件系统上为它新建一个数据文件。

```bash
cmake -S examples/embedded -B build/example -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build/example --target embedded_example
data_file=$(mktemp)
truncate -s 256M "$data_file"
build/example/embedded_example "$data_file"
```

示例在逻辑数据库 3 中写入键 `greeting`，读回并打印 `hello`，然后关闭数据库。
要重新打开同一个文件，只需重复执行最后一行。示例每次运行都会重新写入该键。
**切勿对已有数据库执行 `truncate`。**

## 将 Lavik 链接到应用

假设 Lavik 源码及其子模块位于 `vendor/lavik`，在 CMake 中定义可执行目标
`my_app` 后加入以下两行。该目标会继承 Lavik 的 C++23 编译要求。

```cmake
add_subdirectory(vendor/lavik EXCLUDE_FROM_ALL)
target_link_libraries(my_app PRIVATE lavik::embedded)
```

## 打开数据库并读取数据

将上面示例创建的文件路径作为第一个参数传给下面的程序，即可验证上次关闭数据库后
数据是否保留。`Open` 会等待所有工作线程完成恢复。每次执行命令都要先检查调用状态，
再检查 Redis 回复，写入时也一样。

```cpp
#include <iostream>
#include "lavik/db.h"

int main(int argc, char** argv) {
  if (argc != 2) return 1;
  auto db = lavik::DB::Open({.data_files = {argv[1]}});
  if (!db.ok()) {
    std::cerr << db.status() << '\n';
    return 1;
  }

  auto result = (*db)->Execute({"GET", "greeting"}, 3);
  if (!result.ok()) {
    std::cerr << result.status() << '\n';
  } else if (result->IsError()) {
    std::cerr << result->AsError() << '\n';
  } else if (result->IsNull()) {
    std::cout << "Key missing\n";
  } else if (result->IsString()) {
    std::cout << result->AsString() << '\n';
  }

  auto status = (*db)->Close();
  if (!status.ok()) std::cerr << status << '\n';
  return status.ok() && result.ok() && result->IsString() ? 0 : 1;
}
```

### 选择命令并解析回复

每个参数单独占一个元素，第一个元素是命令名。参数和批量字符串（bulk string）
都可以包含零字节。传入二进制缓冲区时，可使用 `std::string_view(data, length)`，
并确保缓冲区在 `Execute` 返回前一直有效。

| 调用方式（假设已定义 `lavik::DB& db`） | 调用成功后的预期回复 |
|---|---|
| `db.Execute({"SET", "greeting", "hello"}, 3)` | `IsSimpleString()` 为真，且 `AsSimpleString() == "OK"` |
| `db.Execute({"GET", "greeting"}, 3)` | 键有值时 `IsString()` 为真，包括空字符串。键不存在时 `IsNull()` 为真 |
| `db.Execute({"INCR", "visits"})` | 在默认数据库 0 中执行，检查 `IsInteger()` 后用 `AsInteger()` 取值 |
| `db.Execute({"MGET", "a", "b"})` | 检查 `IsArray()` 后用 `AsArray()` 读取按参数顺序排列的结果 |

- **调用失败。** 数据库编号无效、命令不受支持或运行时出错都可能返回非 OK 状态。
  构造回复失败时，写入可能已经生效。此时直接重试 `INCR` 可能重复计数。
- **命令错误。** 即使调用状态为 OK，回复也可能是 `DBReply::Error`，例如
  `WRONGTYPE`。读取预期结果前先检查 `IsError()`。
- **回复的生命周期。** `DBReply` 拥有回复数据。调用与类型不匹配的 `As*`
  会抛出 `std::bad_variant_access`。如果要在移动、修改或销毁回复后继续使用视图中的数据，
  请提前复制。要复用内存，可准备一个线程私有的 `lavik::DBReply out`，调用
  `db.Execute({"GET", "greeting"}, out, 3)`。调用期间应保证独占访问 `out`，
  状态非 OK 时不要读取其内容。

`Execute` 和 `Submit` 接受 0 到 15 的逻辑数据库编号，默认为 0。
嵌入式模式支持非阻塞的键操作和单个数据库内的键空间操作，不支持 `SELECT`、
`FLUSHALL`、脚本、会话命令和 `BLPOP` 等阻塞命令。
完整的回复类型和函数重载见[公开头文件](../../include/lavik/db.h)。

## 异步提交相互独立的请求

每个应用线程单独创建并使用自己的 `AsyncContext`。下面的函数与上面的程序使用相同的头文件。
把函数放在 `main` 之前，在 `Close` 之前调用 `ReadPair(**db)`。
即使第二个请求先完成，也能通过编号 1 和 2 分辨结果对应的键。

```cpp
void ReadPair(lavik::DB& db) {
  auto ctx = db.CreateAsyncContext({.queue_depth = 2});
  if (!ctx.ok()) {
    std::cerr << ctx.status() << '\n';
    return;
  }

  std::size_t pending = 0;
  std::uint64_t tag = 0;
  for (auto key : {"greeting", "farewell"}) {
    auto status = (*ctx)->Submit({"GET", key}, ++tag, 3);
    if (status.ok()) {
      ++pending;
    } else {
      std::cerr << tag << " rejected " << status << '\n';
    }
  }

  lavik::Completion batch[2];
  while (pending > 0) {
    auto count = (*ctx)->Wait(batch);
    pending -= count;
    for (std::size_t i = 0; i < count; ++i) {
      const auto& c = batch[i];
      std::cout << c.user_data << " ";
      if (!c.status.ok()) std::cout << c.status;
      else if (c.reply.IsError()) std::cout << c.reply.AsError();
      else if (c.reply.IsNull()) std::cout << "Key missing";
      else if (c.reply.IsString()) std::cout << c.reply.AsString();
      std::cout << '\n';
    }
  }
}
```

`Submit` 在返回前复制参数。每个被接受的请求都恰好产生一条完成记录，即使请求被取消也一样。
被拒绝的请求不会产生完成记录。`AsyncOptions::queue_depth` 默认为 256，必须是正数。
队列满时，`Submit` 返回 `ResourceExhausted`。先取走完成记录释放槽位，再重试被拒绝的请求。

用 `Poll(batch)` 可以立即检查有没有结果。当缓冲区非空且有待取结果时，
`Wait(batch)` 会等待至少一条结果就绪。两者都返回实际填入的记录数。
即使操作同一个键，执行和完成顺序也可能与提交顺序不同。
如果读取依赖前一次写入，应先等待写入完成并检查结果，再提交读取请求。

## 配置存储和工作线程

调用 `DB::Open` 时传入 [`DBOptions`](../../include/lavik/db.h)。

| 选项 | 默认值 | 使用建议 |
|---|---|---|
| `data_files` | 必填 | 提供完整的一组已分配空间的数据文件或块设备供 Lavik 独占使用。工作线程退出后才会释放锁。 |
| `workers` | 1 | 数据工作线程数必须为正数，多个应用线程可以共享这些工作线程。 |
| `max_memory_bytes` | 0 | 为 0 时取主机和 cgroup 容量中较小值的 80%。在工作线程共享的预算之外，为应用、临时分配和回复预留内存。 |
| `busy_loop` | `false` | 开启持续轮询后，每个工作线程应预留一个 CPU。应用线程仍可能阻塞在 `Execute` 和 `Wait` 上。 |
| `shutdown_checkpoint` | `false` | 两次打开数据库时都启用，可用额外的关闭时间换取更快的恢复。 |
| `max_flush_write_bytes` | 1 MiB | 单次刷盘写入的大小上限必须是存储集合直接 I/O 对齐值的正整数倍，最多 8 MiB。调小可能减少读停顿，但会增加 I/O 完成次数。 |

文件和块设备使用 io_uring。使用 [SPDK](../operations/spdk-storage.md#embedded-applications)
时，所有路径都必须是专用控制器上的 `spdk://` 命名空间 URI。
存储后端一旦初始化，即使后续打开数据库失败，也会在进程内保持不变。切换后端需要重启进程。

## 安全关闭与重新打开

写入命令返回成功时，数据可能尚未持久化。停止提交请求后，显式调用 `Close()` 并检查
返回状态，以便发现刷盘错误。关闭期间，Lavik 拒绝新请求，等待已接受的命令完成，
将数据刷盘并等待工作线程退出。在所有调用方结束操作前，保持数据库句柄有效。
关闭数据库后仍可取走未读的完成记录。销毁异步上下文时，它会等待已接受的请求完成，
并丢弃未读结果。

成功关闭后，可以用 `DB::Open` 重新打开同一组存储。要复用
[一次性索引检查点](../architecture/06-shutdown-index-checkpoints.md)，请保持工作线程数不变。
检查点缺失或不兼容时，Lavik 会执行常规恢复。检查点不改变写入的持久化时机。
工作线程生命周期和恢复流程详见[嵌入式架构文档](../architecture/17-embedded-host.md)。
