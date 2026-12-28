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

# 对象存储

[English](object-storage.md)

从 v0.4.0 起，Lavik 支持对象存储归档与恢复。

Lavik 从本地盘提供读服务。开启对象存储后，每次存储 flush 也会等待归档上传成功。
如果本地盘丢失，可以从归档重建。Redis 写命令沿用原有的应答策略，客户端收到
`OK` 时，这次写入可能还没 flush 到对象存储。

## 开启归档

先创建一个空的 S3 bucket 或 Azure Blob container。每套本地存储独占一个
bucket 或 container，同一时间只运行一个写入实例。给 Lavik 列举、读取、写入和删除
对象的权限。归档里的块即使几个月没更新也可能仍在使用，因此不要给这些对象设置按
时间过期的生命周期规则。

归档使用 io_uring 存储后端。用 `--data-file` 指定已有的 Lavik 文件、预分配的新文件
或裸块设备。以下命令为示例创建一个新的 1 GiB 文件；已有数据库直接使用原来的路径。

```sh
fallocate -l 1G lavik.data
```

选择下面一种服务。示例用 Bash 数组保存归档选项，方便恢复时复用。

**S3 或 RustFS。** 在 Lavik 进程环境里设置 `AWS_ACCESS_KEY_ID` 和
`AWS_SECRET_ACCESS_KEY`；临时凭证还要设置 `AWS_SESSION_TOKEN`。Lavik 直接读取这些
变量，仅配置实例角色或 AWS CLI profile 不会自动加载凭证。签名区域填写 bucket
所在区域。如果用 RustFS，把 endpoint 改成它的 S3 API 地址，例如
`http://127.0.0.1:9900`，并填写 RustFS 配置的区域。

```bash
archive=(--object-store=s3 --object-endpoint=https://s3.us-east-1.amazonaws.com
         --object-region=us-east-1 --object-container=my-lavik-bucket)
lavik "${archive[@]}" --data-file=lavik.data
```

**Azure Blob。** 在 Lavik 进程环境里设置 `AZURE_STORAGE_ACCOUNT` 和
`AZURE_STORAGE_KEY`，后者是存储账户的 Shared Key。如果用 Azurite，改用模拟器的
Blob endpoint 并加上 `--object-azure-path-style`。两种服务的 HTTPS 都使用系统 CA，
私有 CA 可通过 `--object-ca-file=/path/to/ca.pem` 指定。endpoint 只填服务地址，
bucket 或 container 名称单独填写。

```bash
archive=(--object-store=azure
         --object-endpoint="https://${AZURE_STORAGE_ACCOUNT}.blob.core.windows.net"
         --object-container=my-lavik-container)
lavik "${archive[@]}" --data-file=lavik.data
```

首次启用时，Lavik 会先上传本地已提交的块和元数据，将新 generation 的 UUID 同步到本地磁盘，
再发布 `CURRENT`，成功后才提供服务。
`CURRENT` 第一行保存当前 generation 的 UUID，第二行保存本次写入的 UUID。
旧格式只含 generation 的 UUID。
`generation/<uuid>` 记录设备布局，`blocks/<uuid>/` 存放数据和元数据。
每次启动还会在 `probe/` 下写一个小对象，随后尝试删除。如果有残留，可以手动删除。
请授权访问这个前缀。启动时必须能验证服务支持带 `If-Match` 的条件 PUT，否则启动失败。
归档跟随数据库更新，不保留可选的历史恢复点。

首次启用归档时，Lavik 先初始化共享位图，再将本地设备标签升级到版本 3，数据块无需移动。
如果旧盘的 checkpoint 位图损坏，Lavik 会打印警告并扫描记录恢复。升级后，位图可能记录
尚未完成的上传或回收，两份副本都损坏时会阻止归档启动。旧版程序无法再打开这些盘。
如需回退，请提前备份。新版能读取 v1 归档。首次以可写方式接入时，会从本地全量上传到
新的 v2 generation 并切换 `CURRENT`。如果 PUT 响应丢失，Lavik 可以回读两个 UUID 和
新 ETag 来确认切换。进程崩溃后，如果 `CURRENT` 已指向新 generation，原盘重启可以直接
复用它。如果切换尚未生效，重启时仍可能重复全量上传。
服务启动时会保留旧 generation。
在[离线清理](#离线清理旧-generation)之前，这些数据会继续占用存储空间。
新建 generation 时，每 507 个物理槽位会创建一个 4 KiB 的 Tombstone 对象，每个设备还会
创建一个 `epoch-watermark`。运行时每次条件更新水位最多预留 262,144 个分配序号。
Tombstone 页按需加载到内存。

## 对象存储出错时

运行中的 Lavik 遇到服务暂时拒绝的请求（HTTP 429、500、502、503、504）或网络中断，
会重试最多两分钟。期间存储 flush 会等待。写缓冲区写满之前，小的写入仍会正常应答；
需要等上传完成的命令会等待，例如写入大 value、`FUNCTION LOAD` 和 `FLUSHDB`，其他命令如果用到正在等待写入的键，也会等待。
上传或记录回收状态最终失败时，服务会停止写入，直到重启。日志会写明失败的请求和原因。
复用槽位前，Lavik 会先在 Tombstone 页中记录已回收的分配序号，迟到的上传和删除只会影响旧对象。
后台清理失败可能留下无效对象，直到以后回收整个 generation。请勿手动删除归档对象。

## 原盘重启

直接用原来的启动命令。继续使用原 generation 时，Lavik 在修复数据和接受新写入前，
会通过一次条件 PUT 更新 `CURRENT` 第二行的 UUID，使迟到的 generation 切换请求失效。
如果更新失败，保持其他写入实例停机，再重试启动。清理旧 generation 前也会执行这项检查。

异常退出后，Lavik 根据本地脏位图检查并修复对应的槽位，
无需列举所有远端数据块。如果中途关闭归档并启动过这些盘，重新开启归档时会先做一次
全量上传。如果 bucket 已绑定其他存储集，普通启动会失败；要采用其中的数据，需要显式执行恢复。
通过 `--load-rdb-replace` 替换本地数据时，需要使用尚未发布 `CURRENT` 的新归档。

## 从归档恢复

先停止原服务器及其他使用该归档的进程。两个恢复选项互斥，都会从 `CURRENT` 读取并
覆盖目标盘，然后退出。在新主机上先设置好同一服务的凭证，并重新定义上面的 Bash 数组。

| 目标盘 | 选项 | 对归档的影响 |
|---|---|---|
| 设备数相同，各设备按 8 MiB 块计算的容量也相同 | `--object-restore-local` | 仅读取归档，保留原来的 `CURRENT` |
| 设备数量、容量或分配权重有变化 | `--object-restore-and-publish` | 重建本地盘并上传新 generation，完成后切换 `CURRENT` |

如果原盘仍在，优先用原盘重启以补传数据。仅从远端恢复时，可能丢失各活跃块中已在本地
提交、尚未上传的最后一段数据。`--object-restore-local` 本身只读归档。恢复后首次开启归档
启动服务会全量上传并切换到新 generation，隔离原主机迟到的请求。

例如，将前面的单个 1 GiB 文件恢复到同容量的新文件。使用多盘时，已有标签的盘按
持久化设备 ID 识别，调换路径顺序也能识别。空盘先匹配容量，容量相同的剩余设备
按参数顺序分配。

```bash
fallocate -l 1G recovered.data
lavik "${archive[@]}" --object-restore-local --data-file=recovered.data &&
  lavik "${archive[@]}" --data-file=recovered.data
```

换布局时，预先准备好目标盘，确保合计可用槽位能容纳全部有效数据块。文件和裸设备可以
相互恢复，逻辑扇区也可以从 512 B 换成 4 KiB。下面使用三块已准备好的盘，按 3:1:1
分配；省略权重时默认均分，后续正常启动会读取已发布的权重。

```bash
disks=(--data-file=/dev/nvme1n1 --data-file=/dev/nvme2n1 --data-file=/dev/nvme3n1)
lavik "${archive[@]}" "${disks[@]}" --object-restore-and-publish \
  --object-device-weights=0=3,1=1,2=1 &&
  lavik "${archive[@]}" "${disks[@]}"
```

只有恢复命令返回 0 才启动服务。如果中途退出，保持原服务器停机，在同一组目标盘上
重新执行相同的恢复命令。转换成功后会清理过期的 generation。如果只想修改原盘的
权重，也可以在原盘上执行转换并传入新权重，本地块的位置会保留。

## 离线清理旧 generation

停止所有使用该归档的进程。用**当前已发布的存储集**执行
`--object-restore-and-publish`，省略 `--object-device-weights`。
设备身份和容量匹配时，命令会清理旧的和未完成发布的 generation，无需全量上传。
使用替换盘可能触发数据恢复。清理失败后可在同一组盘上重试。

本地设备容量要求见[多设备存储](multi-device-storage.md)。归档格式和恢复机制见
[块和事务的归档格式](../architecture/16-record-block-objects.md)。
