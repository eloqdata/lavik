# Disk-backed String workloads at one billion keys

[English](README.md) | [简体中文](README.zh-CN.md)

Each system loaded one billion 1 KiB values. A 16-vCPU server used a separate 32-vCPU, 32-thread memtier client. Each peer loaded a fresh directory on XFS over six-disk RAID0. Each peer GET or overwrite SET window used a 10-second warmup at the measured concurrency and a 60-second measurement, repeated three times. Lavik reused the three SPDK windows from the 1B-key sweep, with no separate warmup.

Measurement dates (UTC) · 2027-01-01, 2027-01-02 · Lavik v0.9.0 (`ac9975ccc6218369cfae1ea87664f0a3ab704ed4`)

![Throughput and tail latency](combined.svg)

## GET

| Connections | Dragonfly 2.2.3 | Garnet 2.2.15 | Kvrocks 2.17.0 | PikiwiDB v4.0.4 (binary 4.0.5) | Tendis 2.8.4 | Lavik 0.9.0 |
| --- | --- | --- | --- | --- | --- | --- |
| 160 | 458,439 / 2.436 / 8.831 | 394,730 / 3.012 / 6.079 | 187,149 / 2.183 / 2.527 | 220,344 / 1.834 / 2.463 | 128,540 / 5.300 / 14.108 | 647,408 / 0.386 / 0.476 |
| 320 | 538,318 / 6.516 / 16.276 | 452,143 / 4.122 / 7.626 | 317,706 / 2.036 / 2.666 | 391,214 / 3.679 / 5.204 | 214,174 / 2.500 / 3.823 | 872,042 / 0.748 / 1.055 |
| 640 | 505,835 / 17.748 / 30.378 | 465,760 / 5.716 / 14.207 | 317,302 / 4.820 / 7.914 | 310,366 / 6.890 / 8.362 | 214,401 / 4.831 / 8.586 | 980,117 / 3.295 / 5.098 |
| 1280 | 521,082 / 32.980 / 51.626 | 507,861 / 7.892 / 19.178 | 310,015 / 8.564 / 12.927 | 343,604 / 13.652 / 16.340 | 210,016 / 11.050 / 17.386 | 1,054,769 / 6.772 / 9.940 |

## SET

| Connections | Dragonfly 2.2.3 | Garnet 2.2.15 | Kvrocks 2.17.0 | PikiwiDB v4.0.4 (binary 4.0.5) | Tendis 2.8.4 | Lavik 0.9.0 |
| --- | --- | --- | --- | --- | --- | --- |
| 160 | 402,944 / 4.788 / 10.175 | 753,568 / 0.572 / 1.066 | 157,003 / 2.140 / 2.692 | 118,563 / 4.404 / 6.890 | 168,834 / 2.874 / 4.628 | 550,626 / 0.436 / 1.015 |
| 320 | 455,076 / 8.980 / 17.066 | 728,139 / 1.922 / 4.426 | 121,794 / 4.404 / 6.612 | 123,713 / 5.290 / 7.636 | 176,171 / 4.388 / 5.983 | 809,905 / 0.791 / 1.530 |
| 640 | 517,640 / 15.743 / 34.559 | 775,836 / 3.668 / 8.159 | 117,513 / 9.642 / 30.207 | 122,260 / 10.111 / 13.439 | 159,932 / 9.279 / 13.460 | 829,155 / 1.650 / 33.364 |
| 1280 | 520,400 / 30.079 / 51.540 | 762,228 / 4.244 / 11.199 | 118,274 / 17.663 / 37.204 | 121,078 / 18.986 / 23.978 | 168,053 / 15.743 / 20.116 | 796,823 / 11.210 / 72.618 |

Cells give ops/s, p99 and p99.9 (ms). Dragonfly and Garnet also ran a 180-second GET warmup before the sweep. Load receipts and sampled value lengths verify the dataset.

## Configuration and persistence

Dragonfly used 16 proactors, a 96 GiB memory budget and tiered files with periodic snapshots disabled. Garnet used 64 GiB of log memory, 32 GiB of read cache, a 16 GiB index and Lookup compaction. Kvrocks used an 80 GiB block cache, PikiwiDB used a 24 GiB block cache and 32 GiB application cache, and Tendis used a 72 GiB shared cache. Kvrocks and Tendis disabled WAL, and PikiwiDB disabled binlog. Write acknowledgments consequently have different persistence guarantees.

In the raw archive, each product includes server-command.json, server.conf where applicable, fill.command.json and the measured client commands. Dragonfly and Garnet configuration is recorded in their server arguments.

## Run parameters

The Azure Standard_L16aos_v4 server shared a proximity placement group with the Standard_D32as_v7 client. Lavik used the dedicated local NVMe devices through SPDK. The five peers ran one at a time on XFS. Replace the paths, private IP and PCI addresses with local values.

<details>
<summary>Lavik 0.9.0</summary>

```bash
export BYCORF_EAL_ARGS='-a b54d:00:00.0 -a a860:00:00.0 -a 3ac2:00:00.0 -a c918:00:00.0 -a afdc:00:00.0 -a d466:00:00.0'
export BYCORF_DPDK_MEMORY_MB=8192
taskset -c 0-15 /opt/ab/lavik --storage=spdk --bind=10.73.1.10 \
  --tomb-raider-interval-ms=0 --spdk-max-completions-per-poll=16 \
  --log-dir=/opt/bench020/refresh/results/large/storage/lavik-v0.9.0-1000000000/logs \
  --data-file=spdk://b54d:00:00.0/1 --data-file=spdk://a860:00:00.0/1 \
  --data-file=spdk://3ac2:00:00.0/1 --data-file=spdk://c918:00:00.0/1 \
  --data-file=spdk://afdc:00:00.0/1 --data-file=spdk://d466:00:00.0/1 --shutdown-checkpoint
```

</details>

<details>
<summary>Dragonfly 2.2.3</summary>

```bash
taskset -c 0-15 /opt/bench020/peers/downloads/dragonfly/dragonfly-x86_64 --logtostderr \
  --bind=10.73.1.10 --proactor_threads=16 --maxmemory=96GB --dir=/mnt/bench020/data/dragonfly \
  --dbfilename= --tiered_prefix=/mnt/bench020/data/dragonfly/tier \
  --tiering_disk_storage_initial_size=64GB --tiered_max_file_size=2TB \
  --backing_file_direct=false --tiered_offload_threshold=1.0 \
  --tiered_experimental_cooling=false --tiered_max_pending_bytes=16MB
```

</details>

<details>
<summary>Garnet 2.2.15</summary>

```bash
export DOTNET_ROOT=/opt/bench020/peers/dotnet
export DOTNET_CLI_TELEMETRY_OPTOUT=1
export LD_LIBRARY_PATH=/opt/bench020/peers/downloads/garnet/net10.0
taskset -c 0-15 /opt/bench020/peers/downloads/garnet/net10.0/GarnetServer --bind 10.73.1.10 \
  --protected-mode false --memory 64g --page 4m --segment 1g --index 16g --index-max-size 16g \
  --storage-tier --logdir /mnt/bench020/data/garnet/log --checkpointdir \
  /mnt/bench020/data/garnet/checkpoints --readcache --readcache-memory 32g --readcache-page 4m \
  --no-obj --no-pubsub --device-type Native --device-io-backend Libaio \
  --device-completion-threads 4 --device-throttle-limit 512 --initial-io-record-size 8k \
  --compaction-freq 300 --compaction-type Lookup --compaction-force-delete \
  --network-connection-limit 10000 --minthreads 16 --miniothreads 16 --logger-level Warning
```

</details>

<details>
<summary>Kvrocks 2.17.0</summary>

```bash
taskset -c 0-15 /opt/bench020/peers/sources/kvrocks/build/kvrocks -c \
  /opt/bench020/peers/results/kvrocks/server.conf
```

`server.conf`

```text
bind 10.73.1.10
port 6379
workers 16
daemonize no
timeout 0
tcp-backlog 8192
maxclients 10000
db-name kvrocks-perf
dir /mnt/bench020/data/kvrocks
log-dir stdout:warning
log-level warning
log-retention-days -1
slowlog-log-slower-than -1
slowlog-max-len 0
persist-cluster-nodes-enabled no
max-io-mb 0
enable-blob-cache yes
rocksdb.block_cache_size 81920
rocksdb.block_cache_type hcc
rocksdb.max_open_files -1
rocksdb.write_buffer_size 512
rocksdb.target_file_size_base 512
rocksdb.max_write_buffer_number 8
rocksdb.min_write_buffer_number_to_merge 2
rocksdb.max_background_jobs 16
rocksdb.max_subcompactions 4
rocksdb.wal_compression no
rocksdb.max_total_wal_size 8192
rocksdb.wal_ttl_seconds 3600
rocksdb.wal_size_limit_mb 65536
rocksdb.block_size 16384
rocksdb.cache_index_and_filter_blocks yes
rocksdb.compression no
rocksdb.compression_start_level 0
rocksdb.compaction_readahead_size 2097152
rocksdb.enable_pipelined_write yes
rocksdb.level0_file_num_compaction_trigger 16
rocksdb.level0_slowdown_writes_trigger 128
rocksdb.level0_stop_writes_trigger 256
rocksdb.disable_auto_compactions no
rocksdb.enable_blob_files yes
rocksdb.min_blob_size 1000
rocksdb.blob_file_size 1073741824
rocksdb.enable_blob_garbage_collection yes
rocksdb.level_compaction_dynamic_level_bytes no
rocksdb.max_bytes_for_level_base 68719476736
rocksdb.max_bytes_for_level_multiplier 10
rocksdb.read_options.async_io yes
rocksdb.write_options.sync no
rocksdb.write_options.disable_wal yes
rocksdb.write_options.no_slowdown no
rocksdb.rate_limiter_auto_tuned no
rocksdb.partition_filters yes
```

</details>

<details>
<summary>PikiwiDB v4.0.4 (binary 4.0.5)</summary>

```bash
taskset -c 0-15 /opt/bench020/peers/downloads/pika/bin/pika -c \
  /opt/bench020/peers/results/pika/server.conf
```

`server.conf`

```text
db-instance-num : 3
rocksdb-ttl-second : 86400 * 7;
rocksdb-periodic-second : 86400 * 3;
rtc-cache-read : yes
slow-cmd-pool : no
slow-cmd-thread-pool-size : 1
admin-thread-pool-size : 2
slow-cmd-list :
admin-cmd-list : info, ping, monitor, auth, config
sync-thread-num : 6
sync-binlog-thread-num : 1
log-retention-time : 7
log-net-activities : no
write-buffer-size : 256M
proto-max-bulk-len : 512M
arena-block-size :
timeout : 60
requirepass :
masterauth :
instance-mode : classic
databases : 1
replication-num : 0
consensus-level : 0
dump-prefix :
dump-expire : 0
maxclients : 20000
target-file-size-base : 20M
expire-logs-days : 7
expire-logs-nums : 10
root-connection-num : 2
slowlog-write-errorlog : no
slowlog-log-slower-than : 10000
slowlog-max-len : 128
db-sync-speed : -1
slave-priority : 100
disable_auto_compactions : false
sync-window-size : 9000
max-conn-rbuf-size : 268435456
binlog-file-size : 104857600
max-cache-statistic-keys : 0
small-compaction-threshold : 5000
small-compaction-duration-threshold : 10000
max-write-buffer-num : 2
min-write-buffer-number-to-merge : 1
max-total-wal-size : 1073741824
level0-stop-writes-trigger : 36
level0-slowdown-writes-trigger : 20
level0-file-num-compaction-trigger : 4
enable-db-statistics : no
db-statistics-level : 2
max-client-response-size : 1073741824
delayed-write-rate : 0
max-compaction-bytes : -1
max-cache-files : 5000
max-bytes-for-level-multiplier : 10
slotmigrate : no
slotmigrate-thread-num : 1
thread-migrate-keys-num : 64
default-slot-num : 1024
throttle-bytes-per-second : 207200000
rsync-timeout-ms : 1000
max-rsync-parallel-num : 4
cache-num : 16
cache-model : 1
cache-type: string, set, zset, list, hash, bit
cache-value-item-max-size: 1024
max-key-size-in-cache: 1048576
zset-cache-field-num-per-key : 512
zset-cache-start-direction : 0
cache-maxmemory-policy : 1
cache-maxmemory-samples: 5
cache-lfu-decay-time: 1
internal-used-unfinished-full-sync :
wash-data: true
compaction-strategy : obd-compact
compact-every-num-of-files : 10
force-compact-file-age-seconds : 300
force-compact-min-delete-ratio : 10
dont-compact-sst-created-in-seconds : 20
best-delete-min-ratio : 10
progressive-compact-interval : 60
progressive-compact-max-files : 1
progressive-compact-max-time-ms : 1000
progressive-compact-min-rate : 70
progressive-compact-min-file-age : 60
port : 6379
thread-num : 16
thread-pool-size : 32
log-path : /mnt/bench020/data/pika/log/
db-path : /mnt/bench020/data/pika/db/
dump-path : /mnt/bench020/data/pika/dump/
pidfile : /mnt/bench020/data/pika/pika.pid
db-sync-path : /mnt/bench020/data/pika/dbsync/
max-subcompactions : 4
write-binlog : no
max-write-buffer-size : 8G
compression : none
max-background-jobs : 12
max-background-flushes : 4
max-background-compactions : 8
block-cache : 24G
num-shard-bits : 6
share-block-cache : yes
cache-index-and-filter-blocks : yes
pin_l0_filter_and_index_blocks_in_cache : yes
optimize-filters-for-hits : yes
cache-maxmemory : 34359738368
```

</details>

<details>
<summary>Tendis 2.8.4</summary>

```bash
taskset -c 0-15 \
  /opt/bench020/peers/downloads/tendis/tendisplus-2.8.4-rocksdb-v8.5.3/bin/tendisplus \
  /opt/bench020/peers/results/tendis/server.conf
```

`server.conf`

```text
bind 10.73.1.10
port 6379
daemon off
logLevel warning
logdir /mnt/bench020/data/tendis/log
dumpdir /mnt/bench020/data/tendis/dump
dir /mnt/bench020/data/tendis/db
pidfile /mnt/bench020/data/tendis/tendisplus.pid
slowlog /mnt/bench020/data/tendis/log/slowlog
maxclients 10000
tcp-backlog 8192
netIoThreadNum 4
executorThreadNum 16
executorWorkPoolSize 4
binlog-enabled no
binlog-save-logs no
checkkeytypeforsetcmd no
rocks.blockcachemb 73728
rocks.blockcache_num_shard_bits 8
rocks.blobcache_in_blockcache yes
rocks.disable_wal yes
rocks.flush_log_at_trx_commit no
rocks.compress_type none
rocks.rate_limiter_rate_bytes_per_sec 0
rocks.write_buffer_size 268435456
rocks.max_write_buffer_number 4
rocks.min_write_buffer_number_to_merge 2
rocks.target_file_size_base 536870912
rocks.max_bytes_for_level_base 68719476736
rocks.level_compaction_dynamic_level_bytes 1
rocks.level0_file_num_compaction_trigger 16
rocks.level0_slowdown_writes_trigger 128
rocks.level0_stop_writes_trigger 256
rocks.max_background_jobs 16
rocks.max_subcompactions 4
rocks.compaction_readahead_size 2097152
rocks.enable_pipelined_write 1
rocks.max_open_files -1
rocks.cache_index_and_filter_blocks 1
rocks.pin_l0_filter_and_index_blocks_in_cache 1
rocks.partition_filters 1
rocks.block_size 16384
rocks.use_direct_reads 0
rocks.use_direct_io_for_flush_and_compaction 0
rocks.enable_blob_files 1
rocks.min_blob_size 1000
rocks.blob_file_size 1073741824
rocks.blob_compression_type none
rocks.enable_blob_garbage_collection 1
rocks.blob_garbage_collection_age_cutoff 0.25
rocks.blob_garbage_collection_force_threshold 0.5
```

</details>

### Peer client parameters

The fill used 32 threads and 20 connections per thread, with 1,562,500 sequential writes per connection. The sweep used 5, 10, 20 and 40 connections per thread for totals of 160, 320, 640 and 1280. The example below shows GET at 320 connections. For overwrite SET, use `--command='SET __key__ __data__'` and omit `--command-is-read`. Each warmup and measured run writes its own JSON file.

```bash
taskset -c 0-31 memtier_benchmark \
  --server=10.73.1.10 \
  --threads=32 --clients=20 \
  --key-minimum=1 --key-maximum=1000000000 --key-prefix= \
  --data-size=1024 --hide-histogram --print-percentiles=50,99,99.9,99.99 \
  --show-config --json-out-file=/opt/bench020/client-results/disk-090-repeat/results/dragonfly/fill.json --requests=1562500 \
  --ratio=1:0 --key-pattern=P:P
```

```bash
taskset -c 0-31 memtier_benchmark \
  --server=10.73.1.10 \
  --threads=32 --clients=10 \
  --key-minimum=1 --key-maximum=1000000000 --key-prefix= \
  --data-size=1024 --hide-histogram --print-percentiles=50,99,99.9,99.99 \
  --show-config --json-out-file=/opt/bench020/client-results/disk-090-repeat/results/dragonfly/get-c320-r1-warmup.json --test-time=10 \
  '--command=GET __key__' --command-is-read \
  --distinct-client-seed
```

```bash
taskset -c 0-31 memtier_benchmark \
  --server=10.73.1.10 \
  --threads=32 --clients=10 \
  --key-minimum=1 --key-maximum=1000000000 --key-prefix= \
  --data-size=1024 --hide-histogram --print-percentiles=50,99,99.9,99.99 \
  --show-config --json-out-file=/opt/bench020/client-results/disk-090-repeat/results/dragonfly/get-c320-r1.json --test-time=60 \
  '--command=GET __key__' --command-is-read \
  --distinct-client-seed
```
During the first sweep, four of six devices showed elevated I/O latency. The tables use complete reruns with fresh loads for Dragonfly, Garnet and Kvrocks and the original PikiwiDB and Tendis runs.

[Individual windows, means and commands](https://github.com/eloqdata/lavik-agent/tree/0476bcdd890de8e08e4a1170af83aab3bded2419/perf_reports/lavik-v0.9.0-storage-16c-v4-recheck-2027-01-02) · [Lavik 1B-key raw measurements](https://github.com/eloqdata/lavik-agent/tree/9a75d542c9c3f53019a471d8ae1afd514ed0d4a8/perf_reports/lavik-v0.9.0-memory-16c-v4-2027-01-01)
