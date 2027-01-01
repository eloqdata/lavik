/*
 * Copyright (C) 2026 EloqData Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <mimalloc.h>

#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "lavik/CLI11.hpp"
#include "lavik/config.h"
#include "lavik/logging.h"
#include "lavik/server.h"
#include "lavik/version.h"

int main(int argc, char** argv) {
  // Compile-time defaults make THP and eager commit effective during
  // mimalloc's process constructor. Reassert both before application
  // allocations. Leave purge_delay at mimalloc's native default throughout
  // recovery; the configured online value is applied after recovery finishes.
  mi_option_set(mi_option_arena_eager_commit, 1);
  mi_option_set(mi_option_allow_thp, 0);

  CLI::App app{"lavik — high-performance Redis-compatible storage"};
  app.set_version_flag("--version", "lavik " + std::string(lavik::kVersion));

  lavik::ServerOptions options;
  // Resolve auto sizing after both the file and CLI have selected CPU policy.
  options.shard_count_ = 0;
  std::string config_file;
  if (argc > 1 && argv[1][0] != '-') {
    config_file = argv[1];
    const absl::Status loaded =
        lavik::LoadRedisConfigFile(config_file, &options);
    if (!loaded.ok()) {
      std::cerr << "Configuration error: " << loaded.message() << '\n';
      return 1;
    }
  }
  unsigned registered_buffer_mb = static_cast<unsigned>(
      options.registered_buffer_bytes_ / (1024ULL * 1024));
  unsigned replication_publish_queue_mb = static_cast<unsigned>(
      options.replication_publish_queue_bytes_ / (1024ULL * 1024));
  unsigned storage_read_buffer_kb =
      static_cast<unsigned>(options.storage_read_buffer_bytes_ / 1024ULL);
  std::string maxmemory_clients =
      lavik::FormatClientBufferLimit(options.maxmemory_clients_);
  std::string resp_buffer_cache_limit =
      lavik::FormatClientBufferLimit(options.resp_buffer_cache_limit_);
  std::string client_query_buffer_limit =
      std::to_string(options.client_query_buffer_limit_bytes_);
  unsigned flush_size_kb = 128;
  unsigned max_flush_write_kb =
      static_cast<unsigned>(options.max_flush_write_bytes_ / 1024);
  std::vector<std::string> redis_replicaof_cli;

  app.add_option("config", config_file,
                 "Redis-style configuration file (must be the first argument)");
  app.add_option("--network", options.network_backend_,
                 "Network backend: kernel or dpdk")
      ->check(CLI::IsMember({"kernel", "dpdk"}))
      ->capture_default_str();
  app.add_option("--storage", options.storage_backend_,
                 "Storage backend: uring or spdk")
      ->check(CLI::IsMember({"uring", "spdk"}))
      ->capture_default_str();
  app.add_flag("--record-crc,!--no-record-crc", options.record_crc_,
               "Enable CRC for newly written data records and value extents")
      ->capture_default_str();
  app.add_option("-b,--bind", options.bind_addresses_,
                 "Bind address or hostname; repeat for multiple addresses")
      ->capture_default_str();
  app.add_option("-p,--port", options.port_, "Listen port")
      ->capture_default_str();
  app.add_option("--unixsocket", options.unix_socket_path_,
                 "Additional Unix socket path for Redis clients");
  app.add_option("--tls-port", options.tls_port_,
                 "TLS listen port (0 disables)")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--tls-cert-file", options.tls_cert_file_,
                 "TLS certificate chain PEM file");
  app.add_option("--tls-key-file", options.tls_key_file_,
                 "TLS private key PEM file");
  app.add_option("--tls-ca-cert-file", options.tls_ca_cert_file_,
                 "TLS trusted CA PEM file");
  app.add_option("--tls-auth-clients", options.tls_auth_clients_,
                 "TLS client certificate authentication: no, optional, yes")
      ->capture_default_str()
      ->check(CLI::IsMember({"no", "optional", "yes"}));
  app.add_flag("--tls-replication,!--no-tls-replication",
               options.tls_replication_,
               "Use TLS for outgoing replication connections")
      ->capture_default_str();
  app.add_option("--requirepass", options.requirepass_,
                 "Password required by AUTH");
  app.add_option("--masteruser", options.masteruser_,
                 "Username used to authenticate to the replication source")
      ->capture_default_str();
  app.add_option("--masterauth", options.masterauth_,
                 "Password used to authenticate to the replication source");
  app.add_option("--redis-replicaof", redis_replicaof_cli,
                 "Explicitly follow Redis using PSYNC: HOST PORT")
      ->expected(2);
  for (const std::string name : {"--client-mode", "--meta-managed"}) {
    app.add_option_function<std::string>(
        name,
        [name](const std::string&) {
          throw CLI::ValidationError(
              name,
              "removed: configure --meta-seed and declare client_mode in the "
              "Meta creation manifest; "
              "omit Meta seeds for standalone mode");
        },
        "Removed; mode is declared by Meta");
  }
  app.add_option("--meta-seed", options.meta_seeds_,
                 "Numeric Meta data-control endpoint; repeat for bootstrap");
  app.add_option("--storage-stall-unready-ms",
                 options.storage_stall_unready_ms_,
                 "Report storage as not ready to Meta while a device write is "
                 "older than this (0 only reports the stall)")
      ->capture_default_str();
  app.add_option("--node-id", options.node_id_,
                 "40-character lowercase hex data-node identity");
  app.add_option("--announce-ip", options.announce_ip_,
                 "Client-facing address advertised by cluster discovery");
  app.add_option("--announce-port", options.announce_port_,
                 "Client-facing plaintext port (0 follows --port)")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--announce-tls-port", options.announce_tls_port_,
                 "Client-facing TLS port (0 follows --tls-port)")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--metrics-port", options.metrics_port_,
                 "Prometheus HTTP listen port (0 disables)")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_flag("--logtostderr,!--nologtostderr",
               options.logging_.log_to_stderr_,
               "Write logs only to stderr instead of log files")
      ->capture_default_str();
  app.add_flag("--alsologtostderr,!--noalsologtostderr",
               options.logging_.also_log_to_stderr_,
               "Write logs to stderr in addition to log files")
      ->capture_default_str();
  app.add_option("--log-dir,--log_dir", options.logging_.log_dir_,
                 "Directory containing lavik.log")
      ->capture_default_str();
  app.add_option("--max-log-size-mb,--max_log_size_mb",
                 options.logging_.max_log_size_mb_,
                 "Maximum size of each log file in MiB")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--max-log-files,--max_log_files",
                 options.logging_.max_log_files_,
                 "Maximum log files retained, including the active file")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("-t,--threads,--shards", options.shard_count_,
                 "Data shard count (default: selected CPUs, reserving one with "
                 "--meta-exclusive-cpu in Meta-managed mode)")
      ->default_str("auto")
      ->check(CLI::PositiveNumber);
  app.add_option("--maxclients", options.max_clients_,
                 "Maximum concurrent client connections")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_flag("--pin-workers,!--no-pin-workers", options.pin_workers_,
               "Pin workers cyclically to the selected or inherited CPUs")
      ->capture_default_str();
  app.add_flag(
         "--meta-exclusive-cpu,!--no-meta-exclusive-cpu",
         options.meta_exclusive_cpu_,
         "Reserve the last selected CPU for Meta (ignored in standalone mode)")
      ->capture_default_str();
  app.add_option("--cpus", options.cpu_ids_,
                 "Logical CPU IDs, cycled over workers")
      ->delimiter(',');
  app.add_option("-i,--idle-timeout", options.idle_timeout_ms_,
                 "Idle timeout in ms (-1 = disabled)")
      ->capture_default_str();
  app.add_option("--recv-buffers-per-worker", options.recv_buffer_count_,
                 "Multishot recv buffer-ring entries per worker (0 disables)")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--busy-poll-us", options.busy_poll_us_,
                 "Busy-poll CQ and cross-core mailboxes before parking")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option(
         "--slowlog-log-slower-than", options.slowlog_log_slower_than_us_,
         "Log commands slower than this many microseconds (-1 disables)")
      ->capture_default_str()
      ->check(CLI::Range(std::int64_t{-1},
                         std::numeric_limits<std::int64_t>::max()));
  app.add_option("--slowlog-max-len", options.slowlog_max_len_,
                 "Maximum number of slow commands retained")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--lua-time-limit,--busy-reply-threshold",
                 options.lua_time_limit_ms_,
                 "Milliseconds before a Lua script enters BUSY mode")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--coroutine-frame-pool-mib",
                 options.coroutine_frame_pool_mib_,
                 "Coroutine frame arena capacity in MiB per worker")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--foreground-budget-us", options.foreground_budget_us_,
                 "Maximum worker foreground slice in microseconds")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--background-budget-us", options.background_budget_us_,
                 "Maximum worker background slice in microseconds")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option(
         "--background-warrant-percent", options.background_warrant_percent_,
         "Maximum rolling worker CPU share guaranteed to background tasks")
      ->capture_default_str()
      ->check(CLI::Range(1U, 100U));
  app.add_option("--replication-fullsync-stall-timeout-seconds",
                 options.replication_options_.fullsync_stall_timeout_seconds_,
                 "Disconnect a native FULL flow after this many seconds "
                 "without progress")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--replication-ack-stall-timeout-seconds",
                 options.replication_options_.ack_stall_timeout_seconds_,
                 "Disconnect an online native replica after this many seconds "
                 "without progress on pending ACKs")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--replication-snapshot-batch-size",
                 options.replication_options_.snapshot_batch_size_,
                 "Maximum keys processed by each full-sync scheduling round")
      ->capture_default_str()
      ->check(
          CLI::Range(std::size_t{1}, lavik::kMaxReplicationSnapshotBatchSize));

  app.add_flag(
         "--replication-backlog-backpressure,"
         "!--no-replication-backlog-backpressure",
         options.replication_options_.backlog_backpressure_,
         "Backpressure writes when retained replication history is full")
      ->capture_default_str();
  app.add_option("--replica-priority",
                 options.replication_options_.replica_priority_,
                 "Redis Sentinel replica promotion priority (0 disables)")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option(
         "--spdk-max-completions-per-poll",
         options.spdk_max_completions_per_poll_,
         "Maximum SPDK completions processed per worker poll (0 = unlimited)")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--spdk-foreground-pre-poll-us",
                 options.spdk_foreground_pre_poll_us_,
                 "Foreground worker slice before each SPDK completion poll")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--mimalloc-purge-delay-ms", options.mimalloc_purge_delay_ms_,
                 "Online mimalloc purge delay in ms, applied after recovery "
                 "(0 purges immediately, -1 disables purging)")
      ->capture_default_str()
      ->check(CLI::Range(-1L, std::numeric_limits<long>::max()));
  app.add_option("--registered-buffer-mb-per-worker", registered_buffer_mb,
                 "Registered storage buffer budget in MiB per worker")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--flush-depth", options.flush_depth_,
                 "Maximum concurrent record, transaction and indirect-key "
                 "flushes per worker")
      ->capture_default_str()
      ->check(CLI::Range(1u, std::numeric_limits<unsigned>::max()));
  app.add_option("--storage-write-buffers-per-worker",
                 options.storage_write_buffer_count_,
                 "Registered storage write buffers per worker (at least 2)")
      ->capture_default_str()
      ->check(CLI::Range(2u, std::numeric_limits<unsigned>::max()));
  app.add_option("--storage-read-buffer-kb", storage_read_buffer_kb,
                 "Preferred storage read chunk size in KiB, including 8 KiB "
                 "framing space")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--replication-publish-queue-mb-per-worker",
                 replication_publish_queue_mb,
                 "Replication publisher staging budget in MiB per worker")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--redis-export-disk-backlog-size",
                 options.replication_options_.redis_export_disk_backlog_size_,
                 "Temporary Redis export disk quota (sampled per session)")
      ->capture_default_str()
      ->transform(CLI::AsSizeValue(false))
      ->check(CLI::PositiveNumber);
  app.add_option("--repl-backlog-size",
                 options.replication_options_.backlog_size_bytes_,
                 "Global lazy in-memory replication backlog quota")
      ->capture_default_str()
      ->transform(CLI::AsSizeValue(false))
      ->check(CLI::PositiveNumber);
  app.add_option("--max-memory,--maxmemory", options.max_memory_bytes_,
                 "Maximum process memory (0 uses 80% of memory capacity)")
      ->capture_default_str()
      ->transform(CLI::AsSizeValue(false));
  app.add_option("--maxmemory-clients", maxmemory_clients,
                 "Ordinary client request-buffer limit (bytes or percentage)")
      ->capture_default_str();
  app.add_option("--resp-buffer-cache-limit", resp_buffer_cache_limit,
                 "Retained RESP argument buffer cap (bytes or percent of "
                 "max-memory, 0 disables reuse)")
      ->capture_default_str();
  app.add_option("--client-query-buffer-limit", client_query_buffer_limit,
                 "Per-connection request-buffer hard limit")
      ->capture_default_str();
  auto& objects = options.object_store_;
  app.add_flag(
      "--object-restore-local", objects.restore_local,
      "Restore CURRENT to matching data files or block devices and exit");
  app.add_flag("--object-restore-and-publish", objects.restore_and_publish,
               "Restore CURRENT to the target layout, publish the new "
               "generation and exit");
  app.add_option_function<std::string>(
      "--object-store",
      [&objects](const std::string& value) {
        auto provider = lavik::ParseArchiveProvider(value);
        if (!provider.ok())
          throw CLI::ValidationError("--object-store",
                                     std::string(provider.status().message()));
        objects.provider = *provider;
      },
      "Remote block provider (off, s3, azure)");
  app.add_option("--object-endpoint", objects.endpoint,
                 "Object service HTTP(S) origin");
  app.add_option("--object-container", objects.container,
                 "Dedicated database bucket or container");
  app.add_option("--object-region", objects.region, "S3 signing region");
  app.add_option("--object-ca-file", objects.ca_file,
                 "Object service CA bundle");
  app.add_option("--object-device-weights", objects.weights,
                 "Device ID to weight list, e.g. 0=3,1=1,2=1");
  app.add_flag("--object-azure-path-style", objects.azure_path_style,
               "Address an Azure emulator by account path");
  app.add_option("--flush-max-ms", options.flush_max_ms_,
                 "Maximum age of a partial write block before flush")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--unflushed-write-max-ms", options.unflushed_write_max_ms_,
                 "Let writes wait while the oldest unflushed write of the "
                 "worker is older than this (0 disables)")
      ->capture_default_str();
  app.add_option("--flush-size-kb", flush_size_kb,
                 "Dirty-byte flush trigger and defrag record-read chunk size "
                 "in KiB (does not delay "
                 "timer or durability flushes)")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--max-flush-write-kb", max_flush_write_kb,
                 "Maximum data write per block or extent submission in KiB "
                 "(must meet direct-I/O alignment)")
      ->capture_default_str()
      ->check(CLI::Range(1u, static_cast<unsigned>(
                                 lavik::storage::kStorageBlockBytes / 1024)));
  auto& expiration = options.active_expiration_;
  app.add_option("--active-expiration-interval-ms", expiration.interval_ms_,
                 "Sleep before each active-expiration cycle of a worker")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--active-expiration-map-steps-per-cycle",
                 expiration.map_steps_per_cycle_,
                 "Maximum expiration scan steps per cycle")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--active-expiration-deletes-per-cycle",
                 expiration.deletes_per_cycle_,
                 "Maximum expired keys deleted per cycle")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--active-expiration-index-maintenance-steps-per-cycle",
                 expiration.index_maintenance_steps_per_cycle_,
                 "Maximum index-maintenance steps per cycle")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--active-expiration-max-backlog-factor",
                 expiration.max_backlog_factor_,
                 "Highest multiple of the scan and deletion budgets while "
                 "expired keys wait (1 keeps them fixed)")
      ->capture_default_str()
      ->check(CLI::PositiveNumber);
  app.add_option("--tomb-raider-interval-ms", options.tomb_raider_interval_ms_,
                 "Interval between tombstone-reclaim disk sweeps (0 disables)")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--tomb-raider-sleep-ms", options.tomb_raider_sleep_ms_,
                 "Pause after each block the tombstone sweep reads")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--defrag-max-active-per-device",
                 options.defrag_max_active_per_device_,
                 "Maximum concurrent block relocations per storage device")
      ->capture_default_str()
      ->check(CLI::Range(1U, 8U));
  app.add_option("--defrag-sleep-ms", options.defrag_sleep_ms_,
                 "Asynchronous cooldown after each relocated block")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_option("--defrag-record-sleep-us", options.defrag_record_sleep_us_,
                 "Asynchronous pause after each record examined by defrag")
      ->capture_default_str()
      ->check(CLI::NonNegativeNumber);
  app.add_flag("--defrag-paused", options.defrag_paused_,
               "Queue defrag candidates without running relocation jobs");
  app.add_flag("--shutdown-checkpoint,!--no-shutdown-checkpoint",
               options.shutdown_checkpoint_,
               "Write an index checkpoint during clean shutdown");
  app.add_option(
         "--data-file", options.data_files_,
         "Existing data file or block device; repeat for multiple paths")
      ->capture_default_str();
  app.add_option("--rdb-dir", options.rdb_dir_,
                 "Filesystem directory for Redis-compatible RDB backups")
      ->capture_default_str();
  app.add_option("--rdb-read-concurrency", options.rdb_read_concurrency_,
                 "Maximum concurrent small String reads per worker during "
                 "SAVE/BGSAVE (1-32, values above 1 enable batching)")
      ->capture_default_str();
  app.add_option("--dbfilename", options.dbfilename_,
                 "Filename written by SAVE/BGSAVE inside --rdb-dir")
      ->capture_default_str();
  app.add_option("--load-rdb", options.load_rdb_file_,
                 "Import a complete Redis RDB into an empty dataset before "
                 "opening listeners");
  app.add_flag("--load-rdb-replace", options.load_rdb_replace_,
               "Erase all configured data files before importing --load-rdb");
  try {
    app.parse(argc, argv);
  } catch (const CLI::ParseError& e) {
    return app.exit(e);
  }
  if (!config_file.empty() && config_file != options.config_file_) {
    std::cerr << "Configuration error: the configuration file must be the "
                 "first argument\n";
    return 2;
  }
  if (!redis_replicaof_cli.empty()) {
    const absl::Status configured = lavik::ApplyRedisConfigDirective(
        {"redis-replicaof", redis_replicaof_cli[0], redis_replicaof_cli[1]},
        &options);
    if (!configured.ok()) {
      std::cerr << "Configuration error: " << configured.message() << '\n';
      return 2;
    }
  }
  auto parsed_client_limit = lavik::ParseClientBufferLimit(maxmemory_clients);
  if (!parsed_client_limit.ok()) {
    std::cerr << "Configuration error: "
              << parsed_client_limit.status().message() << '\n';
    return 2;
  }
  options.maxmemory_clients_ = *parsed_client_limit;
  auto parsed_cache_limit =
      lavik::ParseClientBufferLimit(resp_buffer_cache_limit);
  if (!parsed_cache_limit.ok()) {
    std::cerr << "Invalid --resp-buffer-cache-limit: "
              << parsed_cache_limit.status().message() << '\n';
    return 2;
  }
  options.resp_buffer_cache_limit_ = *parsed_cache_limit;
  auto parsed_query_buffer_limit =
      lavik::ParseClientQueryBufferLimit(client_query_buffer_limit);
  if (!parsed_query_buffer_limit.ok()) {
    std::cerr << "Configuration error: "
              << parsed_query_buffer_limit.status().message() << '\n';
    return 2;
  }
  options.client_query_buffer_limit_bytes_ = *parsed_query_buffer_limit;
  const absl::Status resolved = lavik::ResolveAutomaticShardCount(&options);
  if (!resolved.ok()) {
    std::cerr << "Configuration error: " << resolved.message() << '\n';
    return 2;
  }
  const absl::Status validated = lavik::ValidateServerOptions(options);
  if (!validated.ok()) {
    std::cerr << "Configuration error: " << validated.message() << '\n';
    return 2;
  }

  constexpr std::size_t kMiB = 1024 * 1024;
  constexpr std::size_t kKiB = 1024;
  if (static_cast<std::size_t>(registered_buffer_mb) >
          std::numeric_limits<std::size_t>::max() / kMiB ||
      static_cast<std::size_t>(replication_publish_queue_mb) >
          std::numeric_limits<std::size_t>::max() / kMiB ||
      static_cast<std::size_t>(storage_read_buffer_kb) >
          std::numeric_limits<std::size_t>::max() / kKiB ||
      static_cast<std::size_t>(flush_size_kb) >
          std::numeric_limits<std::size_t>::max() / kKiB) {
    return 2;
  }
  options.registered_buffer_bytes_ =
      static_cast<std::size_t>(registered_buffer_mb) * kMiB;
  options.replication_publish_queue_bytes_ =
      static_cast<std::size_t>(replication_publish_queue_mb) * kMiB;
  options.storage_read_buffer_bytes_ =
      static_cast<std::size_t>(storage_read_buffer_kb) * kKiB;
  options.flush_size_bytes_ = static_cast<std::size_t>(flush_size_kb) * kKiB;
  options.max_flush_write_bytes_ =
      static_cast<std::size_t>(max_flush_write_kb) * kKiB;
  const absl::Status logging_status =
      lavik::InitializeLogging(options.logging_);
  if (!logging_status.ok()) {
    std::cerr << "Logging error: " << logging_status.message() << '\n';
    return 1;
  }
  const int exit_code = lavik::RunServer(std::move(options));
  lavik::ShutdownLogging();
  return exit_code;
}
