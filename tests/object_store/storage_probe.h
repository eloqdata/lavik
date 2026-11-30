/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <charconv>
#include <iostream>

#include "absl/strings/str_cat.h"
#include "bycorf/io/storage.h"
#include "bycorf/net/server.h"
#include "bycorf/runtime/sync.h"
#include "lavik/metrics.h"
#include "lavik/object_store/azure_blob_client.h"
#include "lavik/object_store/record_block_objects.h"
#include "lavik/object_store/s3_client.h"
#include "lavik/storage/engine.h"
#include "lavik/tx/tx_shard.h"

namespace block_probe {
using namespace lavik;
using namespace storage;
using namespace object_store;
using bycorf::Task;
using bycorf::Worker;
using Work = std::function<Task<absl::Status>(StorageEngine&, Worker&)>;

class StorageRun final : public bycorf::Service {
 public:
  StorageRun(StorageEngine& storage, const Work& work, unsigned workers)
      : storage_(storage),
        work_(work),
        initialized_(workers),
        ready_(workers),
        done_(workers) {}
  void Prepare(unsigned) override {}
  void Stop() noexcept override {}
  Task<absl::Status> Run(Worker& worker, bycorf::ServiceContext) override {
    BindMemoryAccountingShard(worker.id());
    tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    initialized_[worker.id()] = co_await storage_.InitializeWorker(worker);
    co_await ready_.Wait(worker);
    if (worker.id() == 0) {
      result_ = absl::OkStatus();
      for (const auto& status : initialized_) {
        if (!status.ok()) result_ = status;
      }
      if (result_.ok()) result_ = co_await work_(storage_, worker);
    }
    co_await done_.Wait(worker);
    worker.RequestStop();
    co_return absl::OkStatus();
  }
  void FinalizeWorker(Worker& worker) noexcept override {
    storage_.FinalizeWorker(worker);
  }
  absl::Status result_ = absl::UnknownError("worker did not run");

 private:
  StorageEngine& storage_;
  const Work& work_;
  std::vector<absl::Status> initialized_;
  bycorf::CoroutineBarrier ready_, done_;
};

inline Task<absl::Status> WaitForFlush(StorageEngine& storage, Worker& worker) {
  for (;;) {
    auto stats = co_await storage.DurabilityStats();
    if (stats.failed_) co_return absl::InternalError("storage flush failed");
    if (!stats.pending()) co_return absl::OkStatus();
    auto wait = co_await bycorf::SleepFor(worker, std::chrono::milliseconds(1));
    if (!wait.ok()) co_return wait;
  }
}

inline StorageEngineOptions Options(const std::string& path) {
  StorageEngineOptions options;
  options.data_files_ = {path};
  options.database_count_ = 1;
  options.defrag_paused_ = true;
  options.record_crc_ = true;
  options.flush_max_ms_ = 5;
  options.buffers_.storage_write_buffer_count_ = 2;
  return options;
}
inline absl::Status RunStorage(StorageEngineOptions options, const Work& work,
                               unsigned workers = 1) {
  StorageEngine storage(std::move(options));
  auto status = storage.Prepare(workers);
  if (!status.ok()) return status;
  StorageRun service(storage, work, workers);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = workers;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  status = server.Start(runtime);
  if (!status.ok()) return status;
  server.WaitUntilStopped();
  return service.result_;
}

template <typename Exercise>
int ProbeMain(char** argv, unsigned workers, Exercise exercise) {
  std::string_view provider(argv[1]), port(argv[2]);
  net::HttpEndpoint endpoint{.address_ = "127.0.0.1"};
  auto [end, ec] = std::from_chars(port.begin(), port.end(), endpoint.port_);
  if (ec != std::errc{} || end != port.end() || !endpoint.port_) return 2;
  std::string container, account, secret;
  for (auto* field : {&container, &account, &secret})
    if (!std::getline(std::cin, *field) || field->empty()) return 2;
  InitWorkerMetrics(workers);
  tx::TxRuntime::Create(workers);
  auto status = InitMemoryLimit(1024ULL * 1024 * 1024, workers);
  if (!status.ok()) return 1;
  if (provider == "azure") {
    auto client = AzureBlobClient::Create(endpoint, account, container, secret,
                                          AzureAccountAddressing::kPath);
    status = client.ok() ? exercise(*client) : client.status();
  } else if (provider == "s3") {
    S3Client client(endpoint, "us-east-1", container, {account, secret});
    status = exercise(client);
  } else
    return 2;
  if (!status.ok()) std::cerr << status << '\n';
  return status.ok() ? 0 : 1;
}
}  // namespace block_probe
