/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "offline_network.h"
namespace lavik::object_store {
absl::Status OfflineNetwork::Start() {
  auto initialized = std::make_shared<std::promise<absl::Status>>();
  auto ready = initialized->get_future();
  runtime_.Start(
      1,
      [initialized](unsigned, bycorf::Worker& worker) {
        bycorf::WorkerOptions options;
        options.recv_buffer_count_ = 0;
        auto status = worker.Init(options);
        initialized->set_value(status);
        if (!status.ok()) return 1;
        worker.Run();
        worker.Shutdown();
        worker.DestroyDetachedTasks();
        return 0;
      },
      false);
  if (runtime_.stopped() &&
      ready.wait_for(std::chrono::seconds(0)) != std::future_status::ready)
    return absl::UnavailableError("offline network worker did not start");
  auto status = ready.get();
  if (status.ok()) executor_ = runtime_.GetForeignExecutor(0);
  return status;
}
OfflineNetwork::~OfflineNetwork() {
  if (executor_.valid()) executor_.WaitUntilIdle();
  if (runtime_.started()) {
    runtime_.RequestStop();
    runtime_.WaitUntilStopped();
  }
}
}  // namespace lavik::object_store
