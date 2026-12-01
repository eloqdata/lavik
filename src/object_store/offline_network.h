/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <future>

#include "absl/status/status.h"
#include "bycorf/runtime/runtime.h"

namespace lavik::object_store {

// The provisioning thread performs raw-device I/O and waits for one network
// task at a time. Only the dedicated Bycorf worker touches network streams.
class OfflineNetwork {
 public:
  absl::Status Start();
  ~OfflineNetwork();

  template <typename T>
  T Run(bycorf::Task<T> task) {
    std::promise<T> result;
    auto future = result.get_future();
    auto complete = Complete(std::move(task), std::move(result));
    if (!executor_.Notify([job = std::move(complete)]() mutable noexcept {
          bycorf::ThisWorker().self_->Spawn(std::move(job));
        }))
      return absl::UnavailableError("offline network worker stopped");
    return future.get();
  }

 private:
  template <typename T>
  static bycorf::Task<absl::Status> Complete(bycorf::Task<T> job,
                                             std::promise<T> result) {
    try {
      result.set_value(co_await std::move(job));
    } catch (...) {
      result.set_exception(std::current_exception());
    }
    co_return absl::OkStatus();
  }
  bycorf::Runtime runtime_;
  bycorf::ForeignExecutor executor_;
};
}  // namespace lavik::object_store
