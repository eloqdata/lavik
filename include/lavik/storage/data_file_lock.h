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

#ifndef LAVIK_STORAGE_DATA_FILE_LOCK_H_
#define LAVIK_STORAGE_DATA_FILE_LOCK_H_

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "absl/status/statusor.h"

namespace lavik::storage {

// Exclusive ownership of a storage set, taken before its metadata is read.
//
// The kernel completes io_uring writes after a killed process has been reaped
// and has lost its locks. A successor could then read metadata that one of
// those writes replaces. Acquire() therefore also waits until no open file
// description can write to a regular file, and until a block device has no
// write in flight. A filesystem without leases has the lock only.
class DataFileLocks {
 public:
  // Locks every path, waiting up to `wait` in total for the previous owner.
  // SPDK paths are skipped: the controller itself is dedicated to one process.
  static absl::StatusOr<std::shared_ptr<const DataFileLocks>> Acquire(
      const std::vector<std::string>& paths, std::chrono::milliseconds wait);

  DataFileLocks(const DataFileLocks&) = delete;
  DataFileLocks& operator=(const DataFileLocks&) = delete;
  ~DataFileLocks();

 private:
  DataFileLocks() = default;

  std::vector<int> fds_;
};

}  // namespace lavik::storage

#endif  // LAVIK_STORAGE_DATA_FILE_LOCK_H_
