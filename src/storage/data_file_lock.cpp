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

#include "lavik/storage/data_file_lock.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <fstream>
#include <thread>
#include <utility>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "bycorf/io/spdk_storage.h"
#include "spdlog/spdlog.h"

namespace lavik::storage {
namespace {

constexpr std::chrono::milliseconds kRetryInterval{10};

enum class Writers { kNone, kSome, kUnknown };

// Whether anything can still write to a regular file. This includes a request
// that a killed process left in the kernel, which holds no lock. The kernel
// grants a read lease only if no writable open file description exists.
Writers FindWriter(const std::string& path) {
  // Without O_NONBLOCK, the open waits up to 45 s for a program with a write
  // lease to give it up.
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
  // The open in TryLock() reports any other error.
  if (fd < 0) return errno == EWOULDBLOCK ? Writers::kSome : Writers::kNone;
  // A writer that appears before close() ends the lease would raise SIGIO,
  // which is fatal by default. SIGURG is not.
  ::fcntl(fd, F_SETSIG, SIGURG);
  // Any other error means that this file or user cannot have a lease.
  const Writers writers = ::fcntl(fd, F_SETLEASE, F_RDLCK) == 0 ? Writers::kNone
                          : errno == EAGAIN ? Writers::kSome
                                            : Writers::kUnknown;
  ::close(fd);
  return writers;
}

// The same for a block device, which has no leases. Only its exclusive owner
// may ask: every write in flight is then left from the previous owner.
Writers FindWritesInFlight(dev_t device) {
  std::ifstream counters(absl::StrCat("/sys/dev/block/", major(device), ":",
                                      minor(device), "/inflight"));
  unsigned reads = 0, writes = 0;
  if (!(counters >> reads >> writes)) return Writers::kUnknown;
  return writes != 0 ? Writers::kSome : Writers::kNone;
}

// One attempt to open and lock a path. Returns -1 with errno EWOULDBLOCK or
// EBUSY while another owner holds it.
int TryLock(const std::string& path, const struct stat& info) {
  const bool block_device = S_ISBLK(info.st_mode);
  // Look before opening the file for writing, which would refuse the lease. An
  // owner that starts after this takes the lock before it writes. A program
  // that takes no lock and opens the file after this is not noticed.
  Writers writers = Writers::kNone;
  if (!block_device && (writers = FindWriter(path)) == Writers::kSome) {
    errno = EBUSY;
    return -1;
  }
  // Device nodes in different mount namespaces are different inodes, which
  // flock cannot relate. O_EXCL claims the device itself, also against a mount.
  const int fd = ::open(
      path.c_str(), O_RDWR | O_CLOEXEC | (block_device ? O_EXCL : O_NONBLOCK));
  if (fd < 0) return -1;
  if (::flock(fd, LOCK_EX | LOCK_NB) == 0) {
    if (block_device) writers = FindWritesInFlight(info.st_rdev);
    if (writers == Writers::kUnknown) {
      spdlog::warn(
          "cannot check whether a killed process still has writes to data file "
          "{} in flight",
          path);
    }
    if (writers != Writers::kSome) return fd;
    errno = EBUSY;
  }
  if (errno == EOPNOTSUPP || errno == ENOSYS || errno == ENOLCK) {
    spdlog::warn(
        "cannot lock data file {} ({}); make sure that no other process uses "
        "it",
        path, std::strerror(errno));
    return fd;
  }
  const int error = errno;
  ::close(fd);
  errno = error;
  return -1;
}

}  // namespace

absl::StatusOr<std::shared_ptr<const DataFileLocks>> DataFileLocks::Acquire(
    const std::vector<std::string>& paths, std::chrono::milliseconds wait) {
  std::shared_ptr<DataFileLocks> locks(new DataFileLocks);
  locks->fds_.reserve(paths.size());
  // A second path to a file would wait for our own lock.
  std::vector<std::pair<dev_t, ino_t>> seen;
  const auto start = std::chrono::steady_clock::now();
  for (const std::string& path : paths) {
    if (bycorf::IsSpdkStoragePath(path)) {
      locks->fds_.push_back(-1);
      continue;
    }
    struct stat info{};
    if (::stat(path.c_str(), &info) != 0)
      return absl::ErrnoToStatus(errno, "stat data file failed: " + path);
    const std::pair<dev_t, ino_t> identity =
        S_ISBLK(info.st_mode)
            ? std::pair<dev_t, ino_t>{info.st_rdev, 0}
            : std::pair<dev_t, ino_t>{info.st_dev, info.st_ino};
    if (std::ranges::contains(seen, identity)) {
      return absl::FailedPreconditionError(
          "data file is configured more than once: " + path);
    }
    seen.push_back(identity);

    bool waited = false;
    int fd = -1;
    while ((fd = TryLock(path, info)) < 0) {
      if (errno != EWOULDBLOCK && errno != EBUSY && errno != EINTR)
        return absl::ErrnoToStatus(errno, "open data file failed: " + path);
      if (std::chrono::steady_clock::now() - start >= wait) {
        return absl::FailedPreconditionError(absl::StrCat(
            "data file is in use by another process or mount: ", path,
            " (waited ", wait.count(), " ms)"));
      }
      if (!waited) {
        spdlog::warn(
            "data file {} is in use; waiting up to {} ms for its previous "
            "owner to finish",
            path, wait.count());
        waited = true;
      }
      std::this_thread::sleep_for(kRetryInterval);
    }
    if (waited) {
      spdlog::info("data file {} is free after {} ms", path,
                   std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - start)
                       .count());
    }
    locks->fds_.push_back(fd);
  }
  return locks;
}

DataFileLocks::~DataFileLocks() {
  for (const int fd : fds_) {
    if (fd >= 0) ::close(fd);
  }
}

}  // namespace lavik::storage
