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
// grants a read lease only if no writable open file description exists, so `fd`
// must be open for reading only.
Writers FindWriter(int fd) {
  // A writer that appears before the lease ends would raise SIGIO, which is
  // fatal by default. SIGURG is not.
  ::fcntl(fd, F_SETSIG, SIGURG);
  if (::fcntl(fd, F_SETLEASE, F_RDLCK) == 0) {
    ::fcntl(fd, F_SETLEASE, F_UNLCK);
    return Writers::kNone;
  }
  // Any other error means that this file or user cannot have a lease.
  return errno == EAGAIN ? Writers::kSome : Writers::kUnknown;
}

// The same for a block device, which has no leases. Only its exclusive owner
// may ask: every write in flight is then left from the previous owner. The
// counters leave out a request that still waits in the I/O scheduler.
Writers FindWritesInFlight(dev_t device) {
  const std::string sysfs =
      absl::StrCat("/sys/dev/block/", major(device), ":", minor(device));
  std::ifstream counters(sysfs + "/inflight");
  unsigned reads = 0, writes = 0;
  if (!(counters >> reads >> writes)) return Writers::kUnknown;
  if (writes != 0) return Writers::kSome;
  // Without I/O accounting the counters can stay at zero. A partition has the
  // queue of its disk, which is the parent directory.
  for (const char* queue : {"/queue/iostats", "/../queue/iostats"}) {
    unsigned enabled = 0;
    if (std::ifstream(sysfs + queue) >> enabled)
      return enabled != 0 ? Writers::kNone : Writers::kUnknown;
  }
  return Writers::kUnknown;
}

// One attempt to open and lock a path. Returns -1 with errno EWOULDBLOCK or
// EBUSY while another owner holds it.
int TryLock(const std::string& path, const struct stat& info) {
  const bool block_device = S_ISBLK(info.st_mode);
  // Device nodes in different mount namespaces are different inodes, which
  // flock cannot relate. O_EXCL claims the device itself, also against a mount.
  // A regular file is open for reading only, because our own writable
  // descriptor would refuse the lease. Without O_NONBLOCK, this open waits up
  // to 45 s for a program with a write lease to give it up.
  int fd = ::open(
      path.c_str(),
      O_CLOEXEC | (block_device ? O_RDWR | O_EXCL : O_RDONLY | O_NONBLOCK));
  if (fd < 0) return -1;
  int lock_error = ::flock(fd, LOCK_EX | LOCK_NB) == 0 ? 0 : errno;
  bool can_lease = !block_device;
  if (lock_error == EBADF) {
    // NFS gives an exclusive lock only to a writable descriptor.
    can_lease = false;
    ::close(fd);
    fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return -1;
    lock_error = ::flock(fd, LOCK_EX | LOCK_NB) == 0 ? 0 : errno;
  }
  const bool unsupported =
      lock_error == EOPNOTSUPP || lock_error == ENOSYS || lock_error == ENOLCK;
  if (lock_error == 0 || unsupported) {
    // Look for writers only with the lock held. Otherwise another owner could
    // start and be killed between the two steps, and leave a write behind. A
    // program that takes no lock and opens the file after this is not noticed.
    const Writers writers = block_device ? FindWritesInFlight(info.st_rdev)
                            : can_lease  ? FindWriter(fd)
                                         : Writers::kUnknown;
    if (writers != Writers::kSome) {
      if (unsupported) {
        spdlog::warn(
            "cannot lock data file {} ({}); make sure that no other process "
            "uses it",
            path, std::strerror(lock_error));
      }
      if (writers == Writers::kUnknown) {
        spdlog::warn(
            "cannot check whether a killed process still has writes to data "
            "file {} in flight",
            path);
      }
      return fd;
    }
    lock_error = EBUSY;
  }
  ::close(fd);
  errno = lock_error;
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
