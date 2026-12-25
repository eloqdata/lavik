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
#include "lavik/storage/storage_io.h"

#include <span>

#include "bycorf/runtime/worker.h"

namespace lavik::storage {

bool RefusedIoRetry::Pause(bycorf::Worker& worker, bycorf::IoCompletion* tag) {
  // The kernel reads the pause at submission, which can be later than this
  // call. The table outlives every ring.
  if (pauses_ == kRefusedIoPauses.size() ||
      !worker.SubmitTimeout(kRefusedIoPauses[pauses_], tag).ok())
    return false;
  ++pauses_;
  paused_ = true;
  return true;
}

absl::Status SubmitStorageRead(bycorf::Worker& worker, bycorf::FixedFile file,
                               const bycorf::FixedBuffer& buffer,
                               bool registered, std::uint64_t offset,
                               bycorf::IoCompletion* tag) {
  return registered
             ? worker.SubmitReadFixed(file, buffer, offset, tag)
             : worker.SubmitRead(file, std::span(buffer.data_, buffer.size_),
                                 offset, tag);
}

absl::Status StorageIoAwaitable::Submit() {
  if (kind_ == StorageIoKind::kRead)
    return SubmitStorageRead(worker_, file_, buffer_, registered_, offset_,
                             this);
  return registered_ ? worker_.SubmitWriteFixed(file_, buffer_, offset_, this)
                     : worker_.SubmitWrite(file_,
                                           std::span<const std::byte>(
                                               buffer_.data_, buffer_.size_),
                                           offset_, this);
}

void StorageIoAwaitable::Complete(bycorf::Worker& worker, int result,
                                  unsigned flags) {
  if (retry_.Handle(worker, result, kind_, this, [this] { return Submit(); }))
    return;
  OneShotIoAwaitable::Complete(worker, result, flags);
}

absl::StatusOr<std::size_t> StorageIoAwaitable::await_resume() {
  const bool write = kind_ == StorageIoKind::kWrite;
  const auto result =
      write ? Resume(registered_ ? "fixed-buffer write failed" : "write failed")
            : Resume(registered_ ? "fixed-buffer read failed" : "read failed");
  if (!result.ok()) return result.status();
  const auto bytes = static_cast<std::size_t>(*result);
  if (write)
    worker_.RecordStorageWriteCompletion(bytes);
  else
    worker_.RecordStorageReadCompletion(bytes);
  return bytes;
}

}  // namespace lavik::storage
