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

#include "../impl.h"

namespace lavik::storage {

Task<absl::Status> StorageEngine::Impl::ResolveRecoveryTxids(
    WorkerStore& scanner, std::span<RecoveryLiveReference> roots) {
  // Index order scatters a batch across blocks. Group in place and read
  // just the aligned range covering the winning headers in each block.
  // Recovery has already checked their commit decisions and cannot recycle
  // any of these allocations until all owners finish accounting.
  std::sort(roots.begin(), roots.end(), [](const auto& a, const auto& b) {
    if (a.block_id_ != b.block_id_) return a.block_id_ < b.block_id_;
    return a.tagged_record_offset_ < b.tagged_record_offset_;
  });
  while (!roots.empty()) {
    const auto block_id = roots.front().block_id_;
    const auto next = std::find_if(
        roots.begin(), roots.end(),
        [block_id](const auto& ref) { return ref.block_id_ != block_id; });
    const auto block = std::span(roots.begin(), next);
    const std::size_t first = block.front().tagged_record_offset_;
    const std::size_t start = first - first % kDirectIoAlignment;
    const auto& last = block.back();
    const auto end =
        AlignDirect(last.tagged_record_offset_ +
                    std::min<std::size_t>(last.bytes_, kMaxRecordHeaderBytes));
    auto read =
        co_await ReadRecoveryHeaders(scanner, block_id, start, end - start);
    if (!read.ok()) co_return read.status();
    for (auto& ref : block) {
      RecordHeader header{};
      std::string_view key;
      if (!DecodeRecordHeader(read->subspan(ref.tagged_record_offset_ - start),
                              &header, &key) ||
          header.txid_ == 0 || header.kind_ == RecordKind::kTxCommit ||
          header.auxiliary_group_ ||
          header.allocation_epoch_ != ref.allocation_epoch_ ||
          header.total_disk_bytes_ != ref.bytes_)
        co_return absl::DataLossError(
            "winner changed during recovery transaction ID read");
      ref.txid_ = header.txid_;
    }
    roots = roots.subspan(block.size());
  }
  co_return absl::OkStatus();
}

Task<absl::Status> StorageEngine::Impl::ApplyRecoveryLiveReferenceBatches(
    WorkerStore& store,
    std::vector<std::vector<RecoveryLiveReference>>* batches) {
  for (unsigned owner = 0; owner < worker_count_; ++owner) {
    std::vector<RecoveryLiveReference>& pending = batches->at(owner);
    if (pending.empty()) {
      continue;
    }
    std::vector<RecoveryLiveReference> references;
    std::swap(references, pending);
    // Only cold-scan roots need a lookup. Reachable children already carry
    // both their transaction and nested batch decisions.
    const auto tagged = std::partition(
        references.begin(), references.end(),
        [](const auto& ref) { return ref.tagged_record_offset_ == 0; });
    if (tagged != references.end()) {
      auto resolved = co_await ResolveRecoveryTxids(
          store, std::span(tagged, references.end()));
      if (!resolved.ok()) co_return resolved;
    }
    // Every extent was routed through BlockOwner, and the accounting
    // barrier prevents reuse. Validate only referenced headers, sharing a
    // single aligned read across all references to a block in this batch.
    const auto extents =
        std::partition(references.begin(), tagged,
                       [](const auto& ref) { return !ref.extent_; });
    std::sort(extents, tagged, [](const auto& a, const auto& b) {
      return a.block_id_ < b.block_id_;
    });
    BlockHeader header{};
    for (auto it = extents; it != tagged; ++it) {
      if (it == extents || it->block_id_ != (it - 1)->block_id_) {
        auto read = co_await ReadRecoveryHeaders(store, it->block_id_, 0,
                                                 kBlockHeaderBytes);
        if (!read.ok()) co_return read.status();
        if (!DecodeBlockHeaderPages(read->first<kBlockHeaderBytes>(), &header))
          co_return absl::DataLossError("invalid live extent header");
      }
      if (header.kind_ != BlockKind::kPayloadExtent ||
          header.allocation_epoch_ != it->allocation_epoch_ ||
          header.extent_payload_bytes_ != it->extent_payload_bytes_ ||
          header.extent_index_ != it->extent_index_ ||
          header.extent_payload_checksum_ != it->extent_payload_checksum_)
        co_return absl::DataLossError(
            "live extent header does not match manifest");
    }
    auto apply_live = [this, owner,
                       references = std::move(references)]() mutable {
      WorkerStore& owner_store = *stores_[owner];
      for (const RecoveryLiveReference& reference : references) {
        BlockState* state = FindBlockState(owner_store, reference.block_id_);
        if (state == nullptr || !state->allocated_ ||
            state->allocation_epoch_ != reference.allocation_epoch_) {
          return absl::Status(absl::StatusCode::kInternal,
                              "recovery live reference has no owning block");
        }
        if (reference.extent_) {
          if (state->kind_ != BlockKind::kPayloadExtent ||
              reference.extent_payload_bytes_ == 0 ||
              state->committed_bytes_ !=
                  kBlockHeaderBytes + reference.extent_payload_bytes_) {
            return absl::Status(absl::StatusCode::kInternal,
                                "live extent header does not match manifest");
          }
        }
        if (reference.replace_live_bytes_) {
          if (reference.txid_ != 0 || state->live_bytes_ != 0) {
            return absl::Status(
                absl::StatusCode::kInternal,
                "checkpoint accounting repeats an initialized block");
          }
          state->live_bytes_ = reference.bytes_;
        } else {
          state->live_bytes_ += reference.bytes_;
        }
        if (reference.txid_ != 0) {
          if (!owner_store.tx_blocks_.contains(reference.block_id_))
            return absl::InternalError("live transaction block is untracked");
          NoteTxRecordLocal(owner_store, reference.block_id_,
                            reference.allocation_epoch_, reference.txid_,
                            reference.bytes_, false, nullptr, 0,
                            reference.batch_txid_);
        }
      }
      return absl::OkStatus();
    };
    // if/else, not ?:, to keep the co_await out of a conditional expression
    // (GCC coroutine frame-slot aliasing).
    absl::Status applied = absl::OkStatus();
    if (owner == store.worker_->id()) {
      applied = apply_live();
    } else {
      applied = co_await bycorf::SubmitTo(owner, std::move(apply_live));
    }
    if (!applied.ok()) {
      co_return applied;
    }
  }
  co_return absl::OkStatus();
}

}  // namespace lavik::storage
