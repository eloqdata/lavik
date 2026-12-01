/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <chrono>

#include "bycorf/runtime/cross_core.h"
#include "storage_probe.h"

namespace {
using namespace block_probe;

enum class Scenario {
  kCommitted,
  kParticipantFailure,
  kDecisionFailure,
  kDecisionAckLost
};

Task<absl::Status> SetParticipant(StorageEngine& storage,
                                  const std::string& key,
                                  TxShardWrites& receipt) {
  auto digest = ComputeDigest(key);
  auto lock = co_await tx::CurrentTxShard().AcquireKey(
      0, tx::FingerprintOf(digest), tx::LockMode::kExclusive);
  auto result = co_await storage.SetLocked(0, key, digest, "1", {}, &receipt);
  if (!result.ok()) co_return result.status();
  co_return co_await storage.FinishTxLocal(receipt);
}

template <typename Client>
absl::Status Exercise(const Client& client, const std::string& source,
                      const std::string& target, Scenario scenario) {
  auto generation = GenerationId::Random();
  if (!generation.ok()) return generation.status();
  // Each worker owns one record and one transaction stream in this scenario.
  std::array<std::optional<RecordBlockObjects<Client>>, 4> writers;
  auto stream = [&](unsigned index, std::uint64_t block_id) -> auto& {
    if (!writers[index]) writers[index].emplace(client, *generation, block_id);
    return *writers[index];
  };
  std::array<std::string, 2> keys;
  std::array<std::optional<RecordBlockImage>, 4> images;
  std::atomic<unsigned> participant_acks{0}, decisions{0};
  std::atomic<bool> injected{false};

  auto options = Options(source);
  options.tx_cleaner_cooldown_ms_ = 0;
  options.record_block_flush_ = [&](RecordBlockFlush flush) {
    return stream(bycorf::ThisWorker().id_, flush.source_block_id_)
        .Upload(flush);
  };
  options.transaction_block_flush_ =
      [&](RecordBlockFlush flush) -> Task<absl::Status> {
    const auto owner = bycorf::ThisWorker().id_;
    auto& writer = stream(2 + owner, flush.source_block_id_);
    RecordHeader first;
    std::string_view key;
    if (!DecodeRecordHeader(flush.data_, &first, &key) || !first.txid_)
      co_return absl::DataLossError("invalid test transaction fragment");
    const bool decision = first.kind_ == RecordKind::kTxCommit;
    if (decision) {
      ++decisions;
      if (participant_acks.load() != 3)
        co_return absl::DataLossError(
            "decision reached publisher ahead of both participants");
      if (scenario == Scenario::kDecisionFailure) {
        injected = true;
        co_return absl::UnavailableError(
            "injected decision publication failure");
      }
    } else if (owner == 1 && scenario == Scenario::kParticipantFailure) {
      // Leave exactly one acknowledged participant on the remote service.
      const auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(10);
      while (!(participant_acks.load() & 1)) {
        if (std::chrono::steady_clock::now() >= deadline)
          co_return absl::DeadlineExceededError(
              "timed out waiting for owner 0's participant upload");
        auto wait = co_await bycorf::SleepFor(*bycorf::ThisWorker().self_,
                                              std::chrono::milliseconds(1));
        if (!wait.ok()) co_return wait;
      }
      injected = true;
      co_return absl::UnavailableError(
          "injected participant publication failure");
    }
    auto status = co_await writer.Upload(flush);
    if (status.ok() && decision && scenario == Scenario::kDecisionAckLost) {
      // The service holds the decision but the storage flusher never sees OK.
      injected = true;
      co_return absl::DeadlineExceededError(
          "injected lost decision acknowledgement");
    }
    if (status.ok() && !decision) participant_acks.fetch_or(1u << owner);
    co_return status;
  };

  auto status = RunStorage(
      std::move(options),
      [&](StorageEngine& storage, Worker& worker) -> Task<absl::Status> {
        for (unsigned n = 0; keys[0].empty() || keys[1].empty(); ++n) {
          auto key = absl::StrCat("tx-key-", n);
          keys[storage.OwnerForKey(key)] = std::move(key);
        }
        for (unsigned owner = 0; owner < 2; ++owner) {
          auto result = co_await bycorf::SubmitTaskTo(
              owner, [&, owner] { return storage.Set(0, keys[owner], "0"); });
          if (!result.ok()) co_return result.status();
        }
        auto status = co_await WaitForFlush(storage, worker);
        if (!status.ok()) co_return status;
        std::vector<TxShardWrites> writes(2);
        const auto txid = StorageEngine::AllocateWriteTxid();
        storage.InitializeTxWrites(txid, writes);
        for (unsigned owner = 0; owner < 2; ++owner) {
          status = co_await bycorf::SubmitTaskTo(owner, [&, owner] {
            return SetParticipant(storage, keys[owner], writes[owner]);
          });
          if (!status.ok()) co_return status;
        }
        // The Redis multi-key write path transfers receipts to this queue.
        // Acceptance can precede both a participant PUT and the decision PUT.
        if (!storage.EnqueueTxCommit(txid, std::move(writes))) {
          auto capacity = co_await storage.WaitForTxCommitCapacity();
          if (!capacity.ok()) co_return capacity;
        }
        status = co_await WaitForFlush(storage, worker);
        const bool acknowledged = scenario == Scenario::kCommitted;
        const bool missing_participant =
            scenario == Scenario::kParticipantFailure;
        if (status.ok() != acknowledged || injected.load() == acknowledged ||
            decisions.load() != (missing_participant ? 0u : 1u) ||
            participant_acks.load() != (missing_participant ? 1u : 3u))
          co_return absl::DataLossError(
              absl::StrCat("unexpected publication order: ", status.ToString(),
                           ", ack mask ", participant_acks.load(),
                           ", decisions ", decisions.load()));

        for (unsigned i = 0; i < images.size(); ++i) {
          if (!writers[i]) co_return absl::DataLossError("missing test block");
          auto image = co_await writers[i]->Download();
          if (missing_participant && i == 3) {
            if (!absl::IsNotFound(image.status()))
              co_return absl::DataLossError("rejected participant present");
          } else {
            if (!image.ok()) co_return image.status();
            images[i].emplace(*std::move(image));
          }
        }
        co_return absl::OkStatus();
      },
      2);
  if (!status.ok()) return status;

  {
    StorageEngine fresh(Options(target));
    status = fresh.Prepare(2);
    if (!status.ok()) return status;
  }
  for (unsigned i = 0; i < images.size(); ++i) {
    if (!images[i]) continue;
    status = images[i]->Install(target, 3 + i);
    if (!status.ok()) return status;
  }
  const bool decision_stored = scenario == Scenario::kCommitted ||
                               scenario == Scenario::kDecisionAckLost;
  return RunStorage(
      Options(target),
      [&](StorageEngine& storage, Worker&) -> Task<absl::Status> {
        for (const auto& key : keys) {
          auto check = co_await bycorf::SubmitTaskTo(
              storage.OwnerForKey(key), [&]() -> Task<absl::Status> {
                auto got = co_await storage.Get(0, key);
                if (!got.ok()) co_return got.status();
                auto bytes = got->value_bytes();
                const auto expected =
                    decision_stored ? std::byte{'1'} : std::byte{'0'};
                if (bytes.size() != 1 || bytes[0] != expected)
                  co_return absl::DataLossError(
                      "cold recovery returned a partial or wrong transaction");
                co_return absl::OkStatus();
              });
          if (!check.ok()) co_return check;
        }
        co_return absl::OkStatus();
      },
      2);
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 6) return 2;
  std::string_view name(argv[5]);
  Scenario scenario;
  if (name == "committed")
    scenario = Scenario::kCommitted;
  else if (name == "participant-failure")
    scenario = Scenario::kParticipantFailure;
  else if (name == "decision-failure")
    scenario = Scenario::kDecisionFailure;
  else if (name == "decision-ack-lost")
    scenario = Scenario::kDecisionAckLost;
  else
    return 2;
  return block_probe::ProbeMain(argv, 2, [&](const auto& client) {
    return Exercise(client, argv[3], argv[4], scenario);
  });
}
