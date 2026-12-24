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

#include <fcntl.h>
#include <netinet/in.h>
#include <unistd.h>

#include <fstream>

#include "../src/storage/engine/impl.h"
#include "../src/storage/engine/slot_wire.h"
#include "absl/cleanup/cleanup.h"
#include "bycorf/net/server.h"
#include "bycorf/net/tcp_listener.h"
#include "bycorf/net/tcp_stream.h"
#include "gtest/gtest.h"
#include "lavik/command.h"
#include "lavik/metrics.h"
#include "lavik/storage/engine.h"
#include "lavik/storage/slot_capture.h"
#include "support/test_data_path.h"

namespace lavik::storage {

namespace {

using namespace std::chrono_literals;
using Source = SlotCaptureSource;
using Transfer = SlotTransfer;
using slot_wire::Reader;
using slot_wire::Writer;

std::string Key(std::uint16_t slot) {
  for (unsigned i = 0;; ++i) {
    auto candidate = std::to_string(i);
    if (RedisSlot(candidate) == slot) return candidate;
  }
}

SlotCapturePlan Plan() {
  SlotImportClaim claim;
  claim.id_ = {
      .cluster_root_ = {1},
      .genesis_commit_index_ = 7,
      .operation_id_ = {2},
      .resize_seq_ = 1,
      .batch_id_ = 1,
      .attempt_ = 1,
      .source_group_ = "a",
      .target_group_ = "b",
      .target_assignment_ = {3},
      .plan_digest_ = {4},
      .storage_set_id_ = 71,
      .claim_index_ = 20,
  };
  for (unsigned slot = 8000; slot <= 8191; ++slot) claim.slots_.push_back(slot);
  SlotCapturePlan plan;
  plan.claim_ = std::move(claim);
  plan.source_assignment_[0] = 7;
  for (unsigned slot = 0; slot < 8192; ++slot) plan.source_owned_.set(slot);
  plan.log_bytes_ = 4 * kMiB;
  plan.staging_bytes_ = 4 * kMiB;
  plan.bytes_per_second_ = 1024 * kMiB;
  plan.max_write_pause_ms_ = 60000;
  plan.max_batch_bytes_ = 8 * kMiB;
  plan.max_clock_skew_ms_ = 50;
  return plan;
}

SlotCaptureView View() {
  SlotCaptureView view{.local_assignment_ = {7}, .boot_ = {8}, .history_ = {9}};
  for (unsigned slot = 0; slot < 8192; ++slot) view.owned_.set(slot);
  view.manifest_ = view.owned_;
  return view;
}

SlotImportView TargetView() {
  SlotImportView view;
  view.local_assignment_ = {3};
  view.staging_bytes_ = 4 * kMiB;
  for (unsigned slot = 0; slot < 8192; ++slot) view.source_owned_.set(slot);
  for (unsigned slot = 8192; slot < 16384; ++slot)
    view.target_manifest_.set(slot);
  return view;
}

std::string_view AsText(std::span<const std::byte> bytes) {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

void Put(std::string& s, std::uint64_t v, unsigned width) {
  for (unsigned i = 0; i < width; ++i) s.push_back(v >> (8 * i));
}
void String(std::string& s, std::string_view v) {
  Put(s, v.size(), 4);
  s.append(v);
}
std::string Stream(unsigned entries, bool group = true,
                   unsigned value_bytes = 120) {
  std::string s("LXS1");
  Put(s, entries, 8);
  Put(s, 0, 8);
  s.append(16, '\0');
  Put(s, entries, 8);
  Put(s, entries, 4);
  for (unsigned i = 1; i <= entries; ++i) {
    Put(s, i, 8);
    Put(s, 0, 8);
    Put(s, 2, 4);
    String(s, "f");
    String(s, std::string(value_bytes, 'x'));
  }
  Put(s, entries ? 1 : 0, 4);
  if (entries) Put(s, entries, 4);
  Put(s, group ? 1 : 0, 4);
  if (group) {
    String(s, std::string_view("g\0z", 3));
    s.append(16, '\0');
    Put(s, 0, 8);
    Put(s, 1, 4);
    String(s, "consumer");
    Put(s, 42, 8);
    Put(s, 41, 8);
    Put(s, 1, 4);
    Put(s, 999, 8);
    Put(s, 0, 8);
    String(s, "consumer");
    Put(s, 40, 8);
    Put(s, 3, 8);
  }
  return s;
}
Task<absl::Status> Put(StorageEngine& s, const std::string& key,
                       std::string_view value, std::uint64_t ttl = 0) {
  auto result = co_await s.Set(0, key, value, {.expire_at_ms_ = ttl});
  co_return result.status();
}

enum class Action {
  kInit,
  kSend,
  kReceive,
  kCrashStop,
  kCrashData,
  kCrashSeal,
  kBadPacket,
  kGap,
  kRestartA,
  kCrashSourceStop,
  kRestartSourceStop,
  kRestartB,
  kRestartPartial,
  kCrashReceiving,
  kRestartReceiving
};

bool Crashes(Action a) {
  return a == Action::kCrashSourceStop || a == Action::kCrashData ||
         a == Action::kCrashStop || a == Action::kCrashSeal ||
         a == Action::kCrashReceiving;
}

std::string Load(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), {}};
}
void Save(const std::string& path, const std::string& data) {
  std::ofstream out(path, std::ios::binary);
  out << data;
  ASSERT_TRUE(out.good());
}

absl::StatusOr<std::uint16_t> BindLoopback(bycorf::Worker& worker,
                                           bycorf::TcpListener& listener,
                                           uint32_t ip = INADDR_LOOPBACK,
                                           uint16_t port = 0) {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(ip);
  address.sin_port = htons(port);
  bycorf::ResolvedTcpAddress loopback{};
  std::memcpy(&loopback.address_, &address, sizeof(address));
  loopback.length_ = sizeof(address);
  auto status = listener.Bind(&worker, loopback);
  if (!status.ok()) return status;
  socklen_t size = sizeof(address);
  if (::getsockname(listener.NativeFd(), reinterpret_cast<sockaddr*>(&address),
                    &size) != 0) {
    (void)listener.Close();
    return absl::InternalError("cannot read loopback listener port");
  }
  return ntohs(address.sin_port);
}

class TransferService final : public bycorf::Service {
 public:
  TransferService(StorageEngine& storage, Action action, std::string path)
      : storage_(storage), action_(action), path_(std::move(path)) {}
  void Prepare(unsigned) override {}
  void Stop() noexcept override {}
  void FinalizeWorker(bycorf::Worker& worker) noexcept override {
    storage_.FinalizeWorker(worker);
  }

  Task<absl::Status> Run(bycorf::Worker& worker,
                         bycorf::ServiceContext) override {
    BindMemoryAccountingShard(worker.id());
    tx::TxRuntime::Get()->shard(worker.id()).Bind(worker);
    auto init = co_await storage_.InitializeWorker(worker);
    if (!init.ok()) {
      std::cerr << init << std::endl;
      std::_Exit(51);
    }
    ready_.fetch_add(1, std::memory_order_release);
    if (worker.id() == 0) {
      while (ready_.load(std::memory_order_acquire) != 2)
        (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
      result_ = co_await Exercise();
      finished_.store(true, std::memory_order_release);
    } else {
      while (!finished_.load(std::memory_order_acquire))
        (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
    }
    worker.RequestStop();
    co_return absl::OkStatus();
  }

  // Spool the actual framed transport so faults can be replayed against
  // independent storage sets, including cold restarts at both ends.
  SlotTransferSession Offer() {
    SlotTransferSession s;
    s.plan_ = Plan();
    s.plan_.claim_.id_.storage_set_id_ = std::stoull(Load(path_ + ".id"));
    s.target_flows_ = 2;
    s.source_context_ = "source";
    s.target_context_ = "target";
    s.target_boot_ = {10};
    s.target_history_ = {11};
    return s;
  }
  void SaveOffer(const SlotTransferSession& s) {
    Writer w;
    w.U(s.source_storage_);
    w.U(s.cut_.token_.generation_);
    w.U(s.cut_.time_ms_);
    w.U(s.cut_.db_epoch_);
    w.Positions(s.cut_.baseline_);
    Save(path_ + ".offer", w.bytes);
  }
  SlotTransferSession ReadOffer() {
    auto s = Offer();
    auto data = Load(path_ + ".offer");
    Reader r{data};
    auto& cut = s.cut_;
    cut.flows_ = 2;
    cut.token_.id_ = s.plan_.claim_.id_;
    cut.token_.boot_ = View().boot_;
    cut.token_.history_ = View().history_;
    cut.token_.source_assignment_ = s.plan_.source_assignment_;
    EXPECT_TRUE(r.U(s.source_storage_) && r.U(cut.token_.generation_) &&
                r.U(cut.time_ms_) && r.U(cut.db_epoch_) &&
                r.Positions(cut.baseline_) && r.bytes.empty());
    return s;
  }
  static absl::StatusOr<DurabilityFrontier> SampleA() {
    return DurabilityFrontier{"source", {8, 9}};
  }
  static absl::StatusOr<DurabilityFrontier> SampleB() {
    return DurabilityFrontier{"target", {19, 21}};
  }

  Task<absl::Status> Values(char version) {
    auto& e = storage_;
    auto tag = "{" + Key(8000) + "}";
    auto str = co_await Put(e, tag + "str", std::string(200000, version),
                            4102444800000ULL);
    if (!str.ok()) co_return str;
    for (auto type : {ValueType::kHash, ValueType::kSet, ValueType::kList,
                      ValueType::kSortedSet}) {
      const auto name = tag + std::to_string(static_cast<int>(type));
      auto pages = [&]() -> Task<absl::StatusOr<CollectionPage>> {
        CollectionPage p;
        p.value_type_ = type;
        p.done_ = true;
        for (unsigned k = 0; k < 96; ++k) {
          auto v = std::string(900, version) + std::to_string(k);
          if (type == ValueType::kHash)
            p.fields_.push_back({std::to_string(k), std::move(v)});
          else if (type == ValueType::kSortedSet)
            p.scored_members_.push_back({std::move(v), k + 0.125});
          else
            p.elements_.push_back(std::move(v));
        }
        co_return p;
      };
      auto restored = co_await e.RestoreCollectionValue(
          0, name, type, 4102444800000ULL, true, 96, pages);
      if (!restored.ok()) co_return restored.status();
    }
    RawValue stream{.encoded_ = Stream(2, true, version == 'a' ? 54000 : 58000),
                    .logical_size_ = 2,
                    .value_type_ = ValueType::kStream};
    auto restored = co_await e.RestoreRawValue(0, tag + "stream", stream, true);
    co_return restored.status();
  }

  Task<absl::Status> Transaction() {
    auto& e = storage_;
    auto id = StorageEngine::AllocateWriteTxid();
    TxShardWrites tx;
    e.InitializeTxWrites(id, std::span(&tx, 1));
    tx.collect_undo_ = true;
    for (const auto& name : {"x", "y"}) {
      auto key = "{" + Key(8000) + "}" + name;
      auto write =
          co_await e.SetLocked(0, key, ComputeDigest(key), name, {}, &tx);
      if (!write.ok()) co_return write.status();
    }
    auto status = co_await e.FinishTxLocal(tx, false);
    if (!status.ok()) co_return status;
    std::vector<TxShardWrites*> shards{&tx};
    co_return co_await e.CommitTxWrites(id, std::move(shards));
  }

  Task<absl::Status> Send() {
    auto& e = storage_;
    auto s = Offer();
    s.source_storage_ = e.StorageSetId();
    auto status = co_await Values('a');
    if (!status.ok()) co_return status;
    status = co_await bycorf::SubmitTaskTo(1, [&]() -> Task<absl::Status> {
      co_return co_await Put(e, Key(8001), "odd");
    });
    if (!status.ok()) co_return status;
    auto deleted = Key(8002), recreated = Key(8004);
    for (const auto& key : {deleted, recreated}) {
      status = co_await Put(e, key, "before");
      if (!status.ok()) co_return status;
    }
    auto cut = co_await Source::Begin(e, s.plan_, View());
    if (!cut.ok()) co_return cut.status();
    s.cut_ = *cut;
    SaveOffer(s);
    Writer w;
    bool lost = false;
    Transfer::Exchange exchange =
        [&](std::string_view bytes) -> Task<absl::StatusOr<std::string>> {
      w.Blob(bytes);
      if (!lost && bytes.size() > Transfer::kFragmentBytes) {
        lost = true;
        co_return "bad ack";
      }
      co_return std::string(bytes.substr(bytes.size() - 32));
    };
    auto pump = [&](unsigned flow) -> Task<absl::Status> {
      for (;;) {
        auto next = co_await Transfer::SendNext(e, s, flow, exchange);
        if (!next.ok()) {
          if (lost && !retried_ && absl::IsDataLoss(next.status())) {
            retried_ = true;
            continue;
          }
          co_return next.status();
        }
        if (!*next) co_return absl::OkStatus();
      }
    };
    status = co_await pump(0);
    if (!status.ok()) co_return status;
    EXPECT_TRUE(retried_);
    status = co_await Values('b');
    if (!status.ok()) co_return status;
    for (const auto& key : {deleted, recreated}) {
      auto removed = co_await e.Delete(0, key);
      if (!removed.ok()) co_return removed.status();
    }
    status = co_await Put(e, recreated, "new");
    if (!status.ok()) co_return status;
    status = co_await Transaction();
    if (!status.ok()) co_return status;
    status = co_await Put(e, Key(7998), "outside");
    if (!status.ok()) co_return status;
    auto stop = Transfer::Evidence(s);
    if (!stop.ok()) co_return stop.status();
    stop->source_stop_index_ = 20;
    EXPECT_FALSE((co_await Transfer::StopSource(e, s, *stop, SampleA)).ok());
    stop->source_stop_index_ = 30;
    // The other worker has not sent SnapshotEnd yet.
    EXPECT_FALSE((co_await Transfer::StopSource(e, s, *stop, SampleA)).ok());
    EXPECT_FALSE(e.SlotTransferPaused());
    status = co_await bycorf::SubmitTaskTo(1, [&] { return pump(1); });
    if (!status.ok()) co_return status;
    EXPECT_FALSE((co_await Transfer::StopSource(e, s, *stop, SampleB)).ok());
    Source::WriteAdmission pending;
    EXPECT_TRUE(pending.Select(e, s.plan_.claim_.slots_.front()));
    status = co_await Transfer::StopSource(e, s, *stop, SampleA);
    if (!status.ok()) co_return status;
    EXPECT_TRUE(e.SlotTransferPaused());
    // An admission that started before Stop cannot time out the frozen
    // attempt even with an oversized estimate and unacknowledged deltas.
    status = co_await pending.Acquire(s.plan_.log_bytes_, 1);
    if (!status.ok()) co_return status;
    auto progress = Source::Progress(e, s.cut_.token_, 0);
    if (!progress.ok()) co_return progress.status();
    EXPECT_EQ(progress->admitted_bytes_, 0u);
    EXPECT_FALSE((co_await Transfer::SealSource(e, s)).ok());
    EXPECT_FALSE((co_await Put(e, Key(8000), "late")).ok());
    status = co_await pump(0);
    if (!status.ok()) co_return status;
    status = co_await bycorf::SubmitTaskTo(1, [&] { return pump(1); });
    if (!status.ok()) co_return status;
    auto seal = co_await Transfer::SealSource(e, s);
    if (!seal.ok()) co_return seal.status();
    EXPECT_GE(seal->positions_[0], 8u);
    EXPECT_EQ(seal->phase_, SlotSealPhase::kSealed);
    Save(path_ + ".seal", EncodeSlotSeal(*seal));
    Save(path_ + ".packets", w.bytes);
    co_return absl::OkStatus();
  }

  // Exercise both ends of the production length-prefix and ACK adapter.
  // Both tasks live on one worker, so blocking either socket deadlocks.
  Task<absl::Status> ReceiveOne(bycorf::TcpStream peer) {
    absl::Cleanup close = [&] { (void)peer.Close(); };
    co_return co_await Transfer::ReceivePacket(storage_, peer);
  }
  Task<absl::StatusOr<std::string>> Loopback(std::string_view packet) {
    auto& worker = *bycorf::ThisWorker().self_;
    bycorf::TcpListener listener;
    auto port = BindLoopback(worker, listener);
    if (!port.ok()) co_return port.status();
    absl::Cleanup close_listener = [&] { (void)listener.Close(); };
    auto client = co_await bycorf::ConnectTcp(worker, "127.0.0.1", *port, 5s);
    if (!client.ok()) co_return client.status();
    absl::Cleanup close_client = [&] { (void)client->Close(); };
    auto peer = co_await listener.Accept();
    if (!peer.ok()) co_return peer.status();
    worker.Spawn(ReceiveOne(bycorf::TcpStream(*peer)));
    co_return co_await Transfer::ExchangePacket(*client, packet);
  }

  Task<absl::Status> Exercise() {
    auto& e = storage_;
    auto active = Key(9000);
    if (action_ == Action::kCrashSourceStop || action_ == Action::kInit ||
        action_ == Action::kSend) {
      auto cat = co_await e.CommitFunctionCatalog("catalog");
      if (!cat.ok()) co_return cat.status();
      if (action_ != Action::kInit) co_return co_await Send();
      Save(path_ + ".id", std::to_string(e.StorageSetId()));
      auto write = co_await Put(e, active, "100");
      if (!write.ok()) co_return write;
      auto claim = Offer().plan_.claim_;
      auto state = co_await e.ClaimImportPartitions(claim, TargetView());
      if (!state.ok()) co_return state;
      DurabilityFrontier init{"target", {1, 1}};
      co_return co_await e.MakeDurable(init, {});
    }
    if (action_ == Action::kRestartSourceStop) {
      // There is no offer or sender window after this crash. Meta retains
      // the Claim, storage id, session digest, stop index and Abort index.
      const auto claim = Offer().plan_.claim_;
      auto marker = Transfer::Inspect(e);
      if (!marker || marker->phase_ != SlotSealPhase::kStopping)
        co_return absl::NotFoundError("source stop not recovered");
      EXPECT_TRUE(e.SlotTransferPaused());
      auto rebuilt = co_await e.Get(0, Key(8004));
      if (!rebuilt.ok()) co_return rebuilt.status();
      EXPECT_EQ(AsText(rebuilt->value_bytes()), "new");
      auto removed = co_await e.Get(0, Key(8002));
      EXPECT_TRUE(absl::IsNotFound(removed.status()));
      auto last = co_await e.Get(0, Key(7998));
      if (!last.ok()) co_return last.status();
      EXPECT_EQ(AsText(last->value_bytes()), "outside");
      EXPECT_FALSE((co_await Source::Begin(e, Offer().plan_, View())).ok());
      EXPECT_FALSE((co_await Put(e, Key(8000), "late")).ok());
      SlotBarrier b{.source_storage_ = e.StorageSetId(),
                    .source_stop_index_ = 30,
                    .session_ = marker->session_};
      auto wrong = b;
      wrong.session_[0] ^= 1;
      EXPECT_FALSE((co_await Transfer::Abort(e, claim, wrong, 50)).ok());
      auto status = co_await Transfer::Abort(e, claim, b, 50);
      if (!status.ok()) co_return status;
      EXPECT_TRUE((co_await Transfer::Abort(e, claim, b, 50)).ok());
      co_return co_await Put(e, Key(8000), "resumed");
    }
    const auto s = ReadOffer();
    auto sealed = DecodeSlotSeal(Load(path_ + ".seal"));
    if (!sealed.ok()) co_return sealed.status();
    EXPECT_EQ(sealed->session_, Transfer::Identity(s));
    auto stop = Transfer::Evidence(s, &*sealed);
    if (!stop.ok()) co_return stop.status();
    stop->target_stop_index_ = 40;
    if (action_ == Action::kRestartA || action_ == Action::kRestartB ||
        action_ == Action::kRestartPartial ||
        action_ == Action::kRestartReceiving) {
      auto state = Transfer::Inspect(e);
      if (!state) co_return absl::NotFoundError("missing durable slot barrier");
      EXPECT_EQ(e.SlotTransferPaused(), action_ != Action::kRestartReceiving);
      if (action_ == Action::kRestartA) {
        auto replay = co_await Transfer::SealSource(e, s);
        if (!replay.ok()) co_return replay.status();
        EXPECT_EQ(*replay, *sealed);
      } else {
        EXPECT_FALSE((co_await Transfer::Attach(e, s)).ok());
        auto replay =
            co_await Transfer::SealTarget(e, s, *stop, *sealed, SampleB);
        if (action_ != Action::kRestartReceiving) {
          auto value = co_await e.Get(0, active);
          if (!value.ok()) co_return value.status();
          EXPECT_EQ(AsText(value->value_bytes()), "200");
        }
        if (action_ == Action::kRestartB) {
          if (!replay.ok()) co_return replay.status();
          EXPECT_EQ(*replay, *state);
          EXPECT_EQ(state->content_, sealed->content_);
        } else {
          EXPECT_FALSE(replay.ok());
          EXPECT_NE(state->phase_, SlotSealPhase::kSealed);
        }
      }
      auto barrier =
          state->phase_ == SlotSealPhase::kReceiving ? SlotBarrier{} : *stop;
      EXPECT_FALSE((co_await Transfer::Abort(e, s.plan_.claim_, barrier,
                                             state->stop_index_))
                       .ok());
      auto status = co_await Transfer::Abort(e, s.plan_.claim_, barrier, 50);
      if (!status.ok()) co_return status;
      EXPECT_FALSE(Transfer::Inspect(e));
      EXPECT_FALSE(e.SlotTransferPaused());
      co_return co_await Put(
          e, action_ == Action::kRestartA ? Key(8000) : active, "resumed");
    }
    auto attach = co_await Transfer::Attach(e, s);
    if (!attach.ok()) co_return attach;
    EXPECT_TRUE((co_await Transfer::Attach(e, s)).ok());
    auto stale = s;
    stale.target_boot_[0]++;
    EXPECT_FALSE((co_await Transfer::Attach(e, stale)).ok());
    EXPECT_FALSE(
        (co_await Transfer::SealTarget(e, s, *stop, *sealed, SampleB)).ok());
    EXPECT_FALSE(e.SlotTransferPaused());
    auto data = Load(path_ + ".packets");
    Reader r{data};
    int count = 0;
    while (!r.bytes.empty()) {
      std::string bytes;
      if (!r.Blob(bytes)) co_return absl::DataLossError("truncated test spool");
      if (!count++) {
        auto other = bytes;
        other[8] ^= 1;
        EXPECT_FALSE((co_await Transfer::Receive(e, other)).ok());
        if (action_ == Action::kBadPacket || action_ == Action::kGap) {
          if (action_ == Action::kBadPacket) {
            other = bytes;
            other.back() ^= 1;
          } else {
            other = bytes.substr(0, bytes.size() - 32);
            other[48] += 1;
            Writer corrected;
            corrected.Fixed(SlotHash(other));
            other += corrected.bytes;
          }
          EXPECT_FALSE((co_await Transfer::Receive(e, other)).ok());
          EXPECT_FALSE((co_await Transfer::Receive(e, bytes)).ok());
          EXPECT_FALSE(e.SlotTransferPaused());
          co_return co_await Transfer::Abort(e, s.plan_.claim_, {}, 50);
        }
      }
      auto ack =
          co_await (action_ == Action::kReceive ? Loopback(bytes)
                                                : Transfer::Receive(e, bytes));
      if (!ack.ok()) co_return ack.status();
      EXPECT_EQ(*ack, bytes.substr(bytes.size() - 32));
      auto retry = co_await Transfer::Receive(e, bytes);
      if (!retry.ok()) co_return retry.status();
      EXPECT_EQ(*retry, *ack);
      if (count == 2) {
        if (action_ == Action::kCrashReceiving) std::_Exit(86);
        auto status = co_await Put(e, active, "200");
        if (!status.ok()) co_return status;
      }
    }
    EXPECT_GT(count, 12);
    auto absent = co_await e.Get(0, "{" + Key(8000) + "}str");
    EXPECT_TRUE(absl::IsNotFound(absent.status()));
    EXPECT_EQ(e.LocalSize(0), 1u);
    auto wrong = *sealed;
    wrong.transcript_[0] ^= 1;
    EXPECT_FALSE(
        (co_await Transfer::SealTarget(e, s, *stop, wrong, SampleB)).ok());
    EXPECT_FALSE(e.SlotTransferPaused());
    auto target = co_await Transfer::SealTarget(e, s, *stop, *sealed, SampleB);
    if (!target.ok()) co_return target.status();
    EXPECT_TRUE(e.SlotTransferPaused());
    EXPECT_FALSE((co_await Put(e, active, "late")).ok());
    EXPECT_EQ(target->source_, sealed->source_);
    EXPECT_EQ(target->content_, sealed->content_);
    EXPECT_NE(target->incumbent_, sealed->incumbent_);
    EXPECT_EQ(target->target_frontier_, *SampleB());
    auto pair = Transfer::Evidence(s, &*sealed, &*target);
    if (!pair.ok()) co_return pair.status();
    EXPECT_EQ(pair->target_receipt_, Transfer::Receipt(*target));
    target->content_[0] ^= 1;
    EXPECT_FALSE(Transfer::Evidence(s, &*sealed, &*target).ok());
    co_return absl::OkStatus();
  }
  bool retried_ = false;
  std::string path_;

  StorageEngine& storage_;
  Action action_;
  std::atomic<unsigned> ready_{0};
  std::atomic<bool> finished_{false};
  absl::Status result_ = absl::UnknownError("service did not run");
};

void RunChild(const std::vector<std::string>& files, Action action,
              const std::string& path) {
  unsetenv("LAVIK_CRASH_POINT");
  if (action == Action::kCrashSourceStop || action == Action::kCrashStop)
    setenv("LAVIK_CRASH_POINT", "slot-stop-durable", 1);
  if (action == Action::kCrashData)
    setenv("LAVIK_CRASH_POINT", "slot-seal-after-data", 1);
  if (action == Action::kCrashSeal)
    setenv("LAVIK_CRASH_POINT", "slot-seal-durable", 1);

  InitWorkerMetrics(2);
  ASSERT_TRUE(InitMemoryLimit(1024 * kMiB, 2).ok());
  tx::TxRuntime::Create(2);
  StorageEngineOptions options;
  options.data_files_ = files;
  options.database_count_ = 1;
  options.tomb_raider_interval_ms_ = 0;
  options.buffers_.registered_bytes_ = 64 * kMiB;
  options.defrag_paused_ = true;
  options.flush_max_ms_ = 60 * 60 * 1000;
  StorageEngine storage(std::move(options));
  auto prepared = storage.Prepare(2);
  if (!prepared.ok()) std::cerr << prepared << std::endl;
  ASSERT_TRUE(prepared.ok()) << prepared;
  TransferService service(storage, action, path);
  bycorf::Server server;
  server.AddService(&service);
  bycorf::ServerOptions runtime;
  runtime.thread_count_ = 2;
  runtime.pin_workers_ = false;
  runtime.recv_buffer_count_ = 0;
  auto started = server.Start(runtime);
  ASSERT_TRUE(started.ok()) << started;
  server.WaitUntilStopped();
  if (!service.result_.ok()) std::cerr << service.result_ << std::endl;
  EXPECT_TRUE(service.result_.ok()) << service.result_;
}

class SlotTransferTest : public testing::Test {
 protected:
  void SetUp() override {
    for (int dev = 0; dev < 4; ++dev) {
      std::string path =
          test::TestDataPath("slot-transfer-" + std::to_string(getpid()) + "-" +
                             std::to_string(dev) + ".data");
      auto fd = open(path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
      ASSERT_GE(fd, 0);
      files_.push_back(path);
      auto result = ftruncate(fd, 256 * kMiB);
      close(fd);
      ASSERT_EQ(result, 0);
    }
  }
  void TearDown() override {
    for (const auto& path : files_) unlink(path.c_str());
    for (const char* suffix : {".id", ".offer", ".seal", ".packets"})
      unlink((files_[0] + suffix).c_str());
  }

  void Boot(Action action) {
    SCOPED_TRACE(std::to_string(static_cast<int>(action)));
    // Each cold start needs its own Bycorf workers and TxRuntime.
    ASSERT_EXIT(
        {
          auto off = (action == Action::kCrashSourceStop ||
                      action == Action::kRestartSourceStop ||
                      action == Action::kSend || action == Action::kRestartA)
                         ? 2
                         : 0;
          RunChild({files_[off], files_[off + 1]}, action, files_[0]);
          std::_Exit(testing::Test::HasFailure() ? 1 : 0);
        },
        testing::ExitedWithCode(Crashes(action) ? 86 : 0), "");
  }
  std::vector<std::string> files_;
};

TEST_F(SlotTransferTest, SnapshotAllTypesDeltasIdempotentSealAndRecovery) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kReceive);
  Boot(Action::kRestartB);
  Boot(Action::kRestartA);
}
TEST_F(SlotTransferTest, CorruptPayloadRequiresAbort) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kBadPacket);
}
TEST_F(SlotTransferTest, GapRequiresAbort) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kGap);
}
TEST_F(SlotTransferTest, CannotResumeAfterLosingReceiverWindow) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kCrashReceiving);
  Boot(Action::kRestartReceiving);
}
#if LAVIK_FAULTS_ENABLED
TEST_F(SlotTransferTest, SourceCrashWithoutAcknowledgedEndCutStaysPaused) {
  Boot(Action::kInit);
  Boot(Action::kCrashSourceStop);
  ASSERT_EQ(unlink((files_[0] + ".offer").c_str()), 0);
  Boot(Action::kRestartSourceStop);
}
TEST_F(SlotTransferTest, RestartAfterStopRemainsClosed) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kCrashStop);
  Boot(Action::kRestartPartial);
}
TEST_F(SlotTransferTest, DataWithoutSealIsInsufficient) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kCrashData);
  Boot(Action::kRestartPartial);
}
TEST_F(SlotTransferTest, LostSealReplyReplaysPersistedProof) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kCrashSeal);
  Boot(Action::kRestartB);
}
#endif
}  // namespace
}  // namespace lavik::storage
