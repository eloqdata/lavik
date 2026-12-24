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

#include <array>
#include <chrono>
#include <fstream>
#include <map>

#include "../src/net/transfer/stream.h"
#include "../src/storage/engine/impl.h"
#include "../src/storage/engine/slot_wire.h"
#include "absl/cleanup/cleanup.h"
#include "bycorf/net/server.h"
#include "bycorf/net/tcp_listener.h"
#include "bycorf/net/tcp_stream.h"
#include "gtest/gtest.h"
#include "lavik/command.h"
#include "lavik/metrics.h"
#include "lavik/storage/detail/ordered_compact_codec.h"
#include "lavik/storage/engine.h"
#include "lavik/storage/slot_capture.h"
#include "support/slot_command.h"
#include "support/test_data_path.h"

namespace lavik::storage {

// Validate the applied values independently of the transport receipts.
// Only tests may read the hidden index while the target is stopped.
class SlotImportTestPeer {
 public:
  static std::uint64_t SystemGeneration(StorageEngine& engine) {
    return engine.impl_->system_state_.generation_;
  }

  static Task<absl::StatusOr<RawValue>> ReadHidden(StorageEngine& engine,
                                                   std::string key) {
    auto& e = *engine.impl_;
    auto& store = e.CurrentStore();
    auto& p = e.PartitionForKey(store, key);
    if (!p.indexes_.hidden_)
      co_return absl::InternalError("import became visible");
    const auto digest = ComputeDigest(key);
    const auto* index = p.indexes_.Physical(0);
    const auto* entry = index ? index->Find(digest, key) : nullptr;
    if (!entry || entry->value_.kind() != RecordKind::kValue)
      co_return absl::NotFoundError(key);
    const auto loc = e.MaterializeIndexLocation(*entry);
    auto loaded = co_await e.LoadValue(store, p, 0, key, digest, loc,
                                       e.ExtentsFor(store, entry));
    if (!loaded.ok()) co_return loaded.status();
    auto bytes = loaded->value();
    co_return RawValue{
        .encoded_ = std::string(reinterpret_cast<const char*>(bytes.data()),
                                bytes.size()),
        .logical_size_ = loc.logical_size_,
        .expire_at_ms_ = loc.expire_at_ms_,
        .value_type_ = loc.value_type()};
  }
};

namespace {

using namespace std::chrono_literals;
using slot_test::Dispatch;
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
  // These tests assert exact pre-cut images and every intermediate write.
  plan.rolling_snapshot_ = false;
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
  kPacedCancel,
  kAckTimeout,
  kAckCancel,
  kPacedRetry,
  kSend,
  kSendDense,
  kSendRolling,
  kAbortCollection,
  kAbortSource,
  kReleaseSource,
  kAbortTarget,
  kReceiveDense,
  kReceive,
  kCrashStop,
  kCrashSeal,
  kBadPacket,
  kLateSnapshot,
  kPrematureDelta,
  kGap,
  kRestartA,
  kCrashSourceStop,
  kRestartSourceWithoutAbort,
  kRestartB,
  kRestartLostSeal,
  kRestartPartial,
  kCrashReceiving,
  kRestartReceiving
};

bool Crashes(Action a) {
  return a == Action::kCrashSourceStop || a == Action::kCrashStop ||
         a == Action::kCrashSeal || a == Action::kCrashReceiving;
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
  // The controller fixture crosses process boundaries. Pass only the
  // variable report fields alongside the offer and check the original
  // receipt when rebuilding the source report in the target fixture.
  void SaveOffer(const SlotTransferSession& s, const SlotSeal& source) {
    Writer w;
    w.U(s.plan_.rolling_snapshot_);
    w.U(s.plan_.staging_bytes_);
    w.U(s.source_storage_);
    w.U(s.cut_.token_.generation_);
    w.U(s.cut_.time_ms_);
    w.U(s.cut_.db_epoch_);
    w.Positions(s.cut_.baseline_);
    w.U(source.stop_index_);
    w.U(source.time_ms_);
    w.U(source.catalog_.catalog_generation_);
    w.U(source.catalog_.dump_crc64_);
    w.Positions(source.positions_);
    w.Fixed(source.transcript_);
    w.Fixed(source.epochs_);
    w.Fixed(Transfer::Receipt(source));
    Save(path_ + ".offer", w.bytes);
  }
  SlotTransferSession ReadOffer(SlotSeal& source) {
    auto s = Offer();
    auto data = Load(path_ + ".offer");
    Reader r{data};
    auto& cut = s.cut_;
    cut.flows_ = 2;
    cut.token_.id_ = s.plan_.claim_.id_;
    cut.token_.boot_ = View().boot_;
    cut.token_.history_ = View().history_;
    cut.token_.source_assignment_ = s.plan_.source_assignment_;
    std::uint64_t rolling = 0;
    EXPECT_TRUE(r.U(rolling));
    s.plan_.rolling_snapshot_ = rolling;
    EXPECT_TRUE(r.U(s.plan_.staging_bytes_) && r.U(s.source_storage_) &&
                r.U(cut.token_.generation_) && r.U(cut.time_ms_) &&
                r.U(cut.db_epoch_) && r.Positions(cut.baseline_));
    source.phase_ = SlotSealPhase::kSealed;
    source.session_ = Transfer::Identity(s);
    source.storage_set_id_ = s.source_storage_;
    source.db_epoch_ = cut.db_epoch_;
    source.claim_index_ = cut.token_.id_.claim_index_;
    source.slots_ = s.plan_.claim_.slots_;
    source.source_ = *SampleA();
    SlotDigest receipt{};
    EXPECT_TRUE(r.U(source.stop_index_) && r.U(source.time_ms_) &&
                r.U(source.catalog_.catalog_generation_) &&
                r.U(source.catalog_.dump_crc64_) &&
                r.Positions(source.positions_) && r.Fixed(source.transcript_) &&
                r.Fixed(source.epochs_) && r.Fixed(receipt) && r.bytes.empty());
    EXPECT_EQ(Transfer::Receipt(source), receipt);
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

  Task<absl::Status> CheckImportedValues(bool dense) {
    const auto tag = "{" + Key(8000) + "}";
    auto read = [&](std::string key) {
      return SlotImportTestPeer::ReadHidden(storage_, std::move(key));
    };
    auto removed = co_await read(Key(8002));
    EXPECT_TRUE(absl::IsNotFound(removed.status())) << removed.status();
    auto recreated = co_await read(Key(8004));
    if (!recreated.ok()) co_return recreated.status();
    EXPECT_EQ(recreated->encoded_, "new");
    for (auto name : {"x", "y"}) {
      auto value = co_await read(tag + name);
      if (!value.ok()) co_return value.status();
      EXPECT_EQ(value->encoded_, name);
    }
    if (dense) {
      auto last = co_await read(tag + "dense" + std::to_string(kDenseKeys - 1));
      if (!last.ok()) co_return last.status();
      EXPECT_EQ(last->encoded_, "v");
      co_return absl::OkStatus();
    }
    auto str = co_await read(tag + "str");
    if (!str.ok()) co_return str.status();
    EXPECT_EQ(str->expire_at_ms_, 4102444800000ULL);
    EXPECT_TRUE(str->encoded_ == std::string(200000, 'b'));
    auto stream = co_await read(tag + "stream");
    if (!stream.ok()) co_return stream.status();
    EXPECT_TRUE(stream->encoded_ == Stream(2, true, 58000));

    for (auto type : {ValueType::kHash, ValueType::kSet, ValueType::kList,
                      ValueType::kSortedSet}) {
      auto value = co_await read(tag + std::to_string(static_cast<int>(type)));
      if (!value.ok()) co_return value.status();
      EXPECT_EQ(value->value_type_, type);
      EXPECT_EQ(value->expire_at_ms_, 4102444800000ULL);
      EXPECT_EQ(value->logical_size_, 96u);
      auto member = [](unsigned i) {
        return std::string(900, 'b') + std::to_string(i);
      };
      if (type == ValueType::kHash || type == ValueType::kSet) {
        auto decoded = DecodeHashValue(value->encoded_);
        if (!decoded.ok()) co_return decoded.status();
        std::map<std::string, std::string> expected;
        for (unsigned i = 0; i < 96; ++i) {
          if (type == ValueType::kHash)
            expected.emplace(std::to_string(i), member(i));
          else
            expected.emplace(member(i), "");
        }
        for (const auto& field : decoded->entries_) {
          auto it = expected.find(field.field_);
          if (it == expected.end() || it->second != field.value_)
            co_return absl::DataLossError("unexpected imported field");
          expected.erase(it);
        }
        EXPECT_TRUE(expected.empty());
      } else {
        auto kind = type == ValueType::kList
                        ? OrderedCollectionKind::kList
                        : OrderedCollectionKind::kSortedSet;
        auto items = DecodeOrderedCompactValue(kind, value->encoded_, 96);
        if (!items.ok()) co_return items.status();
        for (unsigned i = 0; i < items->size(); ++i) {
          EXPECT_EQ((*items)[i].value_, member(i));
          if (type == ValueType::kSortedSet)
            EXPECT_EQ((*items)[i].score_, i + 0.125);
        }
      }
    }
    co_return absl::OkStatus();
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

  // Every frame fits the staging budget, but even one digest per key in
  // this slot would exceed it. Seal must use only the already applied cut.
  static constexpr unsigned kDenseBudget = 4096;
  static constexpr unsigned kDenseKeys = kDenseBudget / sizeof(SlotDigest) + 1;
  Task<absl::Status> FillSlot(unsigned slot) {
    const auto tag = "{" + Key(slot) + "}dense";
    for (unsigned i = 0; i < kDenseKeys; ++i) {
      auto st = co_await Put(storage_, tag + std::to_string(i), "v");
      if (!st.ok()) co_return st;
    }
    co_return absl::OkStatus();
  }

  Task<absl::Status> CheckServing(bool target) {
    auto& e = storage_;
    const auto key = Key(target ? 9000 : 7999);
    const auto other = "{" + key + "}serving";
    const auto selected = Key(8000);
    EXPECT_TRUE(e.SlotTransferPaused(8000));
    EXPECT_TRUE(e.SlotTransferPaused(8191));
    EXPECT_FALSE(e.SlotTransferPaused(7999));
    EXPECT_FALSE(e.SlotTransferPaused(9000));
    ConnectionContext client;
    client.conn_id_ = 91;
    EXPECT_EQ((co_await Dispatch(client, "PING")).value_or(""), "+PONG\r\n");
    EXPECT_EQ((co_await Dispatch(client, "SET", other, "yes")).value_or(""),
              "+OK\r\n");
    EXPECT_EQ((co_await Dispatch(client, "GET", other)).value_or(""),
              "$3\r\nyes\r\n");
    EXPECT_EQ((co_await Dispatch(client, "MULTI")).value_or(""), "+OK\r\n");
    EXPECT_EQ((co_await Dispatch(client, "SET", other, "new")).value_or(""),
              "+QUEUED\r\n");
    EXPECT_EQ((co_await Dispatch(client, "EXEC")).value_or(""),
              "*1\r\n+OK\r\n");
    EXPECT_EQ((co_await Dispatch(client, "GET", other)).value_or(""),
              "$3\r\nnew\r\n");
    auto unavailable = [](const auto& result) {
      EXPECT_TRUE(result.ok()) << result.status();
      if (result.ok()) EXPECT_TRUE(result->starts_with("-TRYAGAIN")) << *result;
    };
    for (const auto* store : {"ZDIFFSTORE", "ZINTERSTORE", "ZUNIONSTORE"})
      unavailable(co_await Dispatch(client, store, selected, "1", other));
    unavailable(co_await Dispatch(client, "GEORADIUS", other, "0", "0", "1",
                                  "km", "STORE", selected));
    unavailable(co_await Dispatch(client, "GEORADIUSBYMEMBER", other, "m", "1",
                                  "km", "STOREDIST", selected));
    unavailable(co_await Dispatch(client, "GET", selected));
    unavailable(co_await Dispatch(client, "SET", Key(8191), "late"));
    unavailable(co_await Dispatch(client, "MGET", other, selected));
    unavailable(co_await Dispatch(client, "EVAL", "return 1", "1", selected));
    unavailable(co_await Dispatch(client, "BLPOP", selected, "0.01"));
    unavailable(co_await Dispatch(client, "SCAN", "0"));
    unavailable(co_await Dispatch(client, "DBSIZE"));
    unavailable(co_await Dispatch(client, "FLUSHDB"));
    co_return absl::OkStatus();
  }

#if LAVIK_FAULTS_ENABLED
  // Hold a real GET across the start of the stop. The selected read must
  // finish before the cut, but an unrelated write on that worker can finish
  // before the read releases its DB admission.
  Task<absl::Status> StopWithRead(const SlotTransferSession& s,
                                  const SlotBarrier& stop) {
    const auto hold = path_ + ".hold";
    Save(hold, "hold");
    ConnectionContext reader, writer;
    reader.conn_id_ = 74;
    writer.conn_id_ = 75;
    bool entered = false, read = false;
    auto get = [&]() -> Task<absl::Status> {
      entered = true;
      const auto result = co_await Dispatch(reader, "GET", Key(8004));
      EXPECT_EQ(result.value_or(""), "$3\r\nnew\r\n");
      read = true;
      co_return absl::OkStatus();
    };
    auto& worker = *bycorf::ThisWorker().self_;
    worker.Spawn(get());
    const auto limit = std::chrono::steady_clock::now() + 5s;
    auto yield = [&]() {
      if (std::chrono::steady_clock::now() > limit) std::_Exit(63);
      return bycorf::SleepFor(worker, 1ms);
    };
    while (!entered || (!read && !CommandDbOperationsActive()))
      (co_await yield()).IgnoreError();
    EXPECT_FALSE(read);
    std::optional<absl::Status> stopped;
    auto pause = [&]() -> Task<absl::Status> {
      stopped = co_await Transfer::StopSource(storage_, s, stop, SampleA);
      co_return absl::OkStatus();
    };
    worker.Spawn(pause());
    while (!stopped && !storage_.SlotTransferPaused(8004))
      (co_await yield()).IgnoreError();
    auto reply =
        co_await Dispatch(writer, "SET", "{" + Key(7998) + "}during", "safe");
    EXPECT_EQ(reply.value_or(""), "+OK\r\n");
    EXPECT_FALSE(read);
    EXPECT_FALSE(stopped.has_value());
    EXPECT_EQ(unlink(hold.c_str()), 0);
    while (!read || !stopped) (co_await yield()).IgnoreError();
    co_return *stopped;
  }
#endif

  Task<absl::Status> CancelPacedRetry(const SlotTransferSession& s) {
    unsigned sent = 0;
    Transfer::Exchange lose =
        [&](std::string_view) -> Task<absl::StatusOr<std::string>> {
      ++sent;
      co_return absl::UnavailableError("lost SnapshotEnd ACK");
    };
    auto first = co_await Transfer::SendNext(storage_, s, 0, lose);
    EXPECT_TRUE(absl::IsUnavailable(first.status()));

    // At one byte/sec retrying even SnapshotEnd would take minutes.
    // Cancel must drain the local wait before the transport is called again.
    bool sending = false;
    bool finished = false;
    auto retry = [&]() -> Task<absl::Status> {
      sending = true;
      auto slow = co_await Transfer::SendNext(storage_, s, 0, lose);
      EXPECT_TRUE(absl::IsCancelled(slow.status()));
      finished = true;
      co_return absl::OkStatus();
    };
    auto& worker = *bycorf::ThisWorker().self_;
    worker.Spawn(retry());
    while (!sending) co_await bycorf::Yield(worker);
    auto concurrent = co_await Transfer::SendNext(storage_, s, 0, lose);
    EXPECT_TRUE(absl::IsFailedPrecondition(concurrent.status()));
    EXPECT_FALSE(finished);
    auto status = co_await Source::Cancel(storage_, s.cut_.token_);
    EXPECT_TRUE(finished);
    EXPECT_EQ(sent, 1u);
    co_return status;
  }

  Task<absl::Status> StalledAck(const SlotTransferSession& s) {
    auto& worker = *bycorf::ThisWorker().self_;
    bycorf::TcpListener listener;
    auto port = BindLoopback(worker, listener);
    if (!port.ok()) co_return port.status();
    absl::Cleanup close_listener = [&] { (void)listener.Close(); };
    auto client = co_await bycorf::ConnectTcp(worker, "127.0.0.1", *port, 5s);
    if (!client.ok()) co_return client.status();
    absl::Cleanup close = [&] { (void)client->Close(); };
    auto peer = co_await listener.Accept();
    if (!peer.ok()) co_return peer.status();
    bycorf::TcpStream silent(*peer);
    absl::Cleanup close_peer = [&] { (void)silent.Close(); };
    const bool cancel = action_ == Action::kAckCancel;
    std::optional<absl::Status> result;
    auto send = [&]() -> Task<absl::Status> {
      auto sent = co_await Transfer::SendWindow(storage_, s, 0, *client,
                                                cancel ? 5s : 100ms);
      result = sent.status();
      co_return absl::OkStatus();
    };
    worker.Spawn(send());
    std::string header(8, 0);
    auto read = co_await transfer::ReadExact(
        silent, std::as_writable_bytes(std::span(header)), "no slot data");
    EXPECT_TRUE(read.ok());
    auto deadline = std::chrono::steady_clock::now() + 2s;
    absl::Status status;
    if (cancel) status = co_await Source::Cancel(storage_, s.cut_.token_);
    while (!result) {
      if (std::chrono::steady_clock::now() >= deadline) std::_Exit(64);
      (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
    }
    if (cancel) {
      EXPECT_TRUE(absl::IsCancelled(*result)) << *result;
      co_return status;
    }
    EXPECT_TRUE(absl::IsDeadlineExceeded(*result)) << *result;
    auto p = Source::Progress(storage_, s.cut_.token_, 0);
    if (!p.ok()) co_return p.status();
    EXPECT_EQ(p->acknowledged_frame_, 0u);
    EXPECT_EQ(p->inflight_frames_, 1u);
    co_return co_await Source::Cancel(storage_, s.cut_.token_);
  }

  Task<absl::Status> PacedSend() {
    auto& e = storage_;
    auto s = Offer();
    s.source_storage_ = e.StorageSetId();
    s.plan_.bytes_per_second_ =
        action_ == Action::kPacedCancel || action_ == Action::kAckTimeout
            ? 1
            : 2 * kMiB;
    if (action_ == Action::kAckTimeout) {
      // The first fragment goes out immediately. The missing ACK must
      // time out even while the second fragment is locally rate-limited.
      auto put = co_await Put(e, Key(8000), std::string(100000, 'm'));
      if (!put.ok()) co_return put;
    }
    auto cut = co_await Source::Begin(e, s.plan_, View());
    if (!cut.ok()) co_return cut.status();
    s.cut_ = *cut;
    if (action_ == Action::kAckTimeout || action_ == Action::kAckCancel)
      co_return co_await StalledAck(s);
    if (action_ == Action::kPacedCancel) co_return co_await CancelPacedRetry(s);

    Transfer::Exchange ack =
        [](std::string_view packet) -> Task<absl::StatusOr<std::string>> {
      co_return std::string(packet.substr(packet.size() - 32));
    };
    auto end = co_await Transfer::SendNext(e, s, 0, ack);
    if (!end.ok()) co_return end.status();
    EXPECT_TRUE(*end);
    auto status = co_await Put(
        e, Key(8000), std::string(5 * Transfer::kFragmentBytes / 2, 'v'));
    if (!status.ok()) co_return status;
    auto initial = Source::Progress(e, cut->token_, 0);
    if (!initial.ok()) co_return initial.status();
    EXPECT_TRUE(initial->snapshot_complete_);
    EXPECT_EQ(initial->produced_position_, 1u);
    EXPECT_GT(initial->retained_bytes_, 0u);

    // Lose the final ACK, then the first, then the final ACK again. Even
    // partial retries count. At each send only the current fragment may
    // be ahead of the cumulative byte budget for this flow.
    using Clock = std::chrono::steady_clock;
    Writer wire;
    std::array<std::string, 3> original;
    const auto start = Clock::now();
    for (unsigned drop : {3u, 1u, 3u, 0u}) {
      unsigned fragment = 0;
      Transfer::Exchange send =
          [&](std::string_view packet) -> Task<absl::StatusOr<std::string>> {
        const auto minimum = std::chrono::duration<double>(
            static_cast<double>(wire.bytes.size()) * cut->flows_ /
            s.plan_.bytes_per_second_);
        EXPECT_GE(Clock::now() - start, minimum);
        wire.Blob(packet);
        if (fragment >= original.size())
          co_return absl::DataLossError("unexpected extra fragment");
        auto& first = original[fragment++];
        if (first.empty()) first = packet;
        EXPECT_TRUE(first == packet);
        if (fragment == drop)
          co_return absl::UnavailableError("lost delta ACK");
        co_return co_await ack(packet);
      };
      auto next = co_await Transfer::SendNext(e, s, 0, send);
      EXPECT_EQ(fragment, drop ? drop : original.size());
      auto progress = Source::Progress(e, cut->token_, 0);
      if (!progress.ok()) co_return progress.status();
      if (drop) {
        EXPECT_TRUE(absl::IsUnavailable(next.status()));
        EXPECT_EQ(progress->acknowledged_frame_, 1u);
        EXPECT_EQ(progress->acknowledged_position_, 0u);
        EXPECT_EQ(progress->retained_bytes_, initial->retained_bytes_);
      } else {
        if (!next.ok()) co_return next.status();
        EXPECT_TRUE(*next);
        EXPECT_EQ(progress->acknowledged_frame_, 2u);
        EXPECT_EQ(progress->acknowledged_position_, 1u);
        EXPECT_EQ(progress->retained_bytes_, 0u);
      }
    }
    co_return co_await Source::Cancel(e, cut->token_);
  }

  // Retain the packet stream for a separate target process. On the first
  // connection accept twelve complete events before dropping every ACK.
  // A stop-and-wait sender cannot make it to the twelfth packet.
  Task<absl::Status> Window(const SlotTransferSession& s, Writer& spool,
                            unsigned packets, bool disconnect) {
    auto& worker = *bycorf::ThisWorker().self_;
    bycorf::TcpListener listener;
    auto port = BindLoopback(worker, listener);
    if (!port.ok()) co_return port.status();
    absl::Cleanup close_listener = [&] { (void)listener.Close(); };
    auto client = co_await bycorf::ConnectTcp(worker, "127.0.0.1", *port, 5s);
    if (!client.ok()) co_return client.status();
    absl::Cleanup close = [&] { (void)client->Close(); };
    auto peer = co_await listener.Accept();
    if (!peer.ok()) co_return peer.status();
    bycorf::TcpStream server(*peer);
    absl::Status received;
    bool done = false;
    bycorf::AsyncNotification wait;
    auto read = [&]() -> Task<absl::Status> {
      absl::Cleanup finish = [&] {
        (void)server.Close();
        done = true;
        wait.NotifyAll(worker);
      };
      for (unsigned i = 0; i < packets; ++i) {
        std::string header(8, 0);
        received = co_await transfer::ReadExact(
            server, std::as_writable_bytes(std::span(header)),
            "truncated packet size");
        if (!received.ok()) break;
        std::uint64_t size;
        if (!Reader{header}.U(size) || size < 136 ||
            size > 136 + Transfer::kFragmentBytes) {
          received = absl::DataLossError("bad packet size");
          break;
        }
        std::string packet(size, 0);
        received = co_await transfer::ReadExact(
            server, std::as_writable_bytes(std::span(packet)),
            "truncated packet");
        if (!received.ok()) break;
        spool.Blob(packet);
        if (disconnect) continue;
        received =
            co_await server.WriteAll(std::as_bytes(std::span(packet)).last(32));
        if (!received.ok()) break;
      }
      co_return absl::OkStatus();
    };
    worker.Spawn(read());
    auto sent = co_await Transfer::SendWindow(storage_, s, 0, *client, 2s);
    if (!sent.ok()) client->Abort();
    while (!done) co_await wait.Wait();
    if (!received.ok()) co_return received;
    if (disconnect) {
      EXPECT_FALSE(sent.ok());
      EXPECT_FALSE(absl::IsDeadlineExceeded(sent.status()));
    } else {
      if (!sent.ok()) co_return sent.status();
      EXPECT_EQ(*sent, packets == 12 ? 12u : 1u);
    }
    co_return absl::OkStatus();
  }

  Task<absl::Status> Pipeline(const SlotTransferSession& s, Writer& spool) {
    auto& e = storage_;
    const auto tag = "{" + Key(8000) + "}wire";
    for (unsigned i = 0; i < 12; ++i) {
      auto status = co_await Put(e, tag + std::to_string(i), "selected");
      if (!status.ok()) co_return status;
    }
    const auto& token = s.cut_.token_;
    auto start = Source::Progress(e, token, 0);
    if (!start.ok()) co_return start.status();
    const auto offset = spool.bytes.size();
    auto st = co_await Window(s, spool, 12, true);
    if (!st.ok()) co_return st;
    auto lost = Source::Progress(e, token, 0);
    if (!lost.ok()) co_return lost.status();
    EXPECT_EQ(lost->inflight_frames_, 12u);
    EXPECT_EQ(lost->acknowledged_frame_, start->acknowledged_frame_);
    EXPECT_EQ(lost->retained_bytes_, start->retained_bytes_);
    auto retry = spool.bytes.size();
    st = co_await Window(s, spool, 12, false);
    if (!st.ok()) co_return st;
    EXPECT_EQ(spool.bytes.substr(offset, retry - offset),
              spool.bytes.substr(retry));
    auto acked = Source::Progress(e, token, 0);
    if (!acked.ok()) co_return acked.status();
    EXPECT_EQ(acked->inflight_frames_, 0u);
    EXPECT_EQ(acked->retained_bytes_, 0u);
    EXPECT_EQ(acked->sent_bytes_ - start->sent_bytes_,
              spool.bytes.size() - offset);
    EXPECT_EQ(acked->acknowledged_frame_, start->acknowledged_frame_ + 12);
    // Even a one-frame window must replay unchanged. A newer write
    // arriving during reconnect belongs to the next window.
    st = co_await Put(e, tag, "before");
    if (!st.ok()) co_return st;
    const auto single = spool.bytes.size();
    st = co_await Window(s, spool, 1, true);
    if (!st.ok()) co_return st;
    st = co_await Put(e, tag, "after");
    if (!st.ok()) co_return st;
    const auto resend = spool.bytes.size();
    st = co_await Window(s, spool, 1, false);
    if (!st.ok()) co_return st;
    EXPECT_EQ(spool.bytes.substr(single, resend - single),
              spool.bytes.substr(resend));
    st = co_await Window(s, spool, 1, false);
    if (!st.ok()) co_return st;

    // One event spans more than the sixteen network credits.
    st = co_await Put(e, tag, std::string(20 * Transfer::kFragmentBytes, 'w'));
    if (!st.ok()) co_return st;
    co_return co_await Window(s, spool, 21, false);
  }

  Task<absl::Status> Send() {
    auto& e = storage_;
    auto s = Offer();
    s.source_storage_ = e.StorageSetId();
    const bool rolling = action_ == Action::kSendRolling;
    s.plan_.rolling_snapshot_ = rolling;
    const bool dense = action_ == Action::kSendDense;
    absl::Status status;
    if (dense) {
      s.plan_.staging_bytes_ = kDenseBudget;
      status = co_await FillSlot(7998);
      if (!status.ok()) co_return status;
      status = co_await Put(e, "{" + Key(8000) + "}x", "old");
    } else {
      status = co_await Values('a');
      if (rolling && status.ok()) {
        // The encoded hash exceeds both staging and log limits. Both
        // ends must make progress with only one chunk admitted at a time.
        unsigned next = 0;
        auto page = [&]() -> Task<absl::StatusOr<CollectionPage>> {
          CollectionPage p;
          p.value_type_ = ValueType::kHash;
          for (unsigned j = 0; j < 96; ++j, ++next)
            p.fields_.push_back({std::to_string(next), std::string(900, 'v')});
          p.done_ = next == 4800;
          co_return p;
        };
        auto put = co_await e.RestoreCollectionValue(
            0, "{" + Key(8000) + "}large", ValueType::kHash, 0, true, 4800,
            page);
        if (!put.ok()) co_return put.status();
      }
    }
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
    // Queue a later partition first. The whole two-key transaction on
    // 8000 should cross as soon as that partition's baseline is complete.
    status = co_await Put(e, recreated, "intermediate");
    if (!status.ok()) co_return status;
    bool submitted = !rolling;
    if (submitted) {
      status = co_await Transaction();
      if (!status.ok()) co_return status;
    }
    bool early = false;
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
        if (flow == 0 && !early) {
          auto frame = co_await Source::Peek(e, s.cut_.token_, flow);
          if (!frame.ok()) co_return frame.status();
          if (!submitted && *frame &&
              (*frame)->kind_ == SlotCaptureKind::kSnapshot) {
            // The transaction takes ownership of the as-yet unseen y.
            auto write = co_await Transaction();
            if (!write.ok()) co_return write;
            submitted = true;
          }
          if (*frame && (*frame)->kind_ == SlotCaptureKind::kDelta) {
            EXPECT_NE((*frame)->txid_, 0u);
            EXPECT_EQ((*frame)->records_.size(), 2u);
            EXPECT_EQ((*frame)->snapshot_limit_, rolling ? 8000u : 8002u);
            Transfer::Exchange lose = [&](std::string_view packet)
                -> Task<absl::StatusOr<std::string>> {
              w.Blob(packet);
              co_return absl::UnavailableError("lost interleaved ACK");
            };
            auto missed = co_await Transfer::SendNext(e, s, flow, lose);
            EXPECT_TRUE(absl::IsUnavailable(missed.status()));
            auto progress = Source::Progress(e, s.cut_.token_, flow);
            if (!progress.ok()) co_return progress.status();
            EXPECT_FALSE(progress->snapshot_complete_);
            EXPECT_EQ(progress->acknowledged_position_, 0u);
            early = true;
          }
        }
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
    EXPECT_TRUE(early);
    if (rolling) {
      status = co_await Pipeline(s, w);
      if (!status.ok()) co_return status;
      // A full after-image here would overflow the approved log by
      // itself. The target has the predecessor, so a field edit suffices.
      auto key = "{" + Key(8000) + "}large";
      HashOperation op;
      op.kind_ = HashOperationKind::kSet;
      op.fields_.push_back("371");
      op.values_.push_back("updated");
      auto changed = co_await e.ExecuteHash(0, key, op);
      if (!changed.ok()) co_return changed.status();
      EXPECT_TRUE(changed->changed_);
      auto edit = co_await Source::Peek(e, s.cut_.token_, 0);
      if (!edit.ok()) co_return edit.status();
      if (!*edit || (*edit)->kind_ != SlotCaptureKind::kHashEdit)
        co_return absl::InternalError("missing hash field projection");
      const auto offset = w.bytes.size();
      status = co_await pump(0);
      if (!status.ok()) co_return status;
      EXPECT_LT(w.bytes.size() - offset, 512u);

      // A successful NX, HDEL, SADD and SREM must each publish a single
      // effect. The receiver checks cardinality after each one, even if
      // the two operations on a given key cancel each other out.
      const auto set_key = "{" + Key(8000) + "}" +
                           std::to_string(static_cast<int>(ValueType::kSet));
      for (bool hash : {true, false}) {
        for (bool remove : {false, true}) {
          HashOperation point;
          point.fields_.push_back("temporary");
          point.kind_ =
              hash ? HashOperationKind::kSetIfAbsent : HashOperationKind::kSet;
          if (remove)
            point.kind_ = HashOperationKind::kDelete;
          else
            point.values_.push_back(hash ? "one" : "");
          auto result = co_await (hash ? e.ExecuteHash(0, key, point)
                                       : e.ExecuteSet(0, set_key, point));
          if (!result.ok()) co_return result.status();
          EXPECT_TRUE(result->changed_);
          auto effect = co_await Source::Peek(e, s.cut_.token_, 0);
          if (!effect.ok()) co_return effect.status();
          if (!*effect || (*effect)->kind_ != SlotCaptureKind::kHashEdit)
            co_return absl::InternalError("missing field projection");
          const auto before = w.bytes.size();
          status = co_await pump(0);
          if (!status.ok()) co_return status;
          EXPECT_LT(w.bytes.size() - before, 512u);
        }
      }
    }
    if (dense) {
      // Grow the moving slot through deltas after its baseline. This
      // isolates seal accounting from the snapshot's dirty-key map.
      status = co_await FillSlot(8000);
      if (!status.ok()) co_return status;
    } else {
      EXPECT_TRUE(retried_);
      status = co_await Values('b');
      if (!status.ok()) co_return status;
    }
    for (const auto& key : {deleted, recreated}) {
      auto removed = co_await e.Delete(0, key);
      if (!removed.ok()) co_return removed.status();
    }
    status = co_await Put(e, recreated, "new");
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
    // Only the STORE destination intersects the cut. Checking it inside
    // the storage write would let the preceding INCR commit first.
    ConnectionContext pending_store;
    pending_store.conn_id_ = 81;
    const auto stable = "{" + Key(7998) + "}stable";
    const auto input = "{" + Key(7998) + "}input";
    EXPECT_EQ((co_await Dispatch(pending_store, "ZADD", input, "1", "a"))
                  .value_or(""),
              ":1\r\n");
    EXPECT_EQ((co_await Dispatch(pending_store, "MULTI")).value_or(""),
              "+OK\r\n");
    EXPECT_EQ((co_await Dispatch(pending_store, "INCR", stable)).value_or(""),
              "+QUEUED\r\n");
    EXPECT_EQ(
        (co_await Dispatch(pending_store, "ZUNIONSTORE", Key(8000), "1", input))
            .value_or(""),
        "+QUEUED\r\n");

    // Admission before the stop cannot authorize a later EXEC. A WATCH
    // participates even when the queued command only names an unmoved slot.
    ConnectionContext queued, watched;
    queued.conn_id_ = 71;
    watched.conn_id_ = 72;
    EXPECT_EQ((co_await Dispatch(queued, "MULTI")).value_or(""), "+OK\r\n");
    EXPECT_EQ(
        (co_await Dispatch(queued, "SET", Key(8000), "late")).value_or(""),
        "+QUEUED\r\n");
    EXPECT_EQ((co_await Dispatch(watched, "WATCH", Key(8000))).value_or(""),
              "+OK\r\n");
    EXPECT_EQ((co_await Dispatch(watched, "MULTI")).value_or(""), "+OK\r\n");
    EXPECT_EQ(
        (co_await Dispatch(watched, "SET", Key(7998), "late")).value_or(""),
        "+QUEUED\r\n");
    // A dormant pop on a different owner holds no admission. It must
    // recheck the new mask even if the list never receives a value.
    ConnectionContext waiting;
    waiting.conn_id_ = 73;
    bool woke = false;
    auto pop = [&]() -> Task<absl::Status> {
      auto r =
          co_await Dispatch(waiting, "BLPOP", "{" + Key(8001) + "}wait", "10");
      EXPECT_TRUE(r.value_or("").starts_with("-TRYAGAIN")) << r.value_or("");
      woke = true;
      co_return absl::OkStatus();
    };
    auto& worker = *bycorf::ThisWorker().self_;
    worker.Spawn(pop());
    auto limit = std::chrono::steady_clock::now() + 5s;
    while (!(co_await CollectWorkerMetrics()).blocked_clients_ && !woke) {
      if (std::chrono::steady_clock::now() > limit) std::_Exit(61);
      (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
    }
    EXPECT_FALSE(woke);
    Source::WriteAdmission pending;
    EXPECT_TRUE(pending.Select(e, s.plan_.claim_.slots_.front()));
    const auto generation = SlotImportTestPeer::SystemGeneration(e);
#if LAVIK_FAULTS_ENABLED
    if (dense)
      status = co_await StopWithRead(s, *stop);
    else
#endif
      status = co_await Transfer::StopSource(e, s, *stop, SampleA);
    while (!woke) {
      if (std::chrono::steady_clock::now() > limit) std::_Exit(62);
      (co_await bycorf::SleepFor(worker, 1ms)).IgnoreError();
    }
    if (!status.ok()) co_return status;
    EXPECT_TRUE(e.SlotTransferPaused());
    auto store_exec = co_await Dispatch(pending_store, "EXEC");
    EXPECT_TRUE(store_exec.value_or("").starts_with("-TRYAGAIN"))
        << store_exec.value_or("");
    EXPECT_EQ((co_await Dispatch(pending_store, "GET", stable)).value_or(""),
              "$-1\r\n");
    for (auto* ctx : {&queued, &watched}) {
      auto res = co_await Dispatch(*ctx, "EXEC");
      EXPECT_TRUE(res.value_or("").starts_with("-TRYAGAIN"))
          << res.value_or("");
      EXPECT_FALSE(ctx->in_multi_);
      EXPECT_TRUE(ctx->watched_.empty());
    }
    // Owner 1 has an empty tail. Even these successful writes must not
    // append a Skip after the final position has been sampled.
    status = co_await CheckServing(false);
    if (!status.ok()) co_return status;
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
    // Flow 1 has a zero-length tail. Simulate losing its EndCut ACK after
    // delivery. Its position already matches, but sealing must still fail.
    Transfer::Exchange lose_end =
        [&](std::string_view bytes) -> Task<absl::StatusOr<std::string>> {
      w.Blob(bytes);
      co_return absl::UnavailableError("lost EndCut ACK");
    };
    auto lost_end = co_await bycorf::SubmitTaskTo(
        1, [&] { return Transfer::SendNext(e, s, 1, lose_end); });
    EXPECT_TRUE(absl::IsUnavailable(lost_end.status()));
    EXPECT_FALSE((co_await Transfer::SealSource(e, s)).ok());
    status = co_await Put(e, "{" + Key(7998) + "}retry", "during-retry");
    if (!status.ok()) co_return status;
    status = co_await bycorf::SubmitTaskTo(1, [&] { return pump(1); });
    if (!status.ok()) co_return status;
    auto seal = co_await Transfer::SealSource(e, s);
    if (!seal.ok()) co_return seal.status();
    EXPECT_GE(seal->positions_[0], dense ? 4u : 8u);
    EXPECT_EQ(seal->positions_.at(1), 0u);
    EXPECT_NE(seal->transcript_, SlotDigest{});
    EXPECT_EQ(seal->source_, *SampleA());
    EXPECT_EQ(seal->phase_, SlotSealPhase::kSealed);
    auto invalid = *seal;
    invalid.stop_index_ = invalid.claim_index_;
    EXPECT_FALSE(Transfer::Evidence(s, &invalid).ok());
    invalid = *seal;
    invalid.source_.flow_cursors_.pop_back();
    EXPECT_FALSE(Transfer::Evidence(s, &invalid).ok());
    invalid = *seal;
    invalid.transcript_ = {};
    EXPECT_FALSE(Transfer::Evidence(s, &invalid).ok());
    auto replay = co_await Transfer::SealSource(e, s);
    if (!replay.ok()) co_return replay.status();
    EXPECT_EQ(*replay, *seal);
    EXPECT_EQ(SlotImportTestPeer::SystemGeneration(e), generation);
    auto wrong = *stop;
    wrong.session_[0] ^= 1;
    EXPECT_FALSE((co_await Transfer::Abort(e, s.plan_.claim_, wrong, 50)).ok());
    EXPECT_TRUE(e.SlotTransferPaused());
    if (action_ == Action::kReleaseSource) {
      // The control connection was lost, but the process and gate survived.
      // Meta has already forgotten ActiveMove. No Abort is delivered here.
      const auto& id = s.plan_.claim_.id_;
      auto lease =
          std::make_shared<LeaseDeadline>(std::chrono::nanoseconds::max());
      SlotSourceRelease release{
          .cluster_root_ = id.cluster_root_,
          .genesis_commit_index_ = id.genesis_commit_index_,
          .group_ = id.source_group_,
          .assignment_ = s.plan_.source_assignment_,
          .released_seq_ = id.resize_seq_,
          .owned_ = s.plan_.source_owned_,
          .lease_ = lease};
      auto rejected = [&](const SlotSourceRelease& view) -> Task<absl::Status> {
        auto result = co_await Transfer::ReconcileSource(e, view);
        EXPECT_TRUE(e.SlotTransferPaused(8000));
        EXPECT_TRUE(Source::Active(e));
        EXPECT_EQ(Transfer::Inspect(e), *seal);
        co_return result;
      };
      auto stale = release;
      --stale.released_seq_;
      EXPECT_TRUE((co_await rejected(stale)).ok());
      stale = release;
      ++stale.cluster_root_[0];
      EXPECT_TRUE((co_await rejected(stale)).ok());
      stale = release;
      ++stale.genesis_commit_index_;
      EXPECT_TRUE((co_await rejected(stale)).ok());
      stale = release;
      stale.group_ = id.target_group_;
      EXPECT_TRUE((co_await rejected(stale)).ok());
      stale = release;
      ++stale.assignment_[0];
      EXPECT_TRUE((co_await rejected(stale)).ok());
      stale = release;
      stale.owned_.reset(s.plan_.claim_.slots_.back());
      EXPECT_TRUE((co_await rejected(stale)).ok());
      stale = release;
      stale.lease_.reset();
      EXPECT_TRUE((co_await rejected(stale)).ok());
      stale.lease_ =
          std::make_shared<LeaseDeadline>(std::chrono::nanoseconds(1));
      EXPECT_TRUE((co_await rejected(stale)).ok());
      lease->Revoke();
      EXPECT_TRUE((co_await rejected(release)).ok());
      EXPECT_FALSE((co_await Put(e, Key(8000), "blocked")).ok());
      release.lease_ =
          std::make_shared<LeaseDeadline>(std::chrono::nanoseconds::max());
      status = co_await Transfer::ReconcileSource(e, release);
      if (!status.ok()) co_return status;
      EXPECT_FALSE(e.SlotTransferPaused());
      EXPECT_FALSE(Source::Active(e));
      EXPECT_FALSE(Transfer::Inspect(e));
      EXPECT_EQ(SlotImportTestPeer::SystemGeneration(e), generation);
      EXPECT_TRUE((co_await Transfer::ReconcileSource(e, release)).ok());
      EXPECT_FALSE((co_await Transfer::StopSource(e, s, *stop, SampleA)).ok());
      EXPECT_FALSE((co_await Source::Begin(e, s.plan_, View())).ok());
      status = co_await Put(e, Key(8000), "resumed");
      if (!status.ok()) co_return status;
      auto next = s.plan_;
      ++next.claim_.id_.resize_seq_;
      ++next.claim_.id_.operation_id_[0];
      next.claim_.id_.claim_index_ = 60;
      auto fresh = co_await Source::Begin(e, next, View());
      if (!fresh.ok()) co_return fresh.status();
      EXPECT_TRUE((co_await Transfer::ReconcileSource(e, release)).ok());
      EXPECT_TRUE(Source::Active(e));
      // A may have missed several releases since its previous projection.
      release.released_seq_ = next.claim_.id_.resize_seq_ + 1;
      status = co_await Transfer::ReconcileSource(e, release);
      EXPECT_FALSE(Source::Active(e));
      co_return status;
    }
    if (action_ == Action::kAbortSource) {
      status = co_await Transfer::Abort(e, s.plan_.claim_, *stop, 50);
      if (!status.ok()) co_return status;
      EXPECT_FALSE(e.SlotTransferPaused());
      EXPECT_FALSE(Transfer::Inspect(e));
      EXPECT_EQ(SlotImportTestPeer::SystemGeneration(e), generation);
      co_return co_await Put(e, Key(8000), "resumed");
    }
    SaveOffer(s, *seal);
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
    if (action_ == Action::kPacedCancel || action_ == Action::kPacedRetry ||
        action_ == Action::kAckTimeout || action_ == Action::kAckCancel)
      co_return co_await PacedSend();
    if (action_ == Action::kCrashSourceStop || action_ == Action::kInit ||
        action_ == Action::kAbortSource || action_ == Action::kReleaseSource ||
        action_ == Action::kSend || action_ == Action::kSendRolling ||
        action_ == Action::kSendDense) {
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
    if (action_ == Action::kRestartSourceWithoutAbort) {
      // Target retirement may already have removed the Abort projection.
      // Exercise the local gate after readmission without replaying Abort
      // or loading the old offer, even when the source had sealed its cut.
      EXPECT_FALSE(Transfer::Inspect(e));
      EXPECT_FALSE(e.SlotTransferPaused());
      EXPECT_FALSE(e.SlotTransferPaused(8000));
      ConnectionContext client;
      client.conn_id_ = 91;
      const auto key = Key(8000);
      EXPECT_EQ((co_await Dispatch(client, "SET", key, "resumed")).value_or(""),
                "+OK\r\n");
      EXPECT_EQ((co_await Dispatch(client, "GET", key)).value_or(""),
                "$7\r\nresumed\r\n");
      co_return absl::OkStatus();
    }
    SlotSeal sealed;
    const auto s = ReadOffer(sealed);
    auto stop = Transfer::Evidence(s, &sealed);
    if (!stop.ok()) co_return stop.status();
    stop->target_stop_index_ = 40;
    if (action_ == Action::kRestartA || action_ == Action::kRestartB ||
        action_ == Action::kRestartLostSeal ||
        action_ == Action::kRestartPartial ||
        action_ == Action::kRestartReceiving) {
      EXPECT_FALSE(Transfer::Inspect(e));
      EXPECT_FALSE(e.SlotTransferPaused());
      if (action_ == Action::kRestartA) {
        EXPECT_FALSE((co_await Transfer::SealSource(e, s)).ok());
        EXPECT_FALSE(
            (co_await Transfer::StopSource(e, s, *stop, SampleA)).ok());
      } else {
        EXPECT_FALSE((co_await Transfer::Attach(e, s)).ok());
        EXPECT_FALSE(
            (co_await Transfer::SealTarget(e, s, *stop, sealed, SampleB)).ok());
        auto import = e.GetImportState();
        if (!import || !import->receiver_used_)
          co_return absl::DataLossError("lost consumed Claim");
        EXPECT_EQ(import->phase_, SlotImportPhase::kImporting);
        if (action_ != Action::kRestartReceiving) {
          auto value = co_await e.Get(0, active);
          if (!value.ok()) co_return value.status();
          EXPECT_EQ(AsText(value->value_bytes()),
                    action_ == Action::kRestartB ? "300" : "200");
          auto checked = co_await CheckImportedValues(s.plan_.staging_bytes_ ==
                                                      kDenseBudget);
          if (!checked.ok()) co_return checked;
        }
      }
      auto barrier =
          action_ == Action::kRestartReceiving ? SlotBarrier{} : *stop;
      EXPECT_FALSE((co_await Transfer::Abort(e, s.plan_.claim_, barrier,
                                             barrier.target_stop_index_))
                       .ok());
      auto status = co_await Transfer::Abort(e, s.plan_.claim_, barrier, 50);
      if (!status.ok()) co_return status;
      EXPECT_TRUE(
          (co_await Transfer::Abort(e, s.plan_.claim_, barrier, 50)).ok());
      if (action_ != Action::kRestartA) {
        EXPECT_FALSE((co_await Transfer::Attach(e, s)).ok());
        auto fresh = s;
        auto& id = fresh.plan_.claim_.id_;
        ++id.resize_seq_;
        ++id.operation_id_[0];
        id.claim_index_ = 60;
        fresh.cut_.token_.id_ = id;
        ++fresh.target_boot_[0];
        status =
            co_await e.ClaimImportPartitions(fresh.plan_.claim_, TargetView());
        if (!status.ok()) co_return status;
        status = co_await Transfer::Attach(e, fresh);
        if (!status.ok()) co_return status;
        co_return co_await Transfer::Abort(e, fresh.plan_.claim_, {}, 70);
      }
      co_return co_await Put(e, Key(8000), "resumed");
    }
    auto attach = co_await Transfer::Attach(e, s);
    if (!attach.ok()) co_return attach;
    EXPECT_TRUE((co_await Transfer::Attach(e, s)).ok());
    auto stale = s;
    stale.target_boot_[0]++;
    EXPECT_FALSE((co_await Transfer::Attach(e, stale)).ok());
    EXPECT_FALSE(
        (co_await Transfer::SealTarget(e, s, *stop, sealed, SampleB)).ok());
    EXPECT_FALSE(e.SlotTransferPaused());
    const bool dense = action_ == Action::kReceiveDense;
    if (dense) {
      auto filled = co_await FillSlot(9000);
      if (!filled.ok()) co_return filled;
    }
    auto data = Load(path_ + ".packets");
    Reader r{data};
    if (action_ == Action::kLateSnapshot ||
        action_ == Action::kPrematureDelta) {
      // Dense source starts with a one-packet baseline for x, then a
      // transaction replacing x and adding y. Forge a frame with the
      // expected number, position and checksums, isolating the handoff.
      const bool late = action_ == Action::kLateSnapshot;
      std::string snapshot, delta;
      if (!r.Blob(snapshot) || !r.Blob(delta))
        co_return absl::DataLossError("missing handoff packets");
      auto ack = co_await Transfer::Receive(e, snapshot);
      if (!ack.ok()) co_return ack.status();
      if (late) {
        ack = co_await Transfer::Receive(e, delta);
        if (!ack.ok()) co_return ack.status();
      }
      const auto& packet = late ? snapshot : delta;
      constexpr std::size_t header = 5 * 8 + 64;
      auto body = packet.substr(header, packet.size() - header - 32);
      Writer fields;
      if (late) {
        // Replay the old snapshot at the current delivery position.
        fields.U(1);
        fields.U(1);
        body.replace(8, fields.bytes.size(), fields.bytes);
      } else {
        // Leave the boundary on 8000 while sending its transaction.
        fields.U(8000);
        body.replace(5 * 8, fields.bytes.size(), fields.bytes);
      }
      Writer forged;
      forged.bytes = packet.substr(0, 8 + 32 + 8);  // magic, identity, flow
      forged.U(late ? 3 : 2);
      forged.U(body.size());
      forged.U(0);
      forged.Fixed(SlotHash(body));
      forged.bytes.append(body);
      forged.Fixed(SlotHash(forged.bytes));
      auto rejected = co_await Transfer::Receive(e, forged.bytes);
      EXPECT_TRUE(absl::IsDataLoss(rejected.status()));
      auto tag = "{" + Key(8000) + "}";
      auto x = co_await SlotImportTestPeer::ReadHidden(e, tag + "x");
      if (!x.ok()) co_return x.status();
      EXPECT_EQ(x->encoded_, late ? "x" : "old");
      auto y = co_await SlotImportTestPeer::ReadHidden(e, tag + "y");
      if (late) {
        if (!y.ok()) co_return y.status();
        EXPECT_EQ(y->encoded_, "y");
      } else {
        EXPECT_TRUE(absl::IsNotFound(y.status()));
      }
      co_return co_await Transfer::Abort(e, s.plan_.claim_, {}, 50);
    }
    int count = 0;
    while (!r.bytes.empty()) {
      std::string bytes;
      if (!r.Blob(bytes) || bytes.size() < 136)
        co_return absl::DataLossError("truncated test spool");
      if (!count++) {
        // Pin the wire bytes independently of the sender and decoder.
        // An unknown format with an otherwise correct digest must leave
        // the active session able to accept the original first fragment.
        EXPECT_EQ(std::string_view(bytes).substr(0, 8),
                  std::string_view("LSLOT1\0\0", 8));
        auto other = bytes;
        other[5] = '?';
        other.resize(other.size() - 32);
        Writer unknown;
        unknown.Fixed(SlotHash(other));
        other += unknown.bytes;
        auto rejected = co_await Transfer::Receive(e, other);
        EXPECT_TRUE(absl::IsFailedPrecondition(rejected.status()));
        other = bytes;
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
      if (action_ == Action::kAbortCollection) {
        // Disconnect after the first complete collection chunk. The
        // receiver owns an undecided transaction and its key lock here.
        Reader packet{bytes};
        std::uint64_t number, total, offset, part;
        packet.bytes.remove_prefix(48);
        if (!packet.U(number) || !packet.U(total) || !packet.U(offset))
          co_return absl::DataLossError("truncated stream test header");
        if (!offset && total >= 56) {
          packet.bytes.remove_prefix(32 + 48);
          if (packet.U(part))
            abort_at_ =
                part == static_cast<unsigned>(SnapshotRecord::Kind::kValueChunk)
                    ? number
                    : 0;
        }
        if (abort_at_ == number && offset + bytes.size() - 136 == total) {
          auto status = co_await Transfer::Abort(e, s.plan_.claim_, {}, 50);
          if (!status.ok()) co_return status;
          EXPECT_FALSE(e.SlotTransferPaused());
          EXPECT_EQ(e.LocalSize(0), 1u);
          auto updated = co_await Put(e, active, "after-abort");
          co_return updated;
        }
      }
      if (count == 2) {
        if (action_ == Action::kCrashReceiving) std::_Exit(86);
        auto status = co_await Put(e, active, "200");
        if (!status.ok()) co_return status;
      }
    }
    EXPECT_NE(action_, Action::kAbortCollection);
    EXPECT_GT(count, 12);
    auto absent = co_await e.Get(0, "{" + Key(8000) + "}str");
    EXPECT_TRUE(absl::IsNotFound(absent.status()));
    EXPECT_EQ(e.LocalSize(0), dense ? kDenseKeys + 1 : 1u);
    auto wrong = sealed;
    wrong.transcript_[0] ^= 1;
    EXPECT_FALSE(
        (co_await Transfer::SealTarget(e, s, *stop, wrong, SampleB)).ok());
    EXPECT_FALSE(e.SlotTransferPaused());
    // Even a matching Meta receipt for a different transcript or cut
    // cannot override B's own record of complete apply decisions.
    auto mismatch = *stop;
    mismatch.source_receipt_ = Transfer::Receipt(wrong);
    EXPECT_FALSE(
        (co_await Transfer::SealTarget(e, s, mismatch, wrong, SampleB)).ok());
    EXPECT_FALSE(e.SlotTransferPaused());
    wrong = sealed;
    ++wrong.positions_[1];
    mismatch.source_receipt_ = Transfer::Receipt(wrong);
    EXPECT_FALSE(
        (co_await Transfer::SealTarget(e, s, mismatch, wrong, SampleB)).ok());
    EXPECT_FALSE(e.SlotTransferPaused());
    const auto generation = SlotImportTestPeer::SystemGeneration(e);
    auto target = co_await Transfer::SealTarget(e, s, *stop, sealed, SampleB);
    if (!target.ok()) co_return target.status();
    EXPECT_TRUE(e.SlotTransferPaused());
    auto replay = co_await Transfer::SealTarget(e, s, *stop, sealed, SampleB);
    if (!replay.ok()) co_return replay.status();
    EXPECT_EQ(*target, *replay);
    EXPECT_EQ(SlotImportTestPeer::SystemGeneration(e), generation);
    auto serving = co_await CheckServing(true);
    if (!serving.ok()) co_return serving;
    if (action_ == Action::kAbortTarget) {
      auto wrong_stop = *stop;
      ++wrong_stop.target_stop_index_;
      EXPECT_FALSE(
          (co_await Transfer::Abort(e, s.plan_.claim_, wrong_stop, 50)).ok());
      EXPECT_TRUE(e.SlotTransferPaused());
      auto status = co_await Transfer::Abort(e, s.plan_.claim_, *stop, 50);
      if (!status.ok()) co_return status;
      EXPECT_FALSE(e.SlotTransferPaused());
      EXPECT_FALSE(Transfer::Inspect(e));
      EXPECT_EQ(e.GetImportState()->phase_, SlotImportPhase::kRetired);
      co_return absl::OkStatus();
    }
    auto late = co_await Put(e, active, "300");
    if (!late.ok()) co_return late;
    // A later durable write to B's incumbent slot must not invalidate the
    // live migration receipt or get rolled back by recovery.
    auto durable = co_await e.MakeDurable(*SampleB(), {});
    if (!durable.ok()) co_return durable;
    if (s.plan_.rolling_snapshot_) {
      auto large = co_await SlotImportTestPeer::ReadHidden(
          e, "{" + Key(8000) + "}large");
      if (!large.ok()) co_return large.status();
      EXPECT_GT(large->encoded_.size(), s.plan_.staging_bytes_);
      auto hash = DecodeHashValue(large->encoded_);
      if (!hash.ok()) co_return hash.status();
      EXPECT_EQ(hash->entries_.size(), 4800u);
      bool updated = false;
      for (const auto& field : hash->entries_) {
        if (field.field_ == "371") {
          EXPECT_EQ(field.value_, "updated");
          updated = true;
        } else if (field.value_ != std::string(900, 'v')) {
          co_return absl::DataLossError("large hash field changed");
        }
      }
      EXPECT_TRUE(updated);
      auto key = "{" + Key(8000) + "}wire";
      auto wire = co_await SlotImportTestPeer::ReadHidden(e, key);
      if (!wire.ok()) co_return wire.status();
      EXPECT_TRUE(wire->encoded_ ==
                  std::string(20 * Transfer::kFragmentBytes, 'w'));
    }
    auto checked = co_await CheckImportedValues(dense);
    if (!checked.ok()) co_return checked;
    EXPECT_EQ(target->source_, sealed.source_);
    EXPECT_EQ(target->positions_, sealed.positions_);
    EXPECT_EQ(target->transcript_, sealed.transcript_);
    EXPECT_EQ(target->source_receipt_, Transfer::Receipt(sealed));
    EXPECT_EQ(target->target_frontier_, *SampleB());
    auto pair = Transfer::Evidence(s, &sealed, &*target);
    if (!pair.ok()) co_return pair.status();
    EXPECT_EQ(pair->target_receipt_, Transfer::Receipt(*target));
    auto coverage = *target;
    coverage.slots_.pop_back();
    EXPECT_FALSE(Transfer::Evidence(s, &sealed, &coverage).ok());
    coverage.slots_.push_back(coverage.slots_.back());
    EXPECT_FALSE(Transfer::Evidence(s, &sealed, &coverage).ok());
    auto invalid = *target;
    invalid.target_frontier_.flow_cursors_[0] = 0;
    EXPECT_FALSE(Transfer::Evidence(s, &sealed, &invalid).ok());
    invalid = *target;
    invalid.epochs_ = {};
    EXPECT_FALSE(Transfer::Evidence(s, &sealed, &invalid).ok());
    auto tampered = *target;
    ++tampered.positions_[0];
    EXPECT_FALSE(Transfer::Evidence(s, &sealed, &tampered).ok());
    target->transcript_[0] ^= 1;
    EXPECT_FALSE(Transfer::Evidence(s, &sealed, &*target).ok());
    co_return absl::OkStatus();
  }
  std::uint64_t abort_at_ = 0;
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
    setenv("LAVIK_CRASH_POINT", "slot-stop", 1);
  if (action == Action::kCrashSeal)
    setenv("LAVIK_CRASH_POINT", "slot-sealed", 1);

  if (action == Action::kSendDense) {
    setenv("LAVIK_DB_OPERATION_HOLD_KEY", Key(8004).c_str(), 1);
    setenv("LAVIK_DB_OPERATION_HOLD_FILE", (path + ".hold").c_str(), 1);
  }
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
  InitStorage(&storage, nullptr);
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
    for (const char* suffix : {".id", ".offer", ".packets", ".hold"})
      unlink((files_[0] + suffix).c_str());
  }

  void Boot(Action action) {
    SCOPED_TRACE(std::to_string(static_cast<int>(action)));
    // Each cold start needs its own Bycorf workers and TxRuntime.
    ASSERT_EXIT(
        {
          auto off =
              (action == Action::kCrashSourceStop ||
               action == Action::kAbortSource ||
               action == Action::kRestartSourceWithoutAbort ||
               action == Action::kReleaseSource || action == Action::kSend ||
               action == Action::kSendRolling || action == Action::kSendDense ||
               action == Action::kPacedCancel ||
               action == Action::kPacedRetry || action == Action::kAckCancel ||
               action == Action::kAckTimeout || action == Action::kRestartA)
                  ? 2
                  : 0;
          RunChild({files_[off], files_[off + 1]}, action, files_[0]);
          std::_Exit(testing::Test::HasFailure() ? 1 : 0);
        },
        testing::ExitedWithCode(Crashes(action) ? 86 : 0), "");
  }
  std::vector<std::string> files_;
};

TEST_F(SlotTransferTest, WindowTimeoutPreservesUnconfirmedFrame) {
  Boot(Action::kInit);
  Boot(Action::kAckTimeout);
}
TEST_F(SlotTransferTest, WindowCancelJoinsBlockedAckReader) {
  Boot(Action::kInit);
  Boot(Action::kAckCancel);
}
TEST_F(SlotTransferTest, RollingAbortDiscardsPartialCollection) {
  Boot(Action::kInit);
  Boot(Action::kSendRolling);
  Boot(Action::kAbortCollection);
}
TEST_F(SlotTransferTest, RollingSnapshotTransactionAllTypesAndRecovery) {
  Boot(Action::kInit);
  Boot(Action::kSendRolling);
  Boot(Action::kReceive);
  Boot(Action::kRestartB);
  Boot(Action::kRestartA);
}
TEST_F(SlotTransferTest, SnapshotAllTypesDeltasIdempotentSealAndRecovery) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kReceive);
  Boot(Action::kRestartB);
  Boot(Action::kRestartA);
}
TEST_F(SlotTransferTest, SealAndReplayAreIndependentOfSlotCardinality) {
  Boot(Action::kInit);
  Boot(Action::kSendDense);
  Boot(Action::kReceiveDense);
  Boot(Action::kRestartB);
  Boot(Action::kRestartA);
}
TEST_F(SlotTransferTest, LostAcksChargeEveryRetransmittedFragment) {
  Boot(Action::kInit);
  Boot(Action::kPacedRetry);
}
TEST_F(SlotTransferTest, CancellationDrainsAPacedRetry) {
  Boot(Action::kInit);
  Boot(Action::kPacedCancel);
}
TEST_F(SlotTransferTest, LateSnapshotCannotOverwriteAnInterleavedTransaction) {
  Boot(Action::kInit);
  Boot(Action::kSendDense);
  Boot(Action::kLateSnapshot);
}
TEST_F(SlotTransferTest, TransactionCannotPrecedeItsPartitionHandoff) {
  Boot(Action::kInit);
  Boot(Action::kSendDense);
  Boot(Action::kPrematureDelta);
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
TEST_F(SlotTransferTest, AbortReleasesLiveSourceWithoutRootWrite) {
  Boot(Action::kInit);
  Boot(Action::kAbortSource);
}
TEST_F(SlotTransferTest, ReconnectReleasesOnlyTheRetiredSourceWithoutAbort) {
  Boot(Action::kInit);
  Boot(Action::kReleaseSource);
}
TEST_F(SlotTransferTest, SourceRestartsAfterMissingAbortAndTargetRetires) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kAbortTarget);
  Boot(Action::kRestartSourceWithoutAbort);
}
TEST_F(SlotTransferTest, CannotResumeAfterLosingReceiverWindow) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kCrashReceiving);
  Boot(Action::kRestartReceiving);
}
#if LAVIK_FAULTS_ENABLED
TEST_F(SlotTransferTest, SourceCrashBeforeEndCutDiscardsStop) {
  Boot(Action::kInit);
  Boot(Action::kCrashSourceStop);
  ASSERT_NE(access((files_[0] + ".offer").c_str(), F_OK), 0);
  Boot(Action::kRestartSourceWithoutAbort);
}
TEST_F(SlotTransferTest, TargetCrashAfterFlushRequiresFreshClaim) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kCrashStop);
  Boot(Action::kRestartPartial);
}
TEST_F(SlotTransferTest, LostSealReplyCannotBeReplayedAfterRestart) {
  Boot(Action::kInit);
  Boot(Action::kSend);
  Boot(Action::kCrashSeal);
  Boot(Action::kRestartLostSeal);
}
#endif
}  // namespace
}  // namespace lavik::storage
