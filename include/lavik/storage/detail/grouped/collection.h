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

#pragma once

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "absl/functional/function_ref.h"
#include "absl/status/statusor.h"
#include "lavik/containers/cow_array.h"
#include "lavik/containers/cow_map.h"
#include "lavik/containers/fenwick_tree.h"
#include "lavik/local_shared_ptr.h"
#include "lavik/storage/detail/collection_limits.h"
#include "lavik/storage/detail/grouped/hash.h"
#include "lavik/storage/format.h"
#include "lavik/storage/packed_values.h"

namespace lavik::storage {

// Sets use Hash prefix routing. Ordered pages hold List ranks, Sorted Set
// (score, member) order, Stream logical record keys, or fixed String segments.
// String counts measure bytes; other kinds count entries/logical records.
enum class OrderedCollectionKind : std::uint8_t {
  kList = 1,
  kSortedSet = 2,
  kStream = 3,
  kString = 4
};

inline constexpr std::size_t kStringGroupBytes = kCollectionGroupTargetBytes;

// String promotion follows the same value-size boundary as other collections.
// Long parent keys are shared through UUIDs, independently of segment size.
inline constexpr bool ShouldGroupString(std::size_t value_bytes) noexcept {
  return value_bytes >= kCollectionPromotionBytes;
}

constexpr ValueType OrderedValueType(OrderedCollectionKind kind) noexcept {
  switch (kind) {
    case OrderedCollectionKind::kList:
      return ValueType::kList;
    case OrderedCollectionKind::kSortedSet:
      return ValueType::kSortedSet;
    case OrderedCollectionKind::kString:
      return ValueType::kString;
    case OrderedCollectionKind::kStream:
      return ValueType::kStream;
  }
  return ValueType::kNone;
}

constexpr OrderedCollectionKind OrderedKind(ValueType type) noexcept {
  return type == ValueType::kString   ? OrderedCollectionKind::kString
         : type == ValueType::kStream ? OrderedCollectionKind::kStream
         : type == ValueType::kList   ? OrderedCollectionKind::kList
                                      : OrderedCollectionKind::kSortedSet;
}

// Random score/member edits need room on both sides of a Sorted Set split.
// End-grown layouts pack the side away from the insertion point instead;
// List prepends select that side through the splitter's reverse traversal.
constexpr double OrderedGroupSplitFillRatio(
    OrderedCollectionKind kind) noexcept {
  return kind == OrderedCollectionKind::kSortedSet ? 0.5 : 1.0;
}

struct OrderedCollectionEntry {
  std::string value_;
  double score_ =
      0;  // Lists/Streams require +0; indexed Lists omit it on disk.
  bool operator==(const OrderedCollectionEntry&) const noexcept = default;
};

// Borrows the encoded member bytes. The input page must remain alive and
// unchanged for the lifetime of this view.
struct OrderedCollectionEntryView {
  std::string_view value_;
  double score_ = 0;
};

struct OrderedGroupSnapshot;
struct OrderedGroupSplit;

// Skip insertion's member scan only when the caller has already proved
// absence from this page under the same logical root.
enum class SortedSetMemberAbsence : bool { kCheckSource, kVerified };

// An owned, immutable member sequence certified by the checked Sorted Set
// splitter. Moving the original vector preserves its allocations. Only const
// access escapes: changing an after-image requires a new mutable snapshot and
// full validation, not a flag that can outlive edits to public entries_.
class CheckedSortedSetEntries {
 public:
  CheckedSortedSetEntries(const CheckedSortedSetEntries&) = default;
  CheckedSortedSetEntries& operator=(const CheckedSortedSetEntries&) = default;
  CheckedSortedSetEntries(CheckedSortedSetEntries&&) noexcept = default;
  CheckedSortedSetEntries& operator=(CheckedSortedSetEntries&&) noexcept =
      default;
  std::span<const OrderedCollectionEntry> entries() const noexcept {
    return entries_;
  }

 private:
  friend absl::StatusOr<OrderedGroupSplit> SplitCheckedSortedSetGroup(
      OrderedGroupSnapshot group, std::uint64_t next_group_id,
      std::size_t target_bytes, double split_fill_ratio);
  explicit CheckedSortedSetEntries(std::vector<OrderedCollectionEntry> entries)
      : entries_(std::move(entries)) {}

  std::vector<OrderedCollectionEntry> entries_;
};

// A fully checked page held in one immutable byte block. Views share that
// block across snapshot copies/moves, so no physical read lease survives
// decoding and no member acquires its own string allocation. The owner and
// all snapshots stay on the key owner worker, including across suspension and
// destruction; only the checked decoder and topology-preserving point editor
// can construct this owner.
class EncodedSortedSetEntries {
 public:
  std::span<const OrderedCollectionEntryView> entries() const noexcept {
    return entries_;
  }
  std::string_view bytes() const noexcept { return *bytes_; }
  std::uint32_t version() const noexcept { return version_; }

 private:
  friend absl::StatusOr<OrderedGroupSnapshot> DecodeEncodedSortedSetGroup(
      std::string_view bytes);
  friend absl::StatusOr<std::optional<OrderedGroupSnapshot>>
  EditEncodedSortedSetGroup(const OrderedGroupSnapshot& page,
                            std::string_view member,
                            std::optional<double> before,
                            std::optional<double> after,
                            std::size_t target_bytes,
                            SortedSetMemberAbsence absence);
  EncodedSortedSetEntries(LocalSharedPtr<const std::string> bytes,
                          std::vector<OrderedCollectionEntryView> entries,
                          std::uint32_t version)
      : bytes_(std::move(bytes)),
        entries_(std::move(entries)),
        version_(version) {}
  // Declare the owner first so every borrowing view dies before its bytes.
  LocalSharedPtr<const std::string> bytes_;
  std::vector<OrderedCollectionEntryView> entries_;
  std::uint32_t version_;
};

struct OrderedCollectionRoot {
  OrderedCollectionKind kind_ = OrderedCollectionKind::kList;
  std::uint64_t incarnation_ = 0;
  std::uint64_t item_count_ = 0;
  std::uint64_t first_group_ = 0;
  std::uint64_t last_group_ = 0;
  std::uint64_t next_group_id_ = 1;
  std::uint32_t group_count_ = 0;
  // Root headers carry the replication command sequence; pages use this
  // independent revision so repeated mutations in one replayed command are
  // distinguishable. Zero denotes the command sequence for standalone codecs.
  std::uint64_t revision_ = 0;
  // Sorted Set roots bind a second, prefix-routed member -> score graph.
  // Required for Sorted Sets and absent for every other kind. Its revision
  // may lag when only ordered links changed; the v1 header records its
  // presence.
  std::optional<GroupedHashRoot> member_index_ = std::nullopt;
  // Stream pages count internal records, including metadata for empty streams.
  // The user-visible length is independent of that physical record count.
  std::optional<std::uint64_t> stream_length_ = std::nullopt;
  std::uint64_t logical_size() const noexcept {
    return stream_length_.value_or(item_count_);
  }
  bool operator==(const OrderedCollectionRoot&) const noexcept = default;
};

// An id is never reused within an incarnation. Links are part of the complete
// page snapshot; splitting/removing a page also writes affected neighbours in
// the same transaction. A page contains complete values, never a delta log.
struct OrderedGroupSnapshot {
  OrderedCollectionKind kind_ = OrderedCollectionKind::kList;
  std::uint64_t incarnation_ = 0;
  std::uint64_t id_ = 0;
  std::uint64_t previous_ = 0;
  std::uint64_t next_ = 0;
  bool retired_ = false;
  std::vector<OrderedCollectionEntry> entries_;
  // Command-local full String writes may borrow their caller's immutable
  // value instead of allocating one string/vector per segment. This is valid
  // only for live String pages with no entries_. The source must outlive all
  // page writes, including suspension; decoding always produces owned entries.
  // Routing directories and asynchronous commit receipts never retain it.
  std::optional<std::string_view> borrowed_string_ = std::nullopt;
  // Final Sorted Set after-images may own checked immutable entries instead
  // of entries_. Link/identity changes still undergo ordinary encoder checks;
  // member edits and rebalance must finish before this representation exists.
  std::optional<CheckedSortedSetEntries> checked_sorted_set_ = std::nullopt;
  // Ordinary point edits keep the complete, checked entry framing in one
  // owned block. Topology changes materialize mutable entries before planning.
  std::optional<EncodedSortedSetEntries> encoded_sorted_set_ = std::nullopt;
};

// Read either mutable-plan entries or a final checked Sorted Set after-image.
// The returned span borrows the snapshot and cannot modify its members.
// Encoded pages expose views through encoded_sorted_set_->entries() instead;
// a mutable planner must materialize them before using this owned-entry API.
inline std::span<const OrderedCollectionEntry> OrderedGroupEntries(
    const OrderedGroupSnapshot& group) noexcept {
  assert(!group.encoded_sorted_set_);
  return group.checked_sorted_set_ ? group.checked_sorted_set_->entries()
                                   : std::span(group.entries_);
}

// Returns a String segment's raw bytes from its owned or borrowed form. The
// caller must keep that form's owner alive and unchanged while using the view.
inline std::string_view OrderedStringBytes(
    const OrderedGroupSnapshot& group) noexcept {
  if (group.borrowed_string_) return *group.borrowed_string_;
  return group.entries_.empty()
             ? std::string_view{}
             : std::string_view(group.entries_.front().value_);
}

// String logical sizes count bytes, letting the shared directory validate
// aggregate lengths independently of the segment's ownership representation.
inline std::size_t OrderedGroupSize(
    const OrderedGroupSnapshot& group) noexcept {
  return group.kind_ == OrderedCollectionKind::kString
             ? OrderedStringBytes(group).size()
         : group.encoded_sorted_set_
             ? group.encoded_sorted_set_->entries().size()
             : OrderedGroupEntries(group).size();
}

inline constexpr std::size_t kOrderedGroupHeaderBytes = 64;
// Version 1 and Stream items store length/score before each value. Version 2
// Lists/Sorted Sets instead have tail arrays; their planners use the helpers
// below, including one extra end offset per live page.
inline constexpr std::size_t kOrderedEntryHeaderBytes = 12;
constexpr bool HasOrderedIndex(OrderedCollectionKind kind) noexcept {
  return kind == OrderedCollectionKind::kList ||
         kind == OrderedCollectionKind::kSortedSet;
}
constexpr std::size_t OrderedEntryOverhead(
    OrderedCollectionKind kind) noexcept {
  return kind == OrderedCollectionKind::kList ? 4 : 12;
}
constexpr std::size_t OrderedGroupFixedBytes(
    OrderedCollectionKind kind) noexcept {
  return kOrderedGroupHeaderBytes + (HasOrderedIndex(kind) ? 4 : 0);
}
inline constexpr std::size_t kOrderedCollectionRootBytes = 72;
inline constexpr std::size_t kGroupedStreamRootBytes =
    kOrderedCollectionRootBytes + 8;
inline constexpr std::size_t kIndexedSortedSetRootBytes =
    kOrderedCollectionRootBytes + kGroupedHashRootBytes;

struct OrderedGroupMetadata {
  OrderedCollectionKind kind_ = OrderedCollectionKind::kList;
  std::uint64_t incarnation_ = 0;
  std::uint64_t id_ = 0;
  std::uint64_t previous_ = 0;
  std::uint64_t next_ = 0;
  std::uint32_t item_count_ = 0;
  bool retired_ = false;
  // Derived from v1 entry headers or v2 score arrays, not additional fields.
  // List and retired pages use zero; live Sorted Set pages retain exact score
  // bounds.
  double min_score_ = 0;
  double max_score_ = 0;
  std::uint32_t version_ = 1;
};

// Recovery reads this checked envelope only after the outer-header winner and
// every present extent checksum are known. Entry payload syntax/order is
// validated by DecodeOrderedGroup when loaded; this parser never inspects
// values. Score bounds remain zero here; the streaming decoder below derives
// them.
absl::StatusOr<OrderedGroupMetadata> DecodeOrderedGroupMetadata(
    std::string_view prefix, std::size_t encoded_bytes);

// Reconstructs routing metadata from either page encoding in bounded
// space. Feed the complete payload in order, after verifying any physical
// checksum present on each fragment. Member bytes are skipped, never retained.
// This validates framing, all v2 offsets and numeric score order, not member
// uniqueness or equal-score member ordering; full page decoding checks those
// properties.
class OrderedGroupMetadataDecoder {
 public:
  explicit OrderedGroupMetadataDecoder(std::size_t encoded_bytes) noexcept
      : encoded_bytes_(encoded_bytes) {}
  absl::Status Read(std::string_view bytes);
  absl::StatusOr<OrderedGroupMetadata> Finish() const;

 private:
  std::size_t encoded_bytes_;
  std::size_t consumed_ = 0;
  std::size_t header_used_ = 0;
  std::size_t member_remaining_ = 0;
  std::uint32_t entries_ = 0;
  bool envelope_ready_ = false;
  bool failed_ = false;
  std::array<char, kOrderedGroupHeaderBytes> header_{};
  OrderedGroupMetadata metadata_;
  std::size_t data_bytes_ = 0;
  std::size_t previous_offset_ = 0;
  std::size_t scores_ = 0;
};

// The cursor validates before emitting any data and borrows immutable entry
// strings or a String segment's borrowed bytes. An extent writer can consume
// it without a second full-value copy. The input snapshot and any borrowed
// String source must outlive the cursor and remain unchanged.
// Live List/Sorted Set pages always emit v2, including encoded v1 inputs;
// String/Stream pages and retirement markers retain their current v1 format.
class OrderedGroupEncoder {
 public:
  static absl::StatusOr<OrderedGroupEncoder> Create(
      const OrderedGroupSnapshot& group);
  std::size_t encoded_bytes() const noexcept { return encoded_bytes_; }
  // Empty spans are data; nullopt is EOF. Header spans expire on Next/move.
  std::optional<std::string_view> Next() noexcept;

 private:
  const OrderedGroupSnapshot* group_ = nullptr;
  std::array<char, kOrderedGroupHeaderBytes> header_{};
  std::array<char, kOrderedEntryHeaderBytes> entry_header_{};
  std::size_t encoded_bytes_ = 0;
  std::size_t entry_ = 0;
  unsigned phase_ = 0;
  std::size_t value_offset_ = 0;
};

absl::StatusOr<std::string> EncodeOrderedCollectionRoot(
    const OrderedCollectionRoot& root);
absl::StatusOr<OrderedCollectionRoot> DecodeOrderedCollectionRoot(
    std::string_view bytes);
absl::StatusOr<std::string> EncodeOrderedGroup(
    const OrderedGroupSnapshot& group);

// Writers, imports and recovery verify uniqueness before accepting a page.
// Ordinary reads can trust that invariant on stored Sorted Set pages and avoid
// rebuilding a member hash set. Both modes still validate framing, identity,
// scores and strict (score, member) order; other collection kinds are
// unchanged.
enum class SortedSetMemberValidation { kVerifyUnique, kTrustStored };

absl::StatusOr<OrderedGroupSnapshot> DecodeOrderedGroup(
    std::string_view bytes, SortedSetMemberValidation validation =
                                SortedSetMemberValidation::kVerifyUnique);

// Fully validates a live Sorted Set page, including member uniqueness, and
// retains its encoded entries in one owned block after the physical lease ends.
absl::StatusOr<OrderedGroupSnapshot> DecodeEncodedSortedSetGroup(
    std::string_view bytes);

// Edits one member in an encoded page without changing its ID or links. before
// and after describe this page only (a cross-page move calls it twice). Returns
// nullopt for an empty/oversized after-image, leaving topology changes to the
// ordinary planner. The input is immutable even on failure; score mismatches,
// duplicate additions and invalid inputs are errors, never silent fallbacks.
// Successful after-images use v2 even when the input page uses v1.
// For v2 insertion, kVerified skips the member-only scan when
// the caller's member graph and resolved source page already prove absence
// from this page. Otherwise absence is checked here. Existing members and new
// positions use binary lookup; full source validation remains mandatory.
absl::StatusOr<std::optional<OrderedGroupSnapshot>> EditEncodedSortedSetGroup(
    const OrderedGroupSnapshot& page, std::string_view member,
    std::optional<double> before, std::optional<double> after,
    std::size_t target_bytes = kCollectionGroupTargetBytes,
    SortedSetMemberAbsence absence = SortedSetMemberAbsence::kCheckSource);

// Converts a private checked/encoded page into mutable, independently owned
// entries before split/rebalance planning. Existing mutable pages are
// unchanged.
void MaterializeOrderedGroupEntries(OrderedGroupSnapshot& page);

// Projects [first, first + count) from a live stored List page. V2 validates
// the index envelope and selected intervals without walking other entries;
// v1 retains full framing validation. Strict imports/mutations use
// DecodeOrderedGroup. Returned strings own their bytes independently of input.
absl::StatusOr<std::vector<std::string>> DecodeOrderedListRange(
    std::string_view bytes, std::size_t first, std::size_t count);

// Same stored-read contract, with one owned block for the selected interval
// and offsets for its elements. No returned view borrows the source payload.
// The caller admits output and temporary slice storage before decoding.
absl::StatusOr<PackedValues> DecodePackedOrderedListRange(
    std::string_view bytes, std::size_t first, std::size_t count);

// Validates a complete live Sorted Set page without copying members. Uniqueness
// is checked by default; ordinary stored reads may select kTrustStored above.
// Returned views borrow bytes; retain their owning read lease until done.
absl::StatusOr<std::vector<OrderedCollectionEntryView>>
DecodeSortedSetGroupViews(std::string_view bytes,
                          SortedSetMemberValidation validation =
                              SortedSetMemberValidation::kVerifyUnique);

// Binary member ordering breaks score ties. NaN is invalid; infinities are
// valid. Equal -0/+0 scores have the same order, matching Redis numeric order.
bool OrderedEntryLess(const OrderedCollectionEntry& left,
                      const OrderedCollectionEntry& right) noexcept;
// Member-index values are exact little-endian IEEE-754 scores, not textual
// round trips. Callers validate scores before encoding; decoding rejects NaN.
std::string EncodeSortedSetMemberScore(double score);
absl::StatusOr<double> DecodeSortedSetMemberScore(std::string_view bytes);
// Checks ordering between locally validated entries on opposite sides of a
// page or splice boundary. Stream identity is its routing key, excluding the
// payload; Lists impose no value ordering. Invalid boundaries return DataLoss.
absl::Status ValidateOrderedEntryBoundary(OrderedCollectionKind kind,
                                          const OrderedCollectionEntry& left,
                                          const OrderedCollectionEntry& right);

// Checks neighbour identity/links and the logical order of their boundary
// entries; both snapshots must be live and nonempty.
absl::Status ValidateOrderedGroupBoundary(const OrderedGroupSnapshot& left,
                                          const OrderedGroupSnapshot& right);

// Only retained metadata belongs in the directory. Physical checksums,
// enclosing key/DB/replication epochs and page payload checks are the adapter's
// responsibility. record_token is caller-owned identity, never a pointer on
// disk. Sorted Set and Stream ordering across pages must be checked using
// ValidateOrderedGroupBoundary when their contents are read or recovered.
// Runtime-only last-key cache: a Sorted Set member or Stream routing key.
// Long keys fall back to a page read when their prefixes do not decide an
// ordering comparison. An exact zero-length prefix represents an empty member;
// a non-exact zero-length prefix represents an unknown boundary.
struct OrderedPageMaxKey {
  // A message or macro-node ID is one kind byte plus two complete uint64s.
  static constexpr std::size_t kPrefixBytes = 17;
  std::array<char, kPrefixBytes> prefix_{};
  std::uint8_t size_ = 0;
  bool exact_ = false;

  void Set(std::string_view key) noexcept;
  // A missing or truncated prefix returns nullopt when the page payload is
  // needed to settle the comparison.
  std::optional<bool> LessThan(std::string_view key) const noexcept;
  std::optional<bool> LessThanOrEqual(std::string_view key) const noexcept;
};

struct OrderedGroupEntry {
  std::uint64_t incarnation_ = 0;
  std::uint64_t id_ = 0;
  std::uint64_t previous_ = 0;
  std::uint64_t next_ = 0;
  std::uint64_t sequence_ = 0;
  std::uint64_t lsn_ = 0;
  std::uint64_t item_count_ = 0;
  // Complete encoded page payload, including the ordered-page envelope.
  std::uint64_t encoded_bytes_ = 0;
  std::uint64_t record_token_ = 0;
  bool retired_ = false;
  // These two doubles are the resident score routing index. They are rebuilt
  // from checked pages during recovery and published with every new directory
  // view; physical relocation shares them unchanged. Equal-score page routing
  // additionally compares the bounded last-member cache below.
  double min_score_ = 0;
  double max_score_ = 0;
  // Populated from checked Sorted Set/Stream pages, never from the durable
  // page header. Replacement pages must not inherit the old version's cache.
  // A fixed allocation makes retained-directory admission cover the cache.
  mutable OrderedPageMaxKey max_key_{};
};

// Recovery candidates add decision tags to the same metadata used by resident
// pages and foreground validation. Once adjudicated, only the base entry is
// retained. This is a value extension: no virtual dispatch or separate storage.
struct RecoveredOrderedGroup : OrderedGroupEntry {
  std::uint64_t txid_ = 0;
  std::uint64_t batch_txid_ = 0;

  RecoveredOrderedGroup(OrderedGroupEntry entry = {}, std::uint64_t txid = 0,
                        std::uint64_t batch_txid = 0)
      : OrderedGroupEntry(entry), txid_(txid), batch_txid_(batch_txid) {}
};

class OrderedGroupDirectory {
 public:
  // The caller first adjudicates the root's transaction. Only committed
  // candidates at/before that root sequence can participate; missing links,
  // cycles, disconnected pages and aggregate count mismatches are corruption.
  // Sorted Sets require an already-recovered member directory matching their
  // embedded Hash root exactly; other collection kinds forbid it.
  // Once the validated chain owns its entries, release_candidates may reclaim
  // the input span before the immutable arrays are built. Validation failures
  // can return before the callback, so the caller still owns cleanup.
  static absl::StatusOr<OrderedGroupDirectory> Recover(
      const OrderedCollectionRoot& root, std::uint64_t root_sequence,
      std::span<const RecoveredOrderedGroup> candidates,
      const absl::flat_hash_set<std::uint64_t>& committed_txids,
      std::uint64_t command_sequence = 0,
      std::optional<HashGroupDirectory> members = std::nullopt,
      absl::FunctionRef<void()> release_candidates = [] {});

  // Complete after-image metadata, not value deltas. Existing adjudicated
  // pages and retirement evidence stay adjudicated; only changed ids replace
  // them. Lists validate the replaced interval and its boundaries, preserving
  // stable slots for end edits within capacity. Stream suffix inserts reuse the
  // checked prefix and validate new links; general structural edits validate
  // the resulting complete chain directly. Recovery alone selects winners from
  // competing physical candidates. The physical side index independently COWs
  // only touched pages.
  absl::StatusOr<OrderedGroupDirectory> Apply(
      const OrderedCollectionRoot& root, std::uint64_t revision,
      std::span<const RecoveredOrderedGroup> changed,
      std::uint64_t command_sequence,
      std::span<const RecoveredGroupedRecord> member_changes = {}) const;

  // Present only for dual-index Sorted Sets; its lifetime is this view's.
  const HashGroupDirectory* member_directory() const noexcept {
    return members_ ? &*members_ : nullptr;
  }

  using Position = FenwickTree::Position;
  std::optional<Position> FindRank(std::uint64_t rank) const noexcept;
  // Number of records in pages preceding index; index may equal
  // groups().size().
  std::uint64_t CountBefore(std::size_t index) const noexcept;
  // Sorted Set only; score must not be NaN. Return the first page whose maximum
  // is >= score (or > score when exclusive), and the first page whose minimum
  // is > score (or >= score when exclusive), respectively. groups().size()
  // denotes past-the-end. Together these bound every possible matching page,
  // including arbitrarily long equal-score runs without resident member keys.
  std::size_t LowerBoundScore(double score,
                              bool exclusive = false) const noexcept;
  std::size_t UpperBoundScore(double score,
                              bool exclusive = false) const noexcept;
  const OrderedCollectionRoot& root() const noexcept { return root_; }
  std::uint64_t sequence() const noexcept { return sequence_; }
  std::uint64_t command_sequence() const noexcept { return command_sequence_; }
  // Only ordered pages count; the Sorted Set member index is additional
  // physical routing state, not part of the logical compact image.
  std::uint64_t total_group_bytes() const noexcept {
    return total_group_bytes_;
  }
  // Return an active page's position in logical chain order. This uses the
  // identity index; page identifiers need not increase along the chain.
  std::optional<std::size_t> FindIndex(std::uint64_t id) const noexcept;
  const OrderedGroupEntry* Find(std::uint64_t id) const noexcept;
  const OrderedGroupEntry* FindRecord(std::uint64_t id) const noexcept;
  // Borrowed logical-order view. Iterators borrow the underlying array and
  // head coordinates, not this temporary view; the directory must outlive them.
  class GroupsView {
   public:
    class const_iterator {
     public:
      using value_type = OrderedGroupEntry;
      using reference = const value_type&;
      using pointer = const value_type*;
      using difference_type = std::ptrdiff_t;
      using iterator_category = std::random_access_iterator_tag;
      using iterator_concept = std::random_access_iterator_tag;
      const_iterator() = default;
      reference operator*() const {
        auto slot = head_ + index_;
        if (slot >= array_->size()) slot -= array_->size();
        return (*array_)[slot];
      }
      pointer operator->() const { return &**this; }
      reference operator[](difference_type n) const { return *(*this + n); }
      const_iterator& operator++() {
        ++index_;
        return *this;
      }
      const_iterator operator++(int) {
        auto old = *this;
        ++*this;
        return old;
      }
      const_iterator& operator--() {
        --index_;
        return *this;
      }
      const_iterator operator--(int) {
        auto old = *this;
        --*this;
        return old;
      }
      const_iterator& operator+=(difference_type n) {
        index_ =
            static_cast<std::size_t>(static_cast<difference_type>(index_) + n);
        return *this;
      }
      const_iterator& operator-=(difference_type n) { return *this += -n; }
      friend const_iterator operator+(const_iterator it, difference_type n) {
        return it += n;
      }
      friend const_iterator operator+(difference_type n, const_iterator it) {
        return it += n;
      }
      friend const_iterator operator-(const_iterator it, difference_type n) {
        return it -= n;
      }
      friend difference_type operator-(const_iterator a, const_iterator b) {
        assert(a.array_ == b.array_ && a.head_ == b.head_);
        return static_cast<difference_type>(a.index_) -
               static_cast<difference_type>(b.index_);
      }
      auto operator<=>(const const_iterator&) const = default;

     private:
      friend class GroupsView;
      const_iterator(const CowArray<OrderedGroupEntry>* array, std::size_t head,
                     std::size_t index)
          : array_(array), head_(head), index_(index) {}
      const CowArray<OrderedGroupEntry>* array_ = nullptr;
      std::size_t head_ = 0, index_ = 0;
    };
    std::size_t size() const noexcept { return size_; }
    bool empty() const noexcept { return size_ == 0; }
    const OrderedGroupEntry& operator[](std::size_t index) const {
      assert(index < size_);
      return begin()[index];
    }
    const OrderedGroupEntry& front() const { return (*this)[0]; }
    const OrderedGroupEntry& back() const { return (*this)[size_ - 1]; }
    const_iterator begin() const { return {array_, head_, 0}; }
    const_iterator end() const { return {array_, head_, size_}; }

   private:
    friend class OrderedGroupDirectory;
    GroupsView(const CowArray<OrderedGroupEntry>* array, std::size_t head,
               std::size_t size)
        : array_(array), head_(head), size_(size) {}
    const CowArray<OrderedGroupEntry>* array_;
    std::size_t head_, size_;
  };
  GroupsView groups() const noexcept {
    const auto* list = std::get_if<ListSlots>(&ids_);
    return {&groups_, list ? list->head_ : 0, root_.group_count_};
  }
  // Retirement iteration order is unspecified; resolve identities with
  // FindRecord.
  const CowArray<OrderedGroupEntry>& retired_groups() const noexcept {
    return retired_;
  }
  // Only the key-owning worker may learn missing boundaries from decoded
  // pages. The page's immutable logical version is shared by pinned readers;
  // no allocation or worker-spanning lock occurs after publication.
  // Accepts Sorted Set members (including empty) and nonempty Stream keys;
  // inconsistent boundaries within one logical version report data loss.
  absl::Status RememberPageMaxKey(std::size_t index,
                                  std::string_view key) const;
  std::string_view stream_header() const noexcept {
    return has_stream_header()
               ? std::string_view(stream_header_.data(), stream_header_.size())
               : std::string_view{};
  }
  absl::Status RememberStreamHeader(std::string_view header) const;
  // Conservative complete-view footprint, including shared chunks. Each
  // allocation accounts itself; callers use this only for scratch planning.
  std::size_t RetainedBytes() const noexcept {
    return groups_.RetainedBytes() + retired_.RetainedBytes() +
           std::visit([](const auto& ids) { return ids.RetainedBytes(); },
                      ids_) +
           ranks_.RetainedBytes();
  }

 private:
  OrderedCollectionRoot root_;
  std::uint64_t sequence_ = 0;
  std::uint64_t command_sequence_ = 0;
  std::uint64_t total_group_bytes_ = 0;
  CowArray<OrderedGroupEntry> groups_;
  CowArray<OrderedGroupEntry> retired_;
  // Small directories allocate only their live IDs; bounded chunks keep
  // point updates to larger directories from copying the whole ID array.
  using LinearIds = CowArray<std::pair<std::uint64_t, std::size_t>>;
  struct PagePosition {
    std::size_t slot_;
    bool retired_;
  };
  struct ListSlots {
    // Active ids name ring slots; retired ids name append-only retirement
    // slots. One map prevents retired identities from being resurrected.
    CowMap<std::uint64_t, PagePosition> positions_;
    std::size_t head_ = 0;
    std::size_t RetainedBytes() const noexcept {
      return positions_.RetainedBytes();
    }
  };
  std::variant<LinearIds, ListSlots> ids_;
  const LinearIds& linear_ids() const { return std::get<LinearIds>(ids_); }
  LinearIds& linear_ids() { return std::get<LinearIds>(ids_); }
  absl::Status BuildListSlots(std::vector<OrderedGroupEntry> groups,
                              std::size_t capacity);
  // Only for a private after-image with validated, unchanged active topology.
  // Resolve List identities directly to physical slots for rank updates.
  absl::Status ReplacePages(std::span<const RecoveredOrderedGroup> changed);
  absl::StatusOr<OrderedGroupDirectory> ApplyList(
      const OrderedCollectionRoot& root, std::uint64_t revision,
      std::span<const RecoveredOrderedGroup> changed,
      std::uint64_t command_sequence) const;
  // List counts physical ring slots; ZSet/Stream count logical page ordinals.
  // Both use Fenwick partial sums. String leaves this index empty and uses
  // fixed-segment arithmetic instead.
  FenwickTree ranks_;
  mutable std::array<char, 48> stream_header_{};
  // A validated header starts with LXS1; zero-initialization denotes absence.
  // Using that existing byte avoids a separate flag/padding in every object.
  bool has_stream_header() const noexcept { return stream_header_[0] != 0; }
  // The inline directory shares owner-local AVL nodes; those nodes account
  // their own allocations and must not be charged again by RetainedBytes().
  std::optional<HashGroupDirectory> members_;
};

// Ordered ids are nonzero opaque integers with zero prefix bits. Hash range
// ids have either a nonzero bit count or the unique {0, 0} root range, so the
// two graphs share one physical index without overlapping identities.
inline bool IsOrderedPageId(GroupedRecordId id) noexcept {
  return id.bits_ == 0 && id.prefix_ != 0;
}

struct OrderedGroupSplit {
  std::uint64_t next_group_id_ = 0;
  std::vector<OrderedGroupSnapshot> groups_;
};

// Redistributes sorted, globally unique members between two adjacent active
// Sorted Set afterimages without changing their identities or links. Empty
// afterimages are allowed. Returns false, leaving both inputs unchanged, when
// they already fit or cannot fit in two nonempty pages at target_bytes;
// oversized single members retain the ordinary split/extent fallback.
// The caller owns admission for both pages and transient vector capacity.
absl::StatusOr<bool> RebalanceSortedSetGroupPair(
    OrderedGroupSnapshot& left, OrderedGroupSnapshot& right,
    std::size_t target_bytes = kCollectionGroupTargetBytes);

// Preserves the first page id and allocates monotonically increasing ids for
// later pages. An indivisible 512 MiB item is allowed to exceed target_bytes;
// the ordinary extent layer stores it. The caller must update the following
// neighbour's previous link if this returns more than one page.
// split_fill_ratio must be in (0, 1]. When the remaining entries exceed
// target_bytes, cut at that fraction of the encoded page size, keeping at
// least one complete entry. A remainder that fits target_bytes stays whole:
// the ratio neither lowers the growth threshold nor creates a tiny last page
// just to enforce the fill target. Fitting inputs retain their entry storage.
absl::StatusOr<OrderedGroupSplit> SplitOrderedGroup(
    OrderedGroupSnapshot group, std::uint64_t next_group_id,
    std::size_t target_bytes = kCollectionGroupTargetBytes,
    double split_fill_ratio = 1.0);

// Fully validates a mutable Sorted Set after-image before partitioning, then
// freezes each resulting member sequence. Subsequent encoders can reuse that
// uniqueness proof without another member hash set; identity, framing, score
// and ordering checks remain. No member edits or rebalance may follow, though
// callers may finish page links before publication. Other kinds, already
// frozen pages and all default codec entry points keep their ordinary paths.
absl::StatusOr<OrderedGroupSplit> SplitCheckedSortedSetGroup(
    OrderedGroupSnapshot group, std::uint64_t next_group_id,
    std::size_t target_bytes = kCollectionGroupTargetBytes,
    double split_fill_ratio =
        OrderedGroupSplitFillRatio(OrderedCollectionKind::kSortedSet));

struct LoadedOrderedGroup {
  std::uint64_t sequence_ = 0;
  OrderedGroupSnapshot snapshot_;
};

struct OrderedCollectionMutationPlan {
  OrderedCollectionRoot root_;
  std::uint64_t expected_sequence_ = 0;
  bool changed_ = false;
  bool delete_key_ = false;
  std::vector<OrderedGroupSnapshot> writes_;
};

// Merge an existing Sorted Set's non-structural page replacements into the
// latest directory. The caller refreshes the base after locking and protects
// affected member/ordered groups and routing neighbours through publication.
// Their logical versions must stay unchanged, and the private plan's counts
// must agree across both indexes. Physical relocation is allowed. The owner
// must not yield between merge and publication. FailedPrecondition means the
// plan requires whole-key serialization; Aborted means the current root is
// incompatible with the base.
// The returned root has no publication revision yet.
absl::StatusOr<OrderedCollectionRoot> MergeSortedSetPublication(
    const OrderedGroupDirectory& base, const OrderedGroupDirectory& current,
    const OrderedCollectionRoot& planned,
    std::span<const OrderedGroupSnapshot> ordered,
    std::span<const HashGroupSnapshot> members);

// Atomically replaces [rank, rank + erase_count) by entries. This is the
// storage primitive for List push/pop/insert/remove and Sorted Set insertion,
// deletion or score repositioning. The caller supplies all intersected pages
// plus their immediate neighbours; only changed complete pages are returned.
// List neighbours may be omitted when their links remain unchanged, including
// tail pushes (even with a split) and pops that leave the touched page nonempty
// without splitting it at a smaller target size.
// Replacing one List item with the same byte length at the default page target
// needs only its containing page, because its size and links stay unchanged.
// Noncontiguous List removals or a Sorted Set reposition may be expressed as
// one enclosing splice, preserving intervening entries. This primitive does
// not resolve members outside its loaded pages. A range read uses FindRank
// and follows pages.
// The Sorted Set caller must establish member uniqueness outside the loaded
// splice region; this primitive cannot verify unloaded member contents.
//
// The caller must commit every returned page/retirement and root together,
// revalidate expected_sequence under its key lock, preserve causal durability
// of the preceding root, and retire the complete old incarnation when
// delete_key is set. The planner performs no storage or memory publication.
absl::StatusOr<OrderedCollectionMutationPlan> PlanOrderedCollectionSplice(
    const OrderedGroupDirectory& directory,
    std::vector<LoadedOrderedGroup> loaded_groups, std::uint64_t rank,
    std::uint64_t erase_count, std::vector<OrderedCollectionEntry> entries,
    std::size_t target_bytes = kCollectionGroupTargetBytes);

}  // namespace lavik::storage
