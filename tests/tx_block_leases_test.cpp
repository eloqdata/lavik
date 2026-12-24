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

#include "lavik/storage/detail/tx_block_leases.h"

#include "gtest/gtest.h"

namespace lavik::storage {
namespace {

TEST(TxBlockLeases, ProbeDoesNotKeepWriterAliveOrDiscardDecisionMembership) {
  TxBlockLeases leases;
  auto writer = std::make_shared<TransactionLease>();
  leases.Record(7, writer);
  EXPECT_TRUE(leases.HasLiveWriter());
  EXPECT_TRUE(leases.HasLiveWriter());
  EXPECT_EQ(writer.use_count(), 1);
  writer.reset();
  EXPECT_FALSE(leases.HasLiveWriter());
  EXPECT_FALSE(leases.HasLiveWriter());
  ASSERT_EQ(leases.entries().size(), 1);
  EXPECT_TRUE(leases.entries().at(7).expired());
}

TEST(TxBlockLeases, NewMembershipInvalidatesSettledProofAndReplacementWitness) {
  TxBlockLeases leases;
  leases.Record(1, {});
  EXPECT_FALSE(leases.HasLiveWriter());
  auto first = std::make_shared<TransactionLease>();
  leases.Record(2, first);
  EXPECT_TRUE(leases.HasLiveWriter());
  // A recovery-style replacement must not keep reporting an old writer that
  // no longer belongs to this block, even if that writer remains alive.
  leases.Record(2, {});
  EXPECT_FALSE(leases.HasLiveWriter());
  auto second = std::make_shared<TransactionLease>();
  leases.Record(3, second);
  EXPECT_TRUE(leases.HasLiveWriter());
  leases = {};
  EXPECT_FALSE(leases.HasLiveWriter());
  EXPECT_TRUE(leases.entries().empty());
}

TEST(TxBlockLeases, ExpiredWitnessFindsOtherLiveWriter) {
  TxBlockLeases leases;
  auto first = std::make_shared<TransactionLease>();
  auto second = std::make_shared<TransactionLease>();
  leases.Record(1, first);
  EXPECT_TRUE(leases.HasLiveWriter());
  leases.Record(2, second);
  EXPECT_TRUE(leases.HasLiveWriter());
  first.reset();
  EXPECT_TRUE(leases.HasLiveWriter());
  second.reset();
  EXPECT_FALSE(leases.HasLiveWriter());
  EXPECT_EQ(leases.entries().size(), 2);
}

TEST(TxBlockLeases, FindsPendingWriterOfRecord) {
  TxBlockLeases leases;
  auto first = std::make_shared<TransactionLease>(1);
  auto second = std::make_shared<TransactionLease>(2);
  // Two interleaved transactions, and a record that is no version of a key.
  leases.Record(1, first, 100);
  leases.Record(2, second, 200);
  leases.Record(2, second, 250);
  leases.Record(1, first, 300);
  leases.Record(2, second);
  EXPECT_EQ(leases.PendingWriter(50).second, nullptr);
  EXPECT_EQ(leases.PendingWriter(100).first, 1);
  EXPECT_EQ(leases.PendingWriter(199).first, 1);
  EXPECT_EQ(leases.PendingWriter(200).second, second);
  EXPECT_EQ(leases.PendingWriter(250).first, 2);
  EXPECT_EQ(leases.PendingWriter(300).second, first);
  EXPECT_EQ(leases.PendingWriter(5000).first, 1);

  // A durable commit ends the wait even if a receipt still holds the lease.
  first->durable_ = true;
  EXPECT_EQ(leases.PendingWriter(100).second, nullptr);
  EXPECT_EQ(leases.PendingWriter(300).second, nullptr);
  EXPECT_EQ(leases.PendingWriter(200).second, second);
  second.reset();
  EXPECT_EQ(leases.PendingWriter(200).second, nullptr);

  // Lookups below the first run of a settled block find nobody.
  first.reset();
  EXPECT_FALSE(leases.HasLiveWriter());
  auto third = std::make_shared<TransactionLease>(3);
  leases.Record(3, third, 400);
  EXPECT_EQ(leases.PendingWriter(300).second, nullptr);
  EXPECT_EQ(leases.PendingWriter(400).second, third);
}

TEST(TxBlockLeases, PredecessorSettlesWithDurableCommitOrLastReceipt) {
  auto lease = std::make_shared<TransactionLease>(1);
  TransactionPredecessor predecessor{1, lease};
  EXPECT_FALSE(predecessor.Settled());
  lease->durable_ = true;
  EXPECT_TRUE(predecessor.Settled());
  lease->durable_ = false;
  lease.reset();
  EXPECT_TRUE(predecessor.Settled());
}

TEST(TxBlockLeases, SuccessorsStayInTheQueueOfTheirChain) {
  TransactionLease first(1);
  TransactionLease second(2);
  second.JoinChain(first, 1);
  EXPECT_EQ(first.chain_, TransactionLease::kNoChain);
  EXPECT_EQ(second.chain_, 1);
  TransactionLease third(3);
  third.JoinChain(second, 3);
  EXPECT_EQ(third.chain_, 1);

  // The higher queue wins where chains meet, in whatever order.
  TransactionLease other(4);
  other.JoinChain(first, 2);
  TransactionLease meets(5);
  meets.JoinChain(third, 0);
  meets.JoinChain(other, 0);
  EXPECT_EQ(meets.chain_, 2);
  TransactionLease reversed(6);
  reversed.JoinChain(other, 0);
  reversed.JoinChain(third, 0);
  EXPECT_EQ(reversed.chain_, 2);
}

}  // namespace
}  // namespace lavik::storage
