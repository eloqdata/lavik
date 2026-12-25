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

#include "lavik/command_table.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <limits>
#include <numeric>
#include <optional>
#include <ranges>

#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "lavik/error_detail.h"
#include "lavik/redis_parse.h"

namespace lavik {

namespace {

constexpr std::size_t kParentIdentityCount =
    static_cast<std::size_t>(CommandKind::kCount);
// Only supported command names enter labels. Keep parent kinds for legacy
// counters; Redis commandstats and the result counters use these identities.
struct SubcommandIdentity {
  CommandKind kind_;
  std::string_view name_;
  int arity_;
};
constexpr SubcommandIdentity kSubcommandIdentities[] = {
    {CommandKind::kConfig, "config|get", -3},
    {CommandKind::kConfig, "config|set", -4},
    {CommandKind::kConfig, "config|resetstat", 2},
    {CommandKind::kConfig, "config|rewrite", 2},
    {CommandKind::kClient, "client|help", 2},
    {CommandKind::kClient, "client|info", 2},
    {CommandKind::kClient, "client|setinfo", 4},
    {CommandKind::kClient, "client|id", 2},
    {CommandKind::kClient, "client|setname", 3},
    {CommandKind::kClient, "client|getname", 2},
    {CommandKind::kClient, "client|list", -2},
    {CommandKind::kClient, "client|unblock", -3},
    {CommandKind::kClient, "client|kill", -3},
    {CommandKind::kCommand, "command|count", 2},
    {CommandKind::kCommand, "command|getkeys", -3},
    {CommandKind::kScript, "script|help", 2},
    {CommandKind::kScript, "script|kill", 2},
    {CommandKind::kScript, "script|load", 3},
    {CommandKind::kScript, "script|exists", -3},
    {CommandKind::kScript, "script|flush", -2},
    {CommandKind::kFunction, "function|help", 2},
    {CommandKind::kFunction, "function|load", -3},
    {CommandKind::kFunction, "function|delete", 3},
    {CommandKind::kFunction, "function|flush", -2},
    {CommandKind::kFunction, "function|dump", 2},
    {CommandKind::kFunction, "function|restore", -3},
    {CommandKind::kFunction, "function|list", -2},
    {CommandKind::kFunction, "function|stats", 2},
    {CommandKind::kFunction, "function|kill", 2},
    {CommandKind::kXGroup, "xgroup|create", -5},
    {CommandKind::kXGroup, "xgroup|setid", -5},
    {CommandKind::kXGroup, "xgroup|destroy", 4},
    {CommandKind::kXGroup, "xgroup|createconsumer", 5},
    {CommandKind::kXGroup, "xgroup|delconsumer", 5},
    {CommandKind::kXGroup, "xgroup|help", 2},
    {CommandKind::kXInfo, "xinfo|consumers", 4},
    {CommandKind::kXInfo, "xinfo|groups", 3},
    {CommandKind::kXInfo, "xinfo|stream", -3},
    {CommandKind::kXInfo, "xinfo|help", 2},
    {CommandKind::kPubSub, "pubsub|channels", -2},
    {CommandKind::kPubSub, "pubsub|numsub", -2},
    {CommandKind::kPubSub, "pubsub|numpat", 2},
    {CommandKind::kPubSub, "pubsub|help", 2},
    {CommandKind::kSlowLog, "slowlog|help", 2},
    {CommandKind::kSlowLog, "slowlog|len", 2},
    {CommandKind::kSlowLog, "slowlog|reset", 2},
    {CommandKind::kSlowLog, "slowlog|get", -2},
    {CommandKind::kCluster, "cluster|keyslot", 3},
    {CommandKind::kCluster, "cluster|myid", 2},
    {CommandKind::kCluster, "cluster|info", 2},
    {CommandKind::kCluster, "cluster|slots", 2},
    {CommandKind::kCluster, "cluster|nodes", 2},
    {CommandKind::kTombRaider, "tombraider|status", 0},
    {CommandKind::kTombRaider, "tombraider|on", 0},
    {CommandKind::kTombRaider, "tombraider|off", 0},
    {CommandKind::kTombRaider, "tombraider|interval", 0},
    {CommandKind::kTombRaider, "tombraider|block-sleep", 0},
    {CommandKind::kTombRaider, "tombraider|sleep", 0},
    {CommandKind::kTombRaider, "tombraider|daily", 0},
    {CommandKind::kDefrag, "defrag|status", 0},
    {CommandKind::kDefrag, "defrag|pause", 0},
    {CommandKind::kDefrag, "defrag|resume", 0},
    {CommandKind::kDefrag, "defrag|max-active", 0},
    {CommandKind::kDefrag, "defrag|concurrency", 0},
    {CommandKind::kDefrag, "defrag|block-sleep-ms", 0},
    {CommandKind::kDefrag, "defrag|block-sleep", 0},
    {CommandKind::kDefrag, "defrag|sleep", 0},
    {CommandKind::kDefrag, "defrag|record-sleep-us", 0},
    {CommandKind::kDefrag, "defrag|record-sleep", 0},
};
constexpr std::size_t kIdentityCount =
    kParentIdentityCount + std::size(kSubcommandIdentities);

constexpr std::uint32_t kKeyedRead = kCmdReadOnly | kCmdUsesDbGate;
constexpr std::uint32_t kKeyedWrite = kCmdWrite | kCmdUsesDbGate;
constexpr std::uint32_t kKeyedWakeWrite = kKeyedWrite | kCmdMayWakeBlocking;

// kCmdKeyViewComplete audit legend: the flag is granted only where the
// command's transaction participants / replication envelope flows are exactly
// the shards of the keys returned by DetermineKeys(spec, args). Every
// kCmdMultiShard && (kCmdWrite|kCmdDynamicWrite) && !kCmdMayBlock entry below
// carries a "key view complete:" / "key view INCOMPLETE:" note with the
// evidence; the classification is enforced by
// CommandTableTest.ReplicationGateCandidatesAreClassified.
constexpr CommandSpec kCommandTable[] = {
    {"ping", CommandKind::kPing, 1, 2, 0, 0, 1, kCmdNoKeys},
    {"echo", CommandKind::kEcho, 2, 2, 0, 0, 1, kCmdNoKeys},
    {"publish", CommandKind::kPublish, 3, 3, 0, 0, 1,
     kCmdNoKeys | kCmdMayReplicate | kCmdRequiresServer},
    {"pubsub", CommandKind::kPubSub, 2, 0, 0, 0, 1,
     kCmdReadOnly | kCmdNoKeys | kCmdRequiresServer},
    {"psubscribe", CommandKind::kPSubscribe, 2, 0, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"punsubscribe", CommandKind::kPUnsubscribe, 1, 0, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"subscribe", CommandKind::kSubscribe, 2, 0, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"unsubscribe", CommandKind::kUnsubscribe, 1, 0, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"quit", CommandKind::kQuit, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"reset", CommandKind::kReset, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"auth", CommandKind::kAuth, 2, 3, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"hello", CommandKind::kHello, 1, 7, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"select", CommandKind::kSelect, 2, 2, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    // key view complete: ExecuteEval transacts on exactly the declared keys,
    // and script-issued commands are hard-confined to that declared set
    // ("Script attempted to access an undeclared key" in command.cpp), so the
    // envelope's participants are always the view's shards.
    {"eval", CommandKind::kEval, 3, 0, 0, 0, 1,
     kCmdDynamicWrite | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys |
         kCmdKeyViewComplete | kCmdRequiresServer | kCmdMayWakeBlocking},
    {"evalsha", CommandKind::kEvalSha, 3, 0, 0, 0, 1,
     kCmdDynamicWrite | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys |
         kCmdKeyViewComplete | kCmdRequiresServer | kCmdMayWakeBlocking},
    {"eval_ro", CommandKind::kEvalRo, 3, 0, 0, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys |
         kCmdRequiresServer},
    {"evalsha_ro", CommandKind::kEvalShaRo, 3, 0, 0, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys |
         kCmdRequiresServer},
    {"script", CommandKind::kScript, 2, 0, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    // key view complete: FCALL runs the same confined script machinery as
    // eval; declared keys are exactly the participant set.
    {"fcall", CommandKind::kFCall, 3, 0, 0, 0, 1,
     kCmdDynamicWrite | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys |
         kCmdKeyViewComplete | kCmdRequiresServer | kCmdMayWakeBlocking},
    {"fcall_ro", CommandKind::kFCallRo, 3, 0, 0, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys |
         kCmdRequiresServer},
    // key view INCOMPLETE: kCmdNoKeys, so no key view exists to narrow on;
    // library mutations (FUNCTION FLUSH/RESTORE) are process-global.
    {"function", CommandKind::kFunction, 2, 0, 0, 0, 1,
     kCmdDynamicWrite | kCmdUsesDbGate | kCmdMultiShard | kCmdNoKeys |
         kCmdRequiresServer},
    {"dbsize", CommandKind::kDbSize, 1, 1, 0, 0, 1,
     kCmdReadOnly | kCmdGlobal | kCmdUsesDbGate | kCmdNoKeys},
    {"scan", CommandKind::kScan, 2, 0, 0, 0, 1,
     kCmdReadOnly | kCmdGlobal | kCmdUsesDbGate | kCmdNoKeys},
    {"lavik.pin", CommandKind::kPin, 2, 2, 1, 1, 1, kKeyedRead | kCmdAdmin},
    {"lavik.unpin", CommandKind::kUnpin, 2, 2, 1, 1, 1, kKeyedRead | kCmdAdmin},
    {"lavik.ispinned", CommandKind::kIsPinned, 2, 2, 1, 1, 1,
     kKeyedRead | kCmdAdmin},
    {"type", CommandKind::kType, 2, 2, 1, 1, 1, kKeyedRead},
    {"dump", CommandKind::kDump, 2, 2, 1, 1, 1, kKeyedRead},
    {"restore", CommandKind::kRestore, 4, 0, 1, 1, 1, kKeyedWakeWrite},
    // key view INCOMPLETE: BY/GET patterns expand the lock set from the
    // source's data at execution time (sort_command.cpp CollectPatternKeys).
    {"sort", CommandKind::kSort, 2, 0, 1, 1, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys},
    {"sort_ro", CommandKind::kSortRo, 2, 0, 1, 1, 1, kKeyedRead},
    {"randomkey", CommandKind::kRandomKey, 1, 1, 0, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdNoKeys},
    {"flushdb", CommandKind::kFlushDb, 1, 0, 0, 0, 1,
     kCmdWrite | kCmdGlobal | kCmdNoKeys},
    {"flushall", CommandKind::kFlushAll, 1, 0, 0, 0, 1,
     kCmdWrite | kCmdGlobal | kCmdNoKeys | kCmdRequiresServer},
    {"get", CommandKind::kGet, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kString},
    {"getdel", CommandKind::kGetDel, 2, 2, 1, 1, 1, kKeyedWrite},
    {"getex", CommandKind::kGetEx, 2, 0, 1, 1, 1, kKeyedWrite},
    {"getrange", CommandKind::kGetRange, 4, 4, 1, 1, 1, kKeyedRead},
    {"getset", CommandKind::kGetSet, 3, 3, 1, 1, 1, kKeyedWrite},
    {"append", CommandKind::kAppend, 3, 3, 1, 1, 1, kKeyedWrite},
    {"getbit", CommandKind::kGetBit, 3, 3, 1, 1, 1, kKeyedRead},
    {"setbit", CommandKind::kSetBit, 4, 4, 1, 1, 1, kKeyedWrite},
    {"bitcount", CommandKind::kBitCount, 2, 0, 1, 1, 1, kKeyedRead},
    {"bitpos", CommandKind::kBitPos, 3, 0, 1, 1, 1, kKeyedRead},
    {"bitfield", CommandKind::kBitField, 2, 0, 1, 1, 1, kKeyedWrite},
    {"bitfield_ro", CommandKind::kBitFieldRo, 2, 0, 1, 1, 1, kKeyedRead},
    // key view complete: ExecuteBitOpCommand adds exactly args[2..] (dest +
    // sources) to the transaction.
    {"bitop", CommandKind::kBitOp, 4, 0, 2, -1, 1,
     kCmdWrite | kCmdUsesDbGate | kCmdMultiShard | kCmdKeyViewComplete},
    {"set", CommandKind::kSet, 3, 0, 1, 1, 1, kKeyedWrite},
    {"setex", CommandKind::kSetEx, 4, 4, 1, 1, 1, kKeyedWrite},
    {"psetex", CommandKind::kPSetEx, 4, 4, 1, 1, 1, kKeyedWrite},
    {"setnx", CommandKind::kSetNx, 3, 3, 1, 1, 1, kKeyedWrite},
    {"setrange", CommandKind::kSetRange, 4, 4, 1, 1, 1, kKeyedWrite},
    {"substr", CommandKind::kSubstr, 4, 4, 1, 1, 1, kKeyedRead},
    {"lcs", CommandKind::kLcs, 3, 0, 1, 2, 1, kKeyedRead | kCmdMultiShard},
    {"lpush", CommandKind::kLPush, 3, 0, 1, 1, 1, kKeyedWakeWrite},
    {"lpushx", CommandKind::kLPushX, 3, 0, 1, 1, 1, kKeyedWakeWrite},
    {"rpush", CommandKind::kRPush, 3, 0, 1, 1, 1, kKeyedWakeWrite},
    {"rpushx", CommandKind::kRPushX, 3, 0, 1, 1, 1, kKeyedWakeWrite},
    {"lpop", CommandKind::kLPop, 2, 3, 1, 1, 1, kKeyedWakeWrite},
    {"rpop", CommandKind::kRPop, 2, 3, 1, 1, 1, kKeyedWakeWrite},
    {"llen", CommandKind::kLLen, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kList, true},
    {"lindex", CommandKind::kLIndex, 3, 3, 1, 1, 1, kKeyedRead,
     storage::ValueType::kList},
    {"lrange", CommandKind::kLRange, 4, 4, 1, 1, 1, kKeyedRead,
     storage::ValueType::kList},
    {"lset", CommandKind::kLSet, 4, 4, 1, 1, 1, kKeyedWakeWrite},
    {"linsert", CommandKind::kLInsert, 5, 5, 1, 1, 1, kKeyedWakeWrite},
    {"lrem", CommandKind::kLRem, 4, 4, 1, 1, 1, kKeyedWakeWrite},
    {"ltrim", CommandKind::kLTrim, 4, 4, 1, 1, 1, kKeyedWakeWrite},
    {"lpos", CommandKind::kLPos, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kList},
    // key view complete: ExecuteListMultiKey transacts on key_args {1,2}.
    {"lmove", CommandKind::kLMove, 5, 5, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"rpoplpush", CommandKind::kRPopLPush, 3, 3, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdKeyViewComplete},
    // LMPOP/BLMPOP have argument-dependent key ranges. Their handlers build
    // the concrete transaction key set after parsing numkeys.
    // key view complete: ExecuteListMultiKey key_args = {2..2+numkeys-1},
    // exactly the movable view below (LMPop is the non-blocking variant).
    {"lmpop", CommandKind::kLMPop, 4, 0, 2, 0, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys | kCmdKeyViewComplete},
    {"blpop", CommandKind::kBLPop, 3, 0, 1, -2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMayBlock},
    {"brpop", CommandKind::kBRPop, 3, 0, 1, -2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMayBlock},
    {"blmove", CommandKind::kBLMove, 6, 6, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMayBlock},
    {"brpoplpush", CommandKind::kBRPopLPush, 4, 4, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMayBlock},
    {"blmpop", CommandKind::kBLMPop, 5, 0, 3, 0, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys | kCmdMayBlock},
    {"hset", CommandKind::kHSet, 4, 0, 1, 1, 1, kKeyedWrite},
    {"hmset", CommandKind::kHMSet, 4, 0, 1, 1, 1, kKeyedWrite},
    {"lavik.hreplace", CommandKind::kHReplace, 4, 0, 1, 1, 1, kKeyedWrite},
    {"hsetnx", CommandKind::kHSetNx, 4, 4, 1, 1, 1, kKeyedWrite},
    {"hget", CommandKind::kHGet, 3, 3, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"hmget", CommandKind::kHMGet, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"hdel", CommandKind::kHDel, 3, 0, 1, 1, 1, kKeyedWrite},
    {"hlen", CommandKind::kHLen, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash, true},
    {"hexists", CommandKind::kHExists, 3, 3, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"hgetall", CommandKind::kHGetAll, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"hkeys", CommandKind::kHKeys, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"hvals", CommandKind::kHVals, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"hstrlen", CommandKind::kHStrlen, 3, 3, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"hincrby", CommandKind::kHIncrBy, 4, 4, 1, 1, 1, kKeyedWrite},
    {"hincrbyfloat", CommandKind::kHIncrByFloat, 4, 4, 1, 1, 1, kKeyedWrite},
    {"hrandfield", CommandKind::kHRandField, 2, 4, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"hscan", CommandKind::kHScan, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kHash},
    {"sadd", CommandKind::kSAdd, 3, 0, 1, 1, 1, kKeyedWrite},
    {"scard", CommandKind::kSCard, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSet, true},
    {"sdiff", CommandKind::kSDiff, 2, 0, 1, -1, 1, kKeyedRead | kCmdMultiShard},
    // key view complete: ExecuteSetMultiKey adds exactly the view keys
    // (destination arg1 + sources); writes land only on the destination.
    {"sdiffstore", CommandKind::kSDiffStore, 3, 0, 1, -1, 1,
     kKeyedWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"sinter", CommandKind::kSInter, 2, 0, 1, -1, 1,
     kKeyedRead | kCmdMultiShard},
    {"sintercard", CommandKind::kSInterCard, 3, 0, 2, 0, 1,
     kKeyedRead | kCmdMultiShard | kCmdMovableKeys},
    // key view complete: same ExecuteSetMultiKey argument as sdiffstore.
    {"sinterstore", CommandKind::kSInterStore, 3, 0, 1, -1, 1,
     kKeyedWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"sismember", CommandKind::kSIsMember, 3, 3, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSet},
    {"smembers", CommandKind::kSMembers, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSet},
    {"smismember", CommandKind::kSMIsMember, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSet},
    // key view complete: ExecuteSetMultiKey transacts on view keys {1,2} and
    // writes only those two.
    {"smove", CommandKind::kSMove, 4, 4, 1, 2, 1,
     kKeyedWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"spop", CommandKind::kSPop, 2, 3, 1, 1, 1, kKeyedWrite},
    {"srandmember", CommandKind::kSRandMember, 2, 3, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSet},
    {"srem", CommandKind::kSRem, 3, 0, 1, 1, 1, kKeyedWrite},
    {"sscan", CommandKind::kSScan, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSet},
    {"sunion", CommandKind::kSUnion, 2, 0, 1, -1, 1,
     kKeyedRead | kCmdMultiShard},
    // key view complete: same ExecuteSetMultiKey argument as sdiffstore.
    {"sunionstore", CommandKind::kSUnionStore, 3, 0, 1, -1, 1,
     kKeyedWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"bzmpop", CommandKind::kBZMPop, 5, 0, 3, 0, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys | kCmdMayBlock},
    {"bzpopmax", CommandKind::kBZPopMax, 3, 0, 1, -2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMayBlock},
    {"bzpopmin", CommandKind::kBZPopMin, 3, 0, 1, -2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMayBlock},
    {"zadd", CommandKind::kZAdd, 4, 0, 1, 1, 1, kKeyedWakeWrite},
    {"zcard", CommandKind::kZCard, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet, true},
    {"zcount", CommandKind::kZCount, 4, 4, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zincrby", CommandKind::kZIncrBy, 4, 4, 1, 1, 1, kKeyedWakeWrite},
    {"zlexcount", CommandKind::kZLexCount, 4, 4, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    // key view complete: ExecuteZSetMultiPopAttempt transacts on
    // ParseMultiPopShape key_args = {2..2+numkeys-1}, exactly the movable view.
    {"zmpop", CommandKind::kZMPop, 4, 0, 2, 0, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys | kCmdKeyViewComplete},
    {"zmscore", CommandKind::kZMScore, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zpopmax", CommandKind::kZPopMax, 2, 3, 1, 1, 1, kKeyedWakeWrite},
    {"zpopmin", CommandKind::kZPopMin, 2, 3, 1, 1, 1, kKeyedWakeWrite},
    {"zrandmember", CommandKind::kZRandMember, 2, 4, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zrange", CommandKind::kZRange, 4, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    // key view complete: ExecuteZSetMultiKey transacts on destination arg1
    // plus source arg2; both sit inside the static {1,2} view.
    {"zrangestore", CommandKind::kZRangeStore, 5, 0, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"zrangebylex", CommandKind::kZRangeByLex, 4, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zrangebyscore", CommandKind::kZRangeByScore, 4, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zrank", CommandKind::kZRank, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zrem", CommandKind::kZRem, 3, 0, 1, 1, 1, kKeyedWrite},
    {"zremrangebylex", CommandKind::kZRemRangeByLex, 4, 4, 1, 1, 1,
     kKeyedWrite},
    {"zremrangebyrank", CommandKind::kZRemRangeByRank, 4, 4, 1, 1, 1,
     kKeyedWrite},
    {"zremrangebyscore", CommandKind::kZRemRangeByScore, 4, 4, 1, 1, 1,
     kKeyedWrite},
    {"zrevrange", CommandKind::kZRevRange, 4, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zrevrangebylex", CommandKind::kZRevRangeByLex, 4, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zrevrangebyscore", CommandKind::kZRevRangeByScore, 4, 0, 1, 1, 1,
     kKeyedRead, storage::ValueType::kSortedSet},
    {"zrevrank", CommandKind::kZRevRank, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zscan", CommandKind::kZScan, 3, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zscore", CommandKind::kZScore, 3, 3, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"zdiff", CommandKind::kZDiff, 3, 0, 2, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys},
    // key view INCOMPLETE: the view below covers only the source keys; the
    // destination arg1 joins the transaction separately (ExecuteZSetMultiKey).
    {"zdiffstore", CommandKind::kZDiffStore, 4, 0, 3, 0, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys},
    {"zinter", CommandKind::kZInter, 3, 0, 2, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys},
    {"zintercard", CommandKind::kZInterCard, 3, 0, 2, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys},
    // key view INCOMPLETE: same shape as zdiffstore (destination arg1 outside
    // the source-only view).
    {"zinterstore", CommandKind::kZInterStore, 4, 0, 3, 0, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys},
    {"zunion", CommandKind::kZUnion, 3, 0, 2, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys},
    // key view INCOMPLETE: same shape as zdiffstore (destination arg1 outside
    // the source-only view).
    {"zunionstore", CommandKind::kZUnionStore, 4, 0, 3, 0, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys},
    {"geoadd", CommandKind::kGeoAdd, 5, 0, 1, 1, 1, kKeyedWakeWrite},
    {"geodist", CommandKind::kGeoDist, 4, 5, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"geohash", CommandKind::kGeoHash, 2, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    {"geopos", CommandKind::kGeoPos, 2, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    // key view INCOMPLETE: the optional STORE/STOREDIST destination is parsed
    // by the GEO handler and joins the transaction from outside the view,
    // which names only the mandatory source (see DetermineKeys below).
    {"georadius", CommandKind::kGeoRadius, 6, 0, 1, 1, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys},
    {"georadius_ro", CommandKind::kGeoRadiusRo, 6, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    // key view INCOMPLETE: same STORE/STOREDIST shape as georadius.
    {"georadiusbymember", CommandKind::kGeoRadiusByMember, 5, 0, 1, 1, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdMovableKeys},
    {"georadiusbymember_ro", CommandKind::kGeoRadiusByMemberRo, 5, 0, 1, 1, 1,
     kKeyedRead, storage::ValueType::kSortedSet},
    {"geosearch", CommandKind::kGeoSearch, 7, 0, 1, 1, 1, kKeyedRead,
     storage::ValueType::kSortedSet},
    // key view complete: ExecuteZSetMultiKey transacts on destination arg1
    // plus source arg2; both sit inside the static {1,2} view.
    {"geosearchstore", CommandKind::kGeoSearchStore, 8, 0, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"xadd", CommandKind::kXAdd, 5, 0, 1, 1, 1, kKeyedWakeWrite},
    {"xdel", CommandKind::kXDel, 3, 0, 1, 1, 1, kKeyedWakeWrite},
    {"xlen", CommandKind::kXLen, 2, 2, 1, 1, 1, kKeyedRead,
     storage::ValueType::kStream, true},
    {"xrange", CommandKind::kXRange, 4, 6, 1, 1, 1, kKeyedRead,
     storage::ValueType::kStream},
    {"xrevrange", CommandKind::kXRevRange, 4, 6, 1, 1, 1, kKeyedRead,
     storage::ValueType::kStream},
    {"xtrim", CommandKind::kXTrim, 4, 7, 1, 1, 1, kKeyedWakeWrite},
    {"xsetid", CommandKind::kXSetId, 3, 7, 1, 1, 1, kKeyedWakeWrite},
    {"xgroup", CommandKind::kXGroup, 2, 8, 2, 2, 1,
     kKeyedWakeWrite | kCmdMovableKeys},
    {"xack", CommandKind::kXAck, 4, 0, 1, 1, 1, kKeyedWakeWrite},
    {"xpending", CommandKind::kXPending, 3, 9, 1, 1, 1, kKeyedRead,
     storage::ValueType::kStream},
    {"xclaim", CommandKind::kXClaim, 6, 0, 1, 1, 1, kKeyedWakeWrite},
    {"xautoclaim", CommandKind::kXAutoClaim, 6, 9, 1, 1, 1, kKeyedWakeWrite},
    {"xinfo", CommandKind::kXInfo, 2, 6, 2, 2, 1, kKeyedRead | kCmdMovableKeys,
     storage::ValueType::kStream},
    {"xread", CommandKind::kXRead, 4, 0, 0, 0, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys |
         kCmdMayBlock},
    {"xreadgroup", CommandKind::kXReadGroup, 7, 0, 0, 0, 1,
     kCmdWrite | kCmdUsesDbGate | kCmdMultiShard | kCmdMovableKeys |
         kCmdMayBlock},
    {"strlen", CommandKind::kStrlen, 2, 2, 1, 1, 1, kKeyedRead},
    {"incr", CommandKind::kIncr, 2, 2, 1, 1, 1, kKeyedWrite},
    {"incrby", CommandKind::kIncrBy, 3, 3, 1, 1, 1, kKeyedWrite},
    {"incrbyfloat", CommandKind::kIncrByFloat, 3, 3, 1, 1, 1, kKeyedWrite},
    {"decr", CommandKind::kDecr, 2, 2, 1, 1, 1, kKeyedWrite},
    {"decrby", CommandKind::kDecrBy, 3, 3, 1, 1, 1, kKeyedWrite},
    {"expire", CommandKind::kExpire, 3, 4, 1, 1, 1, kKeyedWrite},
    {"pexpire", CommandKind::kPExpire, 3, 4, 1, 1, 1, kKeyedWrite},
    {"expireat", CommandKind::kExpireAt, 3, 4, 1, 1, 1, kKeyedWrite},
    {"pexpireat", CommandKind::kPExpireAt, 3, 4, 1, 1, 1, kKeyedWrite},
    {"persist", CommandKind::kPersist, 2, 2, 1, 1, 1, kKeyedWrite},
    {"ttl", CommandKind::kTtl, 2, 2, 1, 1, 1, kKeyedRead},
    {"pttl", CommandKind::kPttl, 2, 2, 1, 1, 1, kKeyedRead},
    {"expiretime", CommandKind::kExpireTime, 2, 2, 1, 1, 1, kKeyedRead},
    {"pexpiretime", CommandKind::kPExpireTime, 2, 2, 1, 1, 1, kKeyedRead},
    // key view complete: ExecuteMultiKey adds exactly the view keys.
    {"del", CommandKind::kDel, 2, 0, 1, -1, 1,
     kKeyedWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"unlink", CommandKind::kUnlink, 2, 0, 1, -1, 1,
     kKeyedWrite | kCmdMultiShard | kCmdKeyViewComplete},
    // key view complete: ExecuteRename adds exactly args[1] and args[2]; the
    // same-key shortcut touches one shard by construction.
    {"rename", CommandKind::kRename, 3, 3, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"renamenx", CommandKind::kRenameNx, 3, 3, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdKeyViewComplete},
    // key view complete: ExecuteCopy adds exactly args[1] and args[2]; the DB
    // option changes the destination database, never the shard set.
    {"copy", CommandKind::kCopy, 3, 0, 1, 2, 1,
     kKeyedWakeWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"exists", CommandKind::kExists, 2, 0, 1, -1, 1,
     kKeyedRead | kCmdMultiShard},
    {"touch", CommandKind::kTouch, 2, 0, 1, -1, 1, kKeyedRead | kCmdMultiShard},
    // key view complete: ExecuteMultiKey adds exactly the view keys.
    {"mset", CommandKind::kMSet, 3, 0, 1, -1, 2,
     kKeyedWrite | kCmdMultiShard | kCmdKeyViewComplete},
    // key view complete: ExecuteMSetNx adds exactly the odd key arguments,
    // which is what first=1, last=-1, step=2 resolves to.
    {"msetnx", CommandKind::kMSetNx, 3, 0, 1, -1, 2,
     kKeyedWrite | kCmdMultiShard | kCmdKeyViewComplete},
    {"mget", CommandKind::kMGet, 2, 0, 1, -1, 1, kKeyedRead | kCmdMultiShard},
    {"multi", CommandKind::kMulti, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"exec", CommandKind::kExec, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer | kCmdMayWakeBlocking},
    {"discard", CommandKind::kDiscard, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"watch", CommandKind::kWatch, 2, 0, 1, -1, 1,
     kCmdReadOnly | kCmdUsesDbGate | kCmdRequiresServer},
    {"unwatch", CommandKind::kUnwatch, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdRequiresServer},
    {"client", CommandKind::kClient, 2, 0, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdGlobal | kCmdRequiresServer},
    {"replicaof", CommandKind::kReplicaOf, 3, 3, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    {"lavik.replicaof", CommandKind::kLavikReplicaOf, 3, 3, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    {"slaveof", CommandKind::kReplicaOf, 3, 3, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    {"addreplicaof", CommandKind::kAddReplicaOf, 3, 3, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    {"config", CommandKind::kConfig, 2, 4, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    {"info", CommandKind::kInfo, 1, 2, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdRequiresServer},
    {"role", CommandKind::kRole, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdRequiresServer},
    {"wait", CommandKind::kWait, 3, 3, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdMayBlock | kCmdRequiresServer},
    // Max arity stays open: per-subcommand argument counts are validated by
    // the handler (src/redis/cluster_command.cpp) so errors carry Redis's
    // subcommand syntax text instead of the generic arity error.
    {"cluster", CommandKind::kCluster, 2, 0, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdGlobal | kCmdRequiresServer},
    {"command", CommandKind::kCommand, 1, 0, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdGlobal | kCmdRequiresServer},
    {"readonly", CommandKind::kReadOnly, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdGlobal | kCmdRequiresServer},
    {"readwrite", CommandKind::kReadWrite, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdGlobal | kCmdRequiresServer},
    {"keys", CommandKind::kKeys, 2, 2, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdGlobal},
    {"save", CommandKind::kSave, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    // Redis reports syntax errors for surplus BGSAVE options in the handler.
    {"bgsave", CommandKind::kBgSave, 1, 0, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    {"lastsave", CommandKind::kLastSave, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdGlobal | kCmdRequiresServer},
    {"monitor", CommandKind::kMonitor, 1, 1, 0, 0, 1,
     kCmdNoKeys | kCmdAdmin | kCmdSkipMonitor | kCmdRequiresServer},
    {"latency", CommandKind::kLatency, 2, 5, 0, 0, 1,
     kCmdNoKeys | kCmdReadOnly | kCmdGlobal | kCmdRequiresServer},
    {"slowlog", CommandKind::kSlowLog, 2, 3, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    {"tombraider", CommandKind::kTombRaider, 2, 3, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
    {"defrag", CommandKind::kDefrag, 2, 3, 0, 0, 1,
     kCmdNoKeys | kCmdGlobal | kCmdAdmin | kCmdRequiresServer},
};

consteval bool CommandTableCoversEveryKind() {
  for (std::size_t value = 0;
       value < static_cast<std::size_t>(CommandKind::kUnknown); ++value) {
    bool found = false;
    for (const CommandSpec& spec : kCommandTable) {
      if (static_cast<std::size_t>(spec.kind_) == value) {
        found = true;
        break;
      }
    }
    if (!found) return false;
  }
  return true;
}

static_assert(CommandTableCoversEveryKind());

// Preserve the table's first spelling for aliases without scanning it on
// every dispatch or while rendering each metric identity.
constexpr auto kCanonicalNames = [] {
  std::array<std::string_view, kParentIdentityCount> names{};
  names.fill("unknown");
  for (const auto& spec : kCommandTable) {
    auto& name = names[static_cast<std::size_t>(spec.kind_)];
    if (name == "unknown") name = spec.name_;
  }
  return names;
}();

constexpr std::size_t kMaxNameLength =
    std::ranges::max_element(kCommandTable, {}, [](const CommandSpec& spec) {
      return spec.name_.size();
    })->name_.size();

constexpr std::size_t NameGroup(unsigned char initial, std::size_t length) {
  return (initial - 'a') * (kMaxNameLength + 1) + length;
}

// Group only lookup entries. COMMAND enumerates the original table in
// declaration order, and all callers get pointers into that same table,
// including aliases.
struct CommandNameIndex {
  struct Candidate {
    const char* suffix;
    const CommandSpec* spec;
  };
  std::array<std::uint16_t, 26 * (kMaxNameLength + 1) + 1> offsets{};
  std::array<Candidate, std::size(kCommandTable)> candidates{};
};
static_assert(std::size(kCommandTable) <=
              std::numeric_limits<std::uint16_t>::max());

constexpr auto kNameIndex = [] {
  CommandNameIndex index;
  for (const auto& spec : kCommandTable) {
    ++index.offsets[NameGroup(spec.name_.front(), spec.name_.size())];
  }
  std::partial_sum(index.offsets.begin(), index.offsets.end(),
                   index.offsets.begin());
  // Prefix sums give exclusive ends. Filling backwards turns each end into
  // its group's start while preserving declaration order within the group.
  for (const auto& spec : std::views::reverse(kCommandTable)) {
    auto& offset =
        index.offsets[NameGroup(spec.name_.front(), spec.name_.size())];
    index.candidates[--offset] = {spec.name_.data() + 1, &spec};
  }
  return index;
}();

bool MatchesLowerBytes(std::string_view input, const char* lower) {
  return std::equal(input.begin(), input.end(), lower,
                    [](unsigned char c, char expected) {
                      if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
                      return c == expected;
                    });
}

bool EqualsIgnoreCase(std::string_view input, std::string_view lower) {
  return input.size() == lower.size() && MatchesLowerBytes(input, lower.data());
}

}  // namespace

const CommandSpec* FindCommand(std::string_view name) {
  if (name.empty() || name.size() > kMaxNameLength) return nullptr;
  const unsigned initial = static_cast<unsigned char>(name.front()) | 0x20u;
  if (initial < 'a' || initial > 'z') return nullptr;
  const auto group = NameGroup(initial, name.size());
  // The group already established the length and the first ASCII letter.
  for (auto i = kNameIndex.offsets[group]; i < kNameIndex.offsets[group + 1];
       ++i) {
    const auto& candidate = kNameIndex.candidates[i];
    if (MatchesLowerBytes(name.substr(1), candidate.suffix))
      return candidate.spec;
  }
  return nullptr;
}

const CommandSpec* FindCommand(CommandArgsView args) {
  if (args.empty()) return nullptr;
  const CommandSpec* spec = FindCommand(std::string_view(args.front()));
  if (spec == nullptr || spec->kind_ != CommandKind::kFunction ||
      args.size() < 2) {
    return spec;
  }
  for (std::string_view read : {"dump", "list", "help", "kill", "stats"}) {
    if (EqualsIgnoreCase(args[1], read)) {
      static constexpr CommandSpec inspection{
          "function",
          CommandKind::kFunction,
          2,
          0,
          0,
          0,
          1,
          kCmdReadOnly | kCmdUsesDbGate | kCmdNoKeys | kCmdRequiresServer};
      return &inspection;
    }
  }
  return spec;
}

CommandIdentity ResolveCommandIdentity(const CommandRequest& request) noexcept {
  const auto parent = static_cast<std::size_t>(request.kind_);
  switch (request.kind_) {
    case CommandKind::kConfig:
    case CommandKind::kClient:
    case CommandKind::kCommand:
    case CommandKind::kScript:
    case CommandKind::kFunction:
    case CommandKind::kXGroup:
    case CommandKind::kXInfo:
    case CommandKind::kPubSub:
    case CommandKind::kSlowLog:
    case CommandKind::kCluster:
    case CommandKind::kTombRaider:
    case CommandKind::kDefrag:
      break;
    default:
      return {parent, CommandCanonicalName(request.kind_)};
  }
  if (request.args_.size() < 2)
    return {parent, CommandCanonicalName(request.kind_)};
  for (std::size_t i = 0; i < std::size(kSubcommandIdentities); ++i) {
    const auto& entry = kSubcommandIdentities[i];
    if (entry.kind_ == request.kind_ &&
        absl::EqualsIgnoreCase(request.args_[1],
                               entry.name_.substr(entry.name_.find('|') + 1)))
      return {kParentIdentityCount + i, entry.name_, entry.arity_};
  }
  return {static_cast<std::size_t>(CommandKind::kUnknown), "unknown"};
}
std::size_t CommandIdentityCount() noexcept { return kIdentityCount; }
std::string_view CommandIdentityName(std::size_t index) noexcept {
  if (index < kParentIdentityCount)
    return CommandCanonicalName(static_cast<CommandKind>(index));
  return kSubcommandIdentities[index - kParentIdentityCount].name_;
}

std::span<const CommandSpec> CommandSpecs() noexcept { return kCommandTable; }

std::string_view CommandCanonicalName(CommandKind kind) noexcept {
  const auto index = static_cast<std::size_t>(kind);
  return index < kCanonicalNames.size() ? kCanonicalNames[index] : "unknown";
}

absl::StatusOr<KeyIndexView> DetermineKeys(const CommandSpec& spec,
                                           std::size_t argc) {
  if (argc < spec.min_args_ || (spec.max_args_ != 0 && argc > spec.max_args_)) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "wrong number of arguments for '" +
                            std::string(spec.name_) + "' command");
  }
  KeyIndexView view;
  if (spec.first_key_ == 0) {
    return view;
  }
  const std::int64_t last =
      spec.last_key_ >= 0 ? static_cast<std::int64_t>(spec.last_key_)
                          : static_cast<std::int64_t>(argc) + spec.last_key_;
  if (last < spec.first_key_ || last >= static_cast<std::int64_t>(argc)) {
    return absl::Status(absl::StatusCode::kInvalidArgument,
                        "wrong number of arguments for '" +
                            std::string(spec.name_) + "' command");
  }
  view.first_ = spec.first_key_;
  view.last_ = static_cast<std::uint32_t>(last);
  view.step_ = spec.key_step_;
  return view;
}

absl::StatusOr<KeyIndexView> DetermineKeys(const CommandSpec& spec,
                                           CommandArgsView args) {
  if ((spec.flags_ & kCmdMovableKeys) == 0) {
    return DetermineKeys(spec, args.size());
  }
  if (args.size() < spec.min_args_ ||
      (spec.max_args_ != 0 && args.size() > spec.max_args_)) {
    return absl::InvalidArgumentError("wrong number of arguments for '" +
                                      std::string(spec.name_) + "' command");
  }
  if (spec.kind_ == CommandKind::kXGroup || spec.kind_ == CommandKind::kXInfo) {
    if (args.size() == 2 && EqualsIgnoreCase(args[1], "help")) {
      return KeyIndexView{};
    }
    return DetermineKeys(spec, args.size());
  }
  if (spec.kind_ == CommandKind::kEval || spec.kind_ == CommandKind::kEvalSha ||
      spec.kind_ == CommandKind::kEvalRo ||
      spec.kind_ == CommandKind::kEvalShaRo ||
      spec.kind_ == CommandKind::kFCall ||
      spec.kind_ == CommandKind::kFCallRo) {
    std::int64_t key_count = 0;
    if (!ParseRedisInt64(args[2], &key_count)) {
      return absl::InvalidArgumentError(
          "value is not an integer or out of range");
    }
    if (key_count < 0) {
      return absl::InvalidArgumentError("Number of keys can't be negative");
    }
    if (static_cast<std::uint64_t>(key_count) > args.size() - 3) {
      return absl::InvalidArgumentError(
          "Number of keys can't be greater than number of args");
    }
    if (key_count == 0) return KeyIndexView{};
    return KeyIndexView{
        .first_ = 3,
        .last_ = static_cast<std::uint32_t>(2 + key_count),
        .step_ = 1,
    };
  }
  if (spec.kind_ == CommandKind::kSort) {
    // Skip the operands of each option as ParseSortOptions does. A pattern or a
    // destination can have the name of an option.
    std::optional<std::size_t> destination;
    for (std::size_t i = 2; i + 1 < args.size(); ++i) {
      if (EqualsIgnoreCase(args[i], "store")) {
        destination = ++i;
      } else if (EqualsIgnoreCase(args[i], "by") ||
                 EqualsIgnoreCase(args[i], "get")) {
        ++i;
      } else if (EqualsIgnoreCase(args[i], "limit")) {
        i += 2;
      }
    }
    if (!destination.has_value()) {
      return KeyIndexView{.first_ = 1, .last_ = 1, .step_ = 1};
    }
    return KeyIndexView{
        .first_ = 1,
        .last_ = static_cast<std::uint32_t>(*destination),
        .step_ = static_cast<std::uint32_t>(*destination - 1),
    };
  }
  const std::size_t count_arg =
      spec.kind_ == CommandKind::kBLMPop || spec.kind_ == CommandKind::kBZMPop
          ? 2
          : 1;
  if (spec.kind_ == CommandKind::kXRead ||
      spec.kind_ == CommandKind::kXReadGroup) {
    std::size_t streams = args.size();
    const std::size_t option_begin =
        spec.kind_ == CommandKind::kXReadGroup ? 4 : 1;
    for (std::size_t i = option_begin; i < args.size(); ++i) {
      if (EqualsIgnoreCase(args[i], "streams")) {
        streams = i;
        break;
      }
    }
    const std::size_t remaining =
        args.size() - std::min(streams + 1, args.size());
    if (streams == args.size() || remaining < 2 || remaining % 2 != 0) {
      const std::string_view command =
          spec.kind_ == CommandKind::kXReadGroup ? "xreadgroup" : "xread";
      const std::string_view special =
          spec.kind_ == CommandKind::kXReadGroup ? ">" : "$";
      return absl::InvalidArgumentError(
          absl::StrCat("Unbalanced '", command,
                       "' list of streams: for each stream key an ID or '",
                       special, "' must be specified."));
    }
    const std::size_t keys = remaining / 2;
    return KeyIndexView{
        .first_ = static_cast<std::uint32_t>(streams + 1),
        .last_ = static_cast<std::uint32_t>(streams + keys),
        .step_ = 1,
    };
  }
  if (spec.kind_ == CommandKind::kGeoRadius ||
      spec.kind_ == CommandKind::kGeoRadiusByMember) {
    // The optional STORE/STOREDIST destination is parsed by the GEO
    // transaction handler.  This view identifies the mandatory source.
    return KeyIndexView{.first_ = 1, .last_ = 1, .step_ = 1};
  }
  const bool zset_aggregate = spec.kind_ == CommandKind::kZDiff ||
                              spec.kind_ == CommandKind::kZDiffStore ||
                              spec.kind_ == CommandKind::kZInter ||
                              spec.kind_ == CommandKind::kZInterCard ||
                              spec.kind_ == CommandKind::kZInterStore ||
                              spec.kind_ == CommandKind::kZUnion ||
                              spec.kind_ == CommandKind::kZUnionStore;
  if (zset_aggregate) {
    const bool store = spec.kind_ == CommandKind::kZDiffStore ||
                       spec.kind_ == CommandKind::kZInterStore ||
                       spec.kind_ == CommandKind::kZUnionStore;
    const std::size_t count_index = store ? 2 : 1;
    std::int64_t parsed_key_count = 0;
    const std::string_view text = args[count_index];
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(),
                                        parsed_key_count);
    const std::size_t first = count_index + 1;
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) {
      return absl::InvalidArgumentError(
          "value is not an integer or out of range");
    }
    if (parsed_key_count < 1) {
      return absl::InvalidArgumentError(absl::StrCat(
          "at least 1 input key is needed for '", spec.name_, "' command"));
    }
    const std::uint64_t key_count =
        static_cast<std::uint64_t>(parsed_key_count);
    if (key_count > args.size() - first) {
      return SyntaxError("syntax error");
    }
    return KeyIndexView{
        .first_ = static_cast<std::uint32_t>(first),
        .last_ = static_cast<std::uint32_t>(first + key_count - 1),
        .step_ = 1,
    };
  }
  std::uint64_t count = 0;
  const std::string_view text = args[count_arg];
  const bool zset_mpop =
      spec.kind_ == CommandKind::kZMPop || spec.kind_ == CommandKind::kBZMPop;
  if (zset_mpop) {
    std::int64_t signed_count = 0;
    if (!ParseRedisInt64(text, &signed_count) || signed_count <= 0) {
      return absl::InvalidArgumentError("numkeys should be greater than 0");
    }
  }
  const auto parsed =
      std::from_chars(text.data(), text.data() + text.size(), count);
  const std::size_t first = count_arg + 1;
  const bool sintercard = spec.kind_ == CommandKind::kSInterCard;
  if (sintercard && (parsed.ec != std::errc{} ||
                     parsed.ptr != text.data() + text.size() || count == 0)) {
    return absl::InvalidArgumentError("numkeys should be greater than 0");
  }
  const bool enough_arguments =
      sintercard ? count <= args.size() - first : count < args.size() - first;
  if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size() ||
      count == 0 || !enough_arguments) {
    if (sintercard) {
      return absl::InvalidArgumentError(
          "Number of keys can't be greater than number of args");
    }
    return absl::InvalidArgumentError("wrong number of arguments for '" +
                                      std::string(spec.name_) + "' command");
  }
  if (sintercard) {
    const std::size_t after_keys = first + count;
    if ((args.size() - after_keys) % 2 != 0) {
      return SyntaxError("syntax error");
    }
    for (std::size_t option = after_keys; option < args.size(); option += 2) {
      if (!EqualsIgnoreCase(args[option], "limit")) {
        return SyntaxError("syntax error");
      }
    }
  }
  return KeyIndexView{
      .first_ = static_cast<std::uint32_t>(first),
      .last_ = static_cast<std::uint32_t>(first + count - 1),
      .step_ = 1,
  };
}

std::optional<std::uint32_t> SeparateDestinationArg(const CommandSpec& spec,
                                                    CommandArgsView args) {
  std::size_t options = 0;
  switch (spec.kind_) {
    case CommandKind::kZDiffStore:
    case CommandKind::kZInterStore:
    case CommandKind::kZUnionStore:
      return 1;
    case CommandKind::kGeoRadius:
      options = 6;
      break;
    case CommandKind::kGeoRadiusByMember:
      options = 5;
      break;
    default:
      return std::nullopt;
  }
  for (std::size_t i = options; i + 1 < args.size(); ++i) {
    if (EqualsIgnoreCase(args[i], "store") ||
        EqualsIgnoreCase(args[i], "storedist")) {
      return static_cast<std::uint32_t>(i + 1);
    }
  }
  return std::nullopt;
}

}  // namespace lavik
