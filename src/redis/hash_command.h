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

#include "lavik/command.h"

namespace lavik {

class ReplyBuilder;

void InitHashCommandStorage(storage::StorageEngine* engine);

// Synchronously project HGETALL/HKEYS/HVALS from a caller-held compact lease.
// Returns nullopt for other commands without consuming the snapshot or changing
// the reply. Input views never escape the projection.
template <class Builder>
std::optional<CommandReply> TryExecuteCompactHashRead(
    CommandKind kind, const storage::CompactReadResult& compact,
    Builder& reply_builder);

// A supplied compact snapshot bypasses storage only for standalone read-only
// commands. Its payload lease must outlive the returned task; replies own any
// data retained after completion. A null snapshot uses ordinary owner storage.
template <class Builder>
Task<CommandReply> ExecuteHashCommand(
    const CommandRequest& request, Builder& reply_builder,
    const storage::CompactReadResult* compact = nullptr);

Task<CommandReply> ExecuteHashCommandLocked(const CommandRequest& request,
                                            const storage::Digest& digest,
                                            storage::TxShardWrites* tx,
                                            ReplyBuilder& reply_builder);

}  // namespace lavik
