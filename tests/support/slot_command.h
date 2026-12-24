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
#include "lavik/session.h"

namespace lavik::storage::slot_test {

// Use client dispatch so EXEC rollback and write admission cross the same
// command boundaries as requests on the wire.
inline Task<absl::StatusOr<std::string>> DispatchArgs(
    ConnectionContext& connection, std::vector<std::string> args) {
  auto request = lavik::BuildCommandRequest(
      lavik::RespCommand{.args_ = lavik::CommandArgsHandle(
                             std::make_move_iterator(args.begin()),
                             std::make_move_iterator(args.end()))},
      connection.selected_db_);
  if (!request.ok()) co_return request.status();
  connection.reply_builder_.Reset();
  auto reply = co_await lavik::DispatchCommand(connection, *request);
  std::string actual(reply.encoded_);
  if (reply.disk_value_.valid()) {
    actual.clear();
    reply.disk_value_.AppendNetworkBytes(actual);
  }
  if (reply.continuation_) {
    for (const auto& fragment : reply.continuation_->fragments_)
      actual.append(fragment);
    if (reply.continuation_->source_) {
      for (;;) {
        auto next = co_await reply.continuation_->source_();
        if (!next.ok()) co_return next.status();
        if (next->empty()) break;
        actual.append(*next);
      }
    }
  }
  co_return actual;
}

template <class... Args>
auto Dispatch(ConnectionContext& connection, Args... args) {
  return DispatchArgs(connection, std::vector<std::string>{std::move(args)...});
}

}  // namespace lavik::storage::slot_test
