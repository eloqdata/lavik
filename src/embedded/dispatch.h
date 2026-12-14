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

#include "lavik/session.h"
#include "reply_builder.h"

namespace lavik {

// Shared admission code uses the ordinary session state. Keeping the typed
// destination here leaves network sessions and their dispatch frames unchanged.
struct EmbeddedCommandContext final : ConnectionContext {
  EmbeddedCommandContext(std::uint8_t db, DBReply& out) : output_(out) {
    selected_db_ = db;
    SetRespVersion(RespVersion::k3);
  }

  EmbeddedReplyBuilder output_;
};

// Keep the context alive through dispatch and consumption of borrowed bytes
// or lazy fragments. Complete typed results are already in the caller's out.
Task<CommandReply> DispatchCommand(EmbeddedCommandContext& ctx,
                                   CommandRequest& request);

}  // namespace lavik
