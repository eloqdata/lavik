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

#include <netinet/tcp.h>

#include <algorithm>
#include <chrono>

namespace lavik::detail {

// Tells a peer host that vanished without closing its connection from a peer
// that is merely slow. The kernel of a live host acknowledges data and window
// probes even while its process reads nothing, so the application-progress
// deadlines stay in charge of such a peer. TCP_USER_TIMEOUT cannot make this
// distinction: it also expires while a live peer keeps its window closed.
class PeerSilenceMonitor {
 public:
  using Clock = std::chrono::steady_clock;
  PeerSilenceMonitor(Clock::time_point now, Clock::duration timeout)
      : last_heard_(now), timeout_(timeout) {}

  // Call at intervals well below the timeout. Returns whether something sent
  // to the peer has been waiting for any ACK for the whole timeout.
  bool Observe(const tcp_info& info, Clock::time_point now) {
    // Probes count until the next ACK. A live peer that discards data for lack
    // of memory leaves it unacknowledged but answers each retransmission.
    const bool unanswered =
        info.tcpi_probes != 0 ||
        (info.tcpi_unacked != 0 &&
         info.tcpi_last_data_sent < info.tcpi_last_ack_recv);
    if (!unanswered) {
      // The age of the last ACK is only idle time here.
      last_heard_ = now;
    } else {
      last_heard_ =
          std::max(last_heard_,
                   now - std::chrono::milliseconds(info.tcpi_last_ack_recv));
    }
    return now - last_heard_ >= timeout_;
  }

 private:
  Clock::time_point last_heard_;
  Clock::duration timeout_;
};

}  // namespace lavik::detail
