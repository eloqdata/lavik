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

#include "peer_silence.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <thread>
#include <vector>

namespace lavik::detail {
namespace {
using namespace std::chrono_literals;
using Clock = PeerSilenceMonitor::Clock;

class PeerSilenceTest : public ::testing::Test {
 protected:
  void SetUp() override {
    const int listener = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    ASSERT_GE(listener, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t size = sizeof(address);
    ASSERT_EQ(::bind(listener, reinterpret_cast<sockaddr*>(&address),
                     sizeof(address)),
              0);
    ASSERT_EQ(::listen(listener, 1), 0);
    ASSERT_EQ(
        ::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &size),
        0);
    source_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    ASSERT_EQ(::connect(source_, reinterpret_cast<sockaddr*>(&address),
                        sizeof(address)),
              0);
    peer_ = ::accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
    ASSERT_GE(peer_, 0);
    ::close(listener);
    ASSERT_EQ(::fcntl(source_, F_SETFL, O_NONBLOCK), 0);
  }

  void TearDown() override {
    ::close(source_);
    ::close(peer_);
  }

  // The peer drops every packet that did not start with the maximal TTL, so
  // whatever the source sends is lost before TCP can answer.
  void PeerHostVanishes() {
    const int ttl = 255;
    ASSERT_EQ(::setsockopt(peer_, IPPROTO_IP, IP_MINTTL, &ttl, sizeof(ttl)), 0);
  }

  void FillPeerWindow(std::size_t bytes_per_send = 1 << 20) {
    const std::vector<char> data(bytes_per_send);
    const auto end = Clock::now() + 500ms;
    while (Clock::now() < end) {
      if (::send(source_, data.data(), data.size(), MSG_NOSIGNAL) < 0) {
        ASSERT_EQ(errno, EAGAIN);
        std::this_thread::sleep_for(10ms);
      }
    }
  }

  bool SilentWithin(Clock::duration timeout, Clock::duration watched) {
    PeerSilenceMonitor silence(Clock::now(), timeout);
    const auto end = Clock::now() + watched;
    while (Clock::now() < end) {
      tcp_info info{};
      socklen_t size = sizeof(info);
      EXPECT_EQ(::getsockopt(source_, IPPROTO_TCP, TCP_INFO, &info, &size), 0);
      if (silence.Observe(info, Clock::now())) return true;
      std::this_thread::sleep_for(10ms);
    }
    return false;
  }

  int source_ = -1;
  int peer_ = -1;
};

TEST_F(PeerSilenceTest, VanishedHostIsReportedOnceItOwesAnAck) {
  PeerHostVanishes();
  EXPECT_FALSE(SilentWithin(500ms, 1500ms)) << "an idle peer owes nothing";
  ASSERT_EQ(::send(source_, "x", 1, MSG_NOSIGNAL), 1);
  const auto sent = Clock::now();
  EXPECT_TRUE(SilentWithin(500ms, 5s));
  // The idle time before the send must not count.
  EXPECT_GE(Clock::now() - sent, 500ms);
}

TEST_F(PeerSilenceTest, PausedPeerWithClosedWindowIsNotSilent) {
  FillPeerWindow();
  EXPECT_FALSE(SilentWithin(1s, 3s));
}

TEST_F(PeerSilenceTest, PausedPeerThatDiscardsSegmentsIsNotSilent) {
  // Tiny segments exhaust the receive buffer before the advertised window, so
  // the peer drops data that it had room for and answers with a closed window.
  // The source then retransmits at growing intervals instead of probing.
  const int on = 1, buffer = 4096;
  ASSERT_EQ(::setsockopt(source_, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on)),
            0);
  ASSERT_EQ(::setsockopt(peer_, SOL_SOCKET, SO_RCVBUF, &buffer, sizeof(buffer)),
            0);
  FillPeerWindow(1);
  EXPECT_FALSE(SilentWithin(1s, 5s));
}

TEST_F(PeerSilenceTest, HostThatVanishesBehindClosedWindowIsReported) {
  FillPeerWindow();
  PeerHostVanishes();
  EXPECT_TRUE(SilentWithin(1s, 10s));
}

}  // namespace
}  // namespace lavik::detail
