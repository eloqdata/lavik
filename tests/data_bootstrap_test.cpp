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

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "lavik/cluster/bootstrap.h"
#include "lavik/cluster/control_protocol.h"

namespace {

namespace control = lavik::cluster::control;
using control::BootstrapDisposition;
using control::BootstrapReply;

// Answers one BootstrapHello per connection with the next scripted reply.
class ScriptedMeta {
 public:
  explicit ScriptedMeta(std::vector<BootstrapReply> replies)
      : replies_(std::move(replies)) {
    listener_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t size = sizeof(address);
    EXPECT_EQ(::bind(listener_, reinterpret_cast<sockaddr*>(&address), size),
              0);
    EXPECT_EQ(::listen(listener_, 8), 0);
    EXPECT_EQ(
        ::getsockname(listener_, reinterpret_cast<sockaddr*>(&address), &size),
        0);
    port_ = ntohs(address.sin_port);
    thread_ = std::thread([this] { Serve(); });
  }

  ~ScriptedMeta() {
    ::shutdown(listener_, SHUT_RDWR);
    thread_.join();
    ::close(listener_);
  }

  std::string endpoint() const { return "127.0.0.1:" + std::to_string(port_); }
  std::uint16_t port() const { return port_; }
  std::size_t answered() const { return answered_.load(); }

 private:
  void Serve() {
    for (const BootstrapReply& reply : replies_) {
      const int peer = ::accept(listener_, nullptr, nullptr);
      if (peer < 0) return;
      std::string header(control::kFrameHeaderBytes, '\0');
      EXPECT_EQ(::recv(peer, header.data(), header.size(), MSG_WAITALL),
                static_cast<ssize_t>(header.size()));
      const auto parsed = control::ParseFrameHeader(header);
      EXPECT_TRUE(parsed.ok());
      std::string body(parsed.ok() ? parsed->payload_length : 0, '\0');
      EXPECT_EQ(::recv(peer, body.data(), body.size(), MSG_WAITALL),
                static_cast<ssize_t>(body.size()));
      const auto payload = control::EncodeMessage(reply);
      EXPECT_TRUE(payload.ok()) << payload.status();
      control::FrameEncoder encoder;
      const auto frame = encoder.Encode(control::MessageType::kBootstrapReply,
                                        payload->payload);
      EXPECT_TRUE(frame.ok()) << frame.status();
      // The client may read the count as soon as it has the reply.
      ++answered_;
      EXPECT_EQ(::send(peer, frame->data(), frame->size(), MSG_NOSIGNAL),
                static_cast<ssize_t>(frame->size()));
      ::close(peer);
    }
  }

  std::vector<BootstrapReply> replies_;
  int listener_ = -1;
  std::uint16_t port_ = 0;
  std::atomic<std::size_t> answered_{0};
  std::thread thread_;
};

control::WireMetaEndpoint Member(std::uint32_t id, std::uint16_t port) {
  return {.server_id = id,
          .host = "127.0.0.1",
          .port = port,
          .principal = "lavik://meta/" + std::to_string(id)};
}

BootstrapReply Reply(BootstrapDisposition disposition,
                     std::vector<control::WireMetaEndpoint> directory) {
  BootstrapReply reply;
  reply.disposition = disposition;
  reply.server.meta_server_id = 1;
  reply.server.raft_term = 1;
  reply.server.directory = std::move(directory);
  if (disposition == BootstrapDisposition::kReady) {
    control::WireId128 creation{};
    creation.back() = 7;
    reply.server.service = {lavik::ClientMode::kSingle, creation, 5};
  }
  return reply;
}

lavik::cluster::DataBootstrapOptions Options(const ScriptedMeta& meta) {
  return {.seeds = {meta.endpoint()},
          .node_id = std::string(40, 'a'),
          .capabilities = lavik::cluster::SupportedClientServiceCapabilities(),
          .tls = std::nullopt};
}

// Members enter the directory one by one while the cluster is created. The
// seed's own entry is still missing in the first two answers.
TEST(DataBootstrapTest, WaitsForAMemberThatIsNotInTheDirectoryYet) {
  // Port 1 refuses connections, so a learned peer costs no waiting time.
  ScriptedMeta meta({
      Reply(BootstrapDisposition::kRetry, {}),
      Reply(BootstrapDisposition::kRetry, {Member(2, 1)}),
      Reply(BootstrapDisposition::kReady, {Member(2, 1), Member(1, 2)}),
  });
  const auto service = lavik::cluster::BootstrapClientService(Options(meta));
  ASSERT_TRUE(service.ok()) << service.status();
  EXPECT_EQ(service->client_mode, lavik::ClientMode::kSingle);
  EXPECT_EQ(meta.answered(), 3U);
}

TEST(DataBootstrapTest, RefusesADecisionFromAnUnlistedMember) {
  for (const auto disposition :
       {BootstrapDisposition::kReady, BootstrapDisposition::kIncompatible}) {
    ScriptedMeta meta({Reply(disposition, {Member(2, 1)})});
    const auto service = lavik::cluster::BootstrapClientService(Options(meta));
    EXPECT_TRUE(absl::IsPermissionDenied(service.status())) << service.status();
  }
}

}  // namespace
