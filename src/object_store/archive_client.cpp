/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#include "lavik/object_store/archive_client.h"

#include <arpa/inet.h>
#include <openssl/x509.h>

#include <charconv>
#include <cstdlib>

#include "generation_impl.h"
#include "record_block_objects_impl.h"

namespace lavik::object_store {
namespace {
std::string Env(const char* name) {
  const char* value = std::getenv(name);
  return value ? value : "";
}

absl::StatusOr<net::HttpEndpoint> Endpoint(const ArchiveOptions& options) {
  std::string_view authority(options.endpoint);
  const bool tls = authority.starts_with("https://");
  if (!tls && !authority.starts_with("http://"))
    return absl::InvalidArgumentError(
        "object endpoint requires http:// or https://");
  authority.remove_prefix(tls ? 8 : 7);
  if (authority.empty() || authority.find_first_of("/?#@") != authority.npos)
    return absl::InvalidArgumentError(
        "object endpoint must contain only a host and optional port");
  std::string_view host, port;
  if (authority.front() == '[') {
    auto end = authority.find(']');
    if (end == authority.npos)
      return absl::InvalidArgumentError("invalid IPv6 object endpoint");
    host = authority.substr(1, end - 1);
    port = authority.substr(end + 1);
  } else {
    const auto colon = authority.find(':');
    host = authority.substr(0, colon);
    if (colon != authority.npos) port = authority.substr(colon);
  }
  net::HttpEndpoint result;
  result.port_ = tls ? 443 : 80;
  result.host_ = std::string(host);
  if (!port.empty()) {
    if (port.front() != ':')
      return absl::InvalidArgumentError("invalid object endpoint port");
    port.remove_prefix(1);
    const auto [end, error] =
        std::from_chars(port.data(), port.data() + port.size(), result.port_);
    if (error != std::errc{} || end != port.data() + port.size() ||
        !result.port_)
      return absl::InvalidArgumentError("invalid object endpoint port");
  }
  if (host.empty())
    return absl::InvalidArgumentError("empty object endpoint host");
  // A numeric endpoint is pinned. For a hostname, leave the dial address
  // empty so each new transport observes the resolver's current answer.
  in_addr v4{};
  in6_addr v6{};
  if (inet_pton(AF_INET, result.host_.c_str(), &v4) == 1 ||
      inet_pton(AF_INET6, result.host_.c_str(), &v6) == 1)
    result.address_ = result.host_;
  if (tls) {
    auto ca_file = options.ca_file.empty()
                       ? std::string(X509_get_default_cert_file())
                       : options.ca_file;
    auto context =
        bycorf::TlsContext::CreateClient({.ca_cert_file_ = std::move(ca_file),
                                          .cert_file_ = {},
                                          .key_file_ = {}});
    if (!context.ok()) return context.status();
    result.tls_ = *std::move(context);
  }
  return result;
}
}  // namespace
absl::StatusOr<ArchiveClient> ArchiveClient::Open(
    const ArchiveOptions& options) {
  if (options.provider == ArchiveProvider::kOff)
    return absl::InvalidArgumentError("object storage is disabled");
  if (options.container.empty() ||
      options.container.find('/') != std::string::npos)
    return absl::InvalidArgumentError(
        "expected one object bucket/container name");
  auto endpoint = Endpoint(options);
  if (!endpoint.ok()) return endpoint.status();
  if (options.provider == ArchiveProvider::kS3) {
    S3Credentials credentials{Env("AWS_ACCESS_KEY_ID"),
                              Env("AWS_SECRET_ACCESS_KEY"),
                              Env("AWS_SESSION_TOKEN")};
    if (credentials.access_key_.empty() || credentials.secret_key_.empty() ||
        options.region.empty())
      return absl::InvalidArgumentError("missing S3 credentials or region");
    return ArchiveClient(S3Client(*endpoint, options.region, options.container,
                                  std::move(credentials)));
  }
  auto azure = AzureBlobClient::Create(
      *endpoint, Env("AZURE_STORAGE_ACCOUNT"), options.container,
      Env("AZURE_STORAGE_KEY"),
      options.azure_path_style ? AzureAccountAddressing::kPath
                               : AzureAccountAddressing::kHost);
  if (!azure.ok()) return azure.status();
  return ArchiveClient(*std::move(azure));
}
bycorf::Task<absl::StatusOr<std::string>> ArchiveClient::Put(
    std::string key, std::string_view bytes, std::string etag) const {
  return std::visit(
      [&](const auto& provider) {
        return provider.Put(std::move(key), bytes, std::move(etag));
      },
      client_);
}
bycorf::Task<absl::StatusOr<std::string>> ArchiveClient::PutParts(
    std::string key, std::string_view first, std::string_view second) const {
  return std::visit(
      [&](const auto& provider) {
        return provider.PutParts(std::move(key), first, second);
      },
      client_);
}

bycorf::Task<absl::StatusOr<std::string>> ArchiveClient::PutIfAbsent(
    std::string key, std::string_view bytes) const {
  return std::visit(
      [&](const auto& provider) {
        return provider.PutIfAbsent(std::move(key), bytes);
      },
      client_);
}
bycorf::Task<absl::StatusOr<std::string>> ArchiveClient::Get(
    std::string key, std::string* etag) const {
  return std::visit(
      [&](const auto& provider) { return provider.Get(std::move(key), etag); },
      client_);
}
bycorf::Task<absl::Status> ArchiveClient::Delete(std::string key) const {
  return std::visit(
      [&](const auto& provider) { return provider.Delete(std::move(key)); },
      client_);
}
bycorf::Task<absl::StatusOr<S3ListPage>> ArchiveClient::List(
    std::string prefix, std::string token, unsigned limit) const {
  if (const auto* s3 = std::get_if<S3Client>(&client_))
    co_return co_await s3->List(std::move(prefix), std::move(token), limit);
  auto page = co_await std::get<AzureBlobClient>(client_).List(
      std::move(prefix), std::move(token), limit);
  if (!page.ok()) co_return page.status();
  co_return S3ListPage{std::move(page->keys_), std::move(page->next_token_)};
}
bycorf::Task<absl::Status> ArchiveClient::Drain(std::string prefix) const {
  if (prefix.empty())
    co_return absl::InvalidArgumentError("empty block prefix");
  for (;;) {
    generation_internal::ListCursor cursor;
    auto page = co_await cursor.Next(*this, prefix, 1000);
    if (!page.ok()) co_return page.status();
    if (page->empty()) co_return absl::OkStatus();
    for (auto& key : *page) {
      auto status = co_await Delete(std::move(key));
      if (!status.ok() && !absl::IsNotFound(status)) co_return status;
    }
  }
}
absl::StatusOr<RecordBlockImage> RecordBlockImage::FromBytes(
    std::span<const std::byte, storage::kBlockHeaderSlotBytes> bytes,
    std::string data) {
  auto header = record_block_internal::NextHeader(
      {}, storage::kBlockHeaderBytes, bytes, std::as_bytes(std::span(data)));
  if (!header.ok()) return header.status();
  RecordBlockImage image;
  std::ranges::copy(bytes, image.header_.begin());
  image.records_ = std::move(data);
  return image;
}
template class GenerationCatalog<ArchiveClient>;
template class RecordBlockObjects<ArchiveClient>;
}  // namespace lavik::object_store
