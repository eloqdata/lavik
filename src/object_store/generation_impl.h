/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <algorithm>
#include <set>
#include <string_view>

#include "absl/strings/str_cat.h"
#include "lavik/net/http_client.h"
#include "lavik/object_store/generation.h"

namespace lavik::object_store {
namespace generation_internal {
inline constexpr std::string_view kGenerationPrefix = "generation/";

// A content-derived ETag would stay unchanged if a writer merely rewrote
// the same generation UUID. Every successful write must invalidate the
// previous ETag, even after a timeout followed by another restart.
inline absl::StatusOr<std::string> EncodeCurrent(const GenerationId& id) {
  auto writer = GenerationId::Random();
  if (!writer.ok()) return writer.status();
  return absl::StrCat(id.str(), "\n", writer->str());
}

// A provider may return a short or empty page with an opaque continuation.
// Only the final empty token marks the end of the listing.
struct ListCursor {
  std::string token;
  std::set<std::string> seen;
  bool done = false;

  template <typename Client>
  bycorf::Task<absl::StatusOr<std::vector<std::string>>> Next(
      const Client& client, const std::string& prefix, unsigned size) {
    do {
      auto page = co_await client.List(prefix, token, size);
      if (!page.ok()) co_return page.status();
      token = std::move(page->next_token_);
      done = token.empty();
      if (!done && !seen.insert(token).second)
        co_return absl::DataLossError("cyclic object listing");
      for (const auto& key : page->keys_) {
        if (!key.starts_with(prefix))
          co_return absl::DataLossError("unexpected key in object listing");
      }
      if (!page->keys_.empty()) co_return std::move(page->keys_);
    } while (!done);
    co_return std::vector<std::string>{};
  }
};
}  // namespace generation_internal

template <typename Client>
bycorf::Task<absl::StatusOr<GenerationId>> GenerationCatalog<Client>::Begin(
    std::string layout) const {
  auto id = GenerationId::Random();
  if (!id.ok()) co_return id.status();
  auto tag = co_await client_.PutIfAbsent(
      absl::StrCat(generation_internal::kGenerationPrefix, id->str()), layout);
  if (!tag.ok()) co_return tag.status();
  co_return *std::move(id);
}

template <typename Client>
bycorf::Task<absl::StatusOr<std::string>> GenerationCatalog<Client>::Layout(
    const GenerationId& id) const {
  return client_.Get(
      absl::StrCat(generation_internal::kGenerationPrefix, id.str()));
}

template <typename Client>
bycorf::Task<absl::StatusOr<GenerationId>> GenerationCatalog<Client>::Current(
    std::string* etag) const {
  auto current = co_await client_.Get("CURRENT", etag);
  if (!current.ok()) co_return current.status();
  if (etag && etag->empty())
    co_return absl::DataLossError("missing CURRENT ETag");
  const auto separator = current->find('\n');
  if (separator != std::string::npos) {
    auto writer = GenerationId::Parse(current->substr(separator + 1));
    if (!writer.ok())
      co_return absl::DataLossError("invalid CURRENT writer UUID");
    current->resize(separator);
  }
  co_return GenerationId::Parse(*std::move(current));
}

template <typename Client>
bycorf::Task<absl::Status> GenerationCatalog<Client>::RefreshCurrent(
    GenerationId id, std::string etag) const {
  if (etag.empty())
    co_return absl::FailedPreconditionError("missing CURRENT ETag");
  auto body = generation_internal::EncodeCurrent(id);
  if (!body.ok()) co_return body.status();
  auto put = co_await client_.Put("CURRENT", *body, etag);
  if (!put.ok()) co_return put.status();
  if (put->empty() || *put == etag)
    co_return absl::FailedPreconditionError("CURRENT ETag did not change");
  co_return absl::OkStatus();
}

template <typename Client>
bycorf::Task<absl::Status> GenerationCatalog<Client>::Publish(
    GenerationId id, std::string etag) const {
  auto layout = co_await Layout(id);
  if (!layout.ok()) co_return layout.status();
  auto body = generation_internal::EncodeCurrent(id);
  if (!body.ok()) co_return body.status();
  absl::StatusOr<std::string> published;
  if (etag.empty())
    published = co_await client_.PutIfAbsent("CURRENT", *body);
  else
    published = co_await client_.Put("CURRENT", *body, etag);
  if (!published.ok()) {
    if (net::GetHttpRetry(published.status()) != net::HttpRetry::kIfRepeatable)
      co_return published.status();
    // A lost reply can leave a complete baseline published but unbound.
    // Confirm the exact writer too. Never adopt a different publication or
    // repeat the switch if the original request might still arrive.
    std::string observed;
    auto current = co_await client_.Get("CURRENT", &observed);
    if (!current.ok() || *current != *body) co_return published.status();
    published = std::move(observed);
  }
  if (published->empty() || *published == etag)
    co_return absl::FailedPreconditionError("CURRENT ETag did not change");
  co_return absl::OkStatus();
}

template <typename Client>
bycorf::Task<absl::StatusOr<std::vector<GenerationId>>>
GenerationCatalog<Client>::List() const {
  std::vector<GenerationId> generations;
  std::string prefix(generation_internal::kGenerationPrefix);
  generation_internal::ListCursor cursor;
  do {
    auto keys = co_await cursor.Next(client_, prefix, page_size_);
    if (!keys.ok()) co_return keys.status();
    for (const auto& key : *keys) {
      auto id = GenerationId::Parse(key.substr(prefix.size()));
      if (!id.ok()) co_return id.status();
      generations.push_back(*std::move(id));
    }
  } while (!cursor.done);
  co_return generations;
}

template <typename Client>
bycorf::Task<absl::Status> GenerationCatalog<Client>::Collect(
    std::optional<GenerationId> expected) const {
  std::string etag;
  auto current = co_await Current(&etag);
  if (!current.ok()) co_return current.status();
  if (expected && *expected != *current)
    co_return absl::AbortedError("CURRENT changed before collection");
  auto generations = co_await List();
  if (!generations.ok()) co_return generations.status();
  if (std::ranges::find(*generations, *current) == generations->end())
    co_return absl::DataLossError("CURRENT has no generation metadata");
  if (generations->size() == 1) co_return absl::OkStatus();
  // An abandoned candidate can still have a publication in flight. Win
  // the CAS before deleting its first object, or leave every candidate intact.
  auto fenced = co_await RefreshCurrent(*current, std::move(etag));
  if (!fenced.ok()) co_return fenced;
  for (const auto& id : *generations) {
    if (id == *current) continue;
    const auto prefix = id.BlockPrefix();
    for (;;) {
      // Deletion mutates the listing. Restart at the prefix after each
      // batch so continuation tokens never refer to removed objects.
      generation_internal::ListCursor cursor;
      auto keys = co_await cursor.Next(client_, prefix, page_size_);
      if (!keys.ok()) co_return keys.status();
      if (keys->empty()) break;
      // Generation contents must have a name below blocks/<uuid>/.
      if (std::ranges::find(*keys, prefix) != keys->end())
        co_return absl::DataLossError("empty generation object name");
      for (auto& key : *keys) {
        auto status = co_await client_.Delete(std::move(key));
        if (!status.ok() && !absl::IsNotFound(status)) co_return status;
      }
    }
    auto status = co_await client_.Delete(
        absl::StrCat(generation_internal::kGenerationPrefix, id.str()));
    if (!status.ok() && !absl::IsNotFound(status)) co_return status;
  }
  co_return absl::OkStatus();
}

}  // namespace lavik::object_store
