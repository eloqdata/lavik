/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include <cstdint>
#include <string>

namespace lavik::object_store {
enum class ArchiveProvider : std::uint8_t { kOff, kS3, kAzure };

enum class RestoreMode : std::uint8_t { kOff, kLocal, kConvert };

// Startup-only settings for a dedicated database bucket or container.
// Service keys are read from the environment before entering a worker.
struct ArchiveOptions {
  ArchiveProvider provider = ArchiveProvider::kOff;
  std::string endpoint;
  std::string container;
  std::string region = "us-east-1";
  std::string ca_file;
  std::string weights;
  RestoreMode restore = RestoreMode::kOff;
  bool azure_path_style = false;
};

}  // namespace lavik::object_store
