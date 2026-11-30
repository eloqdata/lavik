/*
 * Copyright (C) 2026 EloqData Inc.
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include <string>

namespace lavik::object_store {
// Startup-only settings for a dedicated database bucket or container.
// Service keys are read from the environment before entering a worker.
struct ArchiveOptions {
  std::string provider = "off";
  std::string endpoint;
  std::string container;
  std::string region = "us-east-1";
  std::string ca_file;
  std::string weights;
  bool azure_path_style = false;
};

}  // namespace lavik::object_store
