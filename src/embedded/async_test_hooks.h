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

#include "lavik/fault_injection.h"

#if LAVIK_FAULTS_ENABLED
#include <semaphore>

namespace lavik::embedded {
// Install before starting the worker and clear only after it has stopped.
// Hold a GET until Close parks with an earlier completion ready to read.
struct DrainTest {
  std::binary_semaphore parked{0};
  std::binary_semaphore resume{0};
};
inline DrainTest* drain_test = nullptr;
}  // namespace lavik::embedded
#endif
