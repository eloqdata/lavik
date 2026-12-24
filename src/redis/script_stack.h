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

#include <setjmp.h>

#include <cstddef>
#include <memory>

namespace lavik {

// A second C stack for the current thread. Code on it can stop at any depth,
// below C functions of the Lua library too, and return control to the host,
// which continues it later. Everything runs on one thread, so switching is an
// ordinary function call for the rest of the program.
//
// All members must be called from the thread that called Create().
class ScriptStack {
 public:
  // Returns nullptr if the memory cannot be mapped.
  static std::unique_ptr<ScriptStack> Create();

  ScriptStack(const ScriptStack&) = delete;
  ScriptStack& operator=(const ScriptStack&) = delete;
  // Drops the frames of a suspended body without unwinding them.
  ~ScriptStack();

  // Host side: runs body(argument) on this stack until it returns or calls
  // Suspend(). The stack can run another body once this one has returned.
  void Start(void (*body)(void*), void* argument);
  // Host side: continues a suspended body.
  void Resume();
  // Body side: returns from the host's Start() or Resume().
  void Suspend();

  // Whether the body has returned.
  bool finished() const { return finished_; }

 private:
  explicit ScriptStack(void* mapping) : mapping_(mapping) {}

  static void Main() noexcept;
  void SwitchToBody();

  void* mapping_;
  bool entered_ = false;
  bool finished_ = true;
  void (*body_)(void*) = nullptr;
  void* argument_ = nullptr;
  jmp_buf host_context_;
  jmp_buf body_context_;
  // Bounds of the host stack, which AddressSanitizer wants to know.
  const void* host_bottom_ = nullptr;
  std::size_t host_size_ = 0;
};

}  // namespace lavik
