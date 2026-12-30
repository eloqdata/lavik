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

// The fortified longjmp of glibc takes a jump to another stack for an error.
#undef _FORTIFY_SOURCE

#include "script_stack.h"

#include <setjmp.h>
#include <sys/mman.h>
#include <ucontext.h>

#include <cassert>
#include <cstddef>
#include <memory>

#if defined(__USE_FORTIFY_LEVEL) && __USE_FORTIFY_LEVEL > 0
#error "script_stack.cpp must be compiled without _FORTIFY_SOURCE"
#endif

#if LAVIK_ASAN_BUILD
#include <sanitizer/asan_interface.h>
#include <sanitizer/common_interface_defs.h>
#endif

namespace lavik {
namespace {

// As much as a thread gets by default: Lua's pattern matcher and parser recurse
// as deep here as they would on the worker's own stack. Only touched pages use
// memory.
constexpr std::size_t kStackBytes = 8 * 1024 * 1024;
constexpr std::size_t kGuardBytes = 64 * 1024;

thread_local ScriptStack* g_entering = nullptr;

// AddressSanitizer keeps the bounds and the shadow frames of the current stack.
void BeforeSwitch([[maybe_unused]] void** shadow_frames,
                  [[maybe_unused]] const void* target_bottom,
                  [[maybe_unused]] std::size_t target_size) {
#if LAVIK_ASAN_BUILD
  __sanitizer_start_switch_fiber(shadow_frames, target_bottom, target_size);
#endif
}

void AfterSwitch([[maybe_unused]] void* shadow_frames,
                 [[maybe_unused]] const void** previous_bottom,
                 [[maybe_unused]] std::size_t* previous_size) {
#if LAVIK_ASAN_BUILD
  __sanitizer_finish_switch_fiber(shadow_frames, previous_bottom,
                                  previous_size);
#endif
}

}  // namespace

std::unique_ptr<ScriptStack> ScriptStack::Create() {
  void* mapping =
      mmap(nullptr, kGuardBytes + kStackBytes, PROT_READ | PROT_WRITE,
           MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE | MAP_STACK, -1, 0);
  if (mapping == MAP_FAILED) return nullptr;
  std::unique_ptr<ScriptStack> stack(new ScriptStack(mapping));
  // The stack grows down, towards the guard.
  if (mprotect(mapping, kGuardBytes, PROT_NONE) != 0) return nullptr;
  // One huge page would hold more than most scripts ever touch.
  (void)madvise(mapping, kGuardBytes + kStackBytes, MADV_NOHUGEPAGE);
  return stack;
}

ScriptStack::~ScriptStack() {
#if LAVIK_ASAN_BUILD
  __asan_unpoison_memory_region(static_cast<char*>(mapping_) + kGuardBytes,
                                kStackBytes);
#endif
  (void)munmap(mapping_, kGuardBytes + kStackBytes);
}

void ScriptStack::Start(void (*body)(void*), void* argument) {
  assert(finished_);
  body_ = body;
  argument_ = argument;
  finished_ = false;
  SwitchToBody();
}

void ScriptStack::Resume() {
  assert(!finished_);
  SwitchToBody();
}

// swapcontext() makes a system call for the signal mask, which every
// redis.call would pay for twice. Use a context only to enter the stack once
// and setjmp for all later switches.
void ScriptStack::SwitchToBody() {
  void* shadow_frames = nullptr;
  char* const bottom = static_cast<char*>(mapping_) + kGuardBytes;
  BeforeSwitch(&shadow_frames, bottom, kStackBytes);
  if (_setjmp(host_context_) == 0) {
    if (entered_) _longjmp(body_context_, 1);
    entered_ = true;
    g_entering = this;
    ucontext_t context;
    getcontext(&context);
    context.uc_stack.ss_sp = bottom;
    context.uc_stack.ss_size = kStackBytes;
    context.uc_link = nullptr;
    makecontext(&context, &ScriptStack::Main, 0);
    setcontext(&context);
  }
  AfterSwitch(shadow_frames, nullptr, nullptr);
}

void ScriptStack::Main() noexcept {
  ScriptStack* const self = g_entering;
  AfterSwitch(nullptr, &self->host_bottom_, &self->host_size_);
  for (;;) {
    self->body_(self->argument_);
    self->finished_ = true;
    self->Suspend();
  }
}

void ScriptStack::Suspend() {
  void* shadow_frames = nullptr;
  BeforeSwitch(&shadow_frames, host_bottom_, host_size_);
  if (_setjmp(body_context_) == 0) _longjmp(host_context_, 1);
  AfterSwitch(shadow_frames, &host_bottom_, &host_size_);
}

}  // namespace lavik
