<!--
Copyright (C) 2026 EloqData Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Vendored Lua

This directory is copied from Valkey 7.2.4 commit
`d2c8a4b91e8c0e6aefd1f5bc0bf582cddbe046b7`:

- `deps/lua/src/*.c` and `deps/lua/src/*.h`
- `deps/lua/COPYRIGHT`
- `src/solarisfixes.h`

Lavik builds the Lua 5.1 core plus Valkey's cjson, cmsgpack, struct, and bit
extensions. Lavik carries these local source adjustments:

- `lua_cjson.c` includes the vendored `solarisfixes.h` beside it instead of
  using Valkey's repository-relative path.
- `lua_loadbytecode`/`luaL_loadbytecode` provide a protected, server-internal
  loader for chunks produced by `lua_dump`. The normal Lua source loader stays
  text-only, preserving Valkey's protection against client-supplied bytecode.
- `lbaselib.c` hands the debug hook and its remaining instruction count over
  between resumer and coroutine, so time limits and kills cover coroutines.
  Ported from Valkey 7.2.17 commit
  `5d01ddfe7b5f875c1954fa05edeb84229a852004`.
- `lua_errorwithtag` and `lua_errortag` let Function recovery identify a
  failed global lookup independently of its message. Only `coroutine.wrap`
  forwards the tag across threads. Catching and raising a string in Lua
  produces an ordinary error.
- `ldebug.c` does not pass an error raised inside a hook to the message handler
  of `xpcall`. The handler would run with hooks off, out of reach of a kill.
- `ldo.c` and `lstate.c` keep nested text parser buffers on the owning Lua
  thread. A `load(reader)` callback can suspend through `redis.call`. If the
  host discards the suspended C stack, thread teardown frees those buffers.
- `llex.c` still refuses a `[[` inside a `[[...]]` string or comment. The fix
  for CVE-2025-46819 below changed the result of `skip_sep` but not this check,
  so it never applied. Valkey 7.2.17 lacks this correction.
- `lbaselib.c`: the loop of `unpack` does not increment its index past `INT_MAX`
  for a range that ends there. The fix for CVE-2025-46817 below leaves this out.

It also carries these security fixes from later Valkey releases, which an update
to that release or a newer one replaces:

- `lparser.c`: CVE-2025-49844, commit
  `f72706626aa40d85a324abba47755759c33459f3`.
- `lbaselib.c` (`unpack`) and `ltable.c`: CVE-2025-46817, same commit.
- `llex.c`: CVE-2025-46819, same commit.
- `lua_bit.c`: CVE-2024-31449, commit
  `357191acb9a07876d39f98f951843de482586398`.

To update Lua, replace these files as one unit from the chosen Valkey release,
retain the local adjustments that it lacks, and run the EVAL/EVALSHA, SCRIPT, and
replication tests.
