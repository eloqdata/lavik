# Copyright (C) 2026 EloqData Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

cmake_minimum_required(VERSION 3.20)

project(lavik VERSION 0.8.2 LANGUAGES C CXX)

set(LAVIK_VERSION_SUFFIX "-dev" CACHE STRING
    "Lavik prerelease suffix, such as -dev or -beta.1 (empty for a release)")
set(LAVIK_VERSION "${PROJECT_VERSION}${LAVIK_VERSION_SUFFIX}")
set(LAVIK_GENERATED_INCLUDE_DIR
    "${CMAKE_CURRENT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${LAVIK_GENERATED_INCLUDE_DIR}/lavik")
configure_file(
  "${CMAKE_CURRENT_SOURCE_DIR}/cmake/version.h.in"
  "${LAVIK_GENERATED_INCLUDE_DIR}/lavik/version.h"
  @ONLY
)

option(BUILD_TESTING "Build lavik tests" OFF)
include(CTest)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(LAVIK_ENABLE_WERROR "Treat warnings as errors" OFF)
option(LAVIK_ENABLE_OPT "Enable aggressive optimization" ON)
option(LAVIK_STATIC_CXX_RUNTIME
  "Link the GNU C++ and compiler runtimes statically" ON)
set(LAVIK_MARCH "native" CACHE STRING
  "Value passed to -march for optimized local builds (empty disables it)")
option(LAVIK_ENABLE_CROSS_CORE_HOP_COUNT "Count cross-core SubmitTaskTo transfers (test builds only)" OFF)
option(LAVIK_KERNEL_BYPASS
  "Include DPDK networking and SPDK storage in the data server"
  OFF)
option(LAVIK_ENABLE_TEST_FAULTS
  "Enable deterministic Data fault injection in test builds"
  OFF)

if (LAVIK_ENABLE_TEST_FAULTS AND NOT BUILD_TESTING)
  message(FATAL_ERROR
    "LAVIK_ENABLE_TEST_FAULTS requires BUILD_TESTING=ON")
endif()

if (LAVIK_ENABLE_OPT)
  include(CheckIPOSupported)
  check_ipo_supported(
    RESULT LAVIK_IPO_SUPPORTED
    OUTPUT LAVIK_IPO_ERROR
    LANGUAGES C CXX
  )
  if (LAVIK_IPO_SUPPORTED)
    # IPO properties are initialized when a target is created. Keep these
    # defaults ahead of every bundled target so Bycorf, Abseil, mimalloc, and
    # Lua participate in the same link-time optimization as the server.
    # Debug deliberately stays non-IPO so local builds do not pay an
    # optimization cost that is unrelated to correctness.
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELEASE TRUE)
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELWITHDEBINFO TRUE)
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_MINSIZEREL TRUE)
  else()
    message(WARNING
      "IPO is unavailable; continuing without LTO: ${LAVIK_IPO_ERROR}")
  endif()
endif()

set(LAVIK_ASAN_BUILD OFF)
string(CONCAT LAVIK_COMPILER_AND_LINKER_FLAGS
  "${CMAKE_C_FLAGS} ${CMAKE_CXX_FLAGS} ${CMAKE_EXE_LINKER_FLAGS} "
  "${CMAKE_C_FLAGS_DEBUG} ${CMAKE_CXX_FLAGS_DEBUG} "
  "${CMAKE_C_FLAGS_RELEASE} ${CMAKE_CXX_FLAGS_RELEASE} "
  "${CMAKE_C_FLAGS_RELWITHDEBINFO} ${CMAKE_CXX_FLAGS_RELWITHDEBINFO} "
  "${CMAKE_C_FLAGS_MINSIZEREL} ${CMAKE_CXX_FLAGS_MINSIZEREL}")
if (LAVIK_COMPILER_AND_LINKER_FLAGS MATCHES "-fsanitize=[^ ]*address")
  set(LAVIK_ASAN_BUILD ON)
endif()
if (LAVIK_ASAN_BUILD AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  message(FATAL_ERROR
    "AddressSanitizer builds currently support Clang only. The full GCC "
    "sanitizer build is not covered by the supported validation matrix.")
endif()
set(LAVIK_CLANG_FORMAT_REQUIRED_VERSION "23.1.1")
string(REPLACE "." "\\." LAVIK_CLANG_FORMAT_VERSION_REGEX
  "${LAVIK_CLANG_FORMAT_REQUIRED_VERSION}")
find_program(LAVIK_CLANG_FORMAT NAMES clang-format-23 clang-format)
if (LAVIK_CLANG_FORMAT)
  execute_process(
    COMMAND ${LAVIK_CLANG_FORMAT} --version
    RESULT_VARIABLE LAVIK_CLANG_FORMAT_VERSION_RESULT
    OUTPUT_VARIABLE LAVIK_CLANG_FORMAT_VERSION_OUTPUT
    ERROR_VARIABLE LAVIK_CLANG_FORMAT_VERSION_OUTPUT
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_STRIP_TRAILING_WHITESPACE
  )
  # Formatting is repository-wide, so silently accepting another formatter
  # version would create unrelated churn in otherwise valid changes.
  if (NOT LAVIK_CLANG_FORMAT_VERSION_RESULT EQUAL 0 OR
      NOT LAVIK_CLANG_FORMAT_VERSION_OUTPUT MATCHES
        "clang-format version ${LAVIK_CLANG_FORMAT_VERSION_REGEX}([^0-9.]|$)")
    unset(LAVIK_CLANG_FORMAT CACHE)
    set(LAVIK_CLANG_FORMAT "")
  endif()
endif()
file(GLOB_RECURSE LAVIK_FORMAT_FILES CONFIGURE_DEPENDS
  ${CMAKE_CURRENT_SOURCE_DIR}/app/*.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/include/lavik/*.h
  ${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/src/*.h
  ${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/microbench/*.cpp
)
# CLI11.hpp is an upstream-generated single header; rewriting it makes local
# formatting depend on the generated artifact instead of its upstream source.
list(FILTER LAVIK_FORMAT_FILES EXCLUDE REGEX "/lavik/CLI11\\.hpp$")
if (LAVIK_CLANG_FORMAT)
  add_custom_target(format
    COMMAND ${LAVIK_CLANG_FORMAT} -i ${LAVIK_FORMAT_FILES}
    COMMENT "Formatting Lavik sources"
    VERBATIM
  )
  add_custom_target(format-check
    COMMAND ${LAVIK_CLANG_FORMAT} --dry-run --Werror ${LAVIK_FORMAT_FILES}
    COMMENT "Checking Lavik source formatting"
    VERBATIM
  )
else()
  message(STATUS
    "clang-format ${LAVIK_CLANG_FORMAT_REQUIRED_VERSION} not found; "
    "format targets are disabled")
endif()

set(BYCORF_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
# Use Bycorf's own test registration so new software regressions also run in
# Lavik CI against the exact linked runtime revision.
set(BYCORF_BUILD_TESTS ${BUILD_TESTING} CACHE BOOL "" FORCE)
# Keep the embedded runtime on the same dependency boundary, including when
# turning bypass off in an existing build directory.
set(BYCORF_KERNEL_BYPASS ${LAVIK_KERNEL_BYPASS} CACHE BOOL "" FORCE)
# This must be set before Bycorf's first find_package(OpenSSL). OpenSSL is a
# deployment boundary: every supported Lavik artifact must run without
# libssl.so or libcrypto.so on the target.
set(OPENSSL_USE_STATIC_LIBS TRUE CACHE BOOL
  "Use static OpenSSL libraries" FORCE)
find_package(OpenSSL REQUIRED)
foreach(open_ssl_library IN ITEMS OPENSSL_SSL_LIBRARY OPENSSL_CRYPTO_LIBRARY)
  if (NOT "${${open_ssl_library}}" MATCHES "\\${CMAKE_STATIC_LIBRARY_SUFFIX}$")
    message(FATAL_ERROR
      "Lavik requires static OpenSSL, but ${open_ssl_library} resolved to "
      "'${${open_ssl_library}}'. Install the OpenSSL static archives.")
  endif()
endforeach()

set(LAVIK_BYCORF_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/bycorf" CACHE PATH
    "Bycorf checkout to build (allows an isolated runtime worktree)")
if (EXISTS "${LAVIK_BYCORF_SOURCE_DIR}/CMakeLists.txt")
  add_subdirectory("${LAVIK_BYCORF_SOURCE_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/bycorf")
else()
  message(FATAL_ERROR "bycorf submodule not found; run git submodule update --init --recursive")
endif()
# Root targets consume Abseil through several Bycorf interfaces. Preserve
# first-party pedantic warnings without reporting GNU extensions inside the
# pinned third-party headers.
include_directories(SYSTEM
  "${LAVIK_BYCORF_SOURCE_DIR}/third_party/abseil")
set(LAVIK_RUNTIME_TARGETS bycorf)
if (LAVIK_KERNEL_BYPASS)
  list(APPEND LAVIK_RUNTIME_TARGETS bycorf_kernel)
endif()
foreach(runtime IN LISTS LAVIK_RUNTIME_TARGETS)
  target_compile_definitions(${runtime} PUBLIC
    BYCORF_ENABLE_SUBMIT_TASK_COUNT=$<BOOL:${LAVIK_ENABLE_CROSS_CORE_HOP_COUNT}>)
endforeach()

if (NOT EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/third_party/mimalloc/CMakeLists.txt)
  message(FATAL_ERROR
    "mimalloc submodule not found; run git submodule update --init --recursive")
endif()
set(MI_BUILD_SHARED OFF CACHE BOOL "" FORCE)
set(MI_BUILD_STATIC ON CACHE BOOL "" FORCE)
set(MI_BUILD_OBJECT OFF CACHE BOOL "" FORCE)
set(MI_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(MI_OVERRIDE OFF CACHE BOOL "" FORCE)
set(MI_GUARDED OFF CACHE BOOL "" FORCE)
set(MI_NO_THP ON CACHE BOOL "" FORCE)
# Apply Lavik's explicit CPU target below. This prevents mimalloc from
# silently raising packaged arm64 builds to armv8.1-a or x86_64 to Haswell.
set(MI_NO_OPT_ARCH ON CACHE BOOL "" FORCE)
set(MI_TRACK_ASAN ${LAVIK_ASAN_BUILD} CACHE BOOL "" FORCE)
set(MI_EXTRA_CPPDEFS "MI_DEFAULT_ARENA_EAGER_COMMIT=1" CACHE STRING "" FORCE)
add_subdirectory(third_party/mimalloc)

# RESP and default-user authentication are shared by Data and Meta Sentinel.
# This target deliberately has no storage, command dispatch or Raft dependency.
add_library(lavik_resp_protocol STATIC
  third_party/fpconv/fpconv_dtoa.c
  src/redis/resp.cpp
  src/redis/password_authenticator.cpp
)
target_include_directories(lavik_resp_protocol
  PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/third_party/fpconv
)
target_link_libraries(lavik_resp_protocol PUBLIC
  absl::inlined_vector absl::status absl::statusor absl::strings OpenSSL::Crypto
)

add_library(lavik_http_client STATIC src/net/http_client.cpp)
add_library(lavik::http_client ALIAS lavik_http_client)
target_include_directories(lavik_http_client PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(lavik_http_client PUBLIC bycorf::core absl::statusor absl::strings)

# S3 and Azure parse UTF-8 listing responses from memory on multiple workers.
# Keep the tree parser and thread support. Scope upstream options here so
# embedding Lavik does not change BUILD_SHARED_LIBS for sibling projects.
function(lavik_add_libxml2)
  if (NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/libxml2/CMakeLists.txt")
    message(FATAL_ERROR "Run git submodule update --init third_party/libxml2")
  endif()
  set(BUILD_SHARED_LIBS OFF)
  set(LIBXML2_WITH_THREADS ON)
  foreach(feature IN ITEMS CATALOG DEBUG DOCS HTML HTTP ICONV ICU ISO8859X LEGACY
      MODULES OUTPUT PATTERN PROGRAMS PUSH PYTHON READLINE REGEXPS SAX1 TESTS
      VALID XINCLUDE XPATH ZLIB)
    set(LIBXML2_WITH_${feature} OFF)
  endforeach()
  add_subdirectory(third_party/libxml2 EXCLUDE_FROM_ALL)
endfunction()
lavik_add_libxml2()

add_library(lavik_object_store_protocol STATIC src/object_store/protocol_common.cpp)
target_link_libraries(lavik_object_store_protocol PRIVATE lavik::http_client absl::statusor absl::strings LibXml2::LibXml2)

add_library(lavik_s3_client STATIC src/object_store/s3_client.cpp)
add_library(lavik::s3_client ALIAS lavik_s3_client)
target_link_libraries(lavik_s3_client PUBLIC lavik::http_client
  PRIVATE lavik_object_store_protocol OpenSSL::Crypto LibXml2::LibXml2 absl::time)

add_library(lavik_azure_blob_client STATIC src/object_store/azure_blob_client.cpp)
add_library(lavik::azure_blob_client ALIAS lavik_azure_blob_client)
target_link_libraries(lavik_azure_blob_client PUBLIC lavik::http_client
  PRIVATE lavik_object_store_protocol OpenSSL::Crypto LibXml2::LibXml2 absl::time)

add_library(lavik_sync_transport STATIC src/net/sync_stream.cpp)
target_include_directories(lavik_sync_transport PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(lavik_sync_transport PUBLIC
  absl::status absl::statusor OpenSSL::SSL OpenSSL::Crypto)

# Shared operator transport stays below lavik_meta_core so the CLI and
# operator library have no Raft dependency.
add_library(lavik_meta_admin STATIC
  src/meta/admin_client.cpp
  src/meta/cluster_create.cpp
  src/meta/cluster_status.cpp
  src/meta/failover_admin.cpp
)
target_include_directories(lavik_meta_admin PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(lavik_meta_admin PUBLIC
  lavik_sync_transport
  absl::status
  absl::statusor
  OpenSSL::SSL
  OpenSSL::Crypto
)
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(lavik_meta_admin PRIVATE -Wall -Wextra -Wpedantic)
endif()

# Keep the launcher in the cache for packaging. Resolve it at build/test time
# so a parent project can consume lavik::embedded without installing Go.
if (NOT LAVIK_GO_EXECUTABLE)
  set(LAVIK_GO_EXECUTABLE go CACHE STRING "Go launcher for Meta and Go tests" FORCE)
endif()
set(LAVIK_GO_RUNNER "${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_go.sh")
set(LAVIK_GO_COMMAND GOTOOLCHAIN=go1.26.8 "${LAVIK_GO_RUNNER}" "${LAVIK_GO_EXECUTABLE}")
file(GLOB_RECURSE LAVIK_RAFT_GO_SOURCES CONFIGURE_DEPENDS
  ${CMAKE_CURRENT_SOURCE_DIR}/raft/*.go ${CMAKE_CURRENT_SOURCE_DIR}/raft/*.h)
set(LAVIK_RAFT_ARCHIVE ${CMAKE_CURRENT_BINARY_DIR}/liblavik_raft.a)
set(LAVIK_RAFT_BUILD_TAGS "")
if (CMAKE_BUILD_TYPE STREQUAL "Debug")
  set(LAVIK_RAFT_BUILD_TAGS "-tags=lavik_faults")
endif()
add_custom_command(OUTPUT ${LAVIK_RAFT_ARCHIVE}
  COMMAND ${CMAKE_COMMAND} -E env CGO_ENABLED=1 CC=${CMAKE_C_COMPILER}
    ${LAVIK_GO_COMMAND} build -mod=readonly ${LAVIK_RAFT_BUILD_TAGS} -buildmode=c-archive
    -o ${LAVIK_RAFT_ARCHIVE} ./bridge
  WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/raft
  DEPENDS ${LAVIK_GO_RUNNER} ${LAVIK_RAFT_GO_SOURCES} raft/go.mod raft/go.sum
    include/lavik/meta/raft_bridge.h
  VERBATIM)
add_custom_target(lavik_raft_archive DEPENDS ${LAVIK_RAFT_ARCHIVE})
add_library(lavik_raft STATIC IMPORTED GLOBAL)
set_target_properties(lavik_raft PROPERTIES IMPORTED_LOCATION ${LAVIK_RAFT_ARCHIVE})
add_dependencies(lavik_raft lavik_raft_archive)
target_link_libraries(lavik_raft INTERFACE ${CMAKE_DL_LIBS} pthread m)

set(LAVIK_LUA_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/third_party/lua/src")
add_library(lavik_lua STATIC
  ${LAVIK_LUA_SOURCE_DIR}/lapi.c
  ${LAVIK_LUA_SOURCE_DIR}/lauxlib.c
  ${LAVIK_LUA_SOURCE_DIR}/lbaselib.c
  ${LAVIK_LUA_SOURCE_DIR}/lcode.c
  ${LAVIK_LUA_SOURCE_DIR}/ldebug.c
  ${LAVIK_LUA_SOURCE_DIR}/ldo.c
  ${LAVIK_LUA_SOURCE_DIR}/ldump.c
  ${LAVIK_LUA_SOURCE_DIR}/lfunc.c
  ${LAVIK_LUA_SOURCE_DIR}/lgc.c
  ${LAVIK_LUA_SOURCE_DIR}/llex.c
  ${LAVIK_LUA_SOURCE_DIR}/lmathlib.c
  ${LAVIK_LUA_SOURCE_DIR}/lmem.c
  ${LAVIK_LUA_SOURCE_DIR}/lobject.c
  ${LAVIK_LUA_SOURCE_DIR}/lopcodes.c
  ${LAVIK_LUA_SOURCE_DIR}/lparser.c
  ${LAVIK_LUA_SOURCE_DIR}/lstate.c
  ${LAVIK_LUA_SOURCE_DIR}/lstring.c
  ${LAVIK_LUA_SOURCE_DIR}/lstrlib.c
  ${LAVIK_LUA_SOURCE_DIR}/ltable.c
  ${LAVIK_LUA_SOURCE_DIR}/ltablib.c
  ${LAVIK_LUA_SOURCE_DIR}/ltm.c
  ${LAVIK_LUA_SOURCE_DIR}/lundump.c
  ${LAVIK_LUA_SOURCE_DIR}/lvm.c
  ${LAVIK_LUA_SOURCE_DIR}/lzio.c
  ${LAVIK_LUA_SOURCE_DIR}/strbuf.c
  ${LAVIK_LUA_SOURCE_DIR}/fpconv.c
  ${LAVIK_LUA_SOURCE_DIR}/lua_cjson.c
  ${LAVIK_LUA_SOURCE_DIR}/lua_struct.c
  ${LAVIK_LUA_SOURCE_DIR}/lua_cmsgpack.c
  ${LAVIK_LUA_SOURCE_DIR}/lua_bit.c
)
target_include_directories(lavik_lua PUBLIC ${LAVIK_LUA_SOURCE_DIR})
target_compile_definitions(lavik_lua PRIVATE
  LUA_USE_POSIX
  # luaopen_cjson returns its module table but only publishes the Redis/Valkey
  # global when this compatibility define is enabled.
  ENABLE_CJSON_GLOBAL
)
target_link_libraries(lavik_lua PUBLIC m)

if (TARGET format AND TARGET bycorf-format)
  add_dependencies(format bycorf-format)
  add_dependencies(format-check bycorf-format-check)
endif()

# The generic Abseil CRC loop calls small load helpers for every input word.
# Debug -O0 plus AddressSanitizer gives each helper a fake stack frame, making
# payload checks several orders of magnitude slower while retaining the same
# sanitizer coverage. Optimize only the CRC implementation in Debug builds.
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  foreach(crc_target IN ITEMS absl_crc_internal absl_crc32c)
    if (TARGET ${crc_target})
      target_compile_options(${crc_target} PRIVATE $<$<CONFIG:Debug>:-O1>)
    endif()
  endforeach()
endif()

add_library(lavik_lease_clock STATIC
  src/cluster/lease_clock.cpp
)
add_library(lavik::lease_clock ALIAS lavik_lease_clock)
target_include_directories(lavik_lease_clock PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_compile_features(lavik_lease_clock PUBLIC cxx_std_23)
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(lavik_lease_clock PRIVATE
    -Wall -Wextra -Wpedantic)
endif()

add_library(lavik_control_protocol STATIC
  src/cluster/control_protocol.cpp
)
add_library(lavik::control_protocol ALIAS lavik_control_protocol)
target_include_directories(lavik_control_protocol PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_compile_features(lavik_control_protocol PUBLIC cxx_std_23)
target_link_libraries(lavik_control_protocol PUBLIC
  absl::status
  absl::statusor
)
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(lavik_control_protocol PRIVATE
    -Wall -Wextra -Wpedantic)
endif()

function(lavik_add_control_transport target runtime)
  add_library(${target} STATIC
    src/cluster/control_transport.cpp
  )
  target_include_directories(${target} PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
  )
  target_compile_features(${target} PUBLIC cxx_std_23)
  target_link_libraries(${target} PUBLIC
    lavik::control_protocol
    ${runtime}
    absl::status
    absl::statusor
  )
  if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(${target} PRIVATE
      -Wall -Wextra -Wpedantic)
  endif()
endfunction()

lavik_add_control_transport(lavik_control_transport bycorf::core)
add_library(lavik::control_transport ALIAS lavik_control_transport)

# Control transport uses Worker and TcpStream directly. Compile it against the
# same Bycorf layouts as its consumer, sharing it when both use kernel I/O.
if (LAVIK_KERNEL_BYPASS)
  lavik_add_control_transport(lavik_meta_transport bycorf::kernel)
else()
  add_library(lavik_meta_transport ALIAS lavik_control_transport)
endif()

add_library(lavik_module
  src/cluster/bootstrap.cpp
  src/cluster/authority.cpp
  src/cluster/meta_client.cpp
  src/cluster/meta_connector.cpp
  src/cluster/meta_control.cpp
  src/cluster/node_control.cpp
  src/cluster/runtime.cpp
  src/cluster/topology.cpp
  src/config.cpp
  src/logging.cpp
  src/storage/buffer_pool.cpp
  src/storage/data_file_lock.cpp
  src/storage/engine.cpp
  src/storage/engine/alloc.cpp
  src/storage/engine/backup.cpp
  src/storage/engine/checkpoint.cpp
  src/storage/engine/compact_api.cpp
  src/storage/engine/defrag.cpp
  src/storage/engine/expire.cpp
  src/storage/engine/flush.cpp
  src/storage/engine/flush_db.cpp
  src/storage/engine/hash_api.cpp
  src/storage/engine/hash_codec.cpp
  src/storage/engine/grouped/hash.cpp
  src/storage/engine/grouped/lock.cpp
  src/storage/engine/grouped/collection.cpp
  src/storage/engine/grouped/sorted_rewrite.cpp
  src/storage/engine/grouped/stream.cpp
  src/storage/engine/stream_records.cpp
  src/storage/engine/ordered_compact_codec.cpp
  src/storage/engine/collection_compact_stream.cpp
  src/storage/engine/grouped/replication_source.cpp
  src/storage/engine/grouped/write.cpp
  src/storage/engine/grouped/read.cpp
  src/storage/engine/grouped/ordered_io.cpp
  src/storage/engine/grouped/string.cpp
  src/storage/engine/grouped/list.cpp
  src/storage/engine/grouped/zset.cpp
  src/storage/engine/grouped/zset_members.cpp
  src/storage/engine/grouped/hash_random.cpp
  src/storage/engine/sorted_set_api.cpp
  src/storage/engine/transfer_api.cpp
  src/storage/engine/grouped/restore.cpp
  src/storage/engine/collection_ingest.cpp
  src/storage/engine/grouped/mutation.cpp
  src/storage/engine/grouped/ordered_mutation.cpp
  src/storage/engine/grouped/metadata.cpp
  src/storage/engine/replica_collection.cpp
  src/storage/engine/grouped/lifecycle.cpp
  src/storage/engine/grouped/object_index.cpp
  src/storage/engine/hash_tree.cpp
  src/storage/engine/indirect_key.cpp
  src/storage/engine/init.cpp
  src/storage/engine/list_api.cpp
  src/storage/engine/list_tree.cpp
  src/storage/engine/metrics.cpp
  src/storage/device_writes.cpp
  src/storage/engine/read.cpp
  src/storage/engine/read_flight.cpp
  src/storage/engine/recovery/accounting.cpp
  src/storage/engine/recovery/apply.cpp
  src/storage/engine/recovery/expiration.cpp
  src/storage/engine/recovery/grouped.cpp
  src/storage/engine/recovery/io.cpp
  src/storage/engine/recovery/scan.cpp
  src/storage/engine/recovery/startup.cpp
  src/storage/engine/replication.cpp
  src/storage/engine/replication_log.cpp
  src/storage/engine/redis_export_backlog.cpp
  src/storage/engine/system_state.cpp
  src/storage/engine/tomb_raider.cpp
  src/storage/engine/tx_cleaner.cpp
  src/storage/engine/write.cpp
  src/storage/format.cpp
  src/memory.cpp
  src/latency_diagnostics.cpp
  src/metrics.cpp
  src/replication/observability.cpp
  src/replication/observability_format.cpp
  src/replication/command.cpp
  src/replication/replica_applied_frontier.cpp
  src/replication/replication_group.cpp
  src/replication/replication_history.cpp
  src/replication/log_block.cpp
  src/replication/native_replay.cpp
  src/replication/native_recovery.cpp
  src/replication/native_reparent.cpp
  src/replication/replication.cpp
  src/replication/redis_export.cpp
  src/replication/redis_replication.cpp
  src/redis/rdb.cpp
  src/redis/rdb_collection.cpp
  src/redis/rdb_import.cpp
  src/redis/backup.cpp
  src/redis/blocking_wait.cpp
  src/redis/cluster_command.cpp
  src/redis/command.cpp
  src/redis/function_catalog.cpp
  src/redis/hash_command.cpp
  src/redis/list_command.cpp
  src/redis/lua_eval.cpp
  src/redis/monitor.cpp
  src/redis/pubsub.cpp
  src/redis/script_stack.cpp
  src/redis/set_command.cpp
  src/redis/slowlog.cpp
  src/redis/sort_command.cpp
  src/redis/string_command.cpp
  src/redis/stream_command.cpp
  src/redis/zset_command.cpp
  src/redis/command_table.cpp
  src/object_store/archive_client.cpp
  src/object_store/offline_network.cpp
  src/object_store/device_layout.cpp
  src/object_store/generation.cpp
  src/object_store/record_block_install.cpp
  src/object_store/restore.cpp
  src/object_store/raw_archive.cpp
  src/object_store/database_archive.cpp
  src/redis/data_worker_startup.cpp
  src/redis/server.cpp
  src/tx/tx_shard.cpp
  src/tx/transaction.cpp
)

add_library(lavik::module ALIAS lavik_module)

add_library(lavik_record_block_objects STATIC src/object_store/record_block_objects.cpp)
add_library(lavik::record_block_objects ALIAS lavik_record_block_objects)
target_link_libraries(lavik_record_block_objects PUBLIC lavik::module
  lavik::s3_client lavik::azure_blob_client)

target_include_directories(lavik_module
  PUBLIC
    ${LAVIK_GENERATED_INCLUDE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_precompile_headers(lavik_module PRIVATE
  ${CMAKE_CURRENT_SOURCE_DIR}/include/lavik/pch.h
)

target_compile_features(lavik_module PUBLIC cxx_std_23)
target_compile_definitions(lavik_module PUBLIC
  $<$<BOOL:${LAVIK_KERNEL_BYPASS}>:LAVIK_KERNEL_BYPASS=1>
  LAVIK_ASAN_BUILD=$<BOOL:${LAVIK_ASAN_BUILD}>
  LAVIK_ENABLE_CROSS_CORE_HOP_COUNT=$<BOOL:${LAVIK_ENABLE_CROSS_CORE_HOP_COUNT}>
  LAVIK_ENABLE_TEST_FAULTS=$<BOOL:${LAVIK_ENABLE_TEST_FAULTS}>
)
target_link_libraries(lavik_module PUBLIC
  lavik::s3_client lavik::azure_blob_client
  lavik::http_client
  lavik_sync_transport
  lavik_resp_protocol
  lavik::lease_clock
  lavik::control_transport
  lavik::control_protocol
  bycorf::core
  bycorf::rpc
  absl::crc32c
  absl::flat_hash_map
  absl::inlined_vector
  absl::status
  absl::statusor
  absl::strings
  mimalloc-static
  lavik_lua
  OpenSSL::Crypto
)
# GCC emits a historical parameter-passing ABI note for this source's
# std::pair<double, double> return. It does not describe a Lavik ABI mismatch.
set_source_files_properties(src/redis/zset_command.cpp PROPERTIES
  COMPILE_OPTIONS "$<$<CXX_COMPILER_ID:GNU>:-Wno-psabi>"
)
# This source turns _FORTIFY_SOURCE off before its first system header.
set_source_files_properties(src/redis/script_stack.cpp PROPERTIES
  SKIP_PRECOMPILE_HEADERS ON
)

if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(lavik_module PRIVATE -Wall -Wextra -Wpedantic)
  if (LAVIK_ENABLE_WERROR)
    target_compile_options(lavik_module PRIVATE -Werror)
  endif()
endif()

add_library(lavik_embedded STATIC src/embedded/db.cpp src/embedded/reply.cpp)
add_library(lavik::embedded ALIAS lavik_embedded)
target_compile_features(lavik_embedded PUBLIC cxx_std_23)
target_include_directories(lavik_embedded PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(lavik_embedded PUBLIC absl::statusor PRIVATE lavik::module)
if (LAVIK_ENABLE_OPT AND LAVIK_IPO_SUPPORTED AND
    CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  # Parent projects may compile their own sources without IPO. Their final
  # link still needs the LLVM plugin to read our optimized static archives.
  target_link_options(lavik_embedded INTERFACE
    "$<$<CONFIG:Release,RelWithDebInfo,MinSizeRel>:-flto=thin>")
endif()

add_executable(lavik
  app/lavik.cpp
  app/mimalloc_new_delete.cpp
)
target_precompile_headers(lavik REUSE_FROM lavik_module)
target_link_libraries(lavik PRIVATE lavik::module)

if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  if (LAVIK_ENABLE_OPT)
    set(LAVIK_OPT_COMPILE_OPTIONS -O3)
    if (NOT LAVIK_MARCH STREQUAL "")
      list(APPEND LAVIK_OPT_COMPILE_OPTIONS "-march=${LAVIK_MARCH}")
    endif()
    # Bycorf is compiled as part of Lavik, so local native builds should tune
    # the transport and runtime too, not only the Redis/storage layer. Abseil's
    # accelerated CRC engines are compile-gated by architecture feature
    # macros; apply the explicit target to those translation units as well or
    # a native Lavik build silently uses the generic table-based checksum.
    set(LAVIK_OPT_TARGETS
        absl_crc_internal
        absl_crc32c
        ${LAVIK_RUNTIME_TARGETS}
        bycorf_rpc
        lavik_control_protocol
        lavik_control_transport
        lavik_lease_clock
        lavik_module
        lavik)
    if (LAVIK_KERNEL_BYPASS)
      list(APPEND LAVIK_OPT_TARGETS lavik_meta_transport)
    endif()
    foreach(target IN LISTS LAVIK_OPT_TARGETS)
      target_compile_options(${target} PRIVATE ${LAVIK_OPT_COMPILE_OPTIONS})
    endforeach()
    if (NOT LAVIK_MARCH STREQUAL "")
      target_compile_options(mimalloc-static PRIVATE "-march=${LAVIK_MARCH}")
    endif()
  endif()
  if (LAVIK_STATIC_CXX_RUNTIME)
    target_link_options(lavik PRIVATE -static-libstdc++ -static-libgcc)
  endif()
endif()

if (UNIX)
  add_custom_target(valkey-tcl-tests
    COMMAND ${CMAKE_COMMAND} -E env
            LAVIK_BIN=$<TARGET_FILE:lavik>
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/valkey/run-lavik
    DEPENDS lavik
    USES_TERMINAL
    COMMENT "Running vendored Valkey TCL data-structure tests"
  )
endif()

# Architecture layering: only lavik-meta and Meta tests link the Go Raft
# archive. Data and operator targets stay Raft-free. Bycorf owns C++
# control-worker ingress; the Go runtime owns consensus, peer transport,
# timers, WAL, and snapshot I/O.
set(LAVIK_META_CORE_SOURCES
  src/meta/admin_views.cpp
  src/meta/audit_store.cpp
  src/meta/automatic_failover_detector.cpp
  src/meta/automatic_failover_reconciler.cpp
  src/meta/candidate_plan.cpp
  src/meta/cluster_create_reconciler.cpp
  src/meta/commands.cpp
  src/meta/data_publication_view.cpp
  src/meta/control_projector.cpp
  src/meta/coordinator.cpp
  src/meta/ctl_server.cpp
  src/meta/sentinel_discovery.cpp
  src/meta/sentinel_events.cpp
  src/meta/sentinel_server.cpp
  src/meta/data_control_server.cpp
  src/meta/data_control_runtime_status.cpp
  src/meta/encoding.cpp
  src/meta/failover.cpp
  src/meta/failover_reconciler.cpp
  src/meta/identity_verifier.cpp
  src/meta/identity_store.cpp
  src/meta/membership_reconciler.cpp
  src/meta/observation_store.cpp
  src/meta/observation_facts_view.cpp
  src/meta/owner_serviceability.cpp
  src/meta/operation_store.cpp
  src/meta/policy_store.cpp
  src/meta/population_manifest_store.cpp
  src/meta/proposal_executor.cpp
  src/meta/proposal_view.cpp
  src/meta/failover_views.cpp
  src/meta/state_apply.cpp
  src/meta/state_machine.cpp
  src/meta/topology_store.cpp
  src/meta/value_codec.cpp
  src/meta/raft.cpp
  src/meta/metrics.cpp
)
function(lavik_add_meta_core target transport)
  add_library(${target} STATIC ${LAVIK_META_CORE_SOURCES})
  target_include_directories(${target} PUBLIC
    ${LAVIK_GENERATED_INCLUDE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/include
  )
  target_link_libraries(${target} PUBLIC
    lavik_resp_protocol
    OpenSSL::Crypto
    lavik_meta_admin
    lavik::lease_clock
    ${transport}
    lavik::control_protocol
    lavik_raft
  )
  if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
  endif()
endfunction()

lavik_add_meta_core(lavik_meta_core lavik_meta_transport)

add_executable(lavik-meta
  app/lavik_meta.cpp
)
# Bycorf checks this constraint against transitive runtime dependencies at
# generation time, including when Data and Meta are built in the same tree.
set_property(TARGET lavik-meta PROPERTY BYCORF_KERNEL_BYPASS OFF)
target_include_directories(lavik-meta PRIVATE
  ${LAVIK_GENERATED_INCLUDE_DIR}
)
target_link_libraries(lavik-meta PRIVATE
  lavik_meta_core
)
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(lavik-meta PRIVATE -Wall -Wextra -Wpedantic)
endif()

# Direct administration and cluster readiness share one Raft-free CLI over
# the Admin transport/operator library, without linking lavik_meta_core.
add_executable(lavik-ctl
  app/lavik_ctl.cpp
)
target_include_directories(lavik-ctl PRIVATE
  ${LAVIK_GENERATED_INCLUDE_DIR}
  ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(lavik-ctl PRIVATE
  lavik_meta_admin
)
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(lavik-ctl PRIVATE -Wall -Wextra -Wpedantic)
  # These targets are created after the data-plane optimization block, but
  # ship in the same archive and must honor the same CPU target.
  if (LAVIK_ENABLE_OPT)
    foreach(target IN ITEMS lavik_meta_admin lavik_meta_core lavik-meta lavik-ctl)
      target_compile_options(${target} PRIVATE ${LAVIK_OPT_COMPILE_OPTIONS})
    endforeach()
  endif()
endif()

# Release archives carry all three executables, so Meta and the operator
# client must honor the same portable-runtime policy as the data server.
if (LAVIK_STATIC_CXX_RUNTIME AND CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_link_options(lavik-meta PRIVATE -static-libstdc++ -static-libgcc)
  target_link_options(lavik-ctl PRIVATE -static-libstdc++ -static-libgcc)
endif()

# Negative guard for the layering rule above: fail at configure time if
# consensus code ever leaks into the data-plane module's link interface.
get_target_property(LAVIK_MODULE_IFACE_LIBS lavik_module
  INTERFACE_LINK_LIBRARIES)
if (LAVIK_MODULE_IFACE_LIBS MATCHES "lavik_raft")
  message(FATAL_ERROR
    "lavik_module must not link Raft; Raft is meta-plane only")
endif()

# Microbenchmarks are opt-in build targets, independent of the server and tests.
add_executable(lavik_tlsf_range_allocator_bench EXCLUDE_FROM_ALL
  microbench/tlsf_range_allocator_bench.cpp)
target_include_directories(lavik_tlsf_range_allocator_bench PRIVATE
  include "${LAVIK_BYCORF_SOURCE_DIR}/include")
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(lavik_tlsf_range_allocator_bench PRIVATE
    -Wall -Wextra -Wpedantic)
  if (LAVIK_ENABLE_WERROR)
    target_compile_options(lavik_tlsf_range_allocator_bench PRIVATE -Werror)
  endif()
endif()

if (BUILD_TESTING)
  # Data tests must see the same fault policy as the server. An empty or
  # custom configuration may enable hooks, and compiler flags can override
  # the usual NDEBUG setting even in a named configuration.
  include(CheckCXXSourceCompiles)
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
    "${CMAKE_CURRENT_SOURCE_DIR}/include/lavik/fault_injection.h")
  function(lavik_check_data_faults config result)
    # The probe project also needs the generator's custom configurations.
    list(APPEND CMAKE_TRY_COMPILE_PLATFORM_VARIABLES CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_TRY_COMPILE_CONFIGURATION "${config}")
    set(CMAKE_TRY_COMPILE_TARGET_TYPE STATIC_LIBRARY)
    set(CMAKE_REQUIRED_INCLUDES "${CMAKE_CURRENT_SOURCE_DIR}/include")
    set(CMAKE_REQUIRED_QUIET TRUE)
    # Recheck on reconfiguration, including changes to the compiler flags.
    unset(lavik_faults_enabled CACHE)
    check_cxx_source_compiles([=[
      #include "lavik/fault_injection.h"
      static_assert(LAVIK_FAULTS_ENABLED);
    ]=] lavik_faults_enabled)
    set(${result} "${lavik_faults_enabled}" PARENT_SCOPE)
  endfunction()

  if (LAVIK_ENABLE_TEST_FAULTS)
    set(lavik_data_test_faults 1)
  elseif (CMAKE_CONFIGURATION_TYPES)
    set(lavik_data_test_faults 0)
    foreach(config IN LISTS CMAKE_CONFIGURATION_TYPES)
      lavik_check_data_faults("${config}" enabled)
      if (enabled)
        set(lavik_data_test_faults "$<OR:${lavik_data_test_faults},$<CONFIG:${config}>>")
      endif()
    endforeach()
  else()
    lavik_check_data_faults("${CMAKE_BUILD_TYPE}" enabled)
    set(lavik_data_test_faults "$<BOOL:${enabled}>")
  endif()

  # Test-only executables do not ship, and their intentionally oversized
  # coroutine stress cases have triggered GCC IPO compiler ICEs. Preserve LTO
  # on the already-created production graph without adding IPO-specific risk
  # to those test sources.
  set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELEASE FALSE)
  set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELWITHDEBINFO FALSE)
  set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_MINSIZEREL FALSE)
  # Bycorf registers its test executables before this block. Apply the same
  # test-only IPO policy without changing its production libraries.
  get_property(bycorf_targets DIRECTORY "${LAVIK_BYCORF_SOURCE_DIR}"
    PROPERTY BUILDSYSTEM_TARGETS)
  foreach(bycorf_target IN LISTS bycorf_targets)
    get_target_property(bycorf_target_type ${bycorf_target} TYPE)
    if (bycorf_target_type STREQUAL "EXECUTABLE")
      set_target_properties(${bycorf_target} PROPERTIES
        INTERPROCEDURAL_OPTIMIZATION_RELEASE FALSE
        INTERPROCEDURAL_OPTIMIZATION_RELWITHDEBINFO FALSE
        INTERPROCEDURAL_OPTIMIZATION_MINSIZEREL FALSE)
      if (LAVIK_ENABLE_OPT AND LAVIK_IPO_SUPPORTED AND
          CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_link_options(${bycorf_target} PRIVATE
          "$<$<CONFIG:Release,RelWithDebInfo,MinSizeRel>:-flto=thin>")
      endif()
    endif()
  endforeach()

  if (LAVIK_ENABLE_OPT AND LAVIK_IPO_SUPPORTED AND
      CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    # Test sources stay ordinary objects, but their production dependencies
    # contain LLVM bitcode. Enable the linker plugin when consuming those
    # archives; otherwise Clang with GNU ld cannot read the production graph.
    add_link_options("$<$<CONFIG:Release,RelWithDebInfo,MinSizeRel>:-flto=thin>")
  endif()

  add_executable(lavik_http_client_test tests/http_client_test.cpp)
  target_link_libraries(lavik_http_client_test PRIVATE lavik::http_client)
  add_test(NAME lavik_http_client_protocol COMMAND lavik_http_client_test
    ${CMAKE_CURRENT_SOURCE_DIR}/tests/tls)
  set_tests_properties(lavik_http_client_protocol PROPERTIES TIMEOUT 20)

  # Local protocol test with disposable RustFS and Azurite services.
  add_executable(lavik_transaction_block_probe EXCLUDE_FROM_ALL tests/object_store/transaction_block_probe.cpp)
  target_link_libraries(lavik_transaction_block_probe PRIVATE lavik::record_block_objects)
  add_executable(lavik_record_block_probe EXCLUDE_FROM_ALL tests/object_store/record_block_probe.cpp)
  target_link_libraries(lavik_record_block_probe PRIVATE lavik::record_block_objects)
  add_executable(lavik_object_store_probe EXCLUDE_FROM_ALL
    tests/object_store/probe.cpp)
  target_link_libraries(lavik_object_store_probe PRIVATE lavik::s3_client lavik::azure_blob_client)

  include(FetchContent)

  find_package(Python3 COMPONENTS Interpreter REQUIRED)
  add_test(NAME lavik_runtime_backends
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/runtime_backends_smoke.py $<TARGET_FILE:lavik>)
  set_tests_properties(lavik_runtime_backends PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
  add_test(NAME lavik_database_modes
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/database_modes_smoke.py
            $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik-ctl>)
  set_tests_properties(lavik_database_modes PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
  add_test(NAME lavik_version COMMAND lavik --version)
  set_tests_properties(lavik_version PROPERTIES
    PASS_REGULAR_EXPRESSION "lavik ${LAVIK_VERSION}")
  FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG 52eb8108c5bdec04579160ae17225d66034bd723 # v1.17.0
  )
  set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
  set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)
  include(GoogleTest)

  add_executable(lavik_s3_protocol_test tests/object_store/s3_protocol_test.cpp)
  target_include_directories(lavik_s3_protocol_test PRIVATE src/object_store)
  target_link_libraries(lavik_s3_protocol_test PRIVATE lavik::s3_client lavik_object_store_protocol
    LibXml2::LibXml2 absl::time GTest::gtest_main)
  add_test(NAME lavik_s3_protocol COMMAND lavik_s3_protocol_test)

  add_executable(lavik_record_block_objects_test tests/object_store/record_block_objects_test.cpp
    tests/object_store/device_layout_test.cpp)
  target_include_directories(lavik_record_block_objects_test PRIVATE src/object_store)
  target_link_libraries(lavik_record_block_objects_test PRIVATE lavik::record_block_objects GTest::gtest_main)
  add_test(NAME lavik_record_block_objects COMMAND lavik_record_block_objects_test)

  add_executable(lavik_azure_blob_protocol_test tests/object_store/azure_blob_protocol_test.cpp)
  target_include_directories(lavik_azure_blob_protocol_test PRIVATE src/object_store)
  target_link_libraries(lavik_azure_blob_protocol_test PRIVATE lavik::azure_blob_client absl::time GTest::gtest_main)
  add_test(NAME lavik_azure_blob_protocol COMMAND lavik_azure_blob_protocol_test)

  if (UNIX)
    # These policies must never share module/PCH inline definitions: each
    # executable compiles the public fault header independently of the server
    # configuration, including an actually erased ordinary Release policy.
    foreach(fault_mode IN ITEMS configured debug release release_fault)
      set(fault_target lavik_fault_injection_${fault_mode}_test)
      add_executable(${fault_target} tests/fault_injection_test.cpp)
      target_link_libraries(${fault_target} PRIVATE GTest::gtest_main)
      target_include_directories(${fault_target} PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include)
      set_target_properties(${fault_target} PROPERTIES
        DISABLE_PRECOMPILE_HEADERS ON)
      if (fault_mode STREQUAL "configured")
        # The test statically compares the header with the value sent to CTest.
        target_compile_definitions(${fault_target} PRIVATE
          LAVIK_ENABLE_TEST_FAULTS=$<BOOL:${LAVIK_ENABLE_TEST_FAULTS}>
          LAVIK_FAULT_TEST_EXPECTED_ENABLED=${lavik_data_test_faults})
      elseif (fault_mode STREQUAL "debug")
        target_compile_options(${fault_target} PRIVATE -UNDEBUG)
        target_compile_definitions(${fault_target} PRIVATE
          LAVIK_ENABLE_TEST_FAULTS=0 LAVIK_FAULT_TEST_EXPECTED_ENABLED=1)
      elseif (fault_mode STREQUAL "release")
        target_compile_definitions(${fault_target} PRIVATE
          NDEBUG LAVIK_ENABLE_TEST_FAULTS=0
          LAVIK_FAULT_TEST_EXPECTED_ENABLED=0)
      else()
        target_compile_definitions(${fault_target} PRIVATE
          NDEBUG LAVIK_ENABLE_TEST_FAULTS=1
          LAVIK_FAULT_TEST_EXPECTED_ENABLED=1)
      endif()
      add_test(NAME lavik_fault_injection_${fault_mode}
        COMMAND ${fault_target})
      set_tests_properties(lavik_fault_injection_${fault_mode} PROPERTIES
        LABELS "unit;fault-policy" TIMEOUT 15)
    endforeach()
  endif()

  add_library(lavik_test_support STATIC
    tests/support/process.cpp
  )
  target_include_directories(lavik_test_support PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
  )
  target_compile_features(lavik_test_support PUBLIC cxx_std_23)
  if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(lavik_test_support PRIVATE -Wall -Wextra -Wpedantic)
  endif()

  add_library(lavik_cluster_fault_harness STATIC
    tests/cluster/cluster_invariants.cpp
    tests/cluster/fault_controls.cpp
    tests/cluster/fault_harness.cpp
    tests/cluster/fault_trace.cpp
    tests/cluster/reference_model.cpp
  )
  target_include_directories(lavik_cluster_fault_harness PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
  )
  target_compile_features(lavik_cluster_fault_harness PUBLIC cxx_std_23)
  target_link_libraries(lavik_cluster_fault_harness PUBLIC
    absl::status
    absl::statusor
    absl::strings
  )
  if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(lavik_cluster_fault_harness PRIVATE
      -Wall -Wextra -Wpedantic)
  endif()

  add_executable(lavik_cluster_model_tests
    tests/cluster/fault_controls_test.cpp
    tests/cluster/fault_harness_test.cpp
  )
  target_link_libraries(lavik_cluster_model_tests PRIVATE
    lavik_cluster_fault_harness
    GTest::gtest_main
  )
  target_compile_definitions(lavik_cluster_model_tests PRIVATE
    LAVIK_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  gtest_discover_tests(lavik_cluster_model_tests
    TEST_PREFIX cluster_model.
    PROPERTIES
      LABELS cluster-model
      TIMEOUT 15
  )

  # The public operator model is tested without lavik_meta_core so this
  # target also guards the promised Raft-free client boundary.
  add_executable(lavik_cluster_status_tests
    tests/meta_cluster_create_test.cpp
    tests/meta_cluster_status_test.cpp
    tests/meta_failover_admin_test.cpp
  )
  target_link_libraries(lavik_cluster_status_tests PRIVATE
    lavik_meta_admin
    GTest::gtest_main
  )
  gtest_discover_tests(lavik_cluster_status_tests
    TEST_PREFIX cluster_status.
    PROPERTIES LABELS "meta;operator" TIMEOUT 30)

  add_test(NAME meta_raft.go
    COMMAND ${CMAKE_COMMAND} -E env CGO_ENABLED=1 CC=${CMAKE_C_COMPILER}
      ${LAVIK_GO_COMMAND} test -mod=readonly -race -count=1 ./...)
  set_tests_properties(meta_raft.go PROPERTIES
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/raft
    LABELS "meta;raft" TIMEOUT 180 RUN_SERIAL TRUE)

  # Signal delivery is tested in isolated child processes without a Go runtime
  # or a Raft cluster; the production installer is shared with lavik-meta.
  add_executable(lavik_meta_shutdown_signal_tests tests/meta_shutdown_signal_test.cpp)
  target_include_directories(lavik_meta_shutdown_signal_tests PRIVATE include)
  target_compile_features(lavik_meta_shutdown_signal_tests PRIVATE cxx_std_23)
  target_link_libraries(lavik_meta_shutdown_signal_tests PRIVATE absl::status GTest::gtest_main)
  gtest_discover_tests(lavik_meta_shutdown_signal_tests
    TEST_PREFIX meta_signal. PROPERTIES LABELS meta TIMEOUT 15)

  # Meta-plane tests. Links lavik_meta_core (etcd Raft); the data-plane unit
  # test binary stays Raft-free, while this binary also links the data module
  # for explicit Meta-projection-to-Data-validation contract tests.
  add_executable(lavik_meta_tests
    tests/meta_admin_views_test.cpp
    tests/meta_automatic_failover_detector_test.cpp
    tests/meta_automatic_failover_reconciler_test.cpp
    tests/meta_hash_test.cpp
    tests/meta_cluster_create_reconciler_test.cpp
    tests/meta_membership_reconciler_test.cpp
    tests/meta_metrics_test.cpp
    tests/meta_coordinator_test.cpp
    tests/meta_candidate_plan_test.cpp
    tests/meta_control_projector_test.cpp
    tests/meta_data_control_server_test.cpp
    tests/meta_failover_transition_apply_test.cpp
    tests/meta_failover_transition_w2_test.cpp
    tests/meta_failover_aggregate_revision_test.cpp
    tests/meta_failover_observation_test.cpp
    tests/meta_failover_reconciler_test.cpp
    tests/meta_failover_views_test.cpp
    tests/meta_failover_test.cpp
    tests/meta_journal_test.cpp
    tests/meta_model_test.cpp
    tests/meta_observation_test.cpp
    tests/meta_observation_facts_test.cpp
    tests/meta_proposal_view_test.cpp
    tests/meta_owner_serviceability_test.cpp
    tests/meta_sentinel_discovery_test.cpp
    tests/meta_sentinel_server_test.cpp
    tests/meta_security_test.cpp
    tests/meta_state_machine_test.cpp
    tests/meta_stores_test.cpp
  )
  # The contract tests also link Data. Every translation unit in this process
  # must use the same Bycorf ABI, including the Meta side of the contract.
  if (LAVIK_KERNEL_BYPASS)
    lavik_add_meta_core(lavik_meta_test_core lavik::control_transport)
  else()
    add_library(lavik_meta_test_core ALIAS lavik_meta_core)
  endif()
  target_link_libraries(lavik_meta_tests PRIVATE
    lavik_meta_test_core
    lavik_module
    GTest::gtest_main
  )
  target_compile_definitions(lavik_meta_tests PRIVATE
    LAVIK_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  gtest_discover_tests(lavik_meta_tests
    TEST_PREFIX meta.
    PROPERTIES
      LABELS meta
      TIMEOUT 30
  )

  if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_library(lavik_slow_dns_shim SHARED tests/slow_dns_shim.cpp)
    target_link_libraries(lavik_slow_dns_shim PRIVATE ${CMAKE_DL_LIBS})
    add_dependencies(lavik_http_client_test lavik_slow_dns_shim)
    add_test(NAME lavik_http_client_dns
      COMMAND ${CMAKE_COMMAND} -E env "LD_PRELOAD=$<TARGET_FILE:lavik_slow_dns_shim>"
        $<TARGET_FILE:lavik_http_client_test> ${CMAKE_CURRENT_SOURCE_DIR}/tests/tls --dns)
    set_tests_properties(lavik_http_client_dns PROPERTIES TIMEOUT 15)
    add_executable(lavik_async_dns_tests tests/async_dns_test.cpp)
    target_include_directories(lavik_async_dns_tests PRIVATE include src/replication)
    target_link_libraries(lavik_async_dns_tests PRIVATE lavik::module GTest::gtest_main)
    add_test(NAME async_dns.nonblocking
      COMMAND ${CMAKE_COMMAND} -E env "LD_PRELOAD=$<TARGET_FILE:lavik_slow_dns_shim>"
        $<TARGET_FILE:lavik_async_dns_tests>)
    set_tests_properties(async_dns.nonblocking PROPERTIES TIMEOUT 15)
  endif()

  # 3-node end-to-end smoke for the meta control plane: membership changes,
  # replication, crash/restart catch-up, automatic and manual snapshots.
  find_program(LAVIK_PYTHON3_EXECUTABLE NAMES python3)
  if (LAVIK_PYTHON3_EXECUTABLE)
    add_test(
      NAME meta_integration.startup_probes
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/test_startup_probes.py)
    set_tests_properties(meta_integration.startup_probes PROPERTIES
      LABELS meta-integration TIMEOUT 15)

    add_test(
      NAME meta_integration.transport_faults
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/test_transport_faults.py)
    set_tests_properties(meta_integration.transport_faults PROPERTIES
      LABELS meta-integration TIMEOUT 30)

    add_test(
      NAME meta_integration.sentinel_recovery_probe
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/test_sentinel_recovery_probe.py)
    set_tests_properties(meta_integration.sentinel_recovery_probe PROPERTIES
      LABELS meta-integration TIMEOUT 15)

    add_test(
      NAME meta_integration.gate_admin_apply_results
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_admin_apply_results.py
              $<TARGET_FILE:lavik-meta>
    )
    set_tests_properties(meta_integration.gate_admin_apply_results PROPERTIES
      LABELS meta-integration
      TIMEOUT 90
      RUN_SERIAL TRUE
      SKIP_RETURN_CODE 77
    )

    add_test(
      NAME meta_integration.smoke_3node
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/smoke_3node.py
              $<TARGET_FILE:lavik-meta>
              $<TARGET_FILE:lavik-ctl>
    )
    set_tests_properties(meta_integration.smoke_3node PROPERTIES
      LABELS meta-integration
      TIMEOUT 120
      RUN_SERIAL TRUE
    )

    add_test(
      NAME meta_integration.ctl_client
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/ctl_client.py
              $<TARGET_FILE:lavik-meta>
              $<TARGET_FILE:lavik-ctl>
    )
    set_tests_properties(meta_integration.ctl_client PROPERTIES
      LABELS meta-integration
      TIMEOUT 60
      RUN_SERIAL TRUE
    )

    add_test(
      NAME meta_integration.sentinel
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_sentinel.py
              $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
    )
    set_tests_properties(meta_integration.sentinel PROPERTIES
      LABELS meta-integration
      TIMEOUT 120
      RUN_SERIAL TRUE
    )

    # Sentinel topology discovery acceptance: 3 Meta with Sentinel entries,
    # one managed Single group, real redis-py 8.1.0 in both RESP versions.
    # The gate self-probes <build>/test_tools/redis_py and skips when redis-py
    # is absent unless LAVIK_REQUIRE_REDIS_PY=1 (set by run_ci_tests.sh in CI).
    add_test(
      NAME meta_integration.sentinel_discovery
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_sentinel_discovery.py
              $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>
    )
    set_tests_properties(meta_integration.sentinel_discovery PROPERTIES
      LABELS meta-integration
      TIMEOUT 300
      RUN_SERIAL TRUE
    )

    # Preparing the large reply commits 2,500 nodes through real Raft.
    # Keep that setup budget separate from the transport/CLI contract gate;
    # the slow-reader gate still asserts the production 5-second deadline.
    add_test(
      NAME meta_integration.admin_slow_reader
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/ctl_client.py
              $<TARGET_FILE:lavik-meta>
              $<TARGET_FILE:lavik-ctl>
              --case=slow-reader
    )
    set_tests_properties(meta_integration.admin_slow_reader PROPERTIES
      LABELS meta-integration
      TIMEOUT 180
      RUN_SERIAL TRUE
    )

    # Metadata process gates: leader-change safety, WAL/snapshot
    # recovery matrix, membership-change semantics, transport
    # connect/cancel/timeout, mTLS, observation lifecycle, and Meta partition
    # safety.
    # The backpressure gate enforces a production RSS budget, so sanitizer
    # allocator quarantine would turn it into a measurement of ASan retention
    # instead of the bounded live Raft queues it is intended to cover.
    set(LAVIK_META_INTEGRATION_GATES
      initial_meta initial_recovery snapshot_vote leader_change recovery membership membership_recovery transport metrics mtls observation_lifecycle
      partition
    )
    if (NOT LAVIK_ASAN_BUILD)
      list(APPEND LAVIK_META_INTEGRATION_GATES backpressure)
    endif()

    # Each spins up its own
    # multi-node lavik-meta clusters; RUN_SERIAL keeps port allocation
    # and timing margins deterministic.
    foreach(gate IN LISTS LAVIK_META_INTEGRATION_GATES)
      add_test(
        NAME meta_integration.gate_${gate}
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_${gate}.py
                $<TARGET_FILE:lavik-meta>
      )
      set_tests_properties(meta_integration.gate_${gate} PROPERTIES
        LABELS meta-integration
        TIMEOUT 180
        RUN_SERIAL TRUE
      )
    endforeach()
    set_tests_properties(meta_integration.gate_initial_recovery PROPERTIES
      TIMEOUT 300)

    # Real-process Meta <-> Data control gate, with the CLI observing committed
    # membership readiness before the fixture submits Genesis.
    add_test(
      NAME meta_integration.gate_data_control
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_data_control.py
              $<TARGET_FILE:lavik-meta>
              $<TARGET_FILE:lavik>
              $<TARGET_FILE:lavik-ctl>
    )
    set_tests_properties(meta_integration.gate_data_control PROPERTIES
      LABELS meta-integration
      TIMEOUT 180
      RUN_SERIAL TRUE
    )
    add_test(
      NAME meta_integration.data_control_fixture_startup
      COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/test_data_control_fixture_startup.py)
    set_tests_properties(meta_integration.data_control_fixture_startup PROPERTIES
      LABELS meta-integration TIMEOUT 30)
    # The deterministic election-window seam lives in the Debug Meta server.
    if (CMAKE_BUILD_TYPE STREQUAL "Debug")
      add_test(
        NAME meta_integration.gate_meta_follower_retry
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_meta_follower_retry.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>
      )
      set_tests_properties(meta_integration.gate_meta_follower_retry PROPERTIES
        LABELS meta-integration TIMEOUT 90 RUN_SERIAL TRUE)
    endif()

    # The tracer-bullet test independently verifies the eventual public
    # Redis surface. Production cluster-create returns at Genesis commit and
    # deliberately has no redis-cli dependency.
    find_program(LAVIK_CLUSTER_CREATE_REDIS_CLI NAMES redis-cli)
    if (LAVIK_CLUSTER_CREATE_REDIS_CLI)
      add_test(
        NAME meta_integration.gate_cluster_create
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_cluster_create.py
                $<TARGET_FILE:lavik-meta>
                $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl>
                ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_cluster_create PROPERTIES
        LABELS meta-integration
        # Multiple independent creation/recovery scenarios each elect Meta
        # and wait out finite-lease handoff before checking serving readiness.
        TIMEOUT 600
        RUN_SERIAL TRUE
      )

      add_test(
        NAME meta_integration.gate_lease_policy
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_lease_policy.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_lease_policy PROPERTIES
        LABELS meta-integration TIMEOUT 180 RUN_SERIAL TRUE)
      add_test(
        NAME meta_integration.gate_heartbeat_cadence
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_heartbeat_cadence.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_heartbeat_cadence PROPERTIES
        LABELS meta-integration TIMEOUT 120 RUN_SERIAL TRUE)
      add_test(
        NAME meta_integration.gate_data_publication
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_data_publication.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_data_publication PROPERTIES
        LABELS meta-integration TIMEOUT 120 RUN_SERIAL TRUE SKIP_RETURN_CODE 77)
      add_test(
        NAME meta_integration.gate_directive_results
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_directive_results.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_directive_results PROPERTIES
        LABELS meta-integration TIMEOUT 180 RUN_SERIAL TRUE SKIP_RETURN_CODE 77)
      add_test(
        NAME meta_integration.gate_directive_admission
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_directive_admission.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_directive_admission PROPERTIES
        LABELS meta-integration TIMEOUT 180 RUN_SERIAL TRUE SKIP_RETURN_CODE 77)
      add_test(
        NAME meta_integration.gate_native_replication
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_native_replication.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_native_replication PROPERTIES
        LABELS meta-integration TIMEOUT 600 RUN_SERIAL TRUE)
      add_test(
        NAME meta_integration.gate_full_cut_expiration
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_native_replication.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                full_cut_expiration
      )
      set_tests_properties(meta_integration.gate_full_cut_expiration PROPERTIES
        LABELS meta-integration TIMEOUT 120 RUN_SERIAL TRUE SKIP_RETURN_CODE 77)
      add_test(
        NAME meta_integration.gate_full_override_pressure
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_native_replication.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                full_override_pressure
      )
      set_tests_properties(meta_integration.gate_full_override_pressure PROPERTIES
        LABELS meta-integration TIMEOUT 120 RUN_SERIAL TRUE SKIP_RETURN_CODE 77)
      add_test(
        NAME meta_integration.gate_ordered_cold_recovery
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_native_replication.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                ordered_cold_recovery
      )
      set_tests_properties(meta_integration.gate_ordered_cold_recovery PROPERTIES
        LABELS meta-integration TIMEOUT 180 RUN_SERIAL TRUE)
      add_test(
        NAME meta_integration.native_fixture_startup
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/test_native_fixture_startup.py)
      set_tests_properties(meta_integration.native_fixture_startup PROPERTIES
        LABELS meta-integration TIMEOUT 30)
      add_test(
        NAME meta_integration.gate_tomb_raider
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_native_replication.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                tomb_raider
      )
      set_tests_properties(meta_integration.gate_tomb_raider PROPERTIES
        LABELS meta-integration TIMEOUT 180 RUN_SERIAL TRUE)

      add_test(
        NAME meta_integration.gate_bootstrap
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_bootstrap.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>)
      set_tests_properties(meta_integration.gate_bootstrap PROPERTIES
        LABELS meta-integration TIMEOUT 120 RUN_SERIAL TRUE)
      add_test(
        NAME meta_integration.gate_managed_single
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_single.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_managed_single PROPERTIES
        LABELS meta-integration TIMEOUT 600 RUN_SERIAL TRUE)

      add_test(NAME meta_integration.gate_managed_wait
        COMMAND ${CMAKE_COMMAND} -E env
                LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
                ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_wait.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI})
      set_tests_properties(meta_integration.gate_managed_wait PROPERTIES
        LABELS meta-integration TIMEOUT 300 RUN_SERIAL TRUE)

      add_test(
        NAME meta_integration.gate_managed_single_blocking
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_single_blocking.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
      )
      set_tests_properties(meta_integration.gate_managed_single_blocking PROPERTIES
        LABELS meta-integration TIMEOUT 300 RUN_SERIAL TRUE)

      add_test(
        NAME meta_integration.gate_managed_composite
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_composite.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI})
      set_tests_properties(meta_integration.gate_managed_composite PROPERTIES
        LABELS meta-integration TIMEOUT 300 RUN_SERIAL TRUE)

      find_program(LAVIK_REDIS_SERVER_EXECUTABLE NAMES redis-server)
      if (LAVIK_REDIS_SERVER_EXECUTABLE)
        add_test(
          NAME meta_integration.gate_managed_sort
          COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                  ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_sort_save.py
                  $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                  $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                  ${LAVIK_REDIS_SERVER_EXECUTABLE})
        set_tests_properties(meta_integration.gate_managed_sort PROPERTIES
          LABELS meta-integration TIMEOUT 300 RUN_SERIAL TRUE)
        if (LAVIK_ENABLE_TEST_FAULTS)
          add_test(
            NAME meta_integration.gate_managed_save
            COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                    ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_sort_save.py
                    $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                    $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                    ${LAVIK_REDIS_SERVER_EXECUTABLE} --save)
          set_tests_properties(meta_integration.gate_managed_save PROPERTIES
            LABELS meta-integration TIMEOUT 600 RUN_SERIAL TRUE)
        endif()

      endif()

      if (LAVIK_ENABLE_TEST_FAULTS)
        foreach(scenario IN ITEMS stream catalog lifecycle partial)
          add_test(
            NAME meta_integration.gate_managed_composite_${scenario}_faults
            COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                    ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_composite_faults.py
                    $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                    $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                    ${scenario})
          set_tests_properties(meta_integration.gate_managed_composite_${scenario}_faults
            PROPERTIES LABELS meta-integration TIMEOUT 300 RUN_SERIAL TRUE)
        endforeach()
      endif()

      add_test(
        NAME meta_integration.gate_function_catalog
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_function_catalog.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI})
      set_tests_properties(meta_integration.gate_function_catalog PROPERTIES
        LABELS meta-integration TIMEOUT 600 RUN_SERIAL TRUE)

      add_test(
        NAME meta_integration.gate_managed_flush
        COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_flush.py
                $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                semantics)
      set_tests_properties(meta_integration.gate_managed_flush PROPERTIES
        LABELS meta-integration TIMEOUT 300 RUN_SERIAL TRUE)
      if (CMAKE_BUILD_TYPE STREQUAL "Debug" OR LAVIK_ENABLE_TEST_FAULTS)
        foreach(scenario authority storage reclaim drain replication)
          add_test(
            NAME meta_integration.gate_managed_flush_${scenario}
            COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                    ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_managed_flush.py
                    $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                    $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                    ${scenario})
          set_tests_properties(meta_integration.gate_managed_flush_${scenario} PROPERTIES
            LABELS meta-integration TIMEOUT 900 RUN_SERIAL TRUE)
        endforeach()
      endif()

      foreach(retirement_case IN ITEMS expiry controlled)
        add_test(
          NAME meta_integration.client_retirement_${retirement_case}
          COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                  ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_client_retirement.py
                  $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                  $<TARGET_FILE:lavik-ctl> ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                  ${retirement_case})
        set_tests_properties(meta_integration.client_retirement_${retirement_case}
          PROPERTIES LABELS meta-integration TIMEOUT 180 RUN_SERIAL TRUE)
      endforeach()

      # lavik-meta's deterministic failover seams follow the ordinary
      # !NDEBUG policy; LAVIK_ENABLE_TEST_FAULTS instruments only Data.
      # Do not register a Release gate that can only fail its required-hook
      # precondition.
      if (CMAKE_BUILD_TYPE STREQUAL "Debug")
        # Failover needs the complete Meta <-> Data <-> Redis surface, so
        # these cases are deliberately not part of the Meta-only gate loop
        # above. Keep each failure mode independently addressable and its
        # process files in a unique child of LAVIK_TEST_DATA_DIR (or /tmp)
        # on every run. A failed child is retained with its precise path,
        # while a successful rerun cannot inherit older durable state.
        # Let the harness read the caller's environment at test runtime.
        foreach(service_mode IN ITEMS single cluster)
          set(candidate_recovery_cases
            complete donor-failure budget coverage-gap candidate-replace leader-change)
          if(service_mode STREQUAL "single")
            # Cluster covers the shared recovery state machine's fault cuts.
            # Single keeps the multi-DB coverage-gap path; hostname_recovery
            # below already exercises its complete two-donor recovery path.
            set(candidate_recovery_cases coverage-gap)
          endif()
          foreach(recovery_case IN LISTS candidate_recovery_cases)
            add_test(
              NAME meta_integration.recovery_${service_mode}_${recovery_case}
              COMMAND ${LAVIK_PYTHON3_EXECUTABLE}
                      ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_candidate_recovery.py
                      $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik>
                      $<TARGET_FILE:lavik-ctl> --mode ${service_mode} --case ${recovery_case})
            set_tests_properties(meta_integration.recovery_${service_mode}_${recovery_case}
              PROPERTIES LABELS meta-integration TIMEOUT 300 RUN_SERIAL TRUE)
          endforeach()
        endforeach()
        add_test(NAME meta_integration.hostname_recovery
          COMMAND ${CMAKE_COMMAND} -E env "LAVIK_TEST_DATA_HOST=localhost"
            ${LAVIK_PYTHON3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_candidate_recovery.py
            $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>
            --mode single --case complete)
        add_test(NAME meta_integration.hostname_partial
          COMMAND ${CMAKE_COMMAND} -E env "LAVIK_TEST_DATA_HOST=localhost"
            ${LAVIK_PYTHON3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_failover.py
            $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>
            ${LAVIK_CLUSTER_CREATE_REDIS_CLI} --case controlled --mode single --require-fault-hook)
        set_tests_properties(meta_integration.hostname_recovery meta_integration.hostname_partial
          PROPERTIES LABELS meta-integration TIMEOUT 300 RUN_SERIAL TRUE)
        set(LAVIK_FAILOVER_INTEGRATION_CASES
          controlled
          full-fallback
          leader-resume
          prepared-leader-resume
          live-leader-demotion
          candidate-abort
          lease-fence
          source-degrade-reselect
        )
        # Unix-domain listener paths have a platform limit near 108 bytes.
        # Process evidence stays in the descriptive per-case directory;
        # only this unused auxiliary admin listener gets a short build-tree path.
        set(failover_socket_root "${CMAKE_CURRENT_BINARY_DIR}/fs")
        file(MAKE_DIRECTORY "${failover_socket_root}")
        # Cluster covers every shared Meta transition fault cut. Single keeps
        # full-population replacement and lease fencing, while hostname_partial
        # above covers controlled failover and partial reparent with all DBs.
        foreach(failover_case IN ITEMS full-fallback lease-fence)
          add_test(
            NAME meta_integration.single_failover_${failover_case}
            COMMAND ${CMAKE_COMMAND} -E env
                    "LAVIK_FAILOVER_SOCKET_ROOT=${failover_socket_root}"
                    ${LAVIK_PYTHON3_EXECUTABLE}
                    ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_failover.py
                    $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>
                    ${LAVIK_CLUSTER_CREATE_REDIS_CLI} --case=${failover_case}
                    --mode=single --require-fault-hook)
          set_tests_properties(meta_integration.single_failover_${failover_case}
            PROPERTIES LABELS "meta-integration;failover" TIMEOUT 180 RUN_SERIAL TRUE)
        endforeach()
        foreach(failover_case IN LISTS LAVIK_FAILOVER_INTEGRATION_CASES)
          string(REPLACE "-" "_" failover_test_suffix "${failover_case}")
          set(failover_workdir
            "${CMAKE_CURRENT_BINARY_DIR}/meta-integration/failover/${failover_case}")
          file(MAKE_DIRECTORY "${failover_workdir}")
          add_test(
            NAME meta_integration.gate_failover_${failover_test_suffix}
            COMMAND ${CMAKE_COMMAND} -E env
                    "PYTHONPYCACHEPREFIX=${failover_workdir}/pycache"
                    "LAVIK_FAILOVER_SOCKET_ROOT=${failover_socket_root}"
                    ${LAVIK_PYTHON3_EXECUTABLE}
                    ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_failover.py
                    $<TARGET_FILE:lavik-meta>
                    $<TARGET_FILE:lavik>
                    $<TARGET_FILE:lavik-ctl>
                    ${LAVIK_CLUSTER_CREATE_REDIS_CLI}
                    --case=${failover_case}
                    --require-fault-hook
          )
          set_tests_properties(
            meta_integration.gate_failover_${failover_test_suffix}
            PROPERTIES
            LABELS "meta-integration;failover"
            TIMEOUT 180
            RUN_SERIAL TRUE
          )
        endforeach()
      endif()
    endif()

    # Automatic failover does not invoke redis-cli. Register its real-process
    # matrix independently so a build without that optional executable still
    # exercises detection and transition recovery.
    if (CMAKE_BUILD_TYPE STREQUAL "Debug")
      set(automatic_failover_socket_root "${CMAKE_CURRENT_BINARY_DIR}/afs")
      file(MAKE_DIRECTORY "${automatic_failover_socket_root}")
      set(LAVIK_AUTOMATIC_FAILOVER_INTEGRATION_CASES
        multi-group
        owner-kill
        owner-pause
        owner-pause-alone
        owner-stall
        owner-stall-alone
        candidate-retry
        candidate-replace
        one-way-partition
        two-way-partition
        leader-threshold
        leader-freeze
        leader-proposal
        leader-commit
      )
      foreach(automatic_case IN LISTS
              LAVIK_AUTOMATIC_FAILOVER_INTEGRATION_CASES)
        string(REPLACE "-" "_" automatic_test_suffix
               "${automatic_case}")
        set(automatic_workdir
          "${CMAKE_CURRENT_BINARY_DIR}/meta-integration/automatic-failover/${automatic_case}")
        file(MAKE_DIRECTORY "${automatic_workdir}")
        add_test(
          NAME meta_integration.gate_automatic_failover_${automatic_test_suffix}
          COMMAND ${CMAKE_COMMAND} -E env
                  "PYTHONPYCACHEPREFIX=${automatic_workdir}/pycache"
                  "LAVIK_FAILOVER_SOCKET_ROOT=${automatic_failover_socket_root}"
                  ${LAVIK_PYTHON3_EXECUTABLE}
                  ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_automatic_failover.py
                  $<TARGET_FILE:lavik-meta>
                  $<TARGET_FILE:lavik>
                  $<TARGET_FILE:lavik-ctl>
                  --case=${automatic_case}
                  --require-fault-hook
        )
        set_tests_properties(
          meta_integration.gate_automatic_failover_${automatic_test_suffix}
          PROPERTIES
          LABELS "meta-integration;failover;automatic-failover"
          TIMEOUT 180
          RUN_SERIAL TRUE
        )
      endforeach()
      # Cluster covers the shared startup and durable-proof fault matrix.
      # Retain Single's complete multi-DB restart/rebuild paths, including the
      # distinct incomplete-FULL cut after a DB15 partition has been applied.
      set(LAVIK_SINGLE_POPULATION_RECOVERY_CASES
        clean-owner clean-replica crash-operator incomplete-full promoted-follower)
      foreach(recovery_case IN ITEMS startup-barrier startup-stop clean-owner
                                     clean-replica crash-operator manual-fence
                                     before-publish after-publish
                                     before-consume after-consume
                                     incomplete-full eligible-candidate
                                     promoted-follower)
        string(REPLACE "-" "_" recovery_test_suffix "${recovery_case}")
        add_test(
          NAME meta_integration.gate_population_recovery_${recovery_test_suffix}
          COMMAND ${CMAKE_COMMAND} -E env
                  "LAVIK_FAILOVER_SOCKET_ROOT=${automatic_failover_socket_root}"
                  ${LAVIK_PYTHON3_EXECUTABLE}
                  ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_population_recovery.py
                  $<TARGET_FILE:lavik-meta>
                  $<TARGET_FILE:lavik>
                  $<TARGET_FILE:lavik-ctl>
                  --case=${recovery_case}
        )
        set_tests_properties(
          meta_integration.gate_population_recovery_${recovery_test_suffix}
          PROPERTIES LABELS "meta-integration;failover;population-recovery"
                     TIMEOUT 180 RUN_SERIAL TRUE
        )
        if(recovery_case IN_LIST LAVIK_SINGLE_POPULATION_RECOVERY_CASES)
          add_test(
            NAME meta_integration.single_population_recovery_${recovery_test_suffix}
            COMMAND ${CMAKE_COMMAND} -E env
                    "LAVIK_FAILOVER_SOCKET_ROOT=${automatic_failover_socket_root}"
                    ${LAVIK_PYTHON3_EXECUTABLE}
                    ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_population_recovery.py
                    $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>
                    --case=${recovery_case} --mode=single
          )
          set_tests_properties(
            meta_integration.single_population_recovery_${recovery_test_suffix}
            PROPERTIES LABELS "meta-integration;failover;population-recovery"
                       TIMEOUT 180 RUN_SERIAL TRUE
          )
        endif()
      endforeach()
    endif()

    # Fixed-version standard Cluster client compatibility matrix.
    # Unlike the fault-hook failover gates, this gate drives only production
    # surfaces (cluster-create/failover CLI, SIGKILL), so it registers in
    # every build type. It needs the pinned redis-py tree produced by
    # scripts/install_test_redis_py.sh; the go-redis driver is built from its
    # checked-in go.mod/go.sum with the pinned toolchain.
    set(LAVIK_CLUSTER_CLIENT_REDIS_PY "" CACHE PATH
      "Directory holding the pinned redis-py package (scripts/install_test_redis_py.sh)")
    if (LAVIK_CLUSTER_CLIENT_REDIS_PY AND
        EXISTS "${LAVIK_CLUSTER_CLIENT_REDIS_PY}/redis/__init__.py")
      set(cluster_client_go_dir
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/cluster_client_go")
      set(cluster_client_go_bin
        "${CMAKE_CURRENT_BINARY_DIR}/cluster-client-go/cluster-client-go")
      add_custom_command(OUTPUT ${cluster_client_go_bin}
        COMMAND ${CMAKE_COMMAND} -E env CGO_ENABLED=0
          ${LAVIK_GO_COMMAND} build -mod=readonly
          -o ${cluster_client_go_bin} .
        WORKING_DIRECTORY ${cluster_client_go_dir}
        DEPENDS ${LAVIK_GO_RUNNER} ${cluster_client_go_dir}/main.go
                ${cluster_client_go_dir}/go.mod
                ${cluster_client_go_dir}/go.sum
        VERBATIM)
      # ctest never builds; keep the driver in the default target set.
      add_custom_target(lavik_cluster_client_go ALL
        DEPENDS ${cluster_client_go_bin})
      set(import_client_go_bin "${CMAKE_CURRENT_BINARY_DIR}/import-client-go")
      add_custom_command(OUTPUT ${import_client_go_bin}
        COMMAND ${CMAKE_COMMAND} -E env CGO_ENABLED=0
          ${LAVIK_GO_COMMAND} build -mod=readonly
          -o ${import_client_go_bin} ./import-check
        WORKING_DIRECTORY ${cluster_client_go_dir}
        DEPENDS ${LAVIK_GO_RUNNER} ${cluster_client_go_dir}/import-check/main.go
                ${cluster_client_go_dir}/go.mod ${cluster_client_go_dir}/go.sum
        VERBATIM)
      add_custom_target(lavik_import_client_go ALL DEPENDS ${import_client_go_bin})
      set(sentinel_client_go_dir
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/sentinel_client_go")
      set(sentinel_client_go_bin "${CMAKE_CURRENT_BINARY_DIR}/sentinel-client-go")
      add_custom_command(OUTPUT ${sentinel_client_go_bin}
        COMMAND ${CMAKE_COMMAND} -E env CGO_ENABLED=0
          ${LAVIK_GO_COMMAND} build -mod=readonly -o ${sentinel_client_go_bin} .
        WORKING_DIRECTORY ${sentinel_client_go_dir}
        DEPENDS ${LAVIK_GO_RUNNER} ${sentinel_client_go_dir}/main.go ${sentinel_client_go_dir}/go.mod
                ${sentinel_client_go_dir}/go.sum
        VERBATIM)
      add_custom_target(lavik_sentinel_client_go ALL DEPENDS ${sentinel_client_go_bin})
      # Mapped routes exercise the same client contracts as direct routes;
      # handshake retains direct TCP/TLS listener and certificate coverage.
      foreach(mode mapped hostname plaintext handshake)
        add_test(NAME meta_integration.sentinel_tls_${mode}
          COMMAND ${CMAKE_COMMAND} -E env
            "LAVIK_SENTINEL_REDIS_PY=${LAVIK_CLUSTER_CLIENT_REDIS_PY}"
            ${LAVIK_PYTHON3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_sentinel_tls.py
            $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>
            ${sentinel_client_go_bin} ${mode})
        set_tests_properties(meta_integration.sentinel_tls_${mode} PROPERTIES
          LABELS "meta-integration;sentinel-client" TIMEOUT 480 RUN_SERIAL TRUE)
      endforeach()
      foreach(scenario meta data expiry controlled fault gap)
        add_test(NAME meta_integration.sentinel_ha_${scenario}
          COMMAND ${CMAKE_COMMAND} -E env
            "LAVIK_SENTINEL_REDIS_PY=${LAVIK_CLUSTER_CLIENT_REDIS_PY}"
            ${LAVIK_PYTHON3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_sentinel_ha.py
            $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-ctl>
            ${sentinel_client_go_bin} ${scenario})
        set_tests_properties(meta_integration.sentinel_ha_${scenario} PROPERTIES
          LABELS "meta-integration;sentinel-client" TIMEOUT 300 RUN_SERIAL TRUE)
      endforeach()
      set(cluster_client_workdir
        "${CMAKE_CURRENT_BINARY_DIR}/meta-integration/cluster-client")
      file(MAKE_DIRECTORY "${cluster_client_workdir}")
      add_test(
        NAME meta_integration.gate_cluster_client
        COMMAND ${CMAKE_COMMAND} -E env
                "PYTHONPYCACHEPREFIX=${cluster_client_workdir}/pycache"
                "LAVIK_CLUSTER_CLIENT_REDIS_PY=${LAVIK_CLUSTER_CLIENT_REDIS_PY}"
                ${LAVIK_PYTHON3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/meta_integration/gate_cluster_client.py
                $<TARGET_FILE:lavik-meta>
                $<TARGET_FILE:lavik>
                $<TARGET_FILE:lavik-ctl>
                ${cluster_client_go_bin}
      )
      set_tests_properties(meta_integration.gate_cluster_client PROPERTIES
        LABELS "meta-integration;cluster-client"
        TIMEOUT 600
        RUN_SERIAL TRUE
      )
    else()
      message(STATUS
        "LAVIK_CLUSTER_CLIENT_REDIS_PY not set; cluster client matrix disabled")
    endif()
  else()
    message(STATUS "python3 not found; meta integration tests are disabled")
  endif()

  add_executable(lavik_cluster_fault
    tests/cluster/fault_harness_main.cpp
  )
  target_link_libraries(lavik_cluster_fault PRIVATE
    lavik_cluster_fault_harness
  )
  add_test(
    NAME cluster_soak_reference_model
    COMMAND lavik_cluster_fault --soak-seconds 1 --seed 1
  )
  set_tests_properties(cluster_soak_reference_model PROPERTIES
    LABELS cluster-soak
    TIMEOUT 15)

  if (UNIX)
    add_test(
      NAME cluster_hardware_safety_gate
      COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/cluster/hardware_gate.sh
    )
    set_tests_properties(cluster_hardware_safety_gate PROPERTIES
      LABELS cluster-hardware
      SKIP_RETURN_CODE 77
      TIMEOUT 15)
  endif()

  if (UNIX)
    add_executable(lavik_process_support_tests
      tests/support/process_test.cpp
    )
    target_link_libraries(lavik_process_support_tests PRIVATE
      lavik_test_support
      GTest::gtest_main
    )
    gtest_discover_tests(lavik_process_support_tests
      TEST_PREFIX cluster_integration.
      PROPERTIES
        LABELS cluster-integration
        TIMEOUT 15
    )

    add_executable(lavik_cluster_population_integration_test
      tests/cluster/population_integration_test.cpp
    )
    target_link_libraries(lavik_cluster_population_integration_test PRIVATE
      lavik_test_support
      GTest::gtest
    )
    add_test(
      NAME cluster_integration.population_fail_closed
      COMMAND lavik_cluster_population_integration_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(cluster_integration.population_fail_closed PROPERTIES
      LABELS cluster-integration
      TIMEOUT 30
      RUN_SERIAL TRUE
    )

    add_executable(lavik_cluster_replication_manager_integration_test
      tests/cluster/replication_manager_integration_test.cpp
    )
    target_link_libraries(lavik_cluster_replication_manager_integration_test PRIVATE
      lavik::module
      lavik_test_support
      GTest::gtest_main
    )
    target_compile_definitions(
      lavik_cluster_replication_manager_integration_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
    )
    add_test(
      NAME cluster_integration.replication_manager_control_api
      COMMAND lavik_cluster_replication_manager_integration_test
    )
    # Allow repeated server recovery across the full suite on Debug CI runners.
    # Individual operation waits remain bounded inside each test.
    set_tests_properties(
      cluster_integration.replication_manager_control_api PROPERTIES
      LABELS cluster-integration
      TIMEOUT 180
      RUN_SERIAL TRUE
    )

    add_executable(lavik_cluster_serving_generation_integration_test
      tests/cluster/serving_generation_integration_test.cpp
    )
    target_link_libraries(lavik_cluster_serving_generation_integration_test PRIVATE
      lavik_test_support
      GTest::gtest
    )
    target_compile_definitions(lavik_cluster_serving_generation_integration_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults})
    add_dependencies(lavik_cluster_serving_generation_integration_test lavik)
    find_program(LAVIK_REDIS_SERVER_EXECUTABLE NAMES redis-server)
    if (LAVIK_REDIS_SERVER_EXECUTABLE)
      add_test(
        NAME cluster_integration.serving_generation_fence
        COMMAND lavik_cluster_serving_generation_integration_test
                $<TARGET_FILE:lavik> ${LAVIK_REDIS_SERVER_EXECUTABLE}
      )
      set_tests_properties(cluster_integration.serving_generation_fence PROPERTIES
        LABELS cluster-integration
        TIMEOUT 45
        RUN_SERIAL TRUE
      )
    endif()
  endif()

  add_executable(lavik_tx_cleaner_pipeline_tests tests/tx_cleaner_pipeline_test.cpp)
  target_link_libraries(lavik_tx_cleaner_pipeline_tests PRIVATE lavik::module GTest::gtest_main)
  add_test(NAME lavik_tx_cleaner_pipeline COMMAND lavik_tx_cleaner_pipeline_tests)
  set_tests_properties(lavik_tx_cleaner_pipeline PROPERTIES TIMEOUT 60)

  add_executable(lavik_stream_records_test tests/stream_records_test.cpp)
  target_link_libraries(lavik_stream_records_test PRIVATE lavik::module GTest::gtest_main)
  add_test(NAME lavik_stream_records COMMAND lavik_stream_records_test)

  add_executable(lavik_meta_connector_tests tests/meta_connector_test.cpp)
  target_link_libraries(lavik_meta_connector_tests PRIVATE lavik::module GTest::gtest_main)
  add_test(NAME meta_connector COMMAND lavik_meta_connector_tests)
  set_tests_properties(meta_connector PROPERTIES TIMEOUT 90 RUN_SERIAL TRUE)

  # The range allocator has no runtime/storage dependencies. Keep its tests
  # usable without initializing workers, io_uring, or the DMA environment.
  add_executable(lavik_tlsf_range_allocator_tests tests/tlsf_range_allocator_test.cpp)
  target_include_directories(lavik_tlsf_range_allocator_tests PRIVATE
    include "${LAVIK_BYCORF_SOURCE_DIR}/include")
  target_link_libraries(lavik_tlsf_range_allocator_tests PRIVATE GTest::gtest_main)
  gtest_discover_tests(lavik_tlsf_range_allocator_tests
    PROPERTIES LABELS allocator TIMEOUT 30)

  if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(lavik_tlsf_range_allocator_tests PRIVATE
      -Wall -Wextra -Wpedantic)
    if (LAVIK_ENABLE_WERROR)
      target_compile_options(lavik_tlsf_range_allocator_tests PRIVATE -Werror)
    endif()
  endif()

  add_executable(lavik_embedded_test tests/embedded_db_test.cpp)
  target_link_libraries(lavik_embedded_test PRIVATE lavik::embedded GTest::gtest_main)
  add_test(NAME lavik_embedded_lifecycle COMMAND lavik_embedded_test)
  set_tests_properties(lavik_embedded_lifecycle PROPERTIES TIMEOUT 90)

  add_executable(lavik_unit_tests
    tests/buffer_pool_test.cpp
    tests/latency_trace_test.cpp
    tests/storage_write_buffer_test.cpp
    tests/redis_export_buffer_test.cpp
    tests/client_retirement_test.cpp
    tests/compact_hash_reply_test.cpp
    tests/cluster_authority_test.cpp
    tests/cluster_command_test.cpp
    tests/cluster_topology_test.cpp
    tests/config_test.cpp
    tests/device_writes_test.cpp
    tests/control_protocol_test.cpp
    tests/control_transport_test.cpp
    tests/data_bootstrap_test.cpp
    tests/cross_core_active_sender_test.cpp
    tests/cross_worker_mutex_test.cpp
    tests/data_file_lock_test.cpp
    tests/device_affinity_test.cpp
    tests/foreign_executor_test.cpp
    tests/grouped/hash_test.cpp
    tests/grouped/lock_test.cpp
    tests/packed_list_read_test.cpp
    tests/grouped/commit_decision_test.cpp
    tests/grouped/collection_test.cpp
    tests/grouped/list_directory_test.cpp
    tests/grouped/sorted_rewrite_test.cpp
    tests/ordered_compact_codec_test.cpp
    tests/collection_compact_stream_test.cpp
    tests/grouped/ordered_object_test.cpp
    tests/record_payload_cursor_test.cpp
    tests/grouped/object_index_test.cpp
    tests/containers/persistent_containers_test.cpp
    tests/containers/cow_array_test.cpp
    tests/local_shared_ptr_test.cpp
    tests/logging_test.cpp
    tests/lua_eval_test.cpp
    tests/memory_test.cpp
    tests/metrics_snapshot_test.cpp
    tests/meta_control_test.cpp
    tests/meta_client_test.cpp
    tests/node_control_test.cpp
    tests/resp_test.cpp
    tests/scan_hash_map_test.cpp
    tests/source_authorization_test.cpp
    tests/command_table_test.cpp
    tests/random_sample_test.cpp
    tests/rdb_test.cpp
    tests/rdb_collection_test.cpp
    tests/record_location_test.cpp
    tests/load_value_awaitable_test.cpp
    tests/indirect_key_refs_test.cpp
    tests/remote_get_awaitable_test.cpp
    tests/read_flight_test.cpp
    tests/request_gate_test.cpp
    tests/replication_command_test.cpp
    tests/replication_group_test.cpp
    tests/replication_history_test.cpp
    tests/native_replay_test.cpp
    tests/native_reparent_test.cpp
    tests/replication_observability_test.cpp
    tests/replica_applied_frontier_test.cpp
    tests/full_sync_handoff_test.cpp
    tests/full_sync_stall_test.cpp
    tests/peer_silence_test.cpp
    tests/ring_buffer_test.cpp
    tests/tx_block_leases_test.cpp
    tests/tx_lock_test.cpp
    tests/storage_format_test.cpp
    tests/storage_capacity_test.cpp
    tests/tcp_nodelay_accept_test.cpp
    tests/worker_placement_test.cpp
  )
  if(LAVIK_KERNEL_BYPASS)
    add_executable(lavik_dpdk_control_check tests/dpdk_control_check.cpp)
    target_link_libraries(lavik_dpdk_control_check PRIVATE bycorf::core)
    add_test(NAME lavik_dpdk_control
      COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/dpdk_control_smoke.py
        $<TARGET_FILE:lavik_dpdk_control_check>)
    # The smoke owns a fixed TAP and ports; never overlap other CTest jobs.
    set_tests_properties(lavik_dpdk_control PROPERTIES
      LABELS dpdk SKIP_RETURN_CODE 77 TIMEOUT 120 RUN_SERIAL TRUE)
  endif()
  target_link_libraries(lavik_unit_tests
    PRIVATE lavik::module lavik_test_support GTest::gtest_main
  )
  target_include_directories(lavik_unit_tests PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src/redis
    ${CMAKE_CURRENT_SOURCE_DIR}/src/replication
  )
  gtest_discover_tests(lavik_unit_tests)
  # Apply resource-sensitive test properties after discovery. Large codec
  # cases retain roughly 2 GiB; memlock cases need isolation from other rings.
  # Other tests can still run in parallel.
  file(GENERATE
    OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/lavik_large_codec_properties.cmake"
    CONTENT [[
foreach(test_name IN LISTS lavik_unit_tests_TESTS)
  if(test_name MATCHES "[.]Large.*RoundTripsBeyondRecordLimit$")
    set_tests_properties("${test_name}" PROPERTIES
      LABELS large-codec RUN_SERIAL TRUE TIMEOUT 300)
  elseif(test_name MATCHES "^BufferPoolMemlockTest[.]")
    # io_uring lock accounting can be shared by processes with the same uid.
    # Do not let another test's registered pool consume these small limits.
    set_tests_properties("${test_name}" PROPERTIES
      LABELS memlock RUN_SERIAL TRUE TIMEOUT 30)
  endif()
endforeach()
]])
  set_property(DIRECTORY APPEND PROPERTY TEST_INCLUDE_FILES
    "${CMAKE_CURRENT_BINARY_DIR}/lavik_large_codec_properties.cmake")

  add_test(
    NAME lavik_cli.cluster_control_surface
    COMMAND ${CMAKE_COMMAND}
            -DLAVIK_EXECUTABLE=$<TARGET_FILE:lavik>
            -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_cluster_cli.cmake
  )

  if (UNIX)
    add_test(NAME lavik_fullsync_first_copy_e2e
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/fullsync_first_copy_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_fullsync_first_copy_e2e PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME lavik_fullsync_cut_e2e
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/fullsync_cut_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_fullsync_cut_e2e PROPERTIES
      TIMEOUT 600 RUN_SERIAL TRUE SKIP_RETURN_CODE 77)
    add_test(NAME lavik_fullsync_hot_key_e2e
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/fullsync_hot_key_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_fullsync_hot_key_e2e PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    add_test(NAME lavik_native_ack_e2e
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/native_ack_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_native_ack_e2e PROPERTIES TIMEOUT 120 RUN_SERIAL TRUE)
    add_test(NAME lavik_native_transaction_cut_e2e
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/native_transaction_cut_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_native_transaction_cut_e2e PROPERTIES TIMEOUT 120 RUN_SERIAL TRUE)
    find_program(LAVIK_REDIS_SERVER_EXECUTABLE redis-server)
    find_program(LAVIK_REDIS_CLI_EXECUTABLE redis-cli)
    # Lavik's io_uring runtime is Linux-only, and this test provisions its
    # backing files with the Linux fallocate utility.
    if (LAVIK_REDIS_CLI_EXECUTABLE AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
      add_test(NAME lavik_native_replicaof_e2e
        COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/native_replicaof_e2e.sh
                $<TARGET_FILE:lavik> ${LAVIK_REDIS_CLI_EXECUTABLE})
      set_tests_properties(lavik_native_replicaof_e2e
        PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    endif()
    if (CMAKE_BUILD_TYPE STREQUAL "Debug" OR LAVIK_ENABLE_TEST_FAULTS)
      add_test(NAME lavik_native_peer_silence_e2e
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/native_peer_silence_e2e.py
                $<TARGET_FILE:lavik>)
      set_tests_properties(lavik_native_peer_silence_e2e
        PROPERTIES TIMEOUT 120 RUN_SERIAL TRUE)
      add_test(NAME lavik_rdb_backup_shutdown_e2e
        COMMAND ${Python3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/rdb_backup_shutdown_e2e.py
                $<TARGET_FILE:lavik>)
      set_tests_properties(lavik_rdb_backup_shutdown_e2e PROPERTIES TIMEOUT 120)
      add_test(NAME lavik_replication_observability_e2e
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/replication_observability_e2e.py
                $<TARGET_FILE:lavik>)
      set_tests_properties(lavik_replication_observability_e2e
        PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
      add_test(NAME lavik_replication_gate_order_e2e
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/replication_gate_order_e2e.py
                $<TARGET_FILE:lavik>)
      set_tests_properties(lavik_replication_gate_order_e2e
        PROPERTIES TIMEOUT 120 RUN_SERIAL TRUE)
    endif()
    if (LAVIK_REDIS_SERVER_EXECUTABLE AND LAVIK_REDIS_CLI_EXECUTABLE)
      set(LAVIK_FOLLOWER_META_ARGS
        $<TARGET_FILE:lavik-meta> $<TARGET_FILE:lavik-ctl>)
      add_test(NAME lavik_redis_follower
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_follower_smoke.py
                $<TARGET_FILE:lavik> ${LAVIK_REDIS_SERVER_EXECUTABLE} ${LAVIK_FOLLOWER_META_ARGS})
      set_tests_properties(lavik_redis_follower PROPERTIES
        TIMEOUT 240 RUN_SERIAL TRUE
        ENVIRONMENT "LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}")
      add_test(NAME lavik_replica_expiry_e2e
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/replica_expiry_e2e.py
                $<TARGET_FILE:lavik> ${LAVIK_REDIS_SERVER_EXECUTABLE}
                $<${lavik_data_test_faults}:--faults>)
      set_tests_properties(lavik_replica_expiry_e2e
        PROPERTIES TIMEOUT 240 RUN_SERIAL TRUE)
      find_program(LAVIK_REDIS_SHAKE_EXECUTABLE redis-shake)
      if (LAVIK_REDIS_SHAKE_EXECUTABLE)
        foreach(export_mode standalone single cluster)
          add_test(NAME lavik_redis_export_shake_${export_mode}
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_export_shake_e2e.py
                    $<TARGET_FILE:lavik> ${LAVIK_REDIS_SERVER_EXECUTABLE}
                    ${LAVIK_REDIS_SHAKE_EXECUTABLE} $<TARGET_FILE:lavik-meta>
                    $<TARGET_FILE:lavik-ctl> ${export_mode})
          set_tests_properties(lavik_redis_export_shake_${export_mode}
            PROPERTIES TIMEOUT 240 RUN_SERIAL TRUE
            ENVIRONMENT "PYTHONPATH=${LAVIK_CLUSTER_CLIENT_REDIS_PY}")
        endforeach()
        if (CMAKE_BUILD_TYPE STREQUAL "Debug" OR LAVIK_ENABLE_TEST_FAULTS)
          foreach(export_mode single cluster)
            add_test(NAME lavik_redis_export_ha_${export_mode}
              COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_export_ha_e2e.py
                      $<TARGET_FILE:lavik> $<TARGET_FILE:lavik-meta>
                      $<TARGET_FILE:lavik-ctl> ${LAVIK_REDIS_SERVER_EXECUTABLE}
                      ${LAVIK_REDIS_SHAKE_EXECUTABLE} ${export_mode})
            set_tests_properties(lavik_redis_export_ha_${export_mode}
              PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE
              ENVIRONMENT "PYTHONPATH=${LAVIK_CLUSTER_CLIENT_REDIS_PY}")
          endforeach()
        endif()
        add_test(NAME lavik_redis_export_protocol
          COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_export_protocol_e2e.py
                  $<TARGET_FILE:lavik>)
        set_tests_properties(lavik_redis_export_protocol
          PROPERTIES TIMEOUT 90 RUN_SERIAL TRUE
          ENVIRONMENT "PYTHONPATH=${LAVIK_CLUSTER_CLIENT_REDIS_PY}")
        add_test(NAME lavik_redis_scan_reader_e2e
          COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_scan_reader_e2e.py
                  $<TARGET_FILE:lavik> ${LAVIK_REDIS_SERVER_EXECUTABLE}
                  ${LAVIK_REDIS_SHAKE_EXECUTABLE} $<TARGET_FILE:lavik-meta>
                  $<TARGET_FILE:lavik-ctl>)
        set_tests_properties(lavik_redis_scan_reader_e2e
          PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
        if (TARGET lavik_import_client_go)
          set(import_cases single-single single-cluster cluster-single cluster-cluster type-commands)
          set(import_fault_cases)
          if (CMAKE_BUILD_TYPE STREQUAL "Debug" OR LAVIK_ENABLE_TEST_FAULTS
              OR "Debug" IN_LIST CMAKE_CONFIGURATION_TYPES)
            foreach(import_mode single cluster)
              foreach(import_phase full incremental)
                foreach(import_fault tool connection failover)
                  list(APPEND import_fault_cases "${import_mode}-${import_phase}-${import_fault}")
                endforeach()
              endforeach()
            endforeach()
          endif()
          foreach(import_case IN LISTS import_cases import_fault_cases)
            set(import_test_configurations)
            # Debug supplies fault injection in multi-config builds even when
            # the explicit option is off; other configurations cannot run it.
            if (CMAKE_CONFIGURATION_TYPES AND NOT LAVIK_ENABLE_TEST_FAULTS
                AND import_case IN_LIST import_fault_cases)
              set(import_test_configurations CONFIGURATIONS Debug)
            endif()
            add_test(NAME lavik_redis_sync_reader_${import_case}
              COMMAND ${CMAKE_COMMAND} -E env
                "PYTHONPATH=${LAVIK_CLUSTER_CLIENT_REDIS_PY}"
                "LAVIK_IMPORT_GO_CLIENT=${import_client_go_bin}"
                LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
                ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_sync_reader_e2e.py
                $<TARGET_FILE:lavik> ${LAVIK_REDIS_SERVER_EXECUTABLE}
                ${LAVIK_REDIS_SHAKE_EXECUTABLE} $<TARGET_FILE:lavik-meta>
                $<TARGET_FILE:lavik-ctl> ${LAVIK_REDIS_CLI_EXECUTABLE} ${import_case}
              ${import_test_configurations})
            set_tests_properties(lavik_redis_sync_reader_${import_case}
              PROPERTIES TIMEOUT 240 RUN_SERIAL TRUE LABELS "meta-integration;redis-import")
          endforeach()
        endif()
      endif()
      add_test(
        NAME lavik_redis_cluster_psync_e2e
        COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_cluster_psync_e2e.sh
                $<TARGET_FILE:lavik>
                ${LAVIK_REDIS_SERVER_EXECUTABLE}
                ${LAVIK_REDIS_CLI_EXECUTABLE}
      )
      set_tests_properties(lavik_redis_cluster_psync_e2e
        PROPERTIES TIMEOUT 120)
      add_test(
        NAME lavik_redis_export_e2e
        COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_export_e2e.sh
                $<TARGET_FILE:lavik>
                ${LAVIK_REDIS_SERVER_EXECUTABLE}
                ${LAVIK_REDIS_CLI_EXECUTABLE}
      )
      set_tests_properties(lavik_redis_export_e2e
        PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
      if (CMAKE_BUILD_TYPE STREQUAL "Debug" OR LAVIK_ENABLE_TEST_FAULTS)
        add_test(
          NAME lavik_redis_export_restart_e2e
          COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_export_e2e.sh
                  $<TARGET_FILE:lavik>
                  ${LAVIK_REDIS_SERVER_EXECUTABLE}
                  ${LAVIK_REDIS_CLI_EXECUTABLE}
                  crash
        )
        set_tests_properties(lavik_redis_export_restart_e2e
          PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
        add_test(
          NAME lavik_redis_export_disk_full_e2e
          COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_export_e2e.sh
                  $<TARGET_FILE:lavik>
                  ${LAVIK_REDIS_SERVER_EXECUTABLE}
                  ${LAVIK_REDIS_CLI_EXECUTABLE}
                  full
        )
        set_tests_properties(lavik_redis_export_disk_full_e2e
          PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
        add_test(NAME lavik_redis_export_device_full_e2e
          COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_export_e2e.sh
                  $<TARGET_FILE:lavik> ${LAVIK_REDIS_SERVER_EXECUTABLE}
                  ${LAVIK_REDIS_CLI_EXECUTABLE} device)
        set_tests_properties(lavik_redis_export_device_full_e2e
          PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
      endif()
      add_test(
        NAME lavik_rdb_backup_e2e
        COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/rdb_backup_e2e.sh
                $<TARGET_FILE:lavik>
                ${LAVIK_REDIS_CLI_EXECUTABLE}
      )
      set_tests_properties(lavik_rdb_backup_e2e PROPERTIES
        TIMEOUT 180
        RUN_SERIAL TRUE)
    endif()

    execute_process(
      COMMAND ${Python3_EXECUTABLE} -c
              "import redis; assert redis.__version__ == '8.1.0'"
      RESULT_VARIABLE LAVIK_REDIS_PY_8_1_AVAILABLE
      OUTPUT_QUIET
      ERROR_QUIET)
    if (LAVIK_REDIS_PY_8_1_AVAILABLE EQUAL 0)
      add_test(
        NAME lavik_redis_py_bgsave_e2e
        COMMAND ${Python3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/redis_py_bgsave_e2e.py
                $<TARGET_FILE:lavik>)
      set_tests_properties(lavik_redis_py_bgsave_e2e PROPERTIES
        TIMEOUT 60
        RUN_SERIAL TRUE)
    endif()

    add_executable(lavik_replication_log_e2e_test
      tests/replication_log_e2e_test.cpp
    )
    target_link_libraries(lavik_replication_log_e2e_test
      PRIVATE lavik::module
    )
    add_test(
      NAME lavik_replication_log_e2e
      COMMAND lavik_replication_log_e2e_test
    )
    set_tests_properties(lavik_replication_log_e2e PROPERTIES TIMEOUT 120)

    add_executable(lavik_replica_abort_reclaim_e2e_test
      tests/replica_abort_reclaim_e2e_test.cpp
    )
    target_link_libraries(lavik_replica_abort_reclaim_e2e_test
      PRIVATE lavik::module
    )
    add_test(
      NAME lavik_replica_abort_reclaim_e2e
      COMMAND lavik_replica_abort_reclaim_e2e_test
    )
    set_tests_properties(lavik_replica_abort_reclaim_e2e PROPERTIES
      TIMEOUT 180)
    add_test(NAME lavik_replica_abort_small_stack
      COMMAND lavik_replica_abort_reclaim_e2e_test --small-stack-abort)
    set_tests_properties(lavik_replica_abort_small_stack PROPERTIES TIMEOUT 60)

    add_executable(lavik_pubsub_e2e_test
      tests/pubsub_e2e_test.cpp
    )
    add_test(
      NAME lavik_pubsub_e2e
      COMMAND lavik_pubsub_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_pubsub_e2e PROPERTIES
      TIMEOUT 120
      RUN_SERIAL TRUE)

    add_executable(lavik_flushdb_reclaim_e2e_test
      tests/flushdb_reclaim_e2e_test.cpp
    )
    target_link_libraries(lavik_flushdb_reclaim_e2e_test
      PRIVATE lavik::module
    )
    add_test(
      NAME lavik_flushdb_reclaim_e2e
      COMMAND lavik_flushdb_reclaim_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_flushdb_reclaim_e2e PROPERTIES TIMEOUT 600)
    add_test(
      NAME lavik_paused_defrag_full_e2e
      COMMAND lavik_flushdb_reclaim_e2e_test $<TARGET_FILE:lavik>
              --paused-defrag-only
    )
    set_tests_properties(lavik_paused_defrag_full_e2e PROPERTIES TIMEOUT 120)
    add_test(
      NAME lavik_full_device_restart_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/full_device_restart_e2e.py
              $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_full_device_restart_e2e PROPERTIES TIMEOUT 600)
    add_test(
      NAME lavik_legacy_header_recovery_e2e
      COMMAND lavik_flushdb_reclaim_e2e_test $<TARGET_FILE:lavik>
              --legacy-header-only
    )
    set_tests_properties(lavik_legacy_header_recovery_e2e PROPERTIES TIMEOUT 60)
    add_test(
      NAME lavik_full_device_commit_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/full_device_commit_e2e.py
              $<TARGET_FILE:lavik>
              $<IF:${lavik_data_test_faults},--faults,--no-faults>
    )
    set_tests_properties(lavik_full_device_commit_e2e PROPERTIES TIMEOUT 600)

    add_executable(lavik_tomb_raider_e2e_test
      tests/tomb_raider_e2e_test.cpp
    )
    target_link_libraries(lavik_tomb_raider_e2e_test
      PRIVATE lavik::module
    )
    add_test(
      NAME lavik_tomb_raider_e2e
      COMMAND lavik_tomb_raider_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_tomb_raider_e2e PROPERTIES TIMEOUT 600)
    add_test(
      NAME lavik_tomb_raider_controller
      COMMAND lavik_tomb_raider_e2e_test $<TARGET_FILE:lavik>
              --controller-only
    )
    set_tests_properties(lavik_tomb_raider_controller PROPERTIES TIMEOUT 120)
    if (CMAKE_BUILD_TYPE STREQUAL "Debug" OR LAVIK_ENABLE_TEST_FAULTS)
      add_test(
        NAME lavik_tomb_raider_multiworker
        COMMAND lavik_tomb_raider_e2e_test $<TARGET_FILE:lavik>
                --multiworker-only
      )
      set_tests_properties(lavik_tomb_raider_multiworker PROPERTIES TIMEOUT 120)
    endif()

    add_test(
      NAME lavik_tomb_raider_memory_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/tomb_raider_memory_e2e.py
              $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_tomb_raider_memory_e2e PROPERTIES TIMEOUT 600)

    add_executable(lavik_multikey_e2e_test
      tests/multikey_e2e_test.cpp
    )
    target_compile_definitions(lavik_multikey_e2e_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults})
    add_test(
      NAME lavik_multikey_e2e
      COMMAND lavik_multikey_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_multikey_e2e PROPERTIES TIMEOUT 300)

    add_executable(lavik_multi_exec_e2e_test
      tests/multi_exec_e2e_test.cpp
    )
    add_test(
      NAME lavik_multi_exec_e2e
      COMMAND lavik_multi_exec_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_multi_exec_e2e PROPERTIES TIMEOUT 180)

    add_executable(lavik_atomicity_stress_e2e_test
      tests/atomicity_stress_e2e_test.cpp
    )
    add_test(
      NAME lavik_atomicity_stress_e2e
      COMMAND lavik_atomicity_stress_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_atomicity_stress_e2e PROPERTIES TIMEOUT 150)

    add_executable(lavik_ttl_e2e_test
      tests/ttl_e2e_test.cpp
    )
    target_link_libraries(lavik_ttl_e2e_test
      PRIVATE lavik::module
    )
    add_test(
      NAME lavik_ttl_e2e
      COMMAND lavik_ttl_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_ttl_e2e PROPERTIES TIMEOUT 90)

    add_executable(lavik_metrics_e2e_test
      tests/metrics_e2e_test.cpp
    )
    target_link_libraries(lavik_metrics_e2e_test PRIVATE GTest::gtest)
    target_compile_definitions(lavik_metrics_e2e_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults})
    add_test(
      NAME lavik_metrics_e2e
      COMMAND lavik_metrics_e2e_test $<TARGET_FILE:lavik>
    )
    set(LAVIK_LATENCY_TEST_ARGS)
    if (CMAKE_BUILD_TYPE STREQUAL "Debug" OR LAVIK_ENABLE_TEST_FAULTS)
      list(APPEND LAVIK_LATENCY_TEST_ARGS --faults)
    endif()
    add_test(NAME lavik_latency_diagnostics_e2e
      COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/latency_diagnostics_e2e.py
        $<TARGET_FILE:lavik> ${LAVIK_LATENCY_TEST_ARGS})
    set_tests_properties(lavik_latency_diagnostics_e2e PROPERTIES TIMEOUT 60)
    # Cases start fresh servers; allow for startup variance on arm64 runners.
    set_tests_properties(lavik_metrics_e2e PROPERTIES TIMEOUT 240)

    add_executable(lavik_extent_recovery_e2e_test
      tests/extent_recovery_e2e_test.cpp
    )
    target_link_libraries(lavik_extent_recovery_e2e_test PRIVATE lavik::module)
    add_test(
      NAME lavik_extent_recovery_e2e
      COMMAND lavik_extent_recovery_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_extent_recovery_e2e PROPERTIES TIMEOUT 600)

    if (CMAKE_SYSTEM_NAME STREQUAL "Linux")
      add_test(NAME lavik_archive_retry_e2e
        COMMAND ${Python3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/object_store/retry_e2e.py
                $<TARGET_FILE:lavik>)
      set_tests_properties(lavik_archive_retry_e2e PROPERTIES TIMEOUT 180)
    endif()
    add_test(
      NAME lavik_remote_get_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/remote_get_e2e.py
              $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_remote_get_e2e PROPERTIES TIMEOUT 180)
    add_test(NAME lavik_data_file_lock_e2e
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/data_file_lock_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_data_file_lock_e2e PROPERTIES TIMEOUT 120)
    add_test(NAME lavik_recovery_damage_e2e
      COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/recovery_damage_e2e.py
        $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_recovery_damage_e2e PROPERTIES TIMEOUT 300)
    add_test(NAME lavik_string_pin_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/string_pin_e2e.py
              $<TARGET_FILE:lavik>
              $<${lavik_data_test_faults}:--faults>)
    set_tests_properties(lavik_string_pin_e2e PROPERTIES TIMEOUT 180)
    add_test(NAME lavik_read_flight_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/read_flight_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_read_flight_e2e PROPERTIES TIMEOUT 180)
    add_test(NAME lavik_local_read_flight_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/read_flight_e2e.py
              $<TARGET_FILE:lavik> --workers 1)
    set_tests_properties(lavik_local_read_flight_e2e PROPERTIES TIMEOUT 180)
    foreach(workers IN ITEMS 1 2)
      add_test(NAME lavik_mget_read_flight_e2e_${workers}
        COMMAND ${Python3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/tests/mget_read_flight_e2e.py
                $<TARGET_FILE:lavik> --workers ${workers})
      set_tests_properties(lavik_mget_read_flight_e2e_${workers}
        PROPERTIES TIMEOUT 180)
    endforeach()

    add_test(NAME lavik_full_device_delete_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/full_device_delete_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_full_device_delete_e2e PROPERTIES TIMEOUT 600)

    add_test(NAME lavik_full_device_long_keys_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/full_device_long_keys_e2e.py
              $<TARGET_FILE:lavik>
              $<IF:${lavik_data_test_faults},--faults,--no-faults>)
    set_tests_properties(lavik_full_device_long_keys_e2e
      PROPERTIES TIMEOUT 300)

    add_test(NAME lavik_full_device_small_values_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/full_device_small_values_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_full_device_small_values_e2e
      PROPERTIES TIMEOUT 600)

    add_test(
      NAME lavik_defrag_payload_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/defrag_payload_e2e.py
              $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_defrag_payload_e2e PROPERTIES TIMEOUT 240)

    add_test(
      NAME lavik_reply_fragments_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/reply_fragments_e2e.py
              $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_reply_fragments_e2e PROPERTIES TIMEOUT 120)

    add_test(
      NAME lavik_shutdown_deadline_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/shutdown_deadline_e2e.py
              $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_shutdown_deadline_e2e PROPERTIES TIMEOUT 300)

    add_test(
      NAME lavik_large_bulk_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/large_bulk_e2e.py
              $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_large_bulk_e2e PROPERTIES TIMEOUT 180)

    add_test(NAME lavik_delete_at_memory_limit_e2e
      COMMAND ${Python3_EXECUTABLE}
              ${CMAKE_CURRENT_SOURCE_DIR}/tests/delete_at_memory_limit_e2e.py
              $<TARGET_FILE:lavik>)
    set_tests_properties(lavik_delete_at_memory_limit_e2e
      PROPERTIES TIMEOUT 300)

    # Each case owns independent servers and scratch files. Register them
    # separately so new scenarios do not consume the retry matrix's timeout
    # and the CI planner can distribute them across isolated runners.
    foreach(retry_case natural shutdown injected superseded matrix dependent
                       overwritten joined)
      add_test(NAME lavik_tx_commit_retry_e2e.${retry_case}
        COMMAND ${Python3_EXECUTABLE}
          ${CMAKE_CURRENT_SOURCE_DIR}/tests/tx_commit_retry_e2e.py
          $<TARGET_FILE:lavik> --case ${retry_case})
      set_tests_properties(lavik_tx_commit_retry_e2e.${retry_case} PROPERTIES
        TIMEOUT 600 RUN_SERIAL TRUE SKIP_RETURN_CODE 77
        ENVIRONMENT "LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}")
    endforeach()

    add_executable(lavik_grouped_recovery_e2e_test
      tests/grouped/recovery_e2e_test.cpp
    )
    target_link_libraries(lavik_grouped_recovery_e2e_test
      PRIVATE lavik::module GTest::gtest
    )
    target_compile_definitions(lavik_grouped_recovery_e2e_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
    )
    add_test(
      NAME lavik_grouped_recovery_e2e
      COMMAND lavik_grouped_recovery_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_grouped_recovery_e2e PROPERTIES
      TIMEOUT 600 RUN_SERIAL TRUE
    )

    foreach(collection list zset)
      add_executable(lavik_${collection}_read_packed_e2e_test
        tests/grouped/${collection}_read_packed_e2e_test.cpp
      )
      target_link_libraries(lavik_${collection}_read_packed_e2e_test
        PRIVATE lavik::module GTest::gtest
      )
      target_compile_definitions(lavik_${collection}_read_packed_e2e_test PRIVATE
        LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
      )
      add_test(
        NAME lavik_${collection}_read_packed_e2e
        COMMAND lavik_${collection}_read_packed_e2e_test $<TARGET_FILE:lavik>
      )
      set_tests_properties(lavik_${collection}_read_packed_e2e PROPERTIES
        TIMEOUT 600 RUN_SERIAL TRUE
      )
    endforeach()

    add_executable(lavik_grouped_hash_write_e2e_test
      tests/grouped/hash_write_e2e_test.cpp
    )
    target_link_libraries(lavik_grouped_hash_write_e2e_test
      PRIVATE lavik::module GTest::gtest
    )
    target_compile_definitions(lavik_grouped_hash_write_e2e_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
    )
    # Keep new concurrency cases out of a growing aggregate restart budget.
    # Like the ordered suite, discover every case for isolated CI scheduling.
    gtest_discover_tests(lavik_grouped_hash_write_e2e_test
      TEST_PREFIX lavik_grouped_hash_write_e2e.
      EXTRA_ARGS $<TARGET_FILE:lavik>
      PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE
    )

    add_executable(lavik_compact_collection_write_e2e_test
      tests/compact_collection_write_e2e_test.cpp
    )
    target_link_libraries(lavik_compact_collection_write_e2e_test
      PRIVATE lavik::module GTest::gtest
    )
    target_compile_definitions(lavik_compact_collection_write_e2e_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
    )
    add_test(
      NAME lavik_compact_collection_write_e2e
      COMMAND lavik_compact_collection_write_e2e_test $<TARGET_FILE:lavik>
    )
    # The full write/recovery matrix can exceed ten minutes on ARM64 Debug
    # runners; allow more time for the complete suite.
    set_tests_properties(lavik_compact_collection_write_e2e PROPERTIES
      TIMEOUT 900 RUN_SERIAL TRUE
    )

    add_executable(lavik_adaptive_flush_e2e_test
      tests/adaptive_flush_e2e_test.cpp
    )
    target_link_libraries(lavik_adaptive_flush_e2e_test
      PRIVATE lavik::module GTest::gtest
    )
    target_compile_definitions(lavik_adaptive_flush_e2e_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
    )
    add_test(
      NAME lavik_adaptive_flush_e2e
      COMMAND lavik_adaptive_flush_e2e_test $<TARGET_FILE:lavik>
    )
    set_tests_properties(lavik_adaptive_flush_e2e PROPERTIES
      TIMEOUT 180 RUN_SERIAL TRUE
    )

    add_executable(lavik_grouped_ordered_write_e2e_test
      tests/grouped/stream_e2e_test.cpp
      tests/grouped/ordered_write_e2e_test.cpp
      tests/grouped/rdb_stream_e2e_test.cpp
      tests/grouped/zset_write_e2e_test.cpp
      tests/grouped/transfer_e2e_test.cpp
      tests/grouped/random_stream_e2e_test.cpp
    )
    target_link_libraries(lavik_grouped_ordered_write_e2e_test
      PRIVATE lavik::module GTest::gtest
    )
    target_compile_definitions(lavik_grouped_ordered_write_e2e_test PRIVATE
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
    )
    # Discover individual cases so CI can distribute repeated storage starts
    # and recoveries across its isolated runners. Each case retains a bounded
    # deadline and serial execution on its host; new cases enter CI without a
    # hand-maintained filter or sharing one growing aggregate timeout.
    gtest_discover_tests(lavik_grouped_ordered_write_e2e_test
      TEST_PREFIX lavik_grouped_ordered_write_e2e.
      EXTRA_ARGS $<TARGET_FILE:lavik>
      PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE
    )

    add_executable(lavik_list_e2e_test
      tests/list_e2e_test.cpp
    )
    target_link_libraries(lavik_list_e2e_test
      PRIVATE lavik::module GTest::gtest
    )
    target_compile_definitions(lavik_list_e2e_test PRIVATE
      LAVIK_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
      LAVIK_TEST_FAULTS_AVAILABLE=${lavik_data_test_faults}
    )
    add_test(
      NAME lavik_list_e2e
      COMMAND lavik_list_e2e_test $<TARGET_FILE:lavik>
              --gtest_filter=-LargeHashDurabilityE2eTest.*
    )
    add_test(
      NAME lavik_large_hash_durability_e2e
      COMMAND lavik_list_e2e_test $<TARGET_FILE:lavik>
              --gtest_filter=LargeHashDurabilityE2eTest.*
    )
    set_tests_properties(lavik_large_hash_durability_e2e PROPERTIES
      TIMEOUT 180 RUN_SERIAL TRUE)
    if (LAVIK_ASAN_BUILD)
      set_tests_properties(lavik_list_e2e PROPERTIES TIMEOUT 1800)
    else()
      set_tests_properties(lavik_list_e2e PROPERTIES TIMEOUT 1200)
    endif()

  endif()
endif()
