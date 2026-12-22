# Copyright (C) 2026 EloqData Inc.
# SPDX-License-Identifier: Apache-2.0

# Bycorf exports the DPDK archives under --whole-archive, followed by system
# libraries in dynamic mode. Replace only the release-owned system libraries.
# Adding archives at the end alone leaves the earlier shared objects in NEEDED.
function(lavik_link_static_bypass)
  get_target_property(libraries bycorf INTERFACE_LINK_LIBRARIES)
  set(CMAKE_FIND_LIBRARY_SUFFIXES ".a")
  set(archives)
  foreach(name IN ITEMS numa uuid mana mlx5 ibverbs nl-route-3 nl-3)
    find_library(LAVIK_${name}_ARCHIVE NAMES ${name} REQUIRED)
    list(APPEND archives "${LAVIK_${name}_ARCHIVE}")
    list(REMOVE_ITEM libraries "${name}" "-l${name}")
  endforeach()
  set_property(TARGET bycorf PROPERTY INTERFACE_LINK_LIBRARIES "${libraries}")

  # The PMDs enumerate devices via libibverbs. Keep both provider constructors
  # even when no driver-specific API references the registration object.
  target_link_options(bycorf INTERFACE
    "LINKER:--require-defined=verbs_provider_mana"
    "LINKER:--require-defined=verbs_provider_mlx5")
  # Providers and libibverbs can reference each other. Only extract referenced
  # members, leaving the other rdma-core providers out of the package.
  target_link_libraries(bycorf INTERFACE
    "-Wl,--start-group" ${archives} "-Wl,--end-group")
  set(LAVIK_BYPASS_ARCHIVES "${archives}" CACHE INTERNAL
      "Static system archives for release notices")
endfunction()
