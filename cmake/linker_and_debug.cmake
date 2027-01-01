# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# G07: Unified fast linker selection (lld / ld64.lld / mold / gold) and Linux
# Split-DWARF (-gsplit-dwarf -ggnu-pubnames + -Wl,--gdb-index) across root,
# thirdparty, BE, and Cloud targets.
#
# Inputs : OS_LINUX/OS_MACOSX, ARCH_ARM, COMPILER_CLANG/COMPILER_GCC,
#          CMAKE_BUILD_TYPE, DORIS_SANITIZER_BUILD, DORIS_DEV_DEBUG_INFO,
#          STRIP_DEBUG_INFO
# Outputs: CUSTUM_LINKER_COMMAND              Selected linker ("lld", "mold", "gold", or "ld")
#          ENABLE_SPLIT_DWARF                 ON when DWARF .dwo splitting is active
#          DORIS_SPLIT_DWARF_COMPILE_FLAGS    List of compile flags (-gsplit-dwarf [-ggnu-pubnames])
#          DORIS_SPLIT_DWARF_COMPILE_FLAGS_STR Space-joined compile flags
#          DORIS_SPLIT_DWARF_LINK_FLAGS       Linker flag (-Wl,--gdb-index when supported)

if (DORIS_LINKER_AND_DEBUG_INCLUDED)
    return()
endif()
set(DORIS_LINKER_AND_DEBUG_INCLUDED ON)

set(DORIS_LINKER "auto" CACHE STRING "Linker to use: auto, lld, mold, gold, or ld")
option(USE_MACOSX_LLD "Use ld64.lld on macOS when available (Clang >= 19)" ON)

function(_doris_build_linker_probe_args out_var)
    set(_args "")
    if (CMAKE_C_COMPILER_TARGET)
        list(APPEND _args "--target=${CMAKE_C_COMPILER_TARGET}")
    endif()
    if (CMAKE_SYSROOT)
        list(APPEND _args "--sysroot=${CMAKE_SYSROOT}")
    endif()
    if (DORIS_CROSS_DRIVER_FLAGS)
        list(APPEND _args ${DORIS_CROSS_DRIVER_FLAGS})
    elseif (_doris_darwin_b_flag)
        list(APPEND _args "${_doris_darwin_b_flag}")
    endif()
    if (CMAKE_EXE_LINKER_FLAGS)
        separate_arguments(_exe_ld_args NATIVE_COMMAND "${CMAKE_EXE_LINKER_FLAGS}")
        list(APPEND _args ${_exe_ld_args})
    endif()
    set(${out_var} "${_args}" PARENT_SCOPE)
endfunction()

function(_doris_try_select_linker linker_cmd linker_pattern)
    if (NOT "${CUSTUM_LINKER_COMMAND}" STREQUAL "ld")
        return()
    endif()
    _doris_build_linker_probe_args(_probe_args)
    execute_process(
        COMMAND "${CMAKE_C_COMPILER}" ${_probe_args} "-fuse-ld=${linker_cmd}" "-Wl,--version"
        OUTPUT_VARIABLE _ld_ver_out
        ERROR_VARIABLE _ld_ver_err
        RESULT_VARIABLE _ld_ver_rc)
    if (_ld_ver_rc EQUAL 0 AND "${_ld_ver_out}${_ld_ver_err}" MATCHES "${linker_pattern}")
        message(STATUS "Linker ${linker_cmd} is available, switching linker to ${linker_cmd}")
        set(CUSTUM_LINKER_COMMAND "${linker_cmd}" PARENT_SCOPE)
    endif()
endfunction()

set(CUSTUM_LINKER_COMMAND "ld")
set(_doris_linker_preconfigured FALSE)
if (CMAKE_EXE_LINKER_FLAGS MATCHES "-fuse-ld=([^ \t]+)")
    set(CUSTUM_LINKER_COMMAND "${CMAKE_MATCH_1}")
    set(_doris_linker_preconfigured TRUE)
    message(STATUS "Using toolchain-configured linker: ${CUSTUM_LINKER_COMMAND}")
else()
    set(_requested_linker "${DORIS_LINKER}")
    if (DEFINED ENV{DORIS_LINKER} AND NOT "$ENV{DORIS_LINKER}" STREQUAL "" AND "${_requested_linker}" STREQUAL "auto")
        set(_requested_linker "$ENV{DORIS_LINKER}")
    endif()
    string(TOLOWER "${_requested_linker}" _requested_linker)

    if ("${_requested_linker}" STREQUAL "ld")
        set(CUSTUM_LINKER_COMMAND "ld")
    elseif ("${_requested_linker}" STREQUAL "lld")
        _doris_try_select_linker("lld" "LLD")
        if ("${CUSTUM_LINKER_COMMAND}" STREQUAL "ld")
            message(FATAL_ERROR "DORIS_LINKER=lld requested, but -fuse-ld=lld probe failed")
        endif()
    elseif ("${_requested_linker}" STREQUAL "mold")
        _doris_try_select_linker("mold" "mold")
        if ("${CUSTUM_LINKER_COMMAND}" STREQUAL "ld")
            message(FATAL_ERROR "DORIS_LINKER=mold requested, but -fuse-ld=mold probe failed")
        endif()
    elseif ("${_requested_linker}" STREQUAL "gold")
        _doris_try_select_linker("gold" "GNU gold")
        if ("${CUSTUM_LINKER_COMMAND}" STREQUAL "ld")
            message(FATAL_ERROR "DORIS_LINKER=gold requested, but -fuse-ld=gold probe failed")
        endif()
    elseif ("${_requested_linker}" STREQUAL "auto")
        if (NOT OS_MACOSX)
            # Prefer LLVM lld first for ClickHouse parity, cross-platform
            # determinism, and ThinLTO compatibility; fall back to mold -> gold.
            _doris_try_select_linker("lld" "LLD")
            _doris_try_select_linker("mold" "mold")
            _doris_try_select_linker("gold" "GNU gold")
        elseif (USE_MACOSX_LLD AND COMPILER_CLANG AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL "19")
            _doris_try_select_linker("lld" "LLD")
        endif()
    else()
        message(FATAL_ERROR "Unknown DORIS_LINKER='${DORIS_LINKER}' (supported: auto, lld, mold, gold, ld)")
    endif()
    unset(_requested_linker)
endif()

if (NOT "${CUSTUM_LINKER_COMMAND}" STREQUAL "ld" AND NOT _doris_linker_preconfigured)
    string(APPEND CMAKE_EXE_LINKER_FLAGS " -fuse-ld=${CUSTUM_LINKER_COMMAND}")
    string(APPEND CMAKE_SHARED_LINKER_FLAGS " -fuse-ld=${CUSTUM_LINKER_COMMAND}")
    string(APPEND CMAKE_MODULE_LINKER_FLAGS " -fuse-ld=${CUSTUM_LINKER_COMMAND}")
endif()
unset(_doris_linker_preconfigured)

# --- Linux Split-DWARF (-gsplit-dwarf + --gdb-index) --------------------------
# Default OFF: BE's in-process stack unwinder (be/src/common/dwarf.cpp) requires
# full DW_TAG_compile_unit DIEs in .debug_info (and aborts on DWARF5
# DW_TAG_skeleton_unit), and packaged binaries run in separate test containers
# without build-tree .dwo sidecars. Developers doing local GDB debugging can
# opt in explicitly with ENABLE_SPLIT_DWARF=ON / -DENABLE_SPLIT_DWARF=ON.
set(_doris_split_dwarf_default OFF)

if (DEFINED ENV{ENABLE_SPLIT_DWARF} AND NOT "$ENV{ENABLE_SPLIT_DWARF}" STREQUAL "" AND NOT DEFINED ENABLE_SPLIT_DWARF)
    set(_doris_split_dwarf_default "$ENV{ENABLE_SPLIT_DWARF}")
endif()
if (NOT DEFINED ENABLE_SPLIT_DWARF)
    option(ENABLE_SPLIT_DWARF "Split DWARF debug info into .dwo files and build .gdb_index on Linux" ${_doris_split_dwarf_default})
endif()
unset(_doris_split_dwarf_default)

if (ENABLE_SPLIT_DWARF AND OS_MACOSX)
    message(STATUS "ENABLE_SPLIT_DWARF is not applicable to Mach-O on macOS; disabling")
    set(ENABLE_SPLIT_DWARF OFF)
endif()

set(DORIS_SPLIT_DWARF_COMPILE_FLAGS "")
set(DORIS_SPLIT_DWARF_COMPILE_FLAGS_STR "")
set(DORIS_SPLIT_DWARF_LINK_FLAGS "")

if (ENABLE_SPLIT_DWARF)
    list(APPEND DORIS_SPLIT_DWARF_COMPILE_FLAGS "-gsplit-dwarf")
    if (CUSTUM_LINKER_COMMAND MATCHES "^(lld|mold|gold)$")
        # Clang requires -ggnu-pubnames for lld/mold/gold --gdb-index to
        # populate the .gdb_index accelerator section.
        list(APPEND DORIS_SPLIT_DWARF_COMPILE_FLAGS "-ggnu-pubnames")
        set(DORIS_SPLIT_DWARF_LINK_FLAGS "-Wl,--gdb-index")
        if (NOT CMAKE_EXE_LINKER_FLAGS MATCHES "--gdb-index")
            string(APPEND CMAKE_EXE_LINKER_FLAGS " -Wl,--gdb-index")
            string(APPEND CMAKE_SHARED_LINKER_FLAGS " -Wl,--gdb-index")
        endif()
    endif()
    string(JOIN " " DORIS_SPLIT_DWARF_COMPILE_FLAGS_STR ${DORIS_SPLIT_DWARF_COMPILE_FLAGS})
    message(STATUS "Doris Split-DWARF enabled: compile='${DORIS_SPLIT_DWARF_COMPILE_FLAGS_STR}' link='${DORIS_SPLIT_DWARF_LINK_FLAGS}' linker='${CUSTUM_LINKER_COMMAND}'")
endif()
