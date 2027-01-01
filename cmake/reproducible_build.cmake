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

# G06: Path-independent / reproducible compilation and unified ccache wiring
# shared across root, thirdparty, gensrc, BE, and Cloud CMake entrypoints.
#
# Outputs:
#   ENABLE_CCACHE               Auto-enables ccache compiler launcher when
#                               available (unless CCACHE_DISABLE=1 or another
#                               launcher such as compile-bench is installed)
#   DORIS_REPRODUCIBLE_BUILD    ON when SOURCE_DATE_EPOCH or explicit opt-in
#                               requests deterministic timestamps/metadata
#   DORIS_PATH_REMAP_FLAGS      List of -ffile-prefix-map=... compiler flags
#   DORIS_PATH_REMAP_FLAGS_STR  Space-joined string form of DORIS_PATH_REMAP_FLAGS

if (DORIS_REPRODUCIBLE_BUILD_INCLUDED)
    return()
endif()
set(DORIS_REPRODUCIBLE_BUILD_INCLUDED ON)

if (NOT DEFINED DORIS_REPO_DIR)
    get_filename_component(DORIS_REPO_DIR "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
endif()

# 1. Unified ccache compiler launcher auto-detection for direct `cmake -S . -B build`
#    as well as build.sh / run-be-ut.sh / run-cloud-ut.sh invocations.
option(ENABLE_CCACHE "Use ccache for C/C++ compilation when available" ON)
if (ENABLE_CCACHE
    AND NOT "$ENV{CCACHE_DISABLE}" STREQUAL "1"
    AND NOT CMAKE_C_COMPILER_LAUNCHER
    AND NOT CMAKE_CXX_COMPILER_LAUNCHER)
    find_program(_doris_ccache_bin ccache)
    if (_doris_ccache_bin)
        set(_doris_ccache_probe_dir "${CMAKE_BINARY_DIR}/CMakeFiles")
        file(MAKE_DIRECTORY "${_doris_ccache_probe_dir}")
        set(_doris_ccache_probe_src "${_doris_ccache_probe_dir}/doris_ccache_probe.c")
        set(_doris_ccache_probe_obj "${_doris_ccache_probe_dir}/doris_ccache_probe.o")
        file(WRITE "${_doris_ccache_probe_src}" "int doris_ccache_probe(void) { return 0; }\n")
        execute_process(
            COMMAND "${_doris_ccache_bin}" "${CMAKE_C_COMPILER}"
                -c "${_doris_ccache_probe_src}" -o "${_doris_ccache_probe_obj}"
            RESULT_VARIABLE _doris_ccache_probe_rc
            OUTPUT_QUIET ERROR_QUIET)
        file(REMOVE "${_doris_ccache_probe_src}" "${_doris_ccache_probe_obj}")
        if (_doris_ccache_probe_rc EQUAL 0)
            set(CMAKE_C_COMPILER_LAUNCHER "${_doris_ccache_bin}")
            set(CMAKE_CXX_COMPILER_LAUNCHER "${_doris_ccache_bin}")
            message(STATUS "Doris ccache enabled: ${_doris_ccache_bin}")
        else()
            message(STATUS "Doris ccache skipped (cache directory not writable): ${_doris_ccache_bin}")
        endif()
        unset(_doris_ccache_probe_dir)
        unset(_doris_ccache_probe_src)
        unset(_doris_ccache_probe_obj)
        unset(_doris_ccache_probe_rc)
    endif()
endif()

# 2. Reproducible build mode (automatically activated when SOURCE_DATE_EPOCH is
#    set in the environment, or via -DDORIS_REPRODUCIBLE_BUILD=ON).
set(_doris_repro_default OFF)
if ((DEFINED ENV{SOURCE_DATE_EPOCH} AND NOT "$ENV{SOURCE_DATE_EPOCH}" STREQUAL "")
    OR "$ENV{DORIS_REPRODUCIBLE_BUILD}" MATCHES "^(1|ON|TRUE|on|true)$")
    set(_doris_repro_default ON)
endif()
if (NOT DEFINED DORIS_REPRODUCIBLE_BUILD)
    option(DORIS_REPRODUCIBLE_BUILD
        "Eliminate build-time timestamps/hostnames and remap Rust paths for reproducible builds"
        ${_doris_repro_default})
endif()
unset(_doris_repro_default)

# 3. Canonical debug & macro path-remap flags:
#    - By default we emit -fdebug-prefix-map and -fmacro-prefix-map (NOT
#      -ffile-prefix-map / -fcoverage-prefix-map unless DORIS_REPRODUCIBLE_BUILD
#      is explicitly ON without ENABLE_CLANG_COVERAGE), because llvm-cov show /
#      export in CI coverage jobs (run-cloud-ut.sh from cloud/ut_build_ASAN/test
#      and BEUT coverage containers from DORIS_REPO_DIR) opens real source files
#      from .llvm_covmap paths on disk.
#    - Clang evaluates -fdebug-prefix-map / -fmacro-prefix-map in reverse order
#      (last matching rule wins). When CMAKE_BINARY_DIR is inside DORIS_REPO_DIR
#      (e.g. build_Release or be/ut_build_ASAN), Ninja compiles with CWD set to
#      CMAKE_BINARY_DIR, so we map DORIS_REPO_DIR -> relative path from
#      CMAKE_BINARY_DIR (.. or ../..) FIRST, and CMAKE_BINARY_DIR -> "." SECOND.
#      That makes DW_AT_comp_dir ("." ) + DW_AT_name ("../be/src/...") resolve
#      to the exact source file on disk while remaining identical across git
#      worktrees for ccache.
set(DORIS_PATH_REMAP_FLAGS "")

set(_doris_remap_prefixes "-fdebug-prefix-map" "-fmacro-prefix-map")
if (DORIS_REPRODUCIBLE_BUILD AND NOT ENABLE_CLANG_COVERAGE)
    set(_doris_remap_prefixes "-ffile-prefix-map")
endif()

macro(_doris_append_path_remap from_path to_path)
    foreach (_remap_opt IN LISTS _doris_remap_prefixes)
        list(APPEND DORIS_PATH_REMAP_FLAGS "${_remap_opt}=${from_path}=${to_path}")
    endforeach()
endmacro()

function(_doris_is_subpath candidate parent out_var)
    string(LENGTH "${parent}" _plen)
    string(LENGTH "${candidate}" _clen)
    if ("${candidate}" STREQUAL "${parent}")
        set(${out_var} TRUE PARENT_SCOPE)
        return()
    endif()
    set(_prefix "${parent}/")
    string(LENGTH "${_prefix}" _pref_len)
    if (_clen GREATER_EQUAL _pref_len)
        string(SUBSTRING "${candidate}" 0 ${_pref_len} _head)
        if ("${_head}" STREQUAL "${_prefix}")
            set(${out_var} TRUE PARENT_SCOPE)
            return()
        endif()
    endif()
    set(${out_var} FALSE PARENT_SCOPE)
endfunction()

get_filename_component(_doris_repo_abs "${DORIS_REPO_DIR}" ABSOLUTE)
get_filename_component(_doris_repo_real "${_doris_repo_abs}" REALPATH)

set(_doris_repo_target ".")
set(_doris_bin_in_repo FALSE)
if (DEFINED CMAKE_BINARY_DIR AND NOT "${CMAKE_BINARY_DIR}" STREQUAL "")
    get_filename_component(_doris_bin_abs "${CMAKE_BINARY_DIR}" ABSOLUTE)
    get_filename_component(_doris_bin_real "${_doris_bin_abs}" REALPATH)
    _doris_is_subpath("${_doris_bin_abs}" "${_doris_repo_abs}" _bin_under_abs)
    _doris_is_subpath("${_doris_bin_real}" "${_doris_repo_real}" _bin_under_real)
    if (_bin_under_abs)
        set(_doris_bin_in_repo TRUE)
        if (NOT "${_doris_bin_abs}" STREQUAL "${_doris_repo_abs}")
            file(RELATIVE_PATH _doris_repo_target "${_doris_bin_abs}" "${_doris_repo_abs}")
            string(REGEX REPLACE "/+$" "" _doris_repo_target "${_doris_repo_target}")
        endif()
    elseif (_bin_under_real)
        set(_doris_bin_in_repo TRUE)
        if (NOT "${_doris_bin_real}" STREQUAL "${_doris_repo_real}")
            file(RELATIVE_PATH _doris_repo_target "${_doris_bin_real}" "${_doris_repo_real}")
            string(REGEX REPLACE "/+$" "" _doris_repo_target "${_doris_repo_target}")
        endif()
    endif()
endif()

_doris_append_path_remap("${_doris_repo_abs}" "${_doris_repo_target}")
if (NOT "${_doris_repo_real}" STREQUAL "${_doris_repo_abs}")
    _doris_append_path_remap("${_doris_repo_real}" "${_doris_repo_target}")
endif()

if (EXISTS "${_doris_repo_abs}/thirdparty/src")
    get_filename_component(_doris_tp_src_real "${_doris_repo_abs}/thirdparty/src" REALPATH)
    _doris_is_subpath("${_doris_tp_src_real}" "${_doris_repo_abs}" _tp_under_abs)
    _doris_is_subpath("${_doris_tp_src_real}" "${_doris_repo_real}" _tp_under_real)
    if (NOT _tp_under_abs AND NOT _tp_under_real)
        if ("${_doris_repo_target}" STREQUAL ".")
            _doris_append_path_remap("${_doris_tp_src_real}" "thirdparty/src")
        else()
            _doris_append_path_remap("${_doris_tp_src_real}" "${_doris_repo_target}/thirdparty/src")
        endif()
    endif()
    unset(_doris_tp_src_real)
    unset(_tp_under_abs)
    unset(_tp_under_real)
endif()

if (DEFINED ENV{DORIS_THIRDPARTY} AND NOT "$ENV{DORIS_THIRDPARTY}" STREQUAL "" AND EXISTS "$ENV{DORIS_THIRDPARTY}")
    get_filename_component(_doris_ext_tp_abs "$ENV{DORIS_THIRDPARTY}" ABSOLUTE)
    get_filename_component(_doris_ext_tp_real "${_doris_ext_tp_abs}" REALPATH)
    _doris_is_subpath("${_doris_ext_tp_abs}" "${_doris_repo_abs}" _ext_tp_under_abs)
    _doris_is_subpath("${_doris_ext_tp_real}" "${_doris_repo_real}" _ext_tp_under_real)
    if (NOT _ext_tp_under_abs AND NOT _ext_tp_under_real)
        set(_ext_tp_target "thirdparty")
        if (NOT "${_doris_repo_target}" STREQUAL ".")
            set(_ext_tp_target "${_doris_repo_target}/thirdparty")
        endif()
        _doris_append_path_remap("${_doris_ext_tp_abs}" "${_ext_tp_target}")
        if (NOT "${_doris_ext_tp_real}" STREQUAL "${_doris_ext_tp_abs}")
            _doris_append_path_remap("${_doris_ext_tp_real}" "${_ext_tp_target}")
        endif()
        unset(_ext_tp_target)
    endif()
    unset(_doris_ext_tp_abs)
    unset(_doris_ext_tp_real)
    unset(_ext_tp_under_abs)
    unset(_ext_tp_under_real)
endif()

if (DEFINED CMAKE_BINARY_DIR AND NOT "${CMAKE_BINARY_DIR}" STREQUAL "")
    # Appended AFTER DORIS_REPO_DIR so Clang's last-match-wins prefix mapping
    # maps in-tree CMAKE_BINARY_DIR (CWD) to "." while repo sources map to ../..
    if (_doris_bin_in_repo)
        if (NOT "${_doris_bin_abs}" STREQUAL "${_doris_repo_abs}")
            _doris_append_path_remap("${_doris_bin_abs}" ".")
            if (NOT "${_doris_bin_real}" STREQUAL "${_doris_bin_abs}")
                _doris_append_path_remap("${_doris_bin_real}" ".")
            endif()
        endif()
    else()
        _doris_append_path_remap("${_doris_bin_abs}" "build")
        if (NOT "${_doris_bin_real}" STREQUAL "${_doris_bin_abs}")
            _doris_append_path_remap("${_doris_bin_real}" "build")
        endif()
    endif()
    unset(_doris_bin_abs)
    unset(_doris_bin_real)
    unset(_bin_under_abs)
    unset(_bin_under_real)
endif()

unset(_doris_remap_prefixes)
unset(_doris_repo_target)
unset(_doris_bin_in_repo)
unset(_doris_repo_abs)
unset(_doris_repo_real)

list(REMOVE_DUPLICATES DORIS_PATH_REMAP_FLAGS)
string(JOIN " " DORIS_PATH_REMAP_FLAGS_STR ${DORIS_PATH_REMAP_FLAGS})

# Convert symlinks under <staged_dir> so container-built workspaces stay
# self-contained within <boundary_dir> (defaults to DORIS_REPO_DIR) when
# inspected on the host after the container exits. Symlinks whose target lies
# inside <boundary_dir> become relative symlinks; symlinks pointing outside
# <boundary_dir> (e.g. standalone cloud/ builds referencing ../thirdparty/src
# or external DORIS_THIRDPARTY bind mounts) are materialized in place.
function(doris_relativize_staged_symlinks staged_dir)
    if (NOT IS_DIRECTORY "${staged_dir}")
        return()
    endif()
    if (ARGC GREATER 1 AND NOT "${ARGV1}" STREQUAL "")
        get_filename_component(_repo_abs "${ARGV1}" ABSOLUTE)
    else()
        get_filename_component(_repo_abs "${DORIS_REPO_DIR}" ABSOLUTE)
    endif()
    get_filename_component(_repo_real "${_repo_abs}" REALPATH)
    file(GLOB_RECURSE _entries LIST_DIRECTORIES true "${staged_dir}/*")
    foreach (_entry IN LISTS _entries)
        if (IS_SYMLINK "${_entry}")
            file(READ_SYMLINK "${_entry}" _target)
            get_filename_component(_parent_abs "${_entry}" DIRECTORY)
            get_filename_component(_parent_abs "${_parent_abs}" ABSOLUTE)
            if (IS_ABSOLUTE "${_target}")
                set(_resolved_abs "${_target}")
            else()
                get_filename_component(_resolved_abs "${_parent_abs}/${_target}" ABSOLUTE)
            endif()
            _doris_is_subpath("${_resolved_abs}" "${_repo_abs}" _in_abs)
            _doris_is_subpath("${_resolved_abs}" "${_repo_real}" _in_real)
            if (_in_abs)
                if (IS_ABSOLUTE "${_target}")
                    file(RELATIVE_PATH _rel_target "${_parent_abs}" "${_resolved_abs}")
                    file(REMOVE "${_entry}")
                    file(CREATE_LINK "${_rel_target}" "${_entry}" SYMBOLIC)
                endif()
            elseif (_in_real)
                if (IS_ABSOLUTE "${_target}")
                    get_filename_component(_parent_real "${_parent_abs}" REALPATH)
                    get_filename_component(_target_real "${_resolved_abs}" REALPATH)
                    file(RELATIVE_PATH _rel_target "${_parent_real}" "${_target_real}")
                    file(REMOVE "${_entry}")
                    file(CREATE_LINK "${_rel_target}" "${_entry}" SYMBOLIC)
                endif()
            elseif (IS_DIRECTORY "${_resolved_abs}")
                file(REMOVE "${_entry}")
                file(MAKE_DIRECTORY "${_entry}")
                file(COPY "${_resolved_abs}/" DESTINATION "${_entry}")
            elseif (EXISTS "${_resolved_abs}")
                file(REMOVE "${_entry}")
                file(COPY "${_resolved_abs}" DESTINATION "${_parent_abs}")
            endif()
        endif()
    endforeach()
endfunction()
