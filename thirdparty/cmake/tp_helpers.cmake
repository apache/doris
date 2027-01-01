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

# Helpers shared by every thirdparty/<lib>-cmake/CMakeLists.txt wrapper.
#
# Layout contract
#   TP_SOURCE_DIR   unpacked sources (download-thirdparty.sh). Read only: a
#                   wrapper never writes into it at configure or build time.
#   TP_PATCH_DIR    thirdparty/patches
#   THIRDPARTY_DIR  a prefix in the build tree that mirrors the layout the old
#                   thirdparty/installed had, so Doris code keeps including
#                   <lz4/lz4.h>, <snappy/snappy.h>, <gperftools/...> unchanged:
#                     ${THIRDPARTY_DIR}/include  public headers (staged)
#                     ${THIRDPARTY_DIR}/share    data files (mecab-ipadic, ...)
#   TP_INCLUDE_DIR  ${THIRDPARTY_DIR}/include
#   TP_<NAME>_SOURCE / TP_<NAME>_FILE / TP_<NAME>_NAME
#                   the matching vars.sh value; TP_<NAME>_DIR is the absolute
#                   source directory, e.g. TP_ZSTD_DIR = .../src/zstd-1.5.7

# --- vars.sh -> CMake --------------------------------------------------------
# A cache given by DORIS_THIRDPARTY may have only src/; the versions then come from the checkout.
set(_tp_vars_dir "${TP_DIR}")
if (NOT EXISTS "${_tp_vars_dir}/vars.sh")
    get_filename_component(_tp_vars_dir "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
endif()
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
    "${_tp_vars_dir}/vars.sh"
    "${CMAKE_CURRENT_LIST_DIR}/print_vars.sh")
execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env
            "DORIS_TARGET_OS=${CMAKE_SYSTEM_NAME}"
            "DORIS_TARGET_ARCH=${CMAKE_SYSTEM_PROCESSOR}"
            bash "${CMAKE_CURRENT_LIST_DIR}/print_vars.sh" "${_tp_vars_dir}"
    OUTPUT_VARIABLE _tp_vars_out
    RESULT_VARIABLE _tp_vars_rc)
if (NOT _tp_vars_rc EQUAL 0)
    message(FATAL_ERROR "Failed to evaluate ${_tp_vars_dir}/vars.sh")
endif()
string(REPLACE "\n" ";" _tp_vars_lines "${_tp_vars_out}")
foreach (_line IN LISTS _tp_vars_lines)
    if (_line MATCHES "^([A-Za-z0-9_]+)=(.*)$")
        set(_k "${CMAKE_MATCH_1}")
        set(_v "${CMAKE_MATCH_2}")
        set(TP_${_k} "${_v}")
        if (_k MATCHES "^(.*)_SOURCE$" AND NOT _v STREQUAL "")
            set(TP_${CMAKE_MATCH_1}_DIR "${TP_SOURCE_DIR}/${_v}")
        endif()
    endif()
endforeach()

# --- source checks -----------------------------------------------------------
# tp_require_source(ZSTD) -> FATAL_ERROR unless TP_ZSTD_DIR exists.
function(tp_require_source pkg)
    if (NOT TP_${pkg}_DIR OR NOT IS_DIRECTORY "${TP_${pkg}_DIR}")
        message(FATAL_ERROR
            "thirdparty source for ${pkg} (${TP_${pkg}_SOURCE}) is missing under ${TP_SOURCE_DIR}.\n"
            "Run: bash thirdparty/download-thirdparty.sh")
    endif()
endfunction()

# --- header staging ----------------------------------------------------------
# tp_stage_dir(<src dir> <dest rel path>)
#   Symlink a whole header directory into ${TP_INCLUDE_DIR}/<dest>, e.g.
#   tp_stage_dir(${TP_RAPIDJSON_DIR}/include/rapidjson rapidjson).
#   Use only when every file under <src dir> is meant to be public as-is;
#   generated headers must be staged with tp_stage_files instead.
function(tp_stage_dir src dest)
    if (NOT IS_DIRECTORY "${src}")
        message(FATAL_ERROR "tp_stage_dir: ${src} is not a directory")
    endif()
    set(_dst "${TP_INCLUDE_DIR}/${dest}")
    get_filename_component(_parent "${_dst}" DIRECTORY)
    file(MAKE_DIRECTORY "${_parent}")
    if (IS_SYMLINK "${_dst}" OR EXISTS "${_dst}")
        file(REMOVE_RECURSE "${_dst}")
    endif()
    file(CREATE_LINK "${src}" "${_dst}" SYMBOLIC)
endfunction()

# tp_stage_files(<dest rel dir> <file>...)
#   Copy individual headers into ${TP_INCLUDE_DIR}/<dest rel dir> ("." for the
#   include root). Copies only when the content changed, so it does not force
#   rebuilds on every configure.
function(tp_stage_files dest)
    set(_dst "${TP_INCLUDE_DIR}/${dest}")
    file(MAKE_DIRECTORY "${_dst}")
    foreach (_f IN LISTS ARGN)
        if (NOT EXISTS "${_f}")
            message(FATAL_ERROR "tp_stage_files: ${_f} does not exist")
        endif()
        get_filename_component(_name "${_f}" NAME)
        configure_file("${_f}" "${_dst}/${_name}" COPYONLY)
    endforeach()
endfunction()

# tp_stage_tree(<src dir> <dest rel dir> [PATTERNS <glob>...] [EXCLUDE <rel>...])
#   Copy a header tree (default *.h *.hpp *.hh *.inc *.ipp) preserving the
#   relative layout. Use it when a symlink is not possible because generated
#   headers must live next to the copied ones; list those generated relative
#   paths in EXCLUDE so configure never overwrites them and perturbs mtimes.
function(tp_stage_tree src dest)
    cmake_parse_arguments(_a "" "" "PATTERNS;EXCLUDE" ${ARGN})
    if (NOT _a_PATTERNS)
        set(_a_PATTERNS "*.h" "*.hpp" "*.hh" "*.inc" "*.ipp")
    endif()
    set(_globs "")
    foreach (_p IN LISTS _a_PATTERNS)
        list(APPEND _globs "${src}/${_p}")
    endforeach()
    file(GLOB_RECURSE _files RELATIVE "${src}" ${_globs})
    foreach (_rel IN LISTS _files)
        if (_rel IN_LIST _a_EXCLUDE)
            continue()
        endif()
        configure_file("${src}/${_rel}" "${TP_INCLUDE_DIR}/${dest}/${_rel}" COPYONLY)
    endforeach()
endfunction()

# tp_write_header(<dest rel path> <content>)
#   Write a generated header (a config.h replacement, ...) into the staged
#   include tree, only touching it when the content changes.
function(tp_write_header dest content)
    set(_dst "${TP_INCLUDE_DIR}/${dest}")
    file(CONFIGURE OUTPUT "${_dst}" CONTENT "${content}" @ONLY)
endfunction()

# --- target helpers ----------------------------------------------------------
# tp_alias(<doris name> <real target>)
#   Expose an upstream target under the name Doris links against, unless the
#   names are equal. ALIAS of a non-imported target is visible in every
#   directory.
function(tp_alias name target)
    if (NOT name STREQUAL target AND NOT TARGET ${name})
        add_library(${name} ALIAS ${target})
    endif()
endfunction()

# tp_add_subdirectory(<source dir> <binary name>)
#   Add an upstream CMake project into the same graph. Its install()/export()
#   rules are dropped (see the overrides in thirdparty/CMakeLists.txt) and its
#   targets are not part of ALL: Doris pulls in exactly what it links.
macro(tp_add_subdirectory src bin)
    add_subdirectory("${src}" "${CMAKE_CURRENT_BINARY_DIR}/${bin}" EXCLUDE_FROM_ALL SYSTEM)
endmacro()

# tp_cargo_host_linker_env(<out_var> <cargo_bin> [<rustup_env>...])
#   ldb_toolchain >= 0.28 bundles musl's posix_spawn.c.o inside
#   libglibc-compatibility.a (pulled in by its libc.so linker script), which
#   clashes with glibc's dynamic posix_spawnattr_init@GLIBC_2.2.5 and breaks
#   std::process::Command in Rust host binaries (build.rs build-script-build
#   and cbindgen). When the active `cc` in PATH carries posix_spawn.c.o in
#   libglibc-compatibility.a, link Cargo host artifacts with /usr/bin/cc;
#   target staticlibs (liblance_c.a, libpaimon_c.a) are packed by llvm-ar and
#   unaffected.
function(tp_cargo_host_linker_env out_var cargo_bin)
    set(_res "")
    if (CMAKE_HOST_SYSTEM_NAME STREQUAL "Linux" AND EXISTS "/usr/bin/cc")
        find_program(_tp_path_cc NAMES cc NO_CACHE)
        if (_tp_path_cc AND NOT _tp_path_cc STREQUAL "/usr/bin/cc")
            execute_process(
                COMMAND "${_tp_path_cc}" -print-file-name=libglibc-compatibility.a
                OUTPUT_VARIABLE _tp_glibc_compat
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET)
            if (_tp_glibc_compat AND EXISTS "${_tp_glibc_compat}")
                find_program(_tp_ar_bin NAMES llvm-ar ar NO_CACHE)
                if (_tp_ar_bin)
                    execute_process(
                        COMMAND "${_tp_ar_bin}" t "${_tp_glibc_compat}"
                        OUTPUT_VARIABLE _tp_compat_objs
                        ERROR_QUIET)
                    if (_tp_compat_objs MATCHES "(^|\n)posix_spawn\\.c\\.o(\r?\n|$)")
                        execute_process(
                            COMMAND "${CMAKE_COMMAND}" -E env ${ARGN} "${cargo_bin}" --version --verbose
                            OUTPUT_VARIABLE _tp_cargo_vv
                            ERROR_QUIET)
                        if (_tp_cargo_vv MATCHES "host:[ \t]*([A-Za-z0-9_.-]+)")
                            string(REPLACE "-" "_" _tp_host_under "${CMAKE_MATCH_1}")
                            string(TOUPPER "${_tp_host_under}" _tp_host_upper)
                            if (NOT DEFINED ENV{CARGO_TARGET_${_tp_host_upper}_LINKER}
                                    OR "$ENV{CARGO_TARGET_${_tp_host_upper}_LINKER}" STREQUAL "")
                                list(APPEND _res "CARGO_TARGET_${_tp_host_upper}_LINKER=/usr/bin/cc")
                            endif()
                        endif()
                    endif()
                endif()
            endif()
        endif()
    endif()
    set(${out_var} "${_res}" PARENT_SCOPE)
endfunction()
