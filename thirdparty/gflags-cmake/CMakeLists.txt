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

# gflags 2.2.2.
# Upstream CMake changes its default namespace from "google;gflags" to "gflags"
# and disables the multi-threaded library when added as a subproject, whereas
# Doris uses both google:: and gflags:: namespaces on the multi-threaded build.
# Hand-writing the target preserves the standalone build_gflags configuration.

tp_require_source(GFLAGS)
set(_gflags_dir "${TP_GFLAGS_DIR}")
set(_gflags_priv_dir "${CMAKE_CURRENT_BINARY_DIR}/gflags")

function(_gflags_configure src_dir priv_dir inc_dir)
    set(GFLAGS_NAMESPACE "google")
    set(GFLAGS_IS_A_DLL 0)
    # Clang warns (-Wignored-attributes) when __attribute((unused)) is placed on
    # a struct/class definition; upstream only sets this under GNU C++.
    if (COMPILER_GCC)
        set(GFLAGS_ATTRIBUTE_UNUSED "__attribute((unused))")
    else()
        set(GFLAGS_ATTRIBUTE_UNUSED "")
    endif()

    set(HAVE_STDINT_H 1)
    set(HAVE_SYS_TYPES_H 1)
    set(HAVE_INTTYPES_H 1)
    set(GFLAGS_INTTYPES_FORMAT_C99 1)
    set(GFLAGS_INTTYPES_FORMAT_BSD 0)
    set(GFLAGS_INTTYPES_FORMAT_VC7 0)

    set(INCLUDE_GFLAGS_NS_H
        "// Import gflags library symbols into alternative/deprecated namespace(s)\n#include \"gflags_gflags.h\"")

    set(HAVE_SYS_STAT_H 1)
    set(HAVE_UNISTD_H 1)
    set(HAVE_FNMATCH_H 1)
    set(HAVE_STRTOLL 1)
    set(HAVE_PTHREAD 1)
    set(HAVE_RWLOCK 1)

    file(MAKE_DIRECTORY "${inc_dir}" "${priv_dir}")
    configure_file("${src_dir}/src/gflags_declare.h.in" "${inc_dir}/gflags_declare.h" @ONLY)
    configure_file("${src_dir}/src/gflags.h.in" "${inc_dir}/gflags.h" @ONLY)
    configure_file("${src_dir}/src/gflags_completions.h.in" "${inc_dir}/gflags_completions.h" @ONLY)

    set(ns "gflags")
    set(NS "GFLAGS")
    configure_file("${src_dir}/src/gflags_ns.h.in" "${inc_dir}/gflags_gflags.h" @ONLY)

    configure_file("${src_dir}/src/defines.h.in" "${priv_dir}/defines.h")
endfunction()

_gflags_configure("${_gflags_dir}" "${_gflags_priv_dir}" "${TP_INCLUDE_DIR}/gflags")

add_library(gflags STATIC
    "${_gflags_dir}/src/gflags.cc"
    "${_gflags_dir}/src/gflags_reporting.cc"
    "${_gflags_dir}/src/gflags_completions.cc")
target_include_directories(gflags BEFORE PRIVATE
    "${_gflags_dir}/src"
    "${_gflags_priv_dir}"
    "${TP_INCLUDE_DIR}/gflags")
target_include_directories(gflags SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(gflags PUBLIC GFLAGS_IS_A_DLL=0)

find_package(Threads REQUIRED)
target_link_libraries(gflags PUBLIC Threads::Threads)

tp_alias(gflags_static gflags)
tp_alias(gflags::gflags gflags)
tp_alias(gflags::gflags_static gflags)

set(_gflags_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/gflags")
file(CONFIGURE OUTPUT "${_gflags_cmake_dir}/gflags-config.cmake" CONTENT [[
set(gflags_FOUND TRUE)
set(GFLAGS_FOUND TRUE)
set(GFLAGS_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(GFLAGS_INCLUDE_DIRS "@TP_INCLUDE_DIR@")
set(GFLAGS_LIBRARIES gflags)
set(gflags_LIBRARIES gflags)
]] @ONLY)
file(CONFIGURE OUTPUT "${_gflags_cmake_dir}/gflags-config-version.cmake" CONTENT [[
set(PACKAGE_VERSION "2.2.2")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(gflags_DIR "${_gflags_cmake_dir}" CACHE PATH "" FORCE)
