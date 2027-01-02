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

# Unified top-level CMake workspace for Doris C++ components (thirdparty,
# gensrc, BE, and Cloud). Configures and compiles thirdparty and gensrc once in
# a single flat Ninja graph while producing independent doris_be and doris_cloud
# binaries.
#
# Direct developer usage:
#   cmake -S . -B build_RELEASE -G Ninja -DCMAKE_BUILD_TYPE=RELEASE
#   ninja -C build_RELEASE

cmake_minimum_required(VERSION 3.25)

project(doris_workspace CXX C ASM)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(DORIS_BUILD_BE "Build Doris Backend (BE)" ON)
option(DORIS_BUILD_CLOUD "Build Doris Cloud (MetaService / Recycler)" ON)
if (NOT DORIS_BUILD_BE AND NOT DORIS_BUILD_CLOUD)
    message(FATAL_ERROR "At least one of DORIS_BUILD_BE or DORIS_BUILD_CLOUD must be ON")
endif()

set(DORIS_REPO_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
if (NOT DEFINED ENV{DORIS_HOME} OR "$ENV{DORIS_HOME}" STREQUAL "")
    set(ENV{DORIS_HOME} "${DORIS_REPO_DIR}")
endif()
if (NOT DEFINED ENV{DORIS_THIRDPARTY} OR "$ENV{DORIS_THIRDPARTY}" STREQUAL "")
    set(ENV{DORIS_THIRDPARTY} "${DORIS_REPO_DIR}/thirdparty")
endif()

# Platform and compiler detection shared with cmake/build_mode.cmake.
if (CMAKE_SYSTEM_PROCESSOR MATCHES "amd64|x86_64")
    set(ARCH_AMD64 1)
endif()
if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64.*|AARCH64.*|arm64.*)")
    set(ARCH_AARCH64 1)
endif()
if (ARCH_AARCH64 OR CMAKE_SYSTEM_PROCESSOR MATCHES "arm")
    set(ARCH_ARM 1)
endif()
if (CMAKE_LIBRARY_ARCHITECTURE MATCHES "i386")
    set(ARCH_I386 1)
endif()
if ((ARCH_ARM AND NOT ARCH_AARCH64) OR ARCH_I386)
    message(FATAL_ERROR "32bit platforms are not supported")
endif()
if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(ppc64le.*|PPC64LE.*)")
    set(ARCH_PPC64LE 1)
endif()

if (CMAKE_SYSTEM_NAME MATCHES "Linux")
    set(OS_LINUX 1)
elseif (CMAKE_SYSTEM_NAME MATCHES "Darwin")
    set(OS_MACOSX 1)
endif()

if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    set(COMPILER_GCC 1)
elseif (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    set(COMPILER_CLANG 1)
    set(__COMPILER_CLANG 1)
endif()

option(GLIBC_COMPATIBILITY "Enable compatibility with older glibc libraries." ON)
if (COMPILER_CLANG)
    option(USE_LIBCPP "Use libc++" ON)
else()
    option(USE_LIBCPP "Use libc++" OFF)
endif()
option(USE_JEMALLOC "Use jemalloc" ON)
option(USE_AVX2 "Enable AVX2 instructions on x86_64" ON)
set(ARM_MARCH "armv8-a+crc" CACHE STRING "ARM target architecture (-march)")
if (NOT DEFINED UBSAN_IGNORELIST AND EXISTS "${DORIS_REPO_DIR}/conf/ubsan_ignorelist.txt")
    set(UBSAN_IGNORELIST "${DORIS_REPO_DIR}/conf/ubsan_ignorelist.txt")
endif()

if (OS_MACOSX)
    set(GLIBC_COMPATIBILITY OFF)
    set(USE_LIBCPP ON)
    set(USE_UNWIND OFF)
else()
    set(USE_UNWIND ON)
endif()

if (NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE RELEASE)
endif()
string(TOUPPER "${CMAKE_BUILD_TYPE}" CMAKE_BUILD_TYPE)

if (DORIS_BUILD_BE)
    option(BUILD_RUST_READERS "Build Rust FFI static libraries (lance_c, paimon_c)" ON)
else()
    set(BUILD_RUST_READERS OFF)
endif()

include("${DORIS_REPO_DIR}/cmake/build_mode.cmake")
include("${DORIS_REPO_DIR}/cmake/reproducible_build.cmake")
include("${DORIS_REPO_DIR}/cmake/linker_and_debug.cmake")

set(THIRDPARTY_DIR "${CMAKE_CURRENT_BINARY_DIR}/thirdparty/installed")
set(GENSRC_DIR "${CMAKE_CURRENT_BINARY_DIR}/gensrc")

list(PREPEND CMAKE_MODULE_PATH "${DORIS_REPO_DIR}/thirdparty/cmake/shims")
add_subdirectory("${DORIS_REPO_DIR}/thirdparty" "${CMAKE_CURRENT_BINARY_DIR}/thirdparty" EXCLUDE_FROM_ALL)
set(TP_SUPPRESS_INSTALL OFF)
doris_relativize_staged_symlinks("${THIRDPARTY_DIR}")

add_subdirectory("${DORIS_REPO_DIR}/gensrc" "${GENSRC_DIR}")

if (DORIS_BUILD_BE)
    add_subdirectory("${DORIS_REPO_DIR}/be" "${CMAKE_CURRENT_BINARY_DIR}/be")
endif()

if (DORIS_BUILD_CLOUD)
    add_subdirectory("${DORIS_REPO_DIR}/cloud" "${CMAKE_CURRENT_BINARY_DIR}/cloud")
endif()
