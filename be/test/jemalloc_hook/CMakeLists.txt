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

# This allocator test must not use ASAN: its interceptors would hide missing
# glibc allocation entry points. Keep it separate from doris_be_test, which
# run-be-ut.sh builds with USE_JEMALLOC=OFF.
cmake_minimum_required(VERSION 3.25)
project(doris_jemalloc_hook_test LANGUAGES C CXX ASM)

if (NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "jemalloc hook tests require Linux/glibc")
endif()

set(OS_LINUX 1)
if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64.*|AARCH64.*|arm64.*)")
    set(ARCH_AARCH64 1)
    set(ARCH_ARM 1)
elseif (CMAKE_SYSTEM_PROCESSOR MATCHES "amd64|x86_64")
    set(ARCH_AMD64 1)
endif()
if (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    set(COMPILER_CLANG 1)
elseif (CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    set(COMPILER_GCC 1)
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
get_filename_component(DORIS_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../../.." ABSOLUTE)
set(DORIS_REPO_DIR "${DORIS_SOURCE_DIR}")
set(CMAKE_BUILD_TYPE RELEASE)
set(USE_JEMALLOC ON)
set(USE_UNWIND ON)
if (NOT DEFINED USE_LIBCPP)
    if (COMPILER_CLANG)
        set(USE_LIBCPP ON)
    else()
        set(USE_LIBCPP OFF)
    endif()
endif()
set(THIRDPARTY_DIR "${CMAKE_CURRENT_BINARY_DIR}/thirdparty/installed")
set(TP_ONLY "zlib;lzma;libunwind;jemalloc;gtest" CACHE STRING "" FORCE)

include("${DORIS_REPO_DIR}/cmake/build_mode.cmake")
add_subdirectory("${DORIS_REPO_DIR}/thirdparty" "${CMAKE_CURRENT_BINARY_DIR}/thirdparty" EXCLUDE_FROM_ALL)
set(TP_SUPPRESS_INSTALL OFF)

if (DORIS_IN_TREE_LIBCXX)
    add_compile_options("$<$<COMPILE_LANGUAGE:CXX>:SHELL:${DORIS_LIBCXX_CXX_FLAGS}>")
elseif (USE_LIBCPP AND COMPILER_CLANG)
    add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-stdlib=libc++>)
endif()
if (USE_LIBCPP)
    add_definitions(-DUSE_LIBCPP)
endif()

find_package(Threads REQUIRED)

add_library(jemalloc_hook_test_dso SHARED jemalloc_hook_test_dso.cpp)
target_compile_options(jemalloc_hook_test_dso PRIVATE -ftls-model=global-dynamic)
if (DORIS_IN_TREE_LIBCXX)
    target_link_libraries(jemalloc_hook_test_dso PRIVATE doris_libcxx)
endif()

add_executable(jemalloc_hook_test
    jemalloc_hook_test.cpp
    "${DORIS_SOURCE_DIR}/be/src/runtime/memory/jemalloc_hook.cpp")
target_include_directories(jemalloc_hook_test PRIVATE "${THIRDPARTY_DIR}/include")
target_compile_definitions(jemalloc_hook_test PRIVATE
    JEMALLOC_HOOK_TEST_DSO="$<TARGET_FILE:jemalloc_hook_test_dso>")
# Do not enable ENABLE_EXPORTS: verify the hook also works with the production
# executable's default symbol visibility.
# libunwind's compressed .debug_frame reader needs zlib's uncompress.
# Keep its compression archives after unwind in the static link order.
target_link_libraries(jemalloc_hook_test PRIVATE
    gtest_main gtest jemalloc libunwind lzma libz
    ${DORIS_LIBCXX_LINK_LIBS}
    Threads::Threads ${CMAKE_DL_LIBS})
add_dependencies(jemalloc_hook_test jemalloc_hook_test_dso)
