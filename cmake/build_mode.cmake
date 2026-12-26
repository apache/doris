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

# The single table that turns CMAKE_BUILD_TYPE into compiler flags for BOTH the
# Doris targets and the third-party targets built from source in the same Ninja
# graph (thirdparty/CMakeLists.txt). It only computes variables; the caller
# decides where to apply them. It must be included before
# add_subdirectory(thirdparty), so that one mode can never mean two different
# instrumentations on the two sides of the link.
#
# Two independent axes:
#   - optimization: Doris and third party may differ. A sanitizer build keeps
#     Doris at -O0 for debuggability, while the libraries it links (arrow,
#     rocksdb, zstd, openssl, ...) stay at -O1 so tests are not 10x slower.
#     For example, ASAN gives Doris "-O0" and third party "-O1 -g -DNDEBUG".
#   - instrumentation: identical on both sides, except that UBSan is never
#     applied to third-party code (its reports there are upstream noise and the
#     checks need no whole-program consistency, unlike ASan/TSan/MSan).
#
# Inputs : CMAKE_BUILD_TYPE (upper case), OS_LINUX/OS_MACOSX, ARCH_ARM,
#          COMPILER_CLANG, USE_AVX2, ARM_MARCH, UBSAN_IGNORELIST, DORIS_REPO_DIR
# Outputs: DORIS_MODE_OPT_FLAGS      Doris optimization flags
#          DORIS_MODE_SANITIZE_FLAGS Doris instrumentation flags
#          DORIS_MODE_DEFINES        -D... macros Doris code keys off
#          TP_MODE_OPT_FLAGS         third-party optimization flags
#          TP_MODE_SANITIZE_FLAGS    third-party instrumentation flags
#          DORIS_ARCH_FLAGS          ISA flags shared by both sides
#          DORIS_SANITIZER_BUILD     ON for any sanitizer mode
#          DORIS_IN_TREE_LIBCXX      ON when libc++ and libc++abi are built
#                                    from thirdparty/src in-graph (default for
#                                    all Clang builds on Linux; macOS uses its
#                                    native SDK libc++ to avoid duplicate
#                                    std::__1 state with Apple frameworks)
#          DORIS_IN_TREE_OPENMP      ON when LLVM OpenMP (+ Archer under TSan)
#                                    is built from thirdparty/src (Linux MSan/TSan)
#          DORIS_SANITIZER_DYNAMIC_GLIBC
#                                    ON when Linux MSan/TSan must bind dynamic
#                                    libc.so.6/libm.so.6 ahead of toolchain shims

# Re-evaluating this table across root, thirdparty, be, and cloud scopes keeps
# directory-scoped mode variables (USE_JEMALLOC, USE_UNWIND, GLIBC_COMPATIBILITY,
# BUILD_RUST_READERS, USE_LIBCPP, DORIS_MODE_*) consistent everywhere.
set(DORIS_BUILD_MODE_INCLUDED ON)

if (NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE RELEASE)
endif()
string(TOUPPER "${CMAKE_BUILD_TYPE}" CMAKE_BUILD_TYPE)

set(_doris_known_modes RELEASE DEBUG ASAN ASAN_UT LSAN UBSAN TSAN MSAN)
if (NOT CMAKE_BUILD_TYPE IN_LIST _doris_known_modes)
    message(FATAL_ERROR "Unknown build type: ${CMAKE_BUILD_TYPE} (known: ${_doris_known_modes})")
endif()

# ISA flags. Third party follows Doris: a USE_AVX2=OFF build must not pull AVX2
# code into a library, and an AVX2 build already requires AVX2 at runtime.
set(DORIS_ARCH_FLAGS "")
if (CMAKE_SYSTEM_PROCESSOR MATCHES "amd64|x86_64")
    set(DORIS_ARCH_FLAGS "-msse4.2")
    if (USE_AVX2)
        string(APPEND DORIS_ARCH_FLAGS " -mavx2")
    endif()
elseif (ARCH_ARM AND ARM_MARCH)
    set(DORIS_ARCH_FLAGS "-march=${ARM_MARCH}")
endif()

set(DORIS_MODE_SANITIZE_FLAGS "")
set(TP_MODE_SANITIZE_FLAGS "")
set(DORIS_MODE_DEFINES "")
set(DORIS_SANITIZER_BUILD OFF)
set(DORIS_IN_TREE_LIBCXX OFF)
set(DORIS_IN_TREE_OPENMP OFF)
set(DORIS_SANITIZER_DYNAMIC_GLIBC OFF)
if (NOT DEFINED USE_IN_TREE_LIBCXX)
    set(USE_IN_TREE_LIBCXX ON)
endif()

# Third party never asserts: the prebuilt libraries were always NDEBUG, and some
# of them (rocksdb, abseil) change class layout with NDEBUG, so a mixed setting
# would be an ODR violation across the link.
set(_tp_dbg "-g -DNDEBUG")

if (CMAKE_BUILD_TYPE STREQUAL "RELEASE")
    set(DORIS_MODE_OPT_FLAGS "-O3 -DNDEBUG")
    set(TP_MODE_OPT_FLAGS "-O3 -DNDEBUG")
elseif (CMAKE_BUILD_TYPE STREQUAL "DEBUG")
    if (OS_MACOSX AND ARCH_ARM)
        # -O0 meets ARM64 branch-out-of-range errors when linking tcmalloc.
        set(DORIS_MODE_OPT_FLAGS "-Og")
    else()
        set(DORIS_MODE_OPT_FLAGS "-O0")
    endif()
    set(TP_MODE_OPT_FLAGS "-O2 ${_tp_dbg}")
elseif (CMAKE_BUILD_TYPE STREQUAL "ASAN")
    set(DORIS_SANITIZER_BUILD ON)
    set(DORIS_MODE_OPT_FLAGS "-O0")
    if (NOT DEFINED DORIS_ASAN_ENABLE_UBSAN)
        set(DORIS_ASAN_ENABLE_UBSAN ON)
    endif()
    if (DORIS_ASAN_ENABLE_UBSAN)
        set(DORIS_MODE_SANITIZE_FLAGS "-fsanitize=address -fsanitize=undefined -fno-sanitize=float-cast-overflow")
        if (COMPILER_CLANG AND UBSAN_IGNORELIST)
            string(APPEND DORIS_MODE_SANITIZE_FLAGS " -fsanitize-ignorelist=${UBSAN_IGNORELIST}")
        endif()
        set(DORIS_MODE_DEFINES "-DUNDEFINED_BEHAVIOR_SANITIZER -DADDRESS_SANITIZER -DNDEBUG_SANITIZER")
    else()
        set(DORIS_MODE_SANITIZE_FLAGS "-fsanitize=address")
        set(DORIS_MODE_DEFINES "-DADDRESS_SANITIZER -DNDEBUG_SANITIZER")
    endif()
    # Keep -DNDEBUG_SANITIZER identical across Doris and third-party TUs so
    # Abseil's ABSL_BTREE_ENABLE_GENERATIONS layout matches across s2geometry/BE.
    set(TP_MODE_SANITIZE_FLAGS "-fsanitize=address -DADDRESS_SANITIZER -DNDEBUG_SANITIZER")
    set(TP_MODE_OPT_FLAGS "-O1 ${_tp_dbg}")
elseif (CMAKE_BUILD_TYPE STREQUAL "ASAN_UT")
    set(DORIS_SANITIZER_BUILD ON)
    set(DORIS_MODE_OPT_FLAGS "-O0")
    set(DORIS_MODE_SANITIZE_FLAGS "-fsanitize=address")
    set(TP_MODE_SANITIZE_FLAGS "-fsanitize=address -DADDRESS_SANITIZER -DNDEBUG_SANITIZER")
    set(DORIS_MODE_DEFINES "-DADDRESS_SANITIZER -DNDEBUG_SANITIZER")
    set(TP_MODE_OPT_FLAGS "-O1 ${_tp_dbg}")
elseif (CMAKE_BUILD_TYPE STREQUAL "LSAN")
    set(DORIS_SANITIZER_BUILD ON)
    set(DORIS_MODE_OPT_FLAGS "-O0")
    set(DORIS_MODE_SANITIZE_FLAGS "-fsanitize=leak")
    set(TP_MODE_SANITIZE_FLAGS "-fsanitize=leak -DLEAK_SANITIZER")
    set(DORIS_MODE_DEFINES "-DLEAK_SANITIZER")
    set(TP_MODE_OPT_FLAGS "-O1 ${_tp_dbg}")
elseif (CMAKE_BUILD_TYPE STREQUAL "UBSAN")
    set(DORIS_SANITIZER_BUILD ON)
    set(DORIS_MODE_OPT_FLAGS "-O0")
    set(DORIS_MODE_SANITIZE_FLAGS "-fno-wrapv -fsanitize=undefined")
    # -mcmodel=medium is an x86_64 code-model flag for large final binaries
    # (unsupported on ARM64); on x86_64 both sides must use the same code model.
    if (ARCH_AMD64)
        string(APPEND DORIS_MODE_SANITIZE_FLAGS " -mcmodel=medium")
        set(TP_MODE_SANITIZE_FLAGS "-mcmodel=medium -DUNDEFINED_BEHAVIOR_SANITIZER")
    else()
        set(TP_MODE_SANITIZE_FLAGS "-DUNDEFINED_BEHAVIOR_SANITIZER")
    endif()
    set(DORIS_MODE_DEFINES "-DUNDEFINED_BEHAVIOR_SANITIZER")
    set(TP_MODE_OPT_FLAGS "-O1 ${_tp_dbg}")
elseif (CMAKE_BUILD_TYPE STREQUAL "TSAN")
    if (OS_LINUX AND NOT COMPILER_CLANG)
        message(FATAL_ERROR "TSAN on Linux needs clang: it builds LLVM's libc++ and OpenMP from source")
    endif()
    set(DORIS_SANITIZER_BUILD ON)
    # -O0 overflows the BE stack at startup: https://github.com/apache/doris/issues/8868
    set(DORIS_MODE_OPT_FLAGS "-O1")
    set(DORIS_MODE_SANITIZE_FLAGS "-fsanitize=thread")
    # Clang does not predefine __SANITIZE_THREAD__; keep -DTHREAD_SANITIZER identical
    # between thirdparty (e.g. protobuf MapFieldBase::seq1_/seq2_, brpc, phmap) and Doris.
    set(TP_MODE_SANITIZE_FLAGS "-fsanitize=thread -DTHREAD_SANITIZER")
    set(DORIS_MODE_DEFINES "-DTHREAD_SANITIZER")
    set(TP_MODE_OPT_FLAGS "-O1 ${_tp_dbg}")
    if (OS_LINUX)
        set(DORIS_IN_TREE_LIBCXX ON)
        set(DORIS_IN_TREE_OPENMP ON)
        set(DORIS_SANITIZER_DYNAMIC_GLIBC ON)
    endif()
elseif (CMAKE_BUILD_TYPE STREQUAL "MSAN")
    if (NOT OS_LINUX OR NOT COMPILER_CLANG)
        message(FATAL_ERROR "MSAN is only supported with clang on Linux")
    endif()
    set(DORIS_SANITIZER_BUILD ON)
    # MSan is too slow to be useful at -O0.
    set(DORIS_MODE_OPT_FLAGS "-O1")
    set(DORIS_MODE_SANITIZE_FLAGS
        "-fsanitize=memory -fsanitize-memory-track-origins=2 -fsanitize-memory-use-after-dtor -fsanitize-recover=memory -fsanitize-ignorelist=${DORIS_REPO_DIR}/conf/msan_ignorelist.txt")
    set(TP_MODE_SANITIZE_FLAGS "${DORIS_MODE_SANITIZE_FLAGS} -DMEMORY_SANITIZER -DNDEBUG_SANITIZER")
    set(DORIS_MODE_DEFINES "-DMEMORY_SANITIZER -DNDEBUG_SANITIZER")
    set(TP_MODE_OPT_FLAGS "-O1 ${_tp_dbg}")
    set(DORIS_IN_TREE_LIBCXX ON)
    set(DORIS_IN_TREE_OPENMP ON)
    set(DORIS_SANITIZER_DYNAMIC_GLIBC ON)
endif()

# THIRDPARTY_OPT_LEVEL replaces only the -O part of the third-party flags, e.g.
# THIRDPARTY_OPT_LEVEL=-O0 ./build.sh --be --debug to step into arrow.
if (DEFINED ENV{THIRDPARTY_OPT_LEVEL} AND NOT "$ENV{THIRDPARTY_OPT_LEVEL}" STREQUAL "")
    set(_tp_opt_override "$ENV{THIRDPARTY_OPT_LEVEL}")
elseif (DEFINED THIRDPARTY_OPT_LEVEL AND NOT "${THIRDPARTY_OPT_LEVEL}" STREQUAL "")
    set(_tp_opt_override "${THIRDPARTY_OPT_LEVEL}")
else()
    set(_tp_opt_override "")
endif()
if (_tp_opt_override)
    string(REGEX REPLACE "-O[0-3sgz]" "${_tp_opt_override}" TP_MODE_OPT_FLAGS "${TP_MODE_OPT_FLAGS}")
endif()
unset(_tp_opt_override)

# Instrumented builds cannot interpose a custom allocator or an unwinder that
# the runtime does not see.
if (CMAKE_BUILD_TYPE MATCHES "^(ASAN|ASAN_UT|LSAN|TSAN|MSAN)$")
    set(USE_JEMALLOC OFF)
endif()
if (CMAKE_BUILD_TYPE STREQUAL "MSAN" OR CMAKE_BUILD_TYPE STREQUAL "TSAN")
    set(USE_UNWIND OFF)
    set(GLIBC_COMPATIBILITY OFF)
    # The Rust readers (lance_c, paimon_c) cannot be built with the same
    # instrumentation, and every byte or lock they touch would be a false report.
    set(BUILD_RUST_READERS OFF)
endif()
if (OS_LINUX AND USE_LIBCPP AND USE_IN_TREE_LIBCXX AND COMPILER_CLANG)
    set(DORIS_IN_TREE_LIBCXX ON)
endif()
if (DORIS_IN_TREE_LIBCXX)
    set(USE_LIBCPP ON)
elseif (OS_LINUX AND USE_LIBCPP)
    # Third-party code would use the toolchain's libstdc++ and not link with Doris.
    message(FATAL_ERROR "USE_LIBCPP=ON on Linux needs clang and USE_IN_TREE_LIBCXX=ON; use USE_LIBCPP=OFF for libstdc++")
endif()
set(DORIS_INSTRUMENTED_LIBCXX "${DORIS_IN_TREE_LIBCXX}")

if (NOT DORIS_BUILD_MODE_LOGGED)
    set(DORIS_BUILD_MODE_LOGGED ON)
    message(STATUS "Doris build mode ${CMAKE_BUILD_TYPE}: doris='${DORIS_MODE_OPT_FLAGS} ${DORIS_MODE_SANITIZE_FLAGS}' "
                   "thirdparty='${TP_MODE_OPT_FLAGS} ${TP_MODE_SANITIZE_FLAGS}' arch='${DORIS_ARCH_FLAGS}' "
                   "in_tree_libcxx=${DORIS_IN_TREE_LIBCXX} in_tree_openmp=${DORIS_IN_TREE_OPENMP}")
endif()
