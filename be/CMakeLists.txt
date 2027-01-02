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

cmake_minimum_required(VERSION 3.25)

project(doris CXX C ASM)

# Write compile_commands.json
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
# set platforms

if (CMAKE_SYSTEM_PROCESSOR MATCHES "amd64|x86_64")
    set (ARCH_AMD64 1)
endif ()
if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64.*|AARCH64.*|arm64.*)")
    set (ARCH_AARCH64 1)
endif ()
if (ARCH_AARCH64 OR CMAKE_SYSTEM_PROCESSOR MATCHES "arm")
    set (ARCH_ARM 1)
endif ()
if (CMAKE_LIBRARY_ARCHITECTURE MATCHES "i386")
    set (ARCH_I386 1)
endif ()
if ((ARCH_ARM AND NOT ARCH_AARCH64) OR ARCH_I386)
    message (FATAL_ERROR "32bit platforms are not supported")
endif ()

if (CMAKE_SYSTEM_PROCESSOR MATCHES "^(ppc64le.*|PPC64LE.*)")
    set (ARCH_PPC64LE 1)
endif ()

if (CMAKE_SYSTEM_NAME MATCHES "Linux")
    set (OS_LINUX 1)
    # No space after -D: "-D OS_LINUX" becomes two argv entries in some
    # generators, and the dangling "-D" then swallows the next flag
    # (doris_be_test lost its -fno-access-control this way).
    add_definitions(-DOS_LINUX)
elseif (CMAKE_SYSTEM_NAME MATCHES "Darwin")
    set (OS_MACOSX 1)
    add_definitions(-DOS_MACOSX)
endif ()

if (OS_MACOSX)
    add_definitions(-DBOOST_PROCESS_POSIX_NO_SIGTIMEDWAIT -UBOOST_POSIX_HAS_SIGTIMEDWAIT)
endif()

if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    set (COMPILER_GCC 1)
    option(ENABLE_PCH "enable pch" OFF)
elseif (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    set (COMPILER_CLANG 1)
    set (__COMPILER_CLANG 1)
    option(ENABLE_PCH "enable pch" ON)
endif ()

# Set boost/stacktrace use backtrace api to unwind
if (NOT OS_MACOSX)
    add_definitions(-DBOOST_STACKTRACE_USE_BACKTRACE)
else()
    add_definitions(-DBOOST_STACKTRACE_USE_NOOP)
endif()

# enable glog custom prefix
add_definitions(-DGLOG_CUSTOM_PREFIX_SUPPORT)

# Options
option(GLIBC_COMPATIBILITY "Enable compatibility with older glibc libraries." ON)
if (COMPILER_CLANG)
    option(USE_LIBCPP "Use libc++" ON)
else()
    option(USE_LIBCPP "Use libc++" OFF)
endif()
option(USE_JEMALLOC "Use jemalloc" ON)
option(USE_AVX2 "Enable AVX2 instructions on x86_64" ON)
if (NOT DEFINED ARM_MARCH OR "${ARM_MARCH}" STREQUAL "")
    set(ARM_MARCH "armv8-a+crc")
endif()
# Merge groups of .cpp files into jumbo translation units for much faster full
# builds. Turn OFF for precise per-file diagnostics, per-file tooling
# (clang-tidy/coverage), or the finest-grained incremental rebuilds.
option(ENABLE_UNITY_BUILD "Enable CMake unity builds for BE targets" ON)
# Normalize to a strict ON/OFF. Every pilot target sets its UNITY_BUILD property
# unconditionally from this value: OFF must be an explicit OFF, otherwise a
# cache that also carries CMake's own CMAKE_UNITY_BUILD=ON leaves the property
# ON (it initializes UNITY_BUILD at add_library time) and the escape hatch does
# nothing.
if (ENABLE_UNITY_BUILD)
    set(DORIS_UNITY_BUILD ON)
else()
    set(DORIS_UNITY_BUILD OFF)
endif()
if (OS_MACOSX)
    set(GLIBC_COMPATIBILITY OFF)
    set(USE_LIBCPP ON)
    set(USE_UNWIND OFF)
else()
    set(USE_UNWIND ON)
endif()

if (DISPLAY_BUILD_TIME)
    set_property(GLOBAL PROPERTY RULE_LAUNCH_COMPILE "time -f 'TimeUsage: real=%es, user=%Us, sys=%Ss'")
endif()

if (BUILD_FILE_CACHE_MICROBENCH_TOOL)
    add_definitions(-DBE_TEST)
    add_definitions(-DBUILD_FILE_CACHE_MICROBENCH_TOOL)
    add_definitions(-DBE_BENCHMARK)
endif()

message(STATUS "GLIBC_COMPATIBILITY is ${GLIBC_COMPATIBILITY}")
message(STATUS "USE_LIBCPP is ${USE_LIBCPP}")
message(STATUS "USE_JEMALLOC is ${USE_JEMALLOC}")
message(STATUS "USE_UNWIND is ${USE_UNWIND}")
message(STATUS "ENABLE_PCH is ${ENABLE_PCH}")
message(STATUS "ENABLE_UNITY_BUILD is ${ENABLE_UNITY_BUILD}")
message(STATUS "USE_AVX2 is ${USE_AVX2}")

# set CMAKE_BUILD_TYPE
if (NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE RELEASE)
endif()

string(TOUPPER ${CMAKE_BUILD_TYPE} CMAKE_BUILD_TYPE)
message(STATUS "Build type is ${CMAKE_BUILD_TYPE}")

# set CMAKE_BUILD_TARGET_ARCH
# use `lscpu | grep 'Architecture' | awk '{print $2}'` only support system which language is en_US.UTF-8
if (CMAKE_CROSSCOMPILING AND CMAKE_SYSTEM_PROCESSOR)
    set(CMAKE_BUILD_TARGET_ARCH "${CMAKE_SYSTEM_PROCESSOR}")
else()
    execute_process(COMMAND bash "-c" "uname -m"
                    OUTPUT_VARIABLE
                    CMAKE_BUILD_TARGET_ARCH
                    OUTPUT_STRIP_TRAILING_WHITESPACE)
endif()
message(STATUS "Build target arch is ${CMAKE_BUILD_TARGET_ARCH}")

if ("${CMAKE_BUILD_TARGET_ARCH}" STREQUAL "aarch64" OR "${CMAKE_BUILD_TARGET_ARCH}" STREQUAL "arm64")
    set (ARCH_ARM 1)
endif()

# Set dirs
set(BASE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
get_filename_component(DORIS_REPO_DIR "${BASE_DIR}/.." ABSOLUTE)
if (NOT DEFINED ENV{DORIS_HOME} OR "$ENV{DORIS_HOME}" STREQUAL "")
    set(ENV{DORIS_HOME} "${DORIS_REPO_DIR}")
endif()
message(STATUS "DORIS_HOME is $ENV{DORIS_HOME}")
set(BUILD_DIR "${CMAKE_CURRENT_BINARY_DIR}")
if (NOT DEFINED GENSRC_DIR)
    set(GENSRC_DIR "${CMAKE_CURRENT_BINARY_DIR}/gensrc")
endif()
set(COMMON_SRC_DIR "${BASE_DIR}/../common")
set(SRC_DIR "${BASE_DIR}/src/")
set(TEST_DIR "${BASE_DIR}/test/")
set(OUTPUT_DIR "${BASE_DIR}/output")
if (NOT DEFINED ENV{DORIS_THIRDPARTY})
    set(ENV{DORIS_THIRDPARTY} "$ENV{DORIS_HOME}/thirdparty")
endif()
if (NOT DEFINED UBSAN_IGNORELIST AND EXISTS "${DORIS_REPO_DIR}/conf/ubsan_ignorelist.txt")
    set(UBSAN_IGNORELIST "${DORIS_REPO_DIR}/conf/ubsan_ignorelist.txt")
endif()

option(BUILD_RUST_READERS "Build Rust FFI static libraries (lance_c, paimon_c)" ON)
include("${DORIS_REPO_DIR}/cmake/build_mode.cmake")
include("${DORIS_REPO_DIR}/cmake/reproducible_build.cmake")
include("${DORIS_REPO_DIR}/cmake/linker_and_debug.cmake")
if (BUILD_RUST_READERS)
    add_definitions(-DDORIS_ENABLE_RUST_READERS)
endif()

if (NOT DEFINED THIRDPARTY_DIR)
    set(THIRDPARTY_DIR "${CMAKE_CURRENT_BINARY_DIR}/thirdparty/installed")
endif()
message(STATUS "THIRDPARTY_DIR is ${THIRDPARTY_DIR}")

# Build-hygiene gates: seconds-level, zero-build-dependency text checks that
# keep the backend's compile-time invariants from regressing (header layering
# rules and budgets, extern-template pairing, unity-skip coverage for
# test-included sources). Running them at configure time makes a violation a
# build error on every path that builds the BE -- CI, build.sh, the UT build --
# with no separate wiring, and it fails in the first seconds instead of
# somewhere inside a long compile. Every failure message carries the mechanism
# and the fix path; see build-support/check-build-hygiene.sh.
option(ENABLE_BUILD_HYGIENE "Run the build-hygiene gates at configure time" ON)
message(STATUS "ENABLE_BUILD_HYGIENE is ${ENABLE_BUILD_HYGIENE}")
if (ENABLE_BUILD_HYGIENE)
    execute_process(
        COMMAND bash "${BASE_DIR}/../build-support/check-build-hygiene.sh"
        ERROR_VARIABLE BUILD_HYGIENE_ERRORS
        RESULT_VARIABLE BUILD_HYGIENE_RESULT
    )
    if (NOT BUILD_HYGIENE_RESULT EQUAL 0)
        message(FATAL_ERROR
            "build-hygiene gates failed (exit ${BUILD_HYGIENE_RESULT}):\n"
            "${BUILD_HYGIENE_ERRORS}"
            "Fix the violation (each message ends with its fix path), or "
            "configure with -DENABLE_BUILD_HYGIENE=OFF to bypass in an "
            "emergency.")
    endif()
endif()

option(MAKE_TEST "ON for make unit test or OFF for not" OFF)
message(STATUS "make test: ${MAKE_TEST}")
option(BUILD_BENCHMARK "ON for make google benchmark or OFF for not" OFF)
message(STATUS "make benchmark: ${BUILD_BENCHMARK}")

option(BUILD_FS_BENCHMARK "ON for building fs benchmark tool or OFF for not" OFF)
message(STATUS "build fs benchmark tool: ${BUILD_FS_BENCHMARK}")

option(BUILD_TASK_EXECUTOR_SIMULATOR "ON for building task executor simulator or OFF for not" OFF)
message(STATUS "build task executor simulator: ${BUILD_TASK_EXECUTOR_SIMULATOR}")

option(BUILD_FILE_CACHE_LRU_TOOL "ON for building file cache lru tool or OFF for not" OFF)
message(STATUS "build file cache lru tool: ${BUILD_FILE_CACHE_LRU_TOOL}")

option(ENABLE_TDE "Enable TDE feature module" OFF)
set(TDE_MODULE_DIR "" CACHE STRING "TDE feature module directory under be/src")
option(ENABLE_TLS "Enable TLS feature module" OFF)
set(TLS_MODULE_DIR "" CACHE STRING "TLS feature module directory under be/src")
option(ENABLE_VARIANT_NESTED_GROUP "Enable Variant NestedGroup feature module" OFF)
set(VARIANT_NESTED_GROUP_MODULE_DIR "" CACHE STRING "Variant NestedGroup feature module directory under be/src")

# Allow BE_* prefixed overrides when BE and Cloud share the root CMake cache.
if (DEFINED BE_ENABLE_TDE)
    set(ENABLE_TDE "${BE_ENABLE_TDE}")
endif()
if (DEFINED BE_TDE_MODULE_DIR)
    set(TDE_MODULE_DIR "${BE_TDE_MODULE_DIR}")
endif()
if (DEFINED BE_ENABLE_TLS)
    set(ENABLE_TLS "${BE_ENABLE_TLS}")
endif()
if (DEFINED BE_TLS_MODULE_DIR)
    set(TLS_MODULE_DIR "${BE_TLS_MODULE_DIR}")
endif()
if (DEFINED BE_ENABLE_VARIANT_NESTED_GROUP)
    set(ENABLE_VARIANT_NESTED_GROUP "${BE_ENABLE_VARIANT_NESTED_GROUP}")
endif()
if (DEFINED BE_VARIANT_NESTED_GROUP_MODULE_DIR)
    set(VARIANT_NESTED_GROUP_MODULE_DIR "${BE_VARIANT_NESTED_GROUP_MODULE_DIR}")
endif()

if (ENABLE_TDE AND "${TDE_MODULE_DIR}" STREQUAL "")
    message(FATAL_ERROR "ENABLE_TDE requires TDE_MODULE_DIR")
endif()
if (ENABLE_TLS AND "${TLS_MODULE_DIR}" STREQUAL "")
    message(FATAL_ERROR "ENABLE_TLS requires TLS_MODULE_DIR")
endif()
if (ENABLE_VARIANT_NESTED_GROUP AND "${VARIANT_NESTED_GROUP_MODULE_DIR}" STREQUAL "")
    message(FATAL_ERROR "ENABLE_VARIANT_NESTED_GROUP requires VARIANT_NESTED_GROUP_MODULE_DIR")
endif()

set(CMAKE_SKIP_RPATH TRUE)
set(Boost_USE_STATIC_LIBS ON)
set(Boost_USE_STATIC_RUNTIME ON)

# Set if use libazure or not
option(BUILD_AZURE "ON for building azure support for BE or OFF for not" OFF)
message(STATUS "build azure: ${BUILD_AZURE}")
if(BUILD_AZURE STREQUAL "ON")
    add_definitions(-DUSE_AZURE)
endif()

set(GPERFTOOLS_HOME "${THIRDPARTY_DIR}/gperftools")

# Build every third-party C/C++ dependency and gensrc schema target from source
# inside the same Ninja graph (reused when already added by root CMakeLists.txt).
list(PREPEND CMAKE_MODULE_PATH "${DORIS_REPO_DIR}/thirdparty/cmake/shims")
if (NOT TARGET tp_headers)
    add_subdirectory("${DORIS_REPO_DIR}/thirdparty" "${CMAKE_CURRENT_BINARY_DIR}/thirdparty" EXCLUDE_FROM_ALL)
    set(TP_SUPPRESS_INSTALL OFF)
    doris_relativize_staged_symlinks("${THIRDPARTY_DIR}")
endif()
if (NOT TARGET doris_gensrc)
    add_subdirectory("${DORIS_REPO_DIR}/gensrc" "${GENSRC_DIR}")
endif()

if (DORIS_IN_TREE_LIBCXX)
    add_compile_options("$<$<COMPILE_LANGUAGE:CXX>:SHELL:${DORIS_LIBCXX_CXX_FLAGS}>")
    if (DORIS_SANITIZER_DYNAMIC_GLIBC)
        # Use directory LINK_OPTIONS (via add_link_options) rather than
        # CMAKE_EXE_LINKER_FLAGS so FindOpenMP's try_compile(-v) parser does
        # not misparse `-l:libc.so.6` as a library named `-l:libc`.
        add_link_options("LINKER:--no-as-needed,-l:libc.so.6,-l:libm.so.6")
    endif()
endif()

# Set Boost
set(Boost_DEBUG FALSE)
set(Boost_USE_MULTITHREADED ON)
set(Boost_ROOT ${THIRDPARTY_DIR})
set(Boost_NO_BOOST_CMAKE OFF)
set(BOOST_VERSION "1.81.0")

if (NOT APPLE)
    find_package(Boost ${BOOST_VERSION} REQUIRED COMPONENTS system date_time)
    find_package(Boost ${BOOST_VERSION} REQUIRED COMPONENTS system container)
else()
    find_package(Boost ${BOOST_VERSION} COMPONENTS system date_time)
    find_package(Boost ${BOOST_VERSION} COMPONENTS system container)
endif()

include (cmake/thirdparty.cmake)

set(THRIFT_COMPILER "${TP_THRIFT_EXECUTABLE}")

set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
set(BUILD_JAVA OFF)
set(BUILD_CPP_TESTS OFF)
set(STOP_BUILD_ON_WARNING OFF)
set(BUILD_LIBHDFSPP OFF)
SET(PROTOBUF_HOME "${THIRDPARTY_DIR}")
SET(SNAPPY_HOME "${THIRDPARTY_DIR}")
SET(LZ4_HOME "${THIRDPARTY_DIR}")
SET(LZ4_INCLUDE_DIR "${THIRDPARTY_DIR}/include")
SET(ZLIB_HOME "${THIRDPARTY_DIR}")
SET(ZLIB_USE_STATIC_LIBS ON)
SET(ZLIB_ROOT "${THIRDPARTY_DIR}")
find_package(ZLIB)
find_package(Snappy)
find_package(Protobuf)
find_package(lz4)
find_package(zstd)
find_package(Roaring)
SET(ZSTD_HOME "${THIRDPARTY_DIR}")
SET(ZSTD_INCLUDE_DIR "${THIRDPARTY_DIR}/include")
SET(CONTRIB_PATH "${PROJECT_SOURCE_DIR}/../contrib")

# Apply third-party optimization + sanitizer flags to contrib C/C++ subprojects
# (datasketches-cpp, apache-orc, clucene) before Doris's strict -Werror flags.
set(CMAKE_CXX_FLAGS "${DORIS_ARCH_FLAGS} ${TP_MODE_OPT_FLAGS} ${TP_MODE_SANITIZE_FLAGS}")
set(CMAKE_C_FLAGS "${CMAKE_CXX_FLAGS}")
foreach(_cfg_lang C CXX)
    set(CMAKE_${_cfg_lang}_FLAGS_${CMAKE_BUILD_TYPE} "")
endforeach()
set(NEEDS_Z_PREFIX 0 CACHE INTERNAL "")
foreach(_orc_probe
        HAS_PREAD
        HAS_STRPTIME
        HAS_BUILTIN_OVERFLOW_CHECK
        HAS_DIAGNOSTIC_PUSH
        HAS_STD_ISNAN
        HAS_DOUBLE_TO_STRING
        HAS_INT64_TO_STRING
        HAS_PRE_1970
        HAS_POST_2038)
    set(${_orc_probe} 1 CACHE INTERNAL "")
endforeach()
if (USE_LIBCPP)
    set(_CL_HAVE_TR1_UNORDERED_MAP 0 CACHE INTERNAL "")
    set(_CL_HAVE_TR1_UNORDERED_SET 0 CACHE INTERNAL "")
endif()

set(BUILD_TESTS OFF)
add_subdirectory(
    ${CONTRIB_PATH}/datasketches-cpp
    ${PROJECT_BINARY_DIR}/datasketches-cpp
    EXCLUDE_FROM_ALL)
target_include_directories(
    hll SYSTEM INTERFACE $<BUILD_INTERFACE:${CONTRIB_PATH}/datasketches-cpp/hll/include>)
target_include_directories(
    common SYSTEM INTERFACE $<BUILD_INTERFACE:${CONTRIB_PATH}/datasketches-cpp/common/include>)

# Out of source build need to set the binary dir
add_subdirectory(${CONTRIB_PATH}/apache-orc ${PROJECT_BINARY_DIR}/apache-orc EXCLUDE_FROM_ALL)
target_compile_options(orc PRIVATE -fno-omit-frame-pointer -Wno-implicit-fallthrough -w)
foreach(orc_tool
        orc-contents
        orc-metadata
        orc-statistics
        orc-scan
        orc-memory
        timezone-dump
        csv-import)
    if (TARGET ${orc_tool})
        target_compile_options(${orc_tool} PRIVATE -fno-omit-frame-pointer)
    endif()
endforeach()

option(BUILD_STATIC_LIBRARIES "Build static libraries" ON)
option(BUILD_SHARED_LIBRARIES "Build shared libraries" OFF)
option(BUILD_CONTRIBS_LIB "Build contribs lib" ON)

set(BOOST_ROOT "${THIRDPARTY_DIR}")
set(Roaring_ROOT "${THIRDPARTY_DIR}")
set(USE_STAT64 0)

# disable clucene bthread supported.
set(USE_BTHREAD OFF)

# Out of source build need to set the binary dir.
# Temporarily pass -l:libc.so.6 in CMAKE_EXE_LINKER_FLAGS for clucene's
# CHECK_CXX_SOURCE_RUNS probes under TSAN/MSAN (ldb_toolchain's static
# getauxval shim calls open() before __tsan::Initialize sets REAL(open)),
# then restore CMAKE_EXE_LINKER_FLAGS so FindOpenMP's try_compile(-v) parser
# in faiss does not misparse `-l:libc.so.6`.
set(_saved_clucene_exe_linker_flags "${CMAKE_EXE_LINKER_FLAGS}")
if (DORIS_SANITIZER_DYNAMIC_GLIBC)
    string(APPEND CMAKE_EXE_LINKER_FLAGS " -Wl,--no-as-needed,-l:libc.so.6,-l:libm.so.6")
endif()
add_subdirectory(${CONTRIB_PATH}/clucene ${PROJECT_BINARY_DIR}/clucene EXCLUDE_FROM_ALL)
set(CMAKE_EXE_LINKER_FLAGS "${_saved_clucene_exe_linker_flags}")
unset(_saved_clucene_exe_linker_flags)

set(clucene_options -fno-omit-frame-pointer -w -Wall)
if (COMPILER_CLANG)
    set(clucene_options ${clucene_options} -Wno-c++11-narrowing)
else ()
    set(clucene_options ${clucene_options} -Wno-narrowing)
endif()

target_compile_options(clucene-core-static PRIVATE ${clucene_options})
target_compile_options(clucene-shared-static PRIVATE ${clucene_options})
target_compile_options(clucene-contribs-lib PRIVATE ${clucene_options})

install(DIRECTORY
    ${CONTRIB_PATH}/clucene/src/contribs-lib/CLucene/analysis/jieba/dict
    DESTINATION ${OUTPUT_DIR})

install(DIRECTORY
    ${BASE_DIR}/dict/icu/uax29
    DESTINATION ${OUTPUT_DIR}/dict/icu)

install(DIRECTORY
    ${BASE_DIR}/dict/ik
    DESTINATION ${OUTPUT_DIR}/dict)

install(DIRECTORY
    ${BASE_DIR}/dict/pinyin
    DESTINATION ${OUTPUT_DIR}/dict)

# Japanese kuromoji dictionary. A real build always requires it the
# binary files. However, Unit-test builds (MAKE_TEST=ON) skip it entirely as they don't
# package for real use.
if (NOT MAKE_TEST)
    install(CODE "
        foreach(_kmj_f
                \"${BASE_DIR}/dict/kuromoji/system.bin\"
                \"${BASE_DIR}/dict/kuromoji/matrix.bin\"
                \"${BASE_DIR}/dict/kuromoji/chardef.bin\"
                \"${BASE_DIR}/dict/kuromoji/unkdict.bin\")
            if(NOT EXISTS \"\${_kmj_f}\")
                message(FATAL_ERROR \"kuromoji dictionary file \${_kmj_f} is missing; build the 'kuromoji_dict' target (stage mecab-ipadic via thirdparty) before packaging.\")
            endif()
        endforeach()
    ")
    install(DIRECTORY
        ${BASE_DIR}/dict/kuromoji
        DESTINATION ${OUTPUT_DIR}/dict)
endif()

# Check if functions are supported in this platform. All flags will generated
# in gensrc/build/common/env_config.h.
# You can check funcion here which depends on platform. Don't forget add this
# to be/src/common/env_config.h.in
include(CheckFunctionExists)
check_function_exists(sched_getcpu HAVE_SCHED_GETCPU)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_C_STANDARD 17)

add_compile_options(${DORIS_PATH_REMAP_FLAGS})

add_compile_options(-g
                    -gdwarf-5
                    -Wall
                    -Wextra
                    -Werror
                    -Wundef
                    -pthread
                    -fstrict-aliasing
                    -fno-omit-frame-pointer
                    $<$<COMPILE_LANGUAGE:CXX>:-Wnon-virtual-dtor>)
if (DORIS_SPLIT_DWARF_COMPILE_FLAGS)
    add_compile_options("$<$<COMPILE_LANGUAGE:C,CXX>:${DORIS_SPLIT_DWARF_COMPILE_FLAGS}>")
endif()

# Faster dev compiles: DORIS_DEV_DEBUG_INFO=line-tables keeps only the line
# tables (enough for stack traces and perf) instead of full debug info; 'full'
# asks for the default full DWARF explicitly, which is what run-be-ut.sh needs
# to be overridable with, since UT builds default to line-tables.
# It must be appended after the -g/-gdwarf-5 above: clang lets the last debug-info
# flag win, and this keeps the default command line unchanged.
if ("${CMAKE_BUILD_TYPE}" STREQUAL "MSAN" AND COMPILER_CLANG)
    # Must appear after -gdwarf-5 above so GNU addr2line in minimal runtime
    # containers can symbolize MSan stacks without DWARF5 FORM 0x25 errors.
    add_compile_options(-gdwarf-4)
    if ("${DORIS_DEV_DEBUG_INFO}" STREQUAL "")
        set(DORIS_DEV_DEBUG_INFO "line-tables")
    endif()
endif()
if ("${DORIS_DEV_DEBUG_INFO}" STREQUAL "line-tables")
    if (NOT COMPILER_CLANG)
        message(FATAL_ERROR "DORIS_DEV_DEBUG_INFO=line-tables requires clang")
    endif()
    add_compile_options(-gline-tables-only)
elseif (NOT "${DORIS_DEV_DEBUG_INFO}" STREQUAL "" AND NOT "${DORIS_DEV_DEBUG_INFO}" STREQUAL "full")
    message(FATAL_ERROR "Unknown DORIS_DEV_DEBUG_INFO value: ${DORIS_DEV_DEBUG_INFO} (supported: line-tables, full)")
endif()

add_compile_options(-Wno-unused-parameter
                    -Wno-sign-compare)

if (COMPILER_GCC)
    if (CMAKE_CXX_COMPILER_VERSION VERSION_LESS "11.1")
        message(FATAL_ERROR "Need GCC version at least 11.1")
    endif()

    add_compile_options(-fdiagnostics-color=always
                        -Wno-nonnull
                        -Wno-stringop-overread
                        -Wno-stringop-overflow
                        -Wno-array-bounds
                        -Wno-maybe-uninitialized)
endif ()

if (COMPILER_CLANG)
    if (CMAKE_CXX_COMPILER_VERSION VERSION_LESS "16")
        message(FATAL_ERROR "Need Clang version at least 16")
    endif()

    add_compile_options(-fcolor-diagnostics
                        -Wpedantic
                        -Wshadow
                        -Wshadow-field
                        -Wunused
                        -Wunused-exception-parameter
                        -Wunused-volatile-lvalue
                        -Wunused-template
                        -Wunused-member-function
                        -Wunused-macros
                        -Wconversion
                        -Wthread-safety)
    if (NOT CMAKE_CROSSCOMPILING)
        # Host toolchain wrappers (such as ldb_toolchain's bin/clang++) prepend
        # host --gcc-install-dir=... flags that Clang marks unused when targeting
        # non-GCC cross targets like Darwin.
        add_compile_options(-Wunused-command-line-argument)
    endif()
    add_compile_options(-Wno-gnu-statement-expression
                        -Wno-implicit-float-conversion
                        -Wno-sign-conversion
                        # libstdc++-15 puts `#pragma GCC unroll` on loops in its own
                        # headers (bits/stl_algobase.h); when a sanitizer/coverage
                        # build compiles at low optimization the unroller punts and
                        # clang's -Wpass-failed turns that missed *hint* into an
                        # -Werror failure. The diagnostic carries no correctness
                        # signal, so drop it.
                        -Wno-pass-failed)
    # clang 22 reports __COUNTER__ under -Wpedantic as a C2y extension
    # (-Wc2y-extensions). runtime_profile.h expands it to give two SCOPED_TIMER /
    # SCOPED_RAW_TIMER uses on the same line distinct names -- a long-standing
    # clang/gcc/MSVC extension that only reached the standard in C2y, and the
    # diagnostic carries no correctness signal. The c2y-extensions group only exists
    # from clang 19 on, and clang rejects an unknown -Wno- option like any other
    # unknown warning option (-Wunknown-warning-option, fatal under -Werror), so
    # clang 16-18 must not see the flag. It must also stay after -Wpedantic above:
    # a -Wpedantic later on the command line turns the group back on.
    if (CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL "19")
        add_compile_options(-Wno-c2y-extensions)
    endif()
    if (USE_LIBCPP)
        if (NOT DORIS_IN_TREE_LIBCXX)
            add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-stdlib=libc++>)
        endif()
        add_definitions(-DUSE_LIBCPP)
    endif()
endif ()

add_definitions(-D__STDC_FORMAT_MACROS
                    -DBOOST_DATE_TIME_POSIX_TIME_STD_CONFIG
                    -DBOOST_SYSTEM_NO_DEPRECATED
                    -DBOOST_UUID_RANDOM_PROVIDER_FORCE_POSIX=1
                    -DBRPC_ENABLE_CPU_PROFILER
                    -DS2_USE_GFLAGS
                    -DS2_USE_GLOG)

# Thrift requires these two definitions for some types that we use
add_definitions(-DHAVE_INTTYPES_H -DHAVE_NETINET_IN_H)

# Clang only looks for a PCH on the first -include. Decide per target:
# some reuse the BE PCH, some build their own, and some have none.
set(own_pch "$<BOOL:$<TARGET_PROPERTY:PRECOMPILE_HEADERS>>")
set(reused_pch "$<BOOL:$<TARGET_PROPERTY:PRECOMPILE_HEADERS_REUSE_FROM>>")
set(pch_disabled "$<BOOL:$<TARGET_PROPERTY:DISABLE_PRECOMPILE_HEADERS>>")
set(no_pch "$<OR:${pch_disabled},$<NOT:$<OR:${own_pch},${reused_pch}>>>")

# Mac specific definitions - needed for system headers and third-party libs
if (OS_MACOSX)
    add_definitions(-D_DARWIN_C_SOURCE)
    # macOS 27's math.h requests only INFINITY/NAN from float.h. libc++'s
    # float.h include guard then hides the remaining macros on later includes
    # (e.g. DBL_EPSILON in S2). Load float.h first inside each PCH and
    # force it on the command line only for C++ targets without a PCH.
    set(macos_pch_header <float.h>)
    add_compile_options("$<$<AND:$<COMPILE_LANGUAGE:CXX>,${no_pch}>:SHELL:-include float.h>")
endif()

if (RECORD_COMPILER_SWITCHES)
    add_compile_options(-frecord-gcc-switches)
endif()

# simd for architectures
if ("${CMAKE_BUILD_TARGET_ARCH}" STREQUAL "x86" OR "${CMAKE_BUILD_TARGET_ARCH}" STREQUAL "x86_64")
    add_compile_options(-msse4.2)
    add_definitions(-DLIBDIVIDE_SSE2)
    if (USE_AVX2)
        add_compile_options(-mavx2)
        add_definitions(-DUSE_AVX2)
        add_definitions(-DLIBDIVIDE_AVX2)
    endif()
endif()

if (ARCH_ARM)
    add_compile_options(-march=${ARM_MARCH})
    message(STATUS "ARM_MARCH is ${ARM_MARCH}")
    add_definitions(-DLIBDIVIDE_NEON)
endif()
SET(ARM_MARCH "${ARM_MARCH}")

if (ENABLE_INJECTION_POINT)
    set(CXX_COMMON_FLAGS "${CXX_COMMON_FLAGS} -DENABLE_INJECTION_POINT")
endif()

# Compile with jemalloc.
# Adding the option `USE_JEMALLOC=ON sh build.sh` when compiling can turn on building with jemalloc
if (USE_JEMALLOC)
    add_definitions(-DUSE_JEMALLOC)
endif()

# DWARF aranges power StackTrace::toString(..., "fast") on ELF whether frames
# come from libunwind (USE_UNWIND=ON) or libc backtrace() (USE_UNWIND=OFF, e.g. MSAN).
if (USE_UNWIND)
    add_definitions(-DUSE_UNWIND)
endif()
if (OS_LINUX AND COMPILER_CLANG)
    add_compile_options(-gdwarf-aranges)
endif()

message(STATUS "UBSAN_IGNORELIST is ${UBSAN_IGNORELIST}")

# Set Doris compile flags from cmake/build_mode.cmake so Doris and
# third-party code always agree on instrumentation.
set(CMAKE_CXX_FLAGS "${DORIS_MODE_OPT_FLAGS} ${DORIS_MODE_SANITIZE_FLAGS} ${DORIS_MODE_DEFINES}")
if ("${CMAKE_BUILD_TYPE}" MATCHES "^(TSAN|MSAN)$")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wno-missing-declarations")
endif()

# Add flags that are common across build types
set(CMAKE_CXX_FLAGS "${CXX_COMMON_FLAGS} ${CMAKE_CXX_FLAGS} ${EXTRA_CXX_FLAGS}")

set(CMAKE_C_FLAGS ${CMAKE_CXX_FLAGS})

add_subdirectory(${CONTRIB_PATH}/h3-cmake ${PROJECT_BINARY_DIR}/h3)
add_subdirectory(${CONTRIB_PATH}/ipnsort-cmake ${PROJECT_BINARY_DIR}/ipnsort)

# Set include dirs
include_directories(
    SYSTEM
    ${CONTRIB_PATH}/apache-orc/c++/include
    ${CMAKE_CURRENT_BINARY_DIR}/apache-orc/c++/include
)

# Not contribs-lib: only the BE UT links clucene-contribs-lib (TEST_LINK_LIBS), so its headers are
# on doris_be_test's include path alone (be/test/CMakeLists.txt).
include_directories(
    SYSTEM
    ${CMAKE_CURRENT_BINARY_DIR}/clucene/src/shared
    ${CONTRIB_PATH}/clucene/src/core
    ${CONTRIB_PATH}/clucene/src/shared
)

include_directories(
    ${SRC_DIR}/
)

include_directories(
    SYSTEM
    ${CONTRIB_PATH}/ipnsort
    ${COMMON_SRC_DIR}
    ${GENSRC_DIR}/
    ${THIRDPARTY_DIR}/include
    ${GPERFTOOLS_HOME}/include
)

if ("${DORIS_JAVA_HOME}" STREQUAL "")
    set(DORIS_JAVA_HOME "$ENV{JAVA_HOME}")
endif()

if (NOT DEFINED LIB_JVM OR "${LIB_JVM}" STREQUAL "")
    if (CMAKE_CROSSCOMPILING)
        if (OS_MACOSX)
            file(GLOB_RECURSE LIB_JVM
                "${DORIS_JAVA_HOME}/lib/*/libjvm.dylib"
                "${DORIS_JAVA_HOME}/lib/libjvm.dylib")
        else()
            file(GLOB_RECURSE LIB_JVM
                "${DORIS_JAVA_HOME}/lib/*/libjvm.so"
                "${DORIS_JAVA_HOME}/lib/libjvm.so")
        endif()
    else()
        execute_process(COMMAND chmod 755 ${BASE_DIR}/../tools/find_libjvm.sh)
        execute_process(COMMAND ${BASE_DIR}/../tools/find_libjvm.sh OUTPUT_VARIABLE LIBJVM_PATH OUTPUT_STRIP_TRAILING_WHITESPACE)
        FILE(GLOB_RECURSE LIB_JVM ${LIBJVM_PATH})
    endif()
endif()
if("${LIB_JVM}" STREQUAL "")
    message(STATUS "there is no libjvm found!")
else()
    set(DORIS_DEPENDENCIES
        ${DORIS_DEPENDENCIES}
        jvm
    )
    add_library(jvm SHARED IMPORTED)
    set_target_properties(jvm PROPERTIES IMPORTED_LOCATION ${LIB_JVM})
    include_directories(${DORIS_JAVA_HOME}/include)
    if (NOT OS_MACOSX)
        include_directories(${DORIS_JAVA_HOME}/include/linux)
    else()
        include_directories(${DORIS_JAVA_HOME}/include/darwin)
    endif()
endif()

if (NOT OS_MACOSX)
    set(WL_START_GROUP "-Wl,--start-group")
    set(WL_END_GROUP "-Wl,--end-group")
endif()

set(KRB5_LIBS
    krb5support
    krb5
    com_err
    gssapi_krb5
    k5crypto)

# Set Doris libraries
set(DORIS_LINK_LIBS
    ${WL_START_GROUP}
    Agent
    Common
    Core
    Exec
    Exprs
    Format
    IO
    Storage
    Runtime
    Service
    Udf
    Util
    DorisGen
    Load
    InformationSchema
    Cloud
    ${WL_END_GROUP}
    CommonCPP
)

set(absl_DIR ${THIRDPARTY_DIR}/lib/cmake/absl)
find_package(absl CONFIG REQUIRED PATHS ${absl_DIR} NO_DEFAULT_PATH)

# COMMON_THIRDPARTY are thirdparty dependencies that can run on all platform
# When adding new dependencies, If you don’t know if it can run on all platforms,
# add it here first.
set(COMMON_THIRDPARTY
    Boost::date_time
    Boost::container
    ${COMMON_THIRDPARTY}
)

set(COMMON_THIRDPARTY
    ${COMMON_THIRDPARTY}
    hadoop_hdfs
)
# USE_DORIS_HADOOP_HDFS means use hadoop deps from doris-thirdparty.
# the hadoop deps from doris-thirdparty contains some modification diff from the standard hadoop, such as log interface.
# Unconditional since the libhdfs3 alternative was removed: there is only one libhdfs left, and
# every #ifdef on it went with the alternative - nothing in be/ tests it any more. Kept as a
# definition rather than deleted because it is part of how this build identifies itself: a
# doris-thirdparty libhdfs, whose hdfsSetLogger extension io/hdfs_builder.cpp uses unconditionally
# for that reason.
add_definitions(-DUSE_DORIS_HADOOP_HDFS)

if (absl_FOUND)
    set(COMMON_THIRDPARTY
        ${COMMON_THIRDPARTY}
        # Public dependencies of the statically linked google-cloud-cpp common library.
        absl::base
        absl::memory
        absl::optional
        absl::span
        absl::str_format
        absl::time
        absl::variant
        absl::cord
        absl::cord_internal
        absl::cordz_functions
        absl::cordz_info
        absl::cordz_update_scope
        absl::cordz_update_tracker
        absl::crc_cord_state
        absl::flags
        absl::random_random
        absl::spinlock_wait
        absl::status
        absl::statusor
        absl::strings
    )
endif()

if (OS_MACOSX)
    set(COMMON_THIRDPARTY
        ${COMMON_THIRDPARTY}
        bfd
        iberty
        intl
    )
endif()

if (BUILD_BENCHMARK)
    set(COMMON_THIRDPARTY
        ${COMMON_THIRDPARTY}
        benchmark
    )
endif()

set(DORIS_DEPENDENCIES
    ${DORIS_DEPENDENCIES}
    ${WL_START_GROUP}
    ${COMMON_THIRDPARTY}
    ${KRB5_LIBS}
)

if (USE_UNWIND)
    set(DORIS_DEPENDENCIES ${DORIS_DEPENDENCIES} libunwind)
endif()

set(DORIS_DEPENDENCIES ${DORIS_DEPENDENCIES} orc)
set(DORIS_DEPENDENCIES ${DORIS_DEPENDENCIES} clucene-core-static)
set(DORIS_DEPENDENCIES ${DORIS_DEPENDENCIES} clucene-shared-static)
set(DORIS_DEPENDENCIES ${DORIS_DEPENDENCIES} h3)
set(DORIS_DEPENDENCIES ${DORIS_DEPENDENCIES} ipnsort)

set(DORIS_DEPENDENCIES ${DORIS_DEPENDENCIES} ${WL_END_GROUP})

# Add all external dependencies. They should come after the palo libs.
# static link gcc's lib unless linking instrumented libc++ from source.
if (NOT OS_MACOSX)
    if (DORIS_IN_TREE_LIBCXX)
        set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS}
            ${DORIS_DEPENDENCIES}
            ${DORIS_LIBCXX_LINK_LIBS}
            -lresolv
        )
    else()
        set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS}
            ${DORIS_DEPENDENCIES}
            -static-libstdc++
            -static-libgcc
            -lresolv
        )
        if (NOT (USE_LIBCPP AND COMPILER_CLANG))
            set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} -lstdc++fs)
        endif()
    endif()
else()
    set(DORIS_LINK_LIBS
        ${DORIS_LINK_LIBS}
        ${DORIS_DEPENDENCIES}
        ${DORIS_LIBCXX_LINK_LIBS}
        -lapple_nghttp2
        -lresolv
        -liconv
    )
    # On macOS arm64, large binaries (>2GB) can cause the virtual address space
    # to overlap with the dyld shared cache region, resulting in "dyld cache not
    # loaded: syscall to map cache into shared region failed". Use -dead_strip to
    # remove unreachable code/data and reduce binary size.
    add_link_options(-Wl,-dead_strip)
endif()


if (USE_JEMALLOC)
    set(MALLOCLIB jemalloc)
else ()
    set(MALLOCLIB tcmalloc)
endif()

if ("${CMAKE_CXX_COMPILER_ID}" STREQUAL "GNU")
    set(ASAN_LIBS -static-libasan)
    set(LSAN_LIBS -static-liblsan)
    set(UBSAN_LIBS -static-libubsan ${MALLOCLIB})
    set(TSAN_LIBS -static-libtsan)
else ()
    if (OS_LINUX)
        set(UBSAN_LIBS -rtlib=compiler-rt --unwindlib=libgcc ${MALLOCLIB})
    else()
        set(UBSAN_LIBS -rtlib=compiler-rt ${MALLOCLIB})
    endif()
endif ()

# Add sanitize static link flags
if ("${CMAKE_BUILD_TYPE}" STREQUAL "DEBUG" OR "${CMAKE_BUILD_TYPE}" STREQUAL "RELEASE")
    if (OS_MACOSX AND ARCH_ARM AND (MAKE_TEST OR BUILD_BENCHMARK))
        # doris_be_test's and benchmark_test's .text exceeds arm64's +/-128MB
        # BL reach (BE_TEST/BE_BENCHMARK macros inflate it further) and Apple's
        # linker emits no branch islands for tcmalloc's prebuilt archive
        # ("fixup error ... B/BL out of range"). Tests and benchmarks don't
        # need a custom allocator; fall back to system malloc here. ASAN
        # builds never linked ${MALLOCLIB} anyway, which is why they never
        # hit this. gperftools_stubs.cpp supplies the few symbols still
        # referenced unconditionally. kuromoji_build_dict is a normal-build
        # target this branch cannot cover; it opts out per target below.
    else()
        set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${MALLOCLIB})
    endif()
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "ASAN" OR "${CMAKE_BUILD_TYPE}" STREQUAL "ASAN_UT")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${ASAN_LIBS})
    if (OS_LINUX)
        # The fully static link resolves __cxa_throw/__cxa_rethrow/
        # _Unwind_RaiseException to libstdc++.a's/libgcc_eh.a's strong
        # definitions, silently bypassing the ASAN runtime's weak interceptors,
        # so __asan_handle_no_return() never runs when un-instrumented
        # third-party code (libthrift, ...) throws. The unwound instrumented
        # frames keep their stack-shadow poison and the next deep call over the
        # same stack range aborts with the kCurrentStackFrameMagic CHECK
        # (the thrift retry/reopen crashes; same family as google/glog#978 and
        # google/sanitizers#1010). Redirect every reference to wrappers that
        # restore the shadow cleanup. See be/src/common/asan_cxa_throw_wrap.cpp.
        set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} -Wl,--wrap=__cxa_throw -Wl,--wrap=__cxa_rethrow
            -Wl,--wrap=_Unwind_RaiseException)
    endif()
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "LSAN")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${LSAN_LIBS})
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "UBSAN")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${UBSAN_LIBS})
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "TSAN")
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${TSAN_LIBS})
    add_definitions("-DTHREAD_SANITIZER")
elseif ("${CMAKE_BUILD_TYPE}" STREQUAL "MSAN")
    add_definitions("-DMEMORY_SANITIZER")
else()
    message(FATAL_ERROR "Unknown build type: ${CMAKE_BUILD_TYPE}")
endif()

# NOTE(amos): This should come before -lc -lm to interpose symbols correctly.
if (GLIBC_COMPATIBILITY)
    add_subdirectory(${SRC_DIR}/glibc-compatibility)
    # Keep lance_c here instead of COMMON_THIRDPARTY: placing its required libm there
    # would resolve -lm symbol before Doris compatibility is scanned, preventing
    # the linker from selecting Doris' optimized implementations.
    # lance_c can also introduce single-precision math references after the
    # compatibility archive has already been scanned. As ClickHouse does for its
    # compatibility archive, force the GLIBC_2.27 math symbols to be undefined up
    # front so the linker extracts Doris' musl implementations instead of binding
    # late references to the toolchain's libm.
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS}
        -Wl,-u,logf
        -Wl,-u,powf
        -Wl,-u,expf
        -Wl,-u,exp2f
        -Wl,-u,log2f
        glibc-compatibility-explicit
        glibc-compatibility
        -lm
        lance_c
        paimon_c)
elseif (OS_LINUX AND CMAKE_BUILD_TYPE MATCHES "^(TSAN|MSAN)$")
    # GLIBC_COMPATIBILITY is OFF under TSan/MSan, and doris_libcxx emits -l:libm.so.6
    # via INTERFACE_LINK_OPTIONS before static archives. Compile Doris's in-tree
    # musl single-precision math implementations as an OBJECT target so strong
    # hidden definitions satisfy expf/exp2f/logf/log2f/powf without pulling in
    # GLIBC_2.27 symbol versions on CentOS 7 (glibc 2.17) CI containers.
    add_library(doris_tsan_math_compat OBJECT
        ${SRC_DIR}/glibc-compatibility/musl/expf.c
        ${SRC_DIR}/glibc-compatibility/musl/exp2f.c
        ${SRC_DIR}/glibc-compatibility/musl/exp2f_data.c
        ${SRC_DIR}/glibc-compatibility/musl/logf.c
        ${SRC_DIR}/glibc-compatibility/musl/logf_data.c
        ${SRC_DIR}/glibc-compatibility/musl/log2f.c
        ${SRC_DIR}/glibc-compatibility/musl/log2f_data.c
        ${SRC_DIR}/glibc-compatibility/musl/powf.c
        ${SRC_DIR}/glibc-compatibility/musl/powf_data.c
        ${SRC_DIR}/glibc-compatibility/musl/__math_oflowf.c
        ${SRC_DIR}/glibc-compatibility/musl/__math_uflowf.c
        ${SRC_DIR}/glibc-compatibility/musl/__math_xflowf.c
        ${SRC_DIR}/glibc-compatibility/musl/__math_divzerof.c
        ${SRC_DIR}/glibc-compatibility/musl/__math_invalidf.c)
    set_target_properties(doris_tsan_math_compat PROPERTIES
        POSITION_INDEPENDENT_CODE ON
        UNITY_BUILD OFF
        C_VISIBILITY_PRESET hidden)
    target_compile_options(doris_tsan_math_compat PRIVATE
        -Wno-undef
        -Wno-unused-but-set-variable)
    if (COMPILER_CLANG)
        target_compile_options(doris_tsan_math_compat PRIVATE
            -Wno-builtin-requires-header
            -Wno-unused-command-line-argument
            -Wno-unused-macros
            -Wno-conversion)
    endif()
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} doris_tsan_math_compat)
endif()

if (NOT OS_MACOSX)
    set(CMAKE_CXX_STANDARD_LIBRARIES "-lrt -lc -lm -ldl -pthread")
    set(CMAKE_C_STANDARD_LIBRARIES "-lrt -lc -lm -ldl -pthread")
    if (TARGET bfd AND TARGET iberty)
        set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} bfd iberty)
    else()
        # Query the active toolchain sysroot (e.g. ldb_toolchain's usr/lib/libbfd.a)
        # before falling back to CMake's host find_library search paths.
        set(_bfd_probe_flags "")
        if (CMAKE_CXX_COMPILER_TARGET)
            list(APPEND _bfd_probe_flags "--target=${CMAKE_CXX_COMPILER_TARGET}")
        endif()
        if (CMAKE_SYSROOT)
            list(APPEND _bfd_probe_flags "--sysroot=${CMAKE_SYSROOT}")
        endif()
        if (NOT _SYS_BFD_LIB)
            execute_process(
                COMMAND ${CMAKE_CXX_COMPILER} ${_bfd_probe_flags} -print-file-name=libbfd.a
                OUTPUT_VARIABLE _tc_bfd_path OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
            if (_tc_bfd_path AND IS_ABSOLUTE "${_tc_bfd_path}" AND EXISTS "${_tc_bfd_path}")
                set(_SYS_BFD_LIB "${_tc_bfd_path}")
            else()
                find_library(_SYS_BFD_LIB NAMES libbfd.a bfd)
            endif()
        endif()
        if (NOT _SYS_IBERTY_LIB)
            execute_process(
                COMMAND ${CMAKE_CXX_COMPILER} ${_bfd_probe_flags} -print-file-name=libiberty.a
                OUTPUT_VARIABLE _tc_iberty_path OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
            if (_tc_iberty_path AND IS_ABSOLUTE "${_tc_iberty_path}" AND EXISTS "${_tc_iberty_path}")
                set(_SYS_IBERTY_LIB "${_tc_iberty_path}")
            else()
                find_library(_SYS_IBERTY_LIB NAMES libiberty.a iberty)
            endif()
        endif()
        unset(_bfd_probe_flags)
        if (_SYS_BFD_LIB AND _SYS_IBERTY_LIB)
            set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} ${_SYS_BFD_LIB} ${_SYS_IBERTY_LIB} libz)
        endif()
    endif()
else()
    set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS}
        "-framework CoreFoundation"
        "-framework CoreGraphics"
        "-framework CoreText"
        "-framework Foundation"
        "-framework SystemConfiguration"
        "-framework Security"
        # liblance_c.a pulls in the Rust `sysinfo` crate, whose macOS backend calls IOKit.
        "-framework IOKit"
    )
    if (USE_JEMALLOC OR (NOT CMAKE_BUILD_TYPE STREQUAL "DEBUG" AND NOT CMAKE_BUILD_TYPE STREQUAL "RELEASE"))
        set(DORIS_LINK_LIBS
            ${DORIS_LINK_LIBS}
            "-Wl,-U,_MallocExtension_ReleaseFreeMemory"
        )
    endif()
endif()

# Set libraries for test. clucene-contribs-lib holds CLucene's LanguageBasedAnalyzer, the oracle
# the jieba live differential (JiebaTokenizerTest, AnalysisDifferential) compares JiebaTokenizer
# with; doris_be does not link it.
set (TEST_LINK_LIBS ${DORIS_LINK_LIBS}
    ${WL_START_GROUP}
    clucene-contribs-lib
    gmock
    gtest
    ${WL_END_GROUP}
    ${DORIS_LIBCXX_LINK_LIBS}
)

# Only build static libs
set(BUILD_SHARED_LIBS OFF)

option(ENABLE_CLANG_COVERAGE "coverage option" OFF)
if (ENABLE_CLANG_COVERAGE AND ENABLE_CLANG_COVERAGE STREQUAL ON AND COMPILER_CLANG)
    add_compile_definitions(DORIS_CLANG_COVERAGE)
    add_compile_options(-fprofile-instr-generate -fcoverage-mapping)
    add_link_options(-fprofile-instr-generate)
endif ()

if (MAKE_TEST)
    add_compile_options(-DGTEST_USE_OWN_TR1_TUPLE=0)
    # Only add GCC-style coverage when using GCC compiler
    # to avoid duplicate symbol errors (e.g., __gcov_fork, __gcov_reset)
    # between libgcov.a and libclang_rt.profile-x86_64.a
    if (COMPILER_GCC)
        add_compile_options(-fprofile-arcs -ftest-coverage)
        set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fprofile-arcs -ftest-coverage")
        if (NOT OS_MACOSX)
            set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -lgcov")
        endif()
    endif()
    add_definitions(-DBE_TEST)
    if (ARCH_ARM)
        add_compile_options(-ffp-contract=off)
    endif()
    if (COMPILER_CLANG)
        add_compile_options(
        -Wno-implicit-int-conversion
        -Wno-shorten-64-to-32
        )
    endif()
endif ()

# use this to avoid some runtime tracker. reuse BE_TEST symbol, no need another.
if (BUILD_BENCHMARK)
    add_definitions(-DBE_TEST)
# The separate BENCHMARK marker is introduced here because
# some BE UTs mock certain functions, and BENCHMARK cannot find their definitions.
    add_definitions(-DBE_BENCHMARK)
endif()

get_directory_property(COMPILER_FLAGS COMPILE_OPTIONS)
get_directory_property(COMPILER_DEFINES COMPILE_DEFINITIONS)
message(STATUS "Compiler: ${CMAKE_CXX_COMPILER_ID}-${CMAKE_CXX_COMPILER_VERSION}")
message(STATUS "CXX Standard: ${CMAKE_CXX_STANDARD}")
message(STATUS "C Standard: ${CMAKE_C_STANDARD}")
message(STATUS "CXX Flags: ${CMAKE_CXX_FLAGS}")
message(STATUS "C Flags: ${CMAKE_C_FLAGS}")
message(STATUS "CC Flags: ${CMAKE_CC_FLAGS}")
message(STATUS "Compiler Options: ${COMPILER_FLAGS}")
message(STATUS "Compiler Definitions: ${COMPILER_DEFINES}")
message(STATUS "Doris Dependencies: ${DORIS_DEPENDENCIES}")
if (NOT MAKE_TEST)
    message(STATUS "Link Flags: ${DORIS_LINK_LIBS}")
else()
    message(STATUS "Link Flags: ${TEST_LINK_LIBS}")
endif()

# Only apply the OpenMP-related adjustments when PCH is enabled, to avoid
# impacting non-PCH builds.
if (ENABLE_PCH)
    # Ensure consistent OpenMP usage across the whole BE (including PCH) to avoid
    # AST version mismatches in Clang when some targets use OpenMP and others don't.
    # We try to find OpenMP quietly and, if found, apply its flags globally.
    find_package(OpenMP QUIET)
    set(_doris_omp_cxx_flags "")
    if (OpenMP_CXX_FOUND OR OpenMP_FOUND)
        if (DEFINED OpenMP_CXX_FLAGS AND NOT OpenMP_CXX_FLAGS STREQUAL "")
            separate_arguments(_doris_omp_cxx_flags UNIX_COMMAND "${OpenMP_CXX_FLAGS}")
            # Apply the OpenMP flags to all C++ compilations so PCH and all TUs match.
            add_compile_options("$<$<COMPILE_LANGUAGE:CXX>:${_doris_omp_cxx_flags}>")
        endif()
        # Ensure final link includes the OpenMP runtime when needed.
        if (TARGET OpenMP::OpenMP_CXX)
            set(DORIS_LINK_LIBS ${DORIS_LINK_LIBS} OpenMP::OpenMP_CXX)
        endif()
    endif()

    add_library(pch STATIC ${SRC_DIR}pch/pch.cc)
    target_precompile_headers(
        pch
        PUBLIC
            ${macos_pch_header}
            ${SRC_DIR}pch/pch.h
    )
    if (OpenMP_CXX_FOUND OR OpenMP_FOUND)
        # Propagate OpenMP to the PCH target so that sources compiled with
        # -fopenmp can reuse the PCH without version conflicts.
        target_link_libraries(pch PUBLIC OpenMP::OpenMP_CXX)
        # Also add flags explicitly to be robust if usage requirements don’t apply during PCH.
        if (_doris_omp_cxx_flags)
            target_compile_options(pch PUBLIC ${_doris_omp_cxx_flags})
        endif()
        # Copy usage requirements from the imported OpenMP target onto PCH.
        if (TARGET OpenMP::OpenMP_CXX)
            get_property(_omp_copts TARGET OpenMP::OpenMP_CXX PROPERTY INTERFACE_COMPILE_OPTIONS)
            if (_omp_copts)
                target_compile_options(pch PUBLIC ${_omp_copts})
            endif()
            get_property(_omp_cdefs TARGET OpenMP::OpenMP_CXX PROPERTY INTERFACE_COMPILE_DEFINITIONS)
            if (_omp_cdefs)
                target_compile_definitions(pch PUBLIC ${_omp_cdefs})
            endif()
            get_property(_omp_cincs TARGET OpenMP::OpenMP_CXX PROPERTY INTERFACE_INCLUDE_DIRECTORIES)
            if (_omp_cincs)
                target_include_directories(pch PUBLIC ${_omp_cincs})
            endif()
        endif()
    endif()
    if (COMPILER_CLANG)
        target_compile_options(pch PRIVATE -Xclang -fno-pch-timestamp)
    endif()
    # Clang's binary .pch AST records the physical paths of included headers.
    # Caching .pch across worktrees under CCACHE_BASEDIR causes Clang to fail
    # with "malformed or corrupted AST file: could not find file '<old_wt>/...'"
    # once the earlier worktree is removed and a consumer TU misses cache.
    # Always build the single 1-second pch target locally per build tree.
    if ("${CMAKE_CXX_COMPILER_LAUNCHER}" MATCHES "(^|/)ccache$")
        set_target_properties(pch PROPERTIES
            C_COMPILER_LAUNCHER ""
            CXX_COMPILER_LAUNCHER "")
    endif()
    if (TARGET tp_headers)
        add_dependencies(pch tp_headers)
    endif()
    if (TARGET doris_gensrc)
        add_dependencies(pch doris_gensrc)
    endif()
endif()

function(pch_reuse target)
    if (ENABLE_PCH)
        target_precompile_headers(${target} REUSE_FROM pch)
    endif()
endfunction(pch_reuse target)

# Every unity opt-out goes through this helper. set_source_files_properties()
# silently ignores paths that do not exist, so a skip entry going stale after
# a rename or move would quietly re-join its unity batch -- slower builds, or
# new file-scope clashes, with no diagnostic anywhere. Fail the configure
# instead. Entries under GENSRC_DIR are exempt: they are emitted by
# add_custom_command at build time (wkt_lex.l.cpp, the generated
# thrift/protobuf sources) and legitimately do not exist on a fresh configure.
function(doris_skip_unity_inclusion)
    foreach(entry IN LISTS ARGN)
        string(FIND "${entry}" "${GENSRC_DIR}" gensrc_prefix_pos)
        if(NOT gensrc_prefix_pos EQUAL 0 AND NOT EXISTS "${entry}")
            message(FATAL_ERROR
                "unity skip entry does not exist (renamed or moved?): ${entry}")
        endif()
    endforeach()
    set_source_files_properties(${ARGN} PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)
endfunction()


add_subdirectory(${SRC_DIR}/agent)
add_subdirectory(${SRC_DIR}/common)
add_subdirectory(${SRC_DIR}/core)
add_subdirectory(${SRC_DIR}/exec)
add_subdirectory(${SRC_DIR}/exprs)
add_subdirectory(${SRC_DIR}/format)
add_subdirectory(${SRC_DIR}/gen_cpp)
add_subdirectory(${SRC_DIR}/io)
add_subdirectory(${SRC_DIR}/storage/index/ann)
add_subdirectory(${SRC_DIR}/storage)
add_subdirectory(${SRC_DIR}/runtime)
add_subdirectory(${SRC_DIR}/service) # this include doris_be
add_subdirectory(${SRC_DIR}/udf)
add_subdirectory(${SRC_DIR}/cloud)
add_subdirectory(${SRC_DIR}/load)
add_subdirectory(${SRC_DIR}/information_schema)

option(BUILD_META_TOOL "Build meta tool" OFF)
option(BUILD_INDEX_TOOL "Build index tool" OFF)
if (BUILD_META_TOOL OR BUILD_INDEX_TOOL)
    add_subdirectory(${SRC_DIR}/tools)
endif()

if (NOT MAKE_TEST)
    # Offline generator: compiles the UTF-8 mecab-ipadic source into binary files.
    set(KUROMOJI_BUILD_DICT_SRCS ${SRC_DIR}/tools/kuromoji_build_dict.cpp)
    set(KUROMOJI_BUILD_DICT_LINK_LIBS ${DORIS_LINK_LIBS})
    if (OS_MACOSX AND ARCH_ARM AND MALLOCLIB STREQUAL "tcmalloc")
        # The tool only calls the dictionary builder/parser, but they return
        # Status, and Status reaches config.cpp (-> ExecEnv), status.cpp
        # (-> thrift/protobuf/BackendOptions) and stack_util.cpp, so the link
        # closure is effectively the whole BE and __TEXT exceeds arm64's
        # +/-128MB direct-branch reach. Apple's linker lays tcmalloc's custom
        # google_malloc/malloc_hook sections out after __text and cannot
        # insert branch islands there ("fixup error (kind=arm64_b26) ... B/BL
        # out of range") -- the failure doris_be_test and benchmark_test hit
        # (see the MALLOCLIB branch above). An offline converter does not need
        # a custom allocator: link it against the system malloc and let
        # gperftools_stubs.cpp supply the few gperftools symbols that are still
        # referenced unconditionally. doris_be keeps tcmalloc.
        list(REMOVE_ITEM KUROMOJI_BUILD_DICT_LINK_LIBS ${MALLOCLIB})
        list(APPEND KUROMOJI_BUILD_DICT_SRCS ${BASE_DIR}/test/testutil/gperftools_stubs.cpp)
    endif()
    add_executable(kuromoji_build_dict EXCLUDE_FROM_ALL ${KUROMOJI_BUILD_DICT_SRCS})
    target_include_directories(kuromoji_build_dict PRIVATE ${PROJECT_SOURCE_DIR}/..)
    pch_reuse(kuromoji_build_dict)
    set_target_properties(kuromoji_build_dict PROPERTIES ENABLE_EXPORTS 1)
    if (COMPILER_CLANG)
        target_compile_options(kuromoji_build_dict PRIVATE
            -Wno-implicit-int-conversion
            -Wno-shorten-64-to-32)
    endif()
    target_link_libraries(kuromoji_build_dict ${KUROMOJI_BUILD_DICT_LINK_LIBS})

    set(KUROMOJI_IPADIC_SRC "${THIRDPARTY_DIR}/share/mecab-ipadic-2.7.0-20250920"
        CACHE PATH "UTF-8 mecab-ipadic source directory used to generate the kuromoji dictionary")
    set(KUROMOJI_DICT_OUT "${BASE_DIR}/dict/kuromoji")
    file(GLOB KUROMOJI_IPADIC_SRC_FILES CONFIGURE_DEPENDS
         "${KUROMOJI_IPADIC_SRC}/*.csv"
         "${KUROMOJI_IPADIC_SRC}/*.def")
    if (DORIS_HOST_KUROMOJI_BUILD_DICT)
        if (NOT EXISTS "${DORIS_HOST_KUROMOJI_BUILD_DICT}")
            message(FATAL_ERROR "DORIS_HOST_KUROMOJI_BUILD_DICT=${DORIS_HOST_KUROMOJI_BUILD_DICT} does not exist")
        endif()
        add_custom_command(
            OUTPUT "${KUROMOJI_DICT_OUT}/system.bin" "${KUROMOJI_DICT_OUT}/matrix.bin"
                   "${KUROMOJI_DICT_OUT}/chardef.bin" "${KUROMOJI_DICT_OUT}/unkdict.bin"
            COMMAND ${CMAKE_COMMAND} -E make_directory "${KUROMOJI_DICT_OUT}"
            COMMAND "${DORIS_HOST_KUROMOJI_BUILD_DICT}" "${KUROMOJI_IPADIC_SRC}" "${KUROMOJI_DICT_OUT}"
            DEPENDS "${DORIS_HOST_KUROMOJI_BUILD_DICT}" ${KUROMOJI_IPADIC_SRC_FILES}
            COMMENT "Generating kuromoji IPADIC dictionary via host tool ${DORIS_HOST_KUROMOJI_BUILD_DICT}"
            VERBATIM)
        add_custom_target(kuromoji_dict ALL DEPENDS "${KUROMOJI_DICT_OUT}/system.bin")
    elseif (DORIS_PREBUILT_KUROMOJI_DICT_DIR)
        add_custom_command(
            OUTPUT "${KUROMOJI_DICT_OUT}/system.bin" "${KUROMOJI_DICT_OUT}/matrix.bin"
                   "${KUROMOJI_DICT_OUT}/chardef.bin" "${KUROMOJI_DICT_OUT}/unkdict.bin"
            COMMAND ${CMAKE_COMMAND} -E make_directory "${KUROMOJI_DICT_OUT}"
            COMMAND ${CMAKE_COMMAND} -E copy_if_different
                    "${DORIS_PREBUILT_KUROMOJI_DICT_DIR}/system.bin"
                    "${DORIS_PREBUILT_KUROMOJI_DICT_DIR}/matrix.bin"
                    "${DORIS_PREBUILT_KUROMOJI_DICT_DIR}/chardef.bin"
                    "${DORIS_PREBUILT_KUROMOJI_DICT_DIR}/unkdict.bin"
                    "${KUROMOJI_DICT_OUT}/"
            DEPENDS "${DORIS_PREBUILT_KUROMOJI_DICT_DIR}/system.bin"
                    "${DORIS_PREBUILT_KUROMOJI_DICT_DIR}/matrix.bin"
                    "${DORIS_PREBUILT_KUROMOJI_DICT_DIR}/chardef.bin"
                    "${DORIS_PREBUILT_KUROMOJI_DICT_DIR}/unkdict.bin"
            COMMENT "Staging prebuilt kuromoji IPADIC dictionary from ${DORIS_PREBUILT_KUROMOJI_DICT_DIR}"
            VERBATIM)
        add_custom_target(kuromoji_dict ALL DEPENDS "${KUROMOJI_DICT_OUT}/system.bin")
    elseif (CMAKE_CROSSCOMPILING)
        if (EXISTS "${KUROMOJI_DICT_OUT}/system.bin"
                AND EXISTS "${KUROMOJI_DICT_OUT}/matrix.bin"
                AND EXISTS "${KUROMOJI_DICT_OUT}/chardef.bin"
                AND EXISTS "${KUROMOJI_DICT_OUT}/unkdict.bin")
            add_custom_target(kuromoji_dict ALL)
        else()
            message(FATAL_ERROR
                "Cross-compiling Doris BE requires pre-generated kuromoji dictionary files in ${KUROMOJI_DICT_OUT}, "
                "-DDORIS_HOST_KUROMOJI_BUILD_DICT=/path/to/host/kuromoji_build_dict, or "
                "-DDORIS_PREBUILT_KUROMOJI_DICT_DIR=/path/to/kuromoji.")
        endif()
    else()
        get_filename_component(KUROMOJI_LIBJVM_DIR "${LIB_JVM}" DIRECTORY)
        set(KUROMOJI_DYLD_PATH "${KUROMOJI_LIBJVM_DIR}")
        set(KUROMOJI_LD_PATH "${KUROMOJI_LIBJVM_DIR}")
        if (NOT "$ENV{DYLD_LIBRARY_PATH}" STREQUAL "")
            set(KUROMOJI_DYLD_PATH "${KUROMOJI_LIBJVM_DIR}:$ENV{DYLD_LIBRARY_PATH}")
        endif()
        if (NOT "$ENV{LD_LIBRARY_PATH}" STREQUAL "")
            set(KUROMOJI_LD_PATH "${KUROMOJI_LIBJVM_DIR}:$ENV{LD_LIBRARY_PATH}")
        endif()
        add_custom_command(
            OUTPUT "${KUROMOJI_DICT_OUT}/system.bin" "${KUROMOJI_DICT_OUT}/matrix.bin"
                   "${KUROMOJI_DICT_OUT}/chardef.bin" "${KUROMOJI_DICT_OUT}/unkdict.bin"
            COMMAND ${CMAKE_COMMAND} -E make_directory "${KUROMOJI_DICT_OUT}"
            COMMAND ${CMAKE_COMMAND} -E env
                    "DYLD_LIBRARY_PATH=${KUROMOJI_DYLD_PATH}"
                    "LD_LIBRARY_PATH=${KUROMOJI_LD_PATH}"
                    "MSAN_OPTIONS=halt_on_error=0:exitcode=0:poison_in_dtor=1"
                    $<TARGET_FILE:kuromoji_build_dict> "${KUROMOJI_IPADIC_SRC}" "${KUROMOJI_DICT_OUT}"
            DEPENDS kuromoji_build_dict ${KUROMOJI_IPADIC_SRC_FILES}
            COMMENT "Generating kuromoji IPADIC dictionary from ${KUROMOJI_IPADIC_SRC}"
            VERBATIM)
        # ALL so a real build generates the dictionary before the install step runs.
        add_custom_target(kuromoji_dict ALL DEPENDS "${KUROMOJI_DICT_OUT}/system.bin")
    endif()
endif()

option(BUILD_FILE_CACHE_MICROBENCH_TOOL "Build file cache mirobench Tool" OFF)
if (BUILD_FILE_CACHE_MICROBENCH_TOOL)
    add_subdirectory(${SRC_DIR}/io/tools)
    add_subdirectory(${SRC_DIR}/io/cache/benchmark)
    install(FILES
        ${BASE_DIR}/../bin/start_file_cache_microbench.sh
        PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE
        GROUP_READ GROUP_WRITE GROUP_EXECUTE
        WORLD_READ WORLD_EXECUTE
        DESTINATION ${OUTPUT_DIR}/bin)
endif()

add_subdirectory(${SRC_DIR}/util)

# this include doris_be_test
if (MAKE_TEST)
    include_directories(${TEST_DIR}/)
    # must after include!
    add_subdirectory(${TEST_DIR})
endif ()

set(DORIS_COMMON_CPP_TARGET CommonCPP)
add_subdirectory(${COMMON_SRC_DIR}/cpp ${BUILD_DIR}/src/common_cpp)

function(_doris_be_add_header_deps_recursive _dir)
    if ("${_dir}" MATCHES "/(thirdparty|gensrc|contrib)(/|$)")
        return()
    endif()
    get_property(_tgts DIRECTORY "${_dir}" PROPERTY BUILDSYSTEM_TARGETS)
    foreach (_tgt IN LISTS _tgts)
        get_target_property(_tgt_type "${_tgt}" TYPE)
        if (_tgt_type MATCHES "^(STATIC_LIBRARY|SHARED_LIBRARY|MODULE_LIBRARY|OBJECT_LIBRARY|EXECUTABLE)$")
            foreach (_hdr_dep IN ITEMS tp_headers doris_gensrc)
                if (TARGET ${_hdr_dep} AND NOT "${_tgt}" STREQUAL "${_hdr_dep}")
                    add_dependencies("${_tgt}" "${_hdr_dep}")
                endif()
            endforeach()
        endif()
    endforeach()
    get_property(_subdirs DIRECTORY "${_dir}" PROPERTY SUBDIRECTORIES)
    foreach (_subdir IN LISTS _subdirs)
        _doris_be_add_header_deps_recursive("${_subdir}")
    endforeach()
endfunction()
_doris_be_add_header_deps_recursive("${CMAKE_CURRENT_SOURCE_DIR}")
foreach (_hdr_dep IN ITEMS tp_headers doris_gensrc)
    if (TARGET CommonCPP AND TARGET ${_hdr_dep})
        add_dependencies(CommonCPP ${_hdr_dep})
    endif()
endforeach()

if(NOT BUILD_BENCHMARK)
    # Install be
    install(DIRECTORY DESTINATION ${OUTPUT_DIR})
    install(DIRECTORY DESTINATION ${OUTPUT_DIR}/bin)
    install(DIRECTORY DESTINATION ${OUTPUT_DIR}/conf)

    install(FILES
        ${BASE_DIR}/../bin/start_be.sh
        ${BASE_DIR}/../bin/stop_be.sh
        ${BASE_DIR}/../tools/jeprof
        PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE
        GROUP_READ GROUP_WRITE GROUP_EXECUTE
        WORLD_READ WORLD_EXECUTE
        DESTINATION ${OUTPUT_DIR}/bin)

    install(FILES
        ${BASE_DIR}/../conf/be.conf
        ${BASE_DIR}/../conf/java_udf_security.properties
        ${BASE_DIR}/../conf/odbcinst.ini
        ${BASE_DIR}/../conf/asan_suppr.conf
        ${BASE_DIR}/../conf/lsan_suppr.conf
        ${BASE_DIR}/../conf/tsan_suppr.conf
        ${BASE_DIR}/../conf/ubsan_suppr.conf
        # Configures the hadoop on BE's system class path, which is what C++ libhdfs uses; the
        # Java plugins log through JniLogging instead. bin/start_be.sh names it with
        # -Dlog4j2.configurationFile, and only when it is present.
        ${BASE_DIR}/../conf/hadoop_log4j2.properties
        DESTINATION ${OUTPUT_DIR}/conf)
endif()

get_property(dirs DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR} PROPERTY INCLUDE_DIRECTORIES)
foreach(dir ${dirs})
    message(STATUS "dir='${dir}'")
endforeach()

if (BUILD_BENCHMARK)
    if (NOT ${CMAKE_BUILD_TYPE} STREQUAL "RELEASE")
        message(FATAL_ERROR "Benchmark should be built with RELEASE build type, current build type is ${CMAKE_BUILD_TYPE}")
    endif()
    add_executable(benchmark_test ${BASE_DIR}/benchmark/benchmark_main.cpp
        # No-ops everywhere except macOS/arm64, where benchmark_test links
        # without tcmalloc (see the MALLOCLIB branch above).
        ${BASE_DIR}/test/testutil/gperftools_stubs.cpp)
    foreach (_hdr_dep IN ITEMS tp_headers doris_gensrc)
        if (TARGET ${_hdr_dep})
            add_dependencies(benchmark_test ${_hdr_dep})
        endif()
    endforeach()
    set_target_properties(benchmark_test PROPERTIES COMPILE_FLAGS "-fno-access-control")
    if (DEFINED ENV{DORIS_BENCHMARK_HEADER} AND NOT "$ENV{DORIS_BENCHMARK_HEADER}" STREQUAL "")
        target_compile_definitions(benchmark_test PRIVATE
            DORIS_BENCHMARK_HEADER="$ENV{DORIS_BENCHMARK_HEADER}")
    endif()
    target_link_libraries(benchmark_test ${DORIS_LINK_LIBS})
    message(STATUS "Add benchmark to build")
    install(TARGETS benchmark_test DESTINATION ${OUTPUT_DIR}/lib)
endif()
