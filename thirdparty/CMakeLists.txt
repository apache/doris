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

# Builds every C/C++ third-party library Doris links from the sources that
# download-thirdparty.sh unpacks into thirdparty/src, inside the SAME Ninja
# graph as the Doris targets that link them (be/ and cloud/ add this directory
# with add_subdirectory). There is no separate install step and no prebuilt
# tree: a library is compiled with the flags of the current build mode
# (cmake/build_mode.cmake), so an ASAN/TSAN/MSAN build instruments
# third-party code too, and its objects compile in parallel with Doris's.
#
# Each library lives in <lib>-cmake/CMakeLists.txt and defines the targets under
# the exact names Doris links (be/cmake/thirdparty.cmake). See
# cmake/README.md for the rules a wrapper follows.
#
# Standalone use (to iterate on wrappers without configuring the BE):
#   cmake -S thirdparty -B /tmp/tp -G Ninja -DCMAKE_BUILD_TYPE=ASAN \
#         -DTP_ONLY="zlib;zstd" && ninja -C /tmp/tp zstd

cmake_minimum_required(VERSION 3.25)

if (CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    # Standalone: replicate what be/CMakeLists.txt determines before it adds
    # this directory.
    project(doris_thirdparty C CXX ASM)
    set(TP_STANDALONE ON)
    get_filename_component(DORIS_REPO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/.." ABSOLUTE)
    if (CMAKE_SYSTEM_NAME MATCHES "Linux")
        set(OS_LINUX 1)
    elseif (CMAKE_SYSTEM_NAME MATCHES "Darwin")
        set(OS_MACOSX 1)
    endif()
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
    if (NOT DEFINED USE_AVX2)
        set(USE_AVX2 ON)
    endif()
    if (NOT DEFINED ARM_MARCH)
        set(ARM_MARCH "armv8-a+crc")
    endif()
    if (OS_MACOSX)
        set(USE_LIBCPP ON)
        set(USE_UNWIND OFF)
    else()
        if (NOT DEFINED USE_LIBCPP)
            if (COMPILER_CLANG)
                set(USE_LIBCPP ON)
            else()
                set(USE_LIBCPP OFF)
            endif()
        endif()
        set(USE_UNWIND ON)
    endif()
    if (NOT DEFINED USE_JEMALLOC)
        set(USE_JEMALLOC ON)
    endif()
    if (NOT DEFINED BUILD_RUST_READERS)
        set(BUILD_RUST_READERS ON)
    endif()
    include("${DORIS_REPO_DIR}/cmake/build_mode.cmake")
    include("${DORIS_REPO_DIR}/cmake/reproducible_build.cmake")
    include("${DORIS_REPO_DIR}/cmake/linker_and_debug.cmake")
else()
    set(TP_STANDALONE OFF)
endif()

if (NOT DORIS_BUILD_MODE_INCLUDED)
    message(FATAL_ERROR "include cmake/build_mode.cmake before add_subdirectory(thirdparty)")
endif()

# --- locations ---------------------------------------------------------------
if (DEFINED ENV{DORIS_THIRDPARTY} AND NOT "$ENV{DORIS_THIRDPARTY}" STREQUAL "")
    set(TP_DIR "$ENV{DORIS_THIRDPARTY}")
elseif (DORIS_THIRDPARTY_ROOT)
    set(TP_DIR "${DORIS_THIRDPARTY_ROOT}")
else()
    set(TP_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
endif()
# Ninja may run CMake again without the environment of the first configuration.
set(DORIS_THIRDPARTY_ROOT "${TP_DIR}" CACHE PATH "Root of the third-party sources" FORCE)
set(TP_SOURCE_DIR "${TP_DIR}/src")
set(TP_PATCH_DIR "${CMAKE_CURRENT_SOURCE_DIR}/patches")
set(TP_CMAKE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
set(THIRDPARTY_DIR "${CMAKE_CURRENT_BINARY_DIR}/installed")
set(TP_INCLUDE_DIR "${THIRDPARTY_DIR}/include")
file(MAKE_DIRECTORY "${TP_INCLUDE_DIR}" "${THIRDPARTY_DIR}/share" "${THIRDPARTY_DIR}/lib")

if (NOT IS_DIRECTORY "${TP_SOURCE_DIR}")
    message(FATAL_ERROR "Missing ${TP_SOURCE_DIR}. Run bash thirdparty/download-thirdparty.sh first.")
endif()
if (CMAKE_CROSSCOMPILING)
    message(FATAL_ERROR "Doris builds and runs its own code generators. Use a native build.")
endif()

# Serialize Cargo builds under Ninja so lance_c and paimon_rust do not contend
# on Cargo's global package-cache lock or double peak rustc memory in CI.
set_property(GLOBAL APPEND PROPERTY JOB_POOLS doris_cargo_pool=1)

include("${TP_CMAKE_DIR}/tp_helpers.cmake")

include("${DORIS_REPO_DIR}/cmake/reproducible_build.cmake")
include("${TP_CMAKE_DIR}/protobuf_generate.cmake")

# Code generators are regular executable targets and use the same libraries
# and build mode as their consumers.
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${THIRDPARTY_DIR}/bin")

# A library is compiled only when something links it, so a mode that does not
# use a library (jemalloc under ASAN, ...) never builds it.
set_property(DIRECTORY PROPERTY EXCLUDE_FROM_ALL ON)

# --- flags for every third-party target --------------------------------------
# Start from a clean slate: none of Doris's warnings, -Werror, -D macros or
# include directories leak into third-party code. Only the mode's optimization
# and instrumentation, the ISA, and PIC are applied.
if (NOT TP_STANDALONE)
    set_property(DIRECTORY PROPERTY COMPILE_OPTIONS "")
    set_property(DIRECTORY PROPERTY COMPILE_DEFINITIONS "")
    set_property(DIRECTORY PROPERTY INCLUDE_DIRECTORIES "")
    set_property(DIRECTORY PROPERTY LINK_OPTIONS "")
endif()
set(TP_COMMON_FLAGS
    "-fPIC -fno-omit-frame-pointer -w ${DORIS_ARCH_FLAGS} ${TP_MODE_OPT_FLAGS} ${TP_MODE_SANITIZE_FLAGS} ${DORIS_PATH_REMAP_FLAGS_STR}")
string(STRIP "${TP_COMMON_FLAGS}" TP_COMMON_FLAGS)
set(_tp_c_cxx_flags "${TP_COMMON_FLAGS}")
if (ENABLE_SPLIT_DWARF AND TP_MODE_OPT_FLAGS MATCHES "(^| )-g( |$)")
    string(APPEND _tp_c_cxx_flags " ${DORIS_SPLIT_DWARF_COMPILE_FLAGS_STR}")
endif()
set(CMAKE_C_FLAGS "${_tp_c_cxx_flags}")
set(CMAKE_CXX_FLAGS "${_tp_c_cxx_flags}")
set(CMAKE_ASM_FLAGS "${TP_COMMON_FLAGS}")
unset(_tp_c_cxx_flags)
# CMake appends CMAKE_<LANG>_FLAGS_<CONFIG>; e.g. RELEASE would add its own
# "-O3 -DNDEBUG" and DEBUG "-g" on top of the mode table.
foreach (_lang C CXX ASM)
    set(CMAKE_${_lang}_FLAGS_${CMAKE_BUILD_TYPE} "")
endforeach()
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_CXX_STANDARD 20)
if (DORIS_SANITIZER_DYNAMIC_GLIBC)
    # Ensure try_run probes under TSAN/MSAN bind dynamic getauxval@GLIBC_2.16
    # from libc.so.6 rather than ldb_toolchain's static __auxv_init_procfs shim
    # (which calls open() before TSan interceptors initialize REAL(open)).
    string(APPEND CMAKE_EXE_LINKER_FLAGS " -Wl,--no-as-needed,-l:libc.so.6,-l:libm.so.6")
endif()
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS ON)
set(CMAKE_C_STANDARD 11)
set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)  # option() honors normal variables
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)  # upstream projects with ancient minimums

# Every library sees the staged headers of the libraries before it, exactly
# like the old shared thirdparty/installed/include. A wrapper puts its own
# private source directories first with target_include_directories(BEFORE).
include_directories(SYSTEM "${TP_INCLUDE_DIR}")

# Upstream projects added with tp_add_subdirectory must not install anything:
# the Doris install rules (doris_be, conf, ...) share the same install tree.
# These overrides only take effect while TP_SUPPRESS_INSTALL is set, which is
# true for this directory and every directory below it.
set(TP_SUPPRESS_INSTALL ON)
if (NOT COMMAND _doris_tp_install_override_defined)
    macro(_doris_tp_install_override_defined)
    endmacro()
    # Forward every argument verbatim via ARGV<n> inside install()/export()
    # directly (never pass unquoted ${ARGV} to a helper, which splits embedded
    # ';' inside install(CODE "...") strings!).
    function(install)
        if (NOT TP_SUPPRESS_INSTALL)
            set(_call "_install(")
            if (ARGC GREATER 0)
                math(EXPR _last "${ARGC} - 1")
                foreach (_i RANGE 0 ${_last})
                    string(APPEND _call " [==[${ARGV${_i}}]==]")
                endforeach()
            endif()
            string(APPEND _call ")")
            cmake_language(EVAL CODE "${_call}")
        endif()
    endfunction()
    function(export)
        if (NOT TP_SUPPRESS_INSTALL)
            set(_call "_export(")
            if (ARGC GREATER 0)
                math(EXPR _last "${ARGC} - 1")
                foreach (_i RANGE 0 ${_last})
                    string(APPEND _call " [==[${ARGV${_i}}]==]")
                endforeach()
            endif()
            string(APPEND _call ")")
            cmake_language(EVAL CODE "${_call}")
        endif()
    endfunction()
endif()

# --- libraries, in dependency order ------------------------------------------
# TP_ONLY (semicolon list) limits configuration to the named wrappers; the
# caller lists the dependencies too. Used to iterate on one library.
set(TP_ONLY "" CACHE STRING "Only configure these third-party wrappers")

set(TP_LIBS
    # instrumented standard library & OpenMP runtime: must precede every C++ target (MSAN/TSAN)
    libcxx openmp
    # header-only / data
    rapidjson parallel_hashmap fast_float libdivide pdqsort timsort concurrentqueue
    nlohmann_json xsimd sse2neon avx2neon tsan_header mysql
    # compression, hashing, small utilities
    zlib lz4 zstd snappy brotli bzip lzo2 lzma libdeflate crc32c xxhash bitshuffle
    streamvbyte croaringbitmap base64 dragonbox cctz fmt simdjson simdutf pugixml
    jsoncpp libuuid libbacktrace libunwind
    # core runtime
    openssl gflags glog gtest benchmark abseil protobuf flatbuffers re2 leveldb
    boost icu s2 jemalloc gperftools
    # network and auth
    libevent cares xml2 idn krb5 gsasl cyrus_sasl curl odbc
    # RPC, formats, engines
    thrift_compiler thrift grpc brpc rocksdb librdkafka ragel hyperscan arrow arrow_adbc avro
    mongo_c_driver
    # cloud SDKs and HDFS
    aws_sdk azure google_cloud_cpp ali_sdk oss_sdk hadoop_hdfs
    # Rust readers (cargo) and data files
    lance_c paimon_rust mecab_ipadic
    # macOS only: libbfd/libiberty/libintl for the stack trace symbolizer
    binutils gettext
)

set(DORIS_LIBCXX_CXX_FLAGS "")
set(DORIS_LIBCXX_LINK_LIBS "")

set(TP_ALLOW_MISSING OFF CACHE BOOL "Skip wrappers that do not exist yet (development only)")
foreach (_lib IN LISTS TP_LIBS)
    if (TP_ONLY AND NOT _lib IN_LIST TP_ONLY
            AND NOT (_lib STREQUAL "libcxx" AND DORIS_IN_TREE_LIBCXX)
            AND NOT (_lib STREQUAL "openmp" AND DORIS_IN_TREE_OPENMP))
        continue()
    endif()
    set(_wrapper_dir "${CMAKE_CURRENT_SOURCE_DIR}/${_lib}-cmake")
    if (NOT EXISTS "${_wrapper_dir}/CMakeLists.txt")
        if (TP_ALLOW_MISSING OR (TP_ONLY AND NOT _lib IN_LIST TP_ONLY))
            message(WARNING "[thirdparty] no wrapper for ${_lib}, skipped")
            continue()
        endif()
        message(FATAL_ERROR "[thirdparty] missing wrapper ${_wrapper_dir}/CMakeLists.txt")
    endif()
    message(STATUS "[thirdparty] ${_lib}")
    add_subdirectory("${_wrapper_dir}" "${CMAKE_CURRENT_BINARY_DIR}/${_lib}-cmake" EXCLUDE_FROM_ALL)
    if (_lib STREQUAL "libcxx" AND DORIS_LIBCXX_CXX_FLAGS)
        # Single exception to the no-global-flag rule: append instrumented/in-tree
        # libc++ header flags after libcxx-cmake so every subsequent C++ wrapper
        # subdirectory inherits them while C/ASM flags remain untouched.
        string(APPEND CMAKE_CXX_FLAGS " ${DORIS_LIBCXX_CXX_FLAGS}")
    endif()
endforeach()

# Maven and the standalone gensrc Makefiles have no CMake build directory.
# Publish only the two executables they consume, never the source cache's bin/.
if (TARGET protoc AND TARGET thrift_compiler)
    set(_java_bin "${DORIS_REPO_DIR}/thirdparty/installed/bin")
    add_custom_target(doris_java_codegen
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${_java_bin}"
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different
                "$<TARGET_FILE:protoc>" "$<TARGET_FILE:thrift_compiler>" "${_java_bin}/"
        DEPENDS protoc thrift_compiler
        VERBATIM)
endif()

# Aggregate target for any build-time generated public third-party headers so
# Doris targets (including PCH) can depend on one lightweight node without
# serializing behind full third-party archive compilation.
add_custom_target(tp_headers)
if (TARGET brpc_proto_headers)
    add_dependencies(tp_headers brpc_proto_headers)
endif()

# Hand the instrumented standard library and staged header root to the Doris side (be/, cloud/, contrib/).
if (NOT TP_STANDALONE)
    set(TP_INCLUDE_DIR "${TP_INCLUDE_DIR}" PARENT_SCOPE)
    set(DORIS_LIBCXX_CXX_FLAGS "${DORIS_LIBCXX_CXX_FLAGS}" PARENT_SCOPE)
    set(DORIS_LIBCXX_LINK_LIBS "${DORIS_LIBCXX_LINK_LIBS}" PARENT_SCOPE)
endif()
