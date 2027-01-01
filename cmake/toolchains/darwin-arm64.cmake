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

# CMake toolchain file for cross-compiling Doris BE (and all in-graph C/C++/Rust
# third-party libraries) to macOS ARM64 (Apple Silicon, arm64-apple-darwin) from
# a Linux x86_64/aarch64 or macOS host using LLVM Clang + ld64.lld + MacOSX.sdk.
#
# Required input (via -D or environment variable):
#   DORIS_MACOS_SDK_PATH          Path to an unpacked Apple MacOSX.sdk directory
#
# Optional inputs (auto-discovered under <DORIS_MACOS_SDK_PATH>/.. when present):
#   DORIS_CLANG_HOME              LLVM toolchain prefix (clang, clang++, llvm-ar, lld)
#   DORIS_MACOS_DEPLOYMENT_TARGET Target macOS deployment version (default: 15.0)
#   DORIS_JAVA_HOME               Target macOS ARM64 JDK root (include/ + libjvm.dylib)
#   DORIS_MACOS_LIBOMP_DIR        Target macOS ARM64 libomp prefix (include/omp.h + lib/libomp.a)
#
# Example usage from a Linux host:
#   bash thirdparty/build-host-tools.sh
#   cmake -S . -B build_darwin_arm64 -G Ninja \
#         -DCMAKE_TOOLCHAIN_FILE=cmake/toolchains/darwin-arm64.cmake \
#         -DDORIS_MACOS_SDK_PATH=/path/to/macos-arm64-sysroot/MacOSX.sdk \
#         -DDORIS_BUILD_CLOUD=OFF \
#         -DCMAKE_BUILD_TYPE=RELEASE
#   ninja -C build_darwin_arm64 -j $(nproc)

set(CMAKE_SYSTEM_NAME Darwin)
set(CMAKE_SYSTEM_PROCESSOR arm64)

if (NOT DORIS_MACOS_SDK_PATH)
    if (DEFINED ENV{DORIS_MACOS_SDK_PATH} AND NOT "$ENV{DORIS_MACOS_SDK_PATH}" STREQUAL "")
        set(DORIS_MACOS_SDK_PATH "$ENV{DORIS_MACOS_SDK_PATH}")
    elseif (CMAKE_SYSROOT)
        set(DORIS_MACOS_SDK_PATH "${CMAKE_SYSROOT}")
    endif()
endif()

if (NOT DORIS_MACOS_SDK_PATH OR NOT IS_DIRECTORY "${DORIS_MACOS_SDK_PATH}/usr/include")
    message(FATAL_ERROR
        "darwin-arm64.cmake requires DORIS_MACOS_SDK_PATH pointing to a valid MacOSX.sdk "
        "(missing '${DORIS_MACOS_SDK_PATH}/usr/include').")
endif()
get_filename_component(DORIS_MACOS_SDK_PATH "${DORIS_MACOS_SDK_PATH}" REALPATH)
get_filename_component(_doris_macos_sysroot_parent "${DORIS_MACOS_SDK_PATH}" DIRECTORY)
set(DORIS_MACOS_SDK_PATH "${DORIS_MACOS_SDK_PATH}" CACHE PATH "Target MacOSX.sdk sysroot" FORCE)

if (NOT DORIS_MACOS_DEPLOYMENT_TARGET)
    if (DEFINED ENV{DORIS_MACOS_DEPLOYMENT_TARGET} AND NOT "$ENV{DORIS_MACOS_DEPLOYMENT_TARGET}" STREQUAL "")
        set(DORIS_MACOS_DEPLOYMENT_TARGET "$ENV{DORIS_MACOS_DEPLOYMENT_TARGET}")
    else()
        set(DORIS_MACOS_DEPLOYMENT_TARGET "15.0")
    endif()
endif()
set(DORIS_MACOS_DEPLOYMENT_TARGET "${DORIS_MACOS_DEPLOYMENT_TARGET}" CACHE STRING "Target macOS deployment version")

set(_doris_darwin_triple "arm64-apple-darwin24.0.0")
# Keep CMAKE_OSX_ARCHITECTURES empty (single-arch target via --target=arm64-apple-darwin*)
# so CMake emits standard Clang `-Xclang -include-pch` rules rather than Apple
# multi-arch `-Xarch_arm64 -include...`, which ccache's base_dir path rewriting breaks.
set(CMAKE_OSX_ARCHITECTURES "" CACHE STRING "" FORCE)
set(CMAKE_OSX_DEPLOYMENT_TARGET "${DORIS_MACOS_DEPLOYMENT_TARGET}" CACHE STRING "" FORCE)
set(CMAKE_SYSROOT "${DORIS_MACOS_SDK_PATH}")
set(CMAKE_OSX_SYSROOT "${DORIS_MACOS_SDK_PATH}" CACHE PATH "" FORCE)

set(CMAKE_C_COMPILER_TARGET "${_doris_darwin_triple}")
set(CMAKE_CXX_COMPILER_TARGET "${_doris_darwin_triple}")
set(CMAKE_ASM_COMPILER_TARGET "${_doris_darwin_triple}")
set(CMAKE_USER_MAKE_RULES_OVERRIDE "${CMAKE_CURRENT_LIST_DIR}/darwin-make-rules-override.cmake")

# Resolve LLVM toolchain binaries (clang, clang++, llvm-ar, llvm-ranlib, ld64.lld).
set(_doris_clang_hints "")
if (DORIS_CLANG_HOME)
    list(APPEND _doris_clang_hints "${DORIS_CLANG_HOME}/bin")
endif()
if (DEFINED ENV{DORIS_CLANG_HOME} AND NOT "$ENV{DORIS_CLANG_HOME}" STREQUAL "")
    list(APPEND _doris_clang_hints "$ENV{DORIS_CLANG_HOME}/bin")
endif()

if (NOT CMAKE_C_COMPILER)
    find_program(_doris_tc_clang NAMES clang HINTS ${_doris_clang_hints} NO_CMAKE_FIND_ROOT_PATH REQUIRED)
    set(CMAKE_C_COMPILER "${_doris_tc_clang}" CACHE FILEPATH "" FORCE)
endif()
if (NOT CMAKE_CXX_COMPILER)
    find_program(_doris_tc_clangxx NAMES clang++ HINTS ${_doris_clang_hints} NO_CMAKE_FIND_ROOT_PATH REQUIRED)
    set(CMAKE_CXX_COMPILER "${_doris_tc_clangxx}" CACHE FILEPATH "" FORCE)
endif()
set(CMAKE_ASM_COMPILER "${CMAKE_C_COMPILER}" CACHE FILEPATH "" FORCE)

get_filename_component(_doris_clang_bin_dir "${CMAKE_C_COMPILER}" DIRECTORY)
foreach (_tool_pair "AR:llvm-ar" "RANLIB:llvm-ranlib" "STRIP:llvm-strip")
    string(REPLACE ":" ";" _pair "${_tool_pair}")
    list(GET _pair 0 _cmake_var)
    list(GET _pair 1 _llvm_bin)
    if (NOT CMAKE_${_cmake_var})
        find_program(_doris_tc_${_cmake_var} NAMES "${_llvm_bin}"
            HINTS "${_doris_clang_bin_dir}" ${_doris_clang_hints}
            NO_CMAKE_FIND_ROOT_PATH)
        if (_doris_tc_${_cmake_var})
            set(CMAKE_${_cmake_var} "${_doris_tc_${_cmake_var}}" CACHE FILEPATH "" FORCE)
        endif()
    endif()
endforeach()

# CMake's Darwin.cmake defaults to Apple cctools flags (`ar -crs` is fine for
# llvm-ar, while `ranlib -no_warning_for_no_symbols` is Apple-only unless llvm-ranlib).
# Clear CMAKE_C/CXX_ARCHIVE_FINISH so llvm-ar's symbol table (`qc` + `llvm-ranlib`) is clean.
find_program(_doris_ld64_lld NAMES ld64.lld
    HINTS "${_doris_macos_sysroot_parent}/bin" "${_doris_clang_bin_dir}" ${_doris_clang_hints}
    NO_CMAKE_FIND_ROOT_PATH)
set(_doris_darwin_ld_flags "-fuse-ld=lld")
set(_doris_darwin_b_flag "")
set(DORIS_CROSS_DRIVER_FLAGS "")
if (_doris_ld64_lld)
    get_filename_component(_doris_ld64_dir "${_doris_ld64_lld}" DIRECTORY)
    set(_doris_darwin_b_flag "-B${_doris_ld64_dir}")
    list(APPEND DORIS_CROSS_DRIVER_FLAGS "${_doris_darwin_b_flag}")
    string(PREPEND _doris_darwin_ld_flags "${_doris_darwin_b_flag} ")
endif()
set(DORIS_CROSS_DRIVER_FLAGS "${DORIS_CROSS_DRIVER_FLAGS}" CACHE STRING "Extra Clang driver flags for cross-compiling" FORCE)

set(CMAKE_C_FLAGS_INIT "${_doris_darwin_b_flag}")
set(CMAKE_CXX_FLAGS_INIT "${_doris_darwin_b_flag} -stdlib=libc++")
set(CMAKE_EXE_LINKER_FLAGS_INIT "${_doris_darwin_ld_flags}")
set(CMAKE_SHARED_LINKER_FLAGS_INIT "${_doris_darwin_ld_flags}")
set(CMAKE_MODULE_LINKER_FLAGS_INIT "${_doris_darwin_ld_flags}")

# Auto-discover companion macOS ARM64 JDK 17 and static libomp next to MacOSX.sdk.
if (NOT DORIS_JAVA_HOME)
    if (DEFINED ENV{DORIS_TARGET_JAVA_HOME} AND NOT "$ENV{DORIS_TARGET_JAVA_HOME}" STREQUAL "")
        set(DORIS_JAVA_HOME "$ENV{DORIS_TARGET_JAVA_HOME}" CACHE PATH "Target macOS ARM64 JDK" FORCE)
    elseif (DEFINED ENV{DORIS_JAVA_HOME} AND NOT "$ENV{DORIS_JAVA_HOME}" STREQUAL "")
        set(DORIS_JAVA_HOME "$ENV{DORIS_JAVA_HOME}" CACHE PATH "Target macOS ARM64 JDK" FORCE)
    elseif (EXISTS "${_doris_macos_sysroot_parent}/openjdk-17/include/jni.h")
        set(DORIS_JAVA_HOME "${_doris_macos_sysroot_parent}/openjdk-17" CACHE PATH "Target macOS ARM64 JDK" FORCE)
    endif()
endif()

if (NOT DORIS_MACOS_LIBOMP_DIR)
    if (DEFINED ENV{DORIS_MACOS_LIBOMP_DIR} AND NOT "$ENV{DORIS_MACOS_LIBOMP_DIR}" STREQUAL "")
        set(DORIS_MACOS_LIBOMP_DIR "$ENV{DORIS_MACOS_LIBOMP_DIR}")
    elseif (EXISTS "${_doris_macos_sysroot_parent}/libomp/include/omp.h")
        set(DORIS_MACOS_LIBOMP_DIR "${_doris_macos_sysroot_parent}/libomp")
    endif()
endif()
if (DORIS_MACOS_LIBOMP_DIR AND EXISTS "${DORIS_MACOS_LIBOMP_DIR}/lib/libomp.a")
    set(_omp_flags "-Xpreprocessor -fopenmp -I${DORIS_MACOS_LIBOMP_DIR}/include")
    set(OpenMP_C_FLAGS "${_omp_flags}" CACHE STRING "" FORCE)
    set(OpenMP_CXX_FLAGS "${_omp_flags}" CACHE STRING "" FORCE)
    set(OpenMP_C_LIB_NAMES "omp" CACHE STRING "" FORCE)
    set(OpenMP_CXX_LIB_NAMES "omp" CACHE STRING "" FORCE)
    set(OpenMP_omp_LIBRARY "${DORIS_MACOS_LIBOMP_DIR}/lib/libomp.a" CACHE FILEPATH "" FORCE)
endif()

set(CMAKE_FIND_ROOT_PATH "${DORIS_MACOS_SDK_PATH}" "${_doris_macos_sysroot_parent}")
set(CMAKE_FIND_ROOT_PATH_MODE_PROGRAM NEVER)
set(CMAKE_FIND_ROOT_PATH_MODE_LIBRARY ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_INCLUDE ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_PACKAGE ONLY)

# Pre-seed configure-time try_run / getarch probes that cannot execute Mach-O
# arm64 binaries on a non-Darwin host.
set(_CL_HAVE_PTHREAD_MUTEX_RECURSIVE 1 CACHE INTERNAL "")
set(_CL_HAVE_NO_SNPRINTF_BUG 1 CACHE INTERNAL "")
set(_CL_HAVE_NO_SNWPRINTF_BUG 1 CACHE INTERNAL "")
set(_CL_HAVE_GCC_ATOMIC_FUNCTIONS 1 CACHE INTERNAL "")
set(LUCENE_STATIC_CONSTANT_SYNTAX 1 CACHE INTERNAL "")
set(_CL_HAVE_NAMESPACES 1 CACHE INTERNAL "")
set(_CL_HAVE_TRY_BLOCKS 1 CACHE INTERNAL "")
set(_CL_HAVE_TRY_BLOCKS_EXITCODE 0 CACHE INTERNAL "")
set(_CL_HAVE_FUNCTION_TRY_BLOCKS 1 CACHE INTERNAL "")
set(TARGET "VORTEX" CACHE STRING "Apple Silicon ARM64 OpenBLAS target" FORCE)
set(BINARY 64 CACHE STRING "64-bit OpenBLAS target" FORCE)
