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

# CMake toolchain file for cross-compiling Doris BE and Cloud (plus all in-graph
# C/C++/Rust third-party libraries) to Linux ARM64 (aarch64-unknown-linux-gnu,
# glibc <= 2.17) from a Linux x86_64 host using LLVM Clang + ld.lld.
#
# Required input (via -D or environment variable):
#   DORIS_LINUX_AARCH64_SYSROOT   Path to either an unpacked aarch64 ldb_toolchain
#                                 root or a parent directory containing
#                                 `ldb_toolchain/` and `openjdk-17/`.
#
# Optional inputs:
#   DORIS_CLANG_HOME              Host LLVM toolchain prefix (clang, clang++, lld)
#   DORIS_JAVA_HOME               Target Linux ARM64 JDK root (include/ + libjvm.so)
#
# The native Doris build runs its code generators locally and rejects cross builds.

set(CMAKE_SYSTEM_NAME Linux)
set(CMAKE_SYSTEM_PROCESSOR aarch64)

if (NOT DORIS_LINUX_AARCH64_SYSROOT)
    if (DEFINED ENV{DORIS_LINUX_AARCH64_SYSROOT} AND NOT "$ENV{DORIS_LINUX_AARCH64_SYSROOT}" STREQUAL "")
        set(DORIS_LINUX_AARCH64_SYSROOT "$ENV{DORIS_LINUX_AARCH64_SYSROOT}")
    elseif (CMAKE_SYSROOT)
        set(DORIS_LINUX_AARCH64_SYSROOT "${CMAKE_SYSROOT}")
    endif()
endif()

if (DORIS_LINUX_AARCH64_SYSROOT AND IS_DIRECTORY "${DORIS_LINUX_AARCH64_SYSROOT}/ldb_toolchain/usr/include")
    get_filename_component(_doris_aarch64_parent "${DORIS_LINUX_AARCH64_SYSROOT}" REALPATH)
    set(_doris_aarch64_sysroot "${_doris_aarch64_parent}/ldb_toolchain")
elseif (DORIS_LINUX_AARCH64_SYSROOT AND IS_DIRECTORY "${DORIS_LINUX_AARCH64_SYSROOT}/usr/include")
    get_filename_component(_doris_aarch64_sysroot "${DORIS_LINUX_AARCH64_SYSROOT}" REALPATH)
    get_filename_component(_doris_aarch64_parent "${_doris_aarch64_sysroot}" DIRECTORY)
else()
    message(FATAL_ERROR
        "linux-aarch64.cmake requires DORIS_LINUX_AARCH64_SYSROOT pointing to an unpacked "
        "aarch64 ldb_toolchain sysroot (or a directory containing ldb_toolchain/ and openjdk-17/). "
        "Got: '${DORIS_LINUX_AARCH64_SYSROOT}'.")
endif()
set(DORIS_LINUX_AARCH64_SYSROOT "${DORIS_LINUX_AARCH64_SYSROOT}" CACHE PATH "Target Linux ARM64 sysroot" FORCE)

set(_doris_linux_aarch64_triple "aarch64-unknown-linux-gnu")
set(CMAKE_SYSROOT "${_doris_aarch64_sysroot}")
set(CMAKE_C_COMPILER_TARGET "${_doris_linux_aarch64_triple}")
set(CMAKE_CXX_COMPILER_TARGET "${_doris_linux_aarch64_triple}")
set(CMAKE_ASM_COMPILER_TARGET "${_doris_linux_aarch64_triple}")

# Resolve host LLVM binaries. Prefer unwrapped tmp/gentoo/llvm/bin/clang inside
# ldb_toolchain so the host x86_64 wrapper's --sysroot/--gcc-install-dir flags do
# not precede our target aarch64 sysroot flags.
set(_doris_clang_hints "")
foreach (_clang_root "${DORIS_CLANG_HOME}" "$ENV{DORIS_CLANG_HOME}")
    if (_clang_root)
        if (EXISTS "${_clang_root}/tmp/gentoo/llvm/bin/clang")
            list(APPEND _doris_clang_hints "${_clang_root}/tmp/gentoo/llvm/bin")
        endif()
        list(APPEND _doris_clang_hints "${_clang_root}/bin")
    endif()
endforeach()

if (NOT CMAKE_C_COMPILER)
    find_program(_doris_tc_clang NAMES clang HINTS ${_doris_clang_hints} NO_CMAKE_FIND_ROOT_PATH REQUIRED)
    get_filename_component(_doris_tc_clang_dir "${_doris_tc_clang}" DIRECTORY)
    if (EXISTS "${_doris_tc_clang_dir}/../tmp/gentoo/llvm/bin/clang")
        get_filename_component(_doris_tc_clang "${_doris_tc_clang_dir}/../tmp/gentoo/llvm/bin/clang" REALPATH)
    endif()
    set(CMAKE_C_COMPILER "${_doris_tc_clang}" CACHE FILEPATH "" FORCE)
endif()
if (NOT CMAKE_CXX_COMPILER)
    get_filename_component(_doris_clang_bin_dir "${CMAKE_C_COMPILER}" DIRECTORY)
    if (EXISTS "${_doris_clang_bin_dir}/clang++")
        set(CMAKE_CXX_COMPILER "${_doris_clang_bin_dir}/clang++" CACHE FILEPATH "" FORCE)
    else()
        find_program(_doris_tc_clangxx NAMES clang++ HINTS "${_doris_clang_bin_dir}" ${_doris_clang_hints} NO_CMAKE_FIND_ROOT_PATH REQUIRED)
        set(CMAKE_CXX_COMPILER "${_doris_tc_clangxx}" CACHE FILEPATH "" FORCE)
    endif()
endif()
set(CMAKE_ASM_COMPILER "${CMAKE_C_COMPILER}" CACHE FILEPATH "" FORCE)

get_filename_component(_doris_clang_bin_dir "${CMAKE_C_COMPILER}" DIRECTORY)
foreach (_tool_pair "AR:llvm-ar" "RANLIB:llvm-ranlib" "STRIP:llvm-strip" "OBJCOPY:llvm-objcopy")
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

# Locate target GCC installation inside the aarch64 sysroot (libstdc++, libgcc, crtbegin.o).
file(GLOB _doris_aarch64_gcc_dirs
    "${_doris_aarch64_sysroot}/lib/gcc/aarch64-*-linux-gnu/*"
    "${_doris_aarch64_sysroot}/usr/lib/gcc/aarch64-*-linux-gnu/*")
list(SORT _doris_aarch64_gcc_dirs)
list(REVERSE _doris_aarch64_gcc_dirs)
set(_doris_gcc_install_flag "")
if (_doris_aarch64_gcc_dirs)
    list(GET _doris_aarch64_gcc_dirs 0 _doris_aarch64_gcc_dir)
    set(_doris_gcc_install_flag "--gcc-install-dir=${_doris_aarch64_gcc_dir}")
endif()

set(_doris_lld_b_flag "-B${_doris_clang_bin_dir}")
set(DORIS_CROSS_DRIVER_FLAGS "${_doris_lld_b_flag}")
if (_doris_gcc_install_flag)
    list(APPEND DORIS_CROSS_DRIVER_FLAGS "${_doris_gcc_install_flag}")
endif()
set(DORIS_CROSS_DRIVER_FLAGS "${DORIS_CROSS_DRIVER_FLAGS}" CACHE STRING "Extra Clang driver flags for cross-compiling" FORCE)

string(JOIN " " _doris_driver_flag_str ${DORIS_CROSS_DRIVER_FLAGS})
set(_doris_linux_ld_flags "${_doris_driver_flag_str} -fuse-ld=lld -L${_doris_aarch64_sysroot}/lib")

set(CMAKE_C_FLAGS_INIT "${_doris_driver_flag_str}")
set(CMAKE_CXX_FLAGS_INIT "${_doris_driver_flag_str}")
set(CMAKE_ASM_FLAGS_INIT "${_doris_driver_flag_str}")
set(CMAKE_EXE_LINKER_FLAGS_INIT "${_doris_linux_ld_flags}")
set(CMAKE_SHARED_LINKER_FLAGS_INIT "${_doris_linux_ld_flags}")
set(CMAKE_MODULE_LINKER_FLAGS_INIT "${_doris_linux_ld_flags}")

# Auto-discover companion Linux ARM64 JDK 17 and static libomp.a inside the sysroot.
if (NOT DORIS_JAVA_HOME)
    if (DEFINED ENV{DORIS_TARGET_JAVA_HOME} AND NOT "$ENV{DORIS_TARGET_JAVA_HOME}" STREQUAL "")
        set(DORIS_JAVA_HOME "$ENV{DORIS_TARGET_JAVA_HOME}" CACHE PATH "Target Linux ARM64 JDK" FORCE)
    elseif (EXISTS "${_doris_aarch64_parent}/openjdk-17/include/jni.h")
        set(DORIS_JAVA_HOME "${_doris_aarch64_parent}/openjdk-17" CACHE PATH "Target Linux ARM64 JDK" FORCE)
    elseif (EXISTS "${_doris_aarch64_sysroot}/openjdk-17/include/jni.h")
        set(DORIS_JAVA_HOME "${_doris_aarch64_sysroot}/openjdk-17" CACHE PATH "Target Linux ARM64 JDK" FORCE)
    endif()
endif()

if (NOT CMAKE_BUILD_TYPE MATCHES "^(MSAN|TSAN)$"
        AND EXISTS "${_doris_aarch64_sysroot}/lib/libomp.a"
        AND EXISTS "${_doris_aarch64_sysroot}/usr/include/omp.h")
    set(OpenMP_C_FLAGS "-fopenmp" CACHE STRING "" FORCE)
    set(OpenMP_CXX_FLAGS "-fopenmp" CACHE STRING "" FORCE)
    set(OpenMP_C_LIB_NAMES "omp" CACHE STRING "" FORCE)
    set(OpenMP_CXX_LIB_NAMES "omp" CACHE STRING "" FORCE)
    set(OpenMP_omp_LIBRARY "${_doris_aarch64_sysroot}/lib/libomp.a" CACHE FILEPATH "" FORCE)
endif()

set(CMAKE_FIND_ROOT_PATH "${_doris_aarch64_sysroot}" "${_doris_aarch64_parent}")
set(CMAKE_FIND_ROOT_PATH_MODE_PROGRAM NEVER)
set(CMAKE_FIND_ROOT_PATH_MODE_LIBRARY ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_INCLUDE ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_PACKAGE ONLY)

# Pre-seed configure-time try_run / getarch probes that cannot execute aarch64
# ELF binaries directly on an x86_64 host.
set(_CL_HAVE_PTHREAD_MUTEX_RECURSIVE 1 CACHE INTERNAL "")
set(_CL_HAVE_NO_SNPRINTF_BUG 1 CACHE INTERNAL "")
set(_CL_HAVE_NO_SNWPRINTF_BUG 1 CACHE INTERNAL "")
set(_CL_HAVE_GCC_ATOMIC_FUNCTIONS 1 CACHE INTERNAL "")
set(LUCENE_STATIC_CONSTANT_SYNTAX 1 CACHE INTERNAL "")
set(_CL_HAVE_NAMESPACES 1 CACHE INTERNAL "")
set(_CL_HAVE_TRY_BLOCKS 1 CACHE INTERNAL "")
set(_CL_HAVE_TRY_BLOCKS_EXITCODE 0 CACHE INTERNAL "")
set(_CL_HAVE_FUNCTION_TRY_BLOCKS 1 CACHE INTERNAL "")
set(TARGET "ARMV8" CACHE STRING "Baseline ARMv8-A Linux AArch64 OpenBLAS target" FORCE)
set(BINARY 64 CACHE STRING "64-bit OpenBLAS target" FORCE)
