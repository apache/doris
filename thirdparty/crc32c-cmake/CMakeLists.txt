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

# crc32c - written directly because upstream CMakeLists.txt mutates
# CMAKE_CXX_FLAGS (-Werror, -fno-exceptions, -fno-rtti) at directory scope.
# Targets: crc32c, Crc32c::crc32c.
# Headers: <crc32c/crc32c.h>
tp_require_source(CRC32C)
set(_crc32c_dir "${TP_CRC32C_DIR}")
set(_crc32c_cfg_dir "${CMAKE_CURRENT_BINARY_DIR}/crc32c/include")

set(_crc32c_have_mm_prefetch 0)
set(_crc32c_have_sse42 0)
set(_crc32c_have_arm64 0)
set(_crc32c_have_strong_getauxval 0)
set(_crc32c_have_weak_getauxval 0)

if (ARCH_AMD64)
    set(_crc32c_have_mm_prefetch 1)
    set(_crc32c_have_sse42 1)
    set(_crc32c_have_weak_getauxval 1)
elseif (ARCH_AARCH64)
    set(_crc32c_have_arm64 1)
    if (OS_LINUX)
        # getauxval is in glibc >= 2.16; macOS uses sysctlbyname instead.
        set(_crc32c_have_strong_getauxval 1)
        set(_crc32c_have_weak_getauxval 1)
    endif()
endif()

file(CONFIGURE
    OUTPUT "${_crc32c_cfg_dir}/crc32c/crc32c_config.h"
    CONTENT "#ifndef CRC32C_CRC32C_CONFIG_H_
#define CRC32C_CRC32C_CONFIG_H_
#define BYTE_ORDER_BIG_ENDIAN 0
#define HAVE_BUILTIN_PREFETCH 1
#define HAVE_MM_PREFETCH ${_crc32c_have_mm_prefetch}
#define HAVE_SSE42 ${_crc32c_have_sse42}
#define HAVE_ARM64_CRC32C ${_crc32c_have_arm64}
#define HAVE_STRONG_GETAUXVAL ${_crc32c_have_strong_getauxval}
#define HAVE_WEAK_GETAUXVAL ${_crc32c_have_weak_getauxval}
#define CRC32C_TESTS_BUILT_WITH_GLOG 0
#endif
"
    @ONLY)

add_library(crc32c STATIC
    "${_crc32c_dir}/src/crc32c.cc"
    "${_crc32c_dir}/src/crc32c_portable.cc"
    "${_crc32c_dir}/src/crc32c_sse42.cc"
    "${_crc32c_dir}/src/crc32c_arm64.cc")

if (ARCH_AMD64)
    set_source_files_properties("${_crc32c_dir}/src/crc32c_sse42.cc"
        PROPERTIES COMPILE_OPTIONS "-msse4.2")
elseif (ARCH_AARCH64)
    set_source_files_properties("${_crc32c_dir}/src/crc32c_arm64.cc"
        PROPERTIES COMPILE_OPTIONS "-march=armv8-a+crc+crypto")
endif()

target_include_directories(crc32c BEFORE PRIVATE
    "${_crc32c_cfg_dir}"
    "${_crc32c_dir}/include"
    "${_crc32c_dir}/src")
target_compile_options(crc32c PRIVATE -fno-exceptions -fno-rtti)

tp_stage_files(crc32c "${_crc32c_dir}/include/crc32c/crc32c.h")
tp_alias(Crc32c::crc32c crc32c)
