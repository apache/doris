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

# snappy 1.2.1.
# Targets: snappy (Doris), Snappy::snappy_static, Snappy::snappy, Snappy::snappy-static.
# Headers staged at both root (<snappy.h>) and <snappy/*.h> per golden tree.
tp_require_source(SNAPPY)
set(_snappy_dir "${TP_SNAPPY_DIR}")
set(_snappy_priv_dir "${CMAKE_CURRENT_BINARY_DIR}/snappy")

function(_snappy_generate_headers _src_dir _priv_dir)
    set(HAVE_ATTRIBUTE_ALWAYS_INLINE 1)
    set(HAVE_BUILTIN_CTZ 1)
    set(HAVE_BUILTIN_EXPECT 1)
    set(HAVE_BUILTIN_PREFETCH 1)
    set(HAVE_FUNC_MMAP 1)
    set(HAVE_FUNC_SYSCONF 1)
    set(HAVE_LIBLZO2 0)
    set(HAVE_LIBZ 0)
    set(HAVE_LIBLZ4 0)
    set(HAVE_SYS_MMAN_H 1)
    set(HAVE_SYS_RESOURCE_H 1)
    set(HAVE_SYS_TIME_H 1)
    set(HAVE_SYS_UIO_H 1)
    set(HAVE_UNISTD_H 1)
    set(HAVE_WINDOWS_H 0)
    set(SNAPPY_IS_BIG_ENDIAN 0)
    # Doris compiles x86_64 with -msse4.2 [-mavx2] and never enables -mbmi2,
    # matching build_snappy() in build-thirdparty.sh.
    set(SNAPPY_HAVE_BMI2 0)

    if (ARCH_AMD64)
        set(SNAPPY_HAVE_SSSE3 1)
        set(SNAPPY_HAVE_X86_CRC32 1)
        set(SNAPPY_HAVE_NEON 0)
        set(SNAPPY_HAVE_NEON_CRC32 0)
    elseif (ARCH_AARCH64)
        set(SNAPPY_HAVE_SSSE3 0)
        set(SNAPPY_HAVE_X86_CRC32 0)
        set(SNAPPY_HAVE_NEON 1)
        if (OS_MACOSX OR ARM_MARCH MATCHES "\\+crc")
            set(SNAPPY_HAVE_NEON_CRC32 1)
        else()
            set(SNAPPY_HAVE_NEON_CRC32 0)
        endif()
    else()
        set(SNAPPY_HAVE_SSSE3 0)
        set(SNAPPY_HAVE_X86_CRC32 0)
        set(SNAPPY_HAVE_NEON 0)
        set(SNAPPY_HAVE_NEON_CRC32 0)
    endif()

    configure_file("${_src_dir}/cmake/config.h.in" "${_priv_dir}/config.h")

    set(HAVE_SYS_UIO_H_01 1)
    set(PROJECT_VERSION_MAJOR 1)
    set(PROJECT_VERSION_MINOR 2)
    set(PROJECT_VERSION_PATCH 1)
    configure_file("${_src_dir}/snappy-stubs-public.h.in"
                   "${_priv_dir}/snappy-stubs-public.h")
endfunction()

_snappy_generate_headers("${_snappy_dir}" "${_snappy_priv_dir}")

add_library(snappy STATIC
    "${_snappy_dir}/snappy.cc"
    "${_snappy_dir}/snappy-c.cc"
    "${_snappy_dir}/snappy-sinksource.cc"
    "${_snappy_dir}/snappy-stubs-internal.cc")
target_include_directories(snappy BEFORE PRIVATE "${_snappy_priv_dir}" "${_snappy_dir}")
target_compile_definitions(snappy PRIVATE HAVE_CONFIG_H)
# Doris BE's SnappySlicesSource inherits from snappy::Source, which requires
# snappy::Source's typeinfo to be emitted (-frtti, matching build_snappy()).
target_compile_options(snappy PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-frtti>)

set(_snappy_hdrs
    "${_snappy_dir}/snappy.h"
    "${_snappy_dir}/snappy-c.h"
    "${_snappy_dir}/snappy-sinksource.h"
    "${_snappy_priv_dir}/snappy-stubs-public.h")
tp_stage_files(. ${_snappy_hdrs})
tp_stage_files(snappy ${_snappy_hdrs})

tp_alias(Snappy::snappy_static snappy)
tp_alias(Snappy::snappy snappy)
tp_alias(Snappy::snappy-static snappy)
