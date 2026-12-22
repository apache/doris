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

# zstd 1.5.7.
# Targets: zstd (Doris), libzstd_static, zstd::libzstd_static.
# Headers staged at root (<zstd.h> per golden tree) and <zstd/*.h> (be/CMakeLists.txt
# points ZSTD_INCLUDE_DIR at ${THIRDPARTY_DIR}/include/zstd).
tp_require_source(ZSTD)
set(_zstd_dir "${TP_ZSTD_DIR}")

set(_zstd_srcs
    # common
    "${_zstd_dir}/lib/common/debug.c"
    "${_zstd_dir}/lib/common/entropy_common.c"
    "${_zstd_dir}/lib/common/error_private.c"
    "${_zstd_dir}/lib/common/fse_decompress.c"
    "${_zstd_dir}/lib/common/pool.c"
    "${_zstd_dir}/lib/common/threading.c"
    "${_zstd_dir}/lib/common/xxhash.c"
    "${_zstd_dir}/lib/common/zstd_common.c"
    # compress
    "${_zstd_dir}/lib/compress/fse_compress.c"
    "${_zstd_dir}/lib/compress/hist.c"
    "${_zstd_dir}/lib/compress/huf_compress.c"
    "${_zstd_dir}/lib/compress/zstd_compress.c"
    "${_zstd_dir}/lib/compress/zstd_compress_literals.c"
    "${_zstd_dir}/lib/compress/zstd_compress_sequences.c"
    "${_zstd_dir}/lib/compress/zstd_compress_superblock.c"
    "${_zstd_dir}/lib/compress/zstd_double_fast.c"
    "${_zstd_dir}/lib/compress/zstd_fast.c"
    "${_zstd_dir}/lib/compress/zstd_lazy.c"
    "${_zstd_dir}/lib/compress/zstd_ldm.c"
    "${_zstd_dir}/lib/compress/zstd_opt.c"
    "${_zstd_dir}/lib/compress/zstd_preSplit.c"
    "${_zstd_dir}/lib/compress/zstdmt_compress.c"
    # decompress
    "${_zstd_dir}/lib/decompress/huf_decompress.c"
    "${_zstd_dir}/lib/decompress/zstd_ddict.c"
    "${_zstd_dir}/lib/decompress/zstd_decompress.c"
    "${_zstd_dir}/lib/decompress/zstd_decompress_block.c"
    # dictBuilder
    "${_zstd_dir}/lib/dictBuilder/cover.c"
    "${_zstd_dir}/lib/dictBuilder/divsufsort.c"
    "${_zstd_dir}/lib/dictBuilder/fastcover.c"
    "${_zstd_dir}/lib/dictBuilder/zdict.c"
    # legacy (ZSTD_LEGACY_SUPPORT=5 default in upstream CMake)
    "${_zstd_dir}/lib/legacy/zstd_v01.c"
    "${_zstd_dir}/lib/legacy/zstd_v02.c"
    "${_zstd_dir}/lib/legacy/zstd_v03.c"
    "${_zstd_dir}/lib/legacy/zstd_v04.c"
    "${_zstd_dir}/lib/legacy/zstd_v05.c"
    "${_zstd_dir}/lib/legacy/zstd_v06.c"
    "${_zstd_dir}/lib/legacy/zstd_v07.c")

# MSan cannot see writes performed inside hand-written x86-64 assembly; fall back
# to the C implementation under MSAN and on non-x86_64 architectures.
if (ARCH_AMD64 AND NOT CMAKE_BUILD_TYPE STREQUAL "MSAN")
    list(APPEND _zstd_srcs "${_zstd_dir}/lib/decompress/huf_decompress_amd64.S")
endif()

add_library(zstd STATIC ${_zstd_srcs})
target_include_directories(zstd BEFORE PRIVATE
    "${_zstd_dir}/lib"
    "${_zstd_dir}/lib/common"
    "${_zstd_dir}/lib/legacy")
target_compile_definitions(zstd PRIVATE
    XXH_NAMESPACE=ZSTD_
    ZSTD_MULTITHREAD
    ZSTD_LEGACY_SUPPORT=5)
if (NOT ARCH_AMD64 OR CMAKE_BUILD_TYPE STREQUAL "MSAN")
    target_compile_definitions(zstd PRIVATE ZSTD_DISABLE_ASM)
endif()

find_package(Threads REQUIRED)
target_link_libraries(zstd PUBLIC Threads::Threads)

set(_zstd_hdrs
    "${_zstd_dir}/lib/zstd.h"
    "${_zstd_dir}/lib/zdict.h"
    "${_zstd_dir}/lib/zstd_errors.h")
tp_stage_files(. ${_zstd_hdrs})
tp_stage_files(zstd ${_zstd_hdrs})

tp_alias(libzstd_static zstd)
tp_alias(zstd::libzstd_static zstd)
