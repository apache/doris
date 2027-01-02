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

# aklomp/base64 (0.5.2, patched by base64-0.5.2.patch to export
# do_base64_encode/do_base64_decode). Written directly because upstream enables
# -Werror by default and builds a CLI binary.
# Targets: base64, aklomp::base64.
# Headers: <libbase64.h>
tp_require_source(BASE64)
set(_base64_dir "${TP_BASE64_DIR}")
set(_base64_cfg_dir "${CMAKE_CURRENT_BINARY_DIR}/base64")

set(_base64_x86 0)
set(_base64_neon64 0)
if (ARCH_AMD64)
    set(_base64_x86 1)
elseif (ARCH_AARCH64)
    set(_base64_neon64 1)
endif()

file(CONFIGURE
    OUTPUT "${_base64_cfg_dir}/config.h"
    CONTENT "#ifndef BASE64_CONFIG_H
#define BASE64_CONFIG_H
#define BASE64_WITH_SSSE3 ${_base64_x86}
#define HAVE_SSSE3 BASE64_WITH_SSSE3
#define BASE64_WITH_SSE41 ${_base64_x86}
#define HAVE_SSE41 BASE64_WITH_SSE41
#define BASE64_WITH_SSE42 ${_base64_x86}
#define HAVE_SSE42 BASE64_WITH_SSE42
#define BASE64_WITH_AVX ${_base64_x86}
#define HAVE_AVX BASE64_WITH_AVX
#define BASE64_WITH_AVX2 ${_base64_x86}
#define HAVE_AVX2 BASE64_WITH_AVX2
#define BASE64_WITH_AVX512 ${_base64_x86}
#define HAVE_AVX512 BASE64_WITH_AVX512
#define BASE64_WITH_NEON32 0
#define HAVE_NEON32 BASE64_WITH_NEON32
#define BASE64_WITH_NEON64 ${_base64_neon64}
#define HAVE_NEON64 BASE64_WITH_NEON64
#endif
"
    @ONLY)

add_library(base64 STATIC
    "${_base64_dir}/lib/lib.c"
    "${_base64_dir}/lib/codec_choose.c"
    "${_base64_dir}/lib/tables/tables.c"
    "${_base64_dir}/lib/arch/generic/codec.c"
    "${_base64_dir}/lib/arch/ssse3/codec.c"
    "${_base64_dir}/lib/arch/sse41/codec.c"
    "${_base64_dir}/lib/arch/sse42/codec.c"
    "${_base64_dir}/lib/arch/avx/codec.c"
    "${_base64_dir}/lib/arch/avx2/codec.c"
    "${_base64_dir}/lib/arch/avx512/codec.c"
    "${_base64_dir}/lib/arch/neon32/codec.c"
    "${_base64_dir}/lib/arch/neon64/codec.c")

if (ARCH_AMD64)
    # Clamp each codec TU to its own ISA even when CMAKE_C_FLAGS carries -mavx2,
    # so runtime CPU dispatch in codec_choose.c remains safe on older x86_64 CPUs.
    set_source_files_properties("${_base64_dir}/lib/arch/generic/codec.c"
        PROPERTIES COMPILE_OPTIONS "-mno-avx;-mno-avx2")
    set_source_files_properties("${_base64_dir}/lib/arch/ssse3/codec.c"
        PROPERTIES COMPILE_OPTIONS "-mno-avx;-mno-avx2;-mssse3")
    set_source_files_properties("${_base64_dir}/lib/arch/sse41/codec.c"
        PROPERTIES COMPILE_OPTIONS "-mno-avx;-mno-avx2;-msse4.1")
    set_source_files_properties("${_base64_dir}/lib/arch/sse42/codec.c"
        PROPERTIES COMPILE_OPTIONS "-mno-avx;-mno-avx2;-msse4.2")
    set_source_files_properties("${_base64_dir}/lib/arch/avx/codec.c"
        PROPERTIES COMPILE_OPTIONS "-mno-avx2;-mavx")
    set_source_files_properties("${_base64_dir}/lib/arch/avx2/codec.c"
        PROPERTIES COMPILE_OPTIONS "-mavx2")
    set_source_files_properties("${_base64_dir}/lib/arch/avx512/codec.c"
        PROPERTIES COMPILE_OPTIONS "-mavx512vl;-mavx512vbmi")
endif()

set_target_properties(base64 PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF)
target_include_directories(base64 BEFORE PRIVATE
    "${_base64_cfg_dir}"
    "${_base64_dir}/include")
target_compile_definitions(base64 PUBLIC BASE64_STATIC_DEFINE)

tp_stage_files(. "${_base64_dir}/include/libbase64.h")
tp_alias(aklomp::base64 base64)
