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

# simdutf (9.2.0) - written directly because upstream simdutf-flags.cmake resets
# CMAKE_CXX_STANDARD/CMAKE_CXX_EXTENSIONS and builds singleheader/nostdlibcxx
# targets unconditionally.
# Targets: simdutf, simdutf::simdutf.
# Headers: <simdutf.h> <simdutf_c.h> <simdutf/**>
tp_require_source(SIMDUTF)
set(_simdutf_dir "${TP_SIMDUTF_DIR}")

add_library(simdutf STATIC "${_simdutf_dir}/src/simdutf.cpp")
target_include_directories(simdutf BEFORE PRIVATE
    "${_simdutf_dir}/include"
    "${_simdutf_dir}/src")
if (COMPILER_GCC AND ARCH_AMD64)
    target_compile_options(simdutf PRIVATE
        -mno-avx256-split-unaligned-load
        -mno-avx256-split-unaligned-store)
endif()
if (CMAKE_BUILD_TYPE STREQUAL "MSAN")
    # Clang's MSan pass does not model AVX-512 VBMI / AVX2 variable-byte shuffles
    # (vpermb/vpcompressb/vpshufb) used in simdutf's SIMD kernels and conservatively
    # taints valid UTF-8 output bytes. Use simdutf's pure-C++ fallback under MSAN.
    target_compile_definitions(simdutf PRIVATE
        SIMDUTF_IMPLEMENTATION_ICELAKE=0
        SIMDUTF_IMPLEMENTATION_HASWELL=0
        SIMDUTF_IMPLEMENTATION_WESTMERE=0
        SIMDUTF_IMPLEMENTATION_ARM64=0
        SIMDUTF_IMPLEMENTATION_PPC64=0
        SIMDUTF_IMPLEMENTATION_RVV=0
        SIMDUTF_IMPLEMENTATION_LSX=0
        SIMDUTF_IMPLEMENTATION_LASX=0
        SIMDUTF_IMPLEMENTATION_FALLBACK=1)
endif()

tp_stage_files(.
    "${_simdutf_dir}/include/simdutf.h"
    "${_simdutf_dir}/include/simdutf_c.h")
tp_stage_dir("${_simdutf_dir}/include/simdutf" simdutf)
tp_alias(simdutf::simdutf simdutf)
