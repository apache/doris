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

# brotli 1.0.10.
# Targets: brotlicommon, brotlidec, brotlienc (and Brotli::* / *-static aliases).
# Headers: <brotli/{decode,encode,port,types}.h>
tp_require_source(BROTLI)
set(_brotli_dir "${TP_BROTLI_DIR}")

set(_brotli_defs BROTLI_HAVE_LOG2=1)
if (OS_LINUX)
    list(APPEND _brotli_defs OS_LINUX)
elseif (OS_MACOSX)
    list(APPEND _brotli_defs OS_MACOSX)
endif()

add_library(brotlicommon STATIC
    "${_brotli_dir}/c/common/constants.c"
    "${_brotli_dir}/c/common/context.c"
    "${_brotli_dir}/c/common/dictionary.c"
    "${_brotli_dir}/c/common/platform.c"
    "${_brotli_dir}/c/common/transform.c")
target_include_directories(brotlicommon BEFORE PRIVATE "${_brotli_dir}/c/include")
target_compile_definitions(brotlicommon PRIVATE ${_brotli_defs})

add_library(brotlidec STATIC
    "${_brotli_dir}/c/dec/bit_reader.c"
    "${_brotli_dir}/c/dec/decode.c"
    "${_brotli_dir}/c/dec/huffman.c"
    "${_brotli_dir}/c/dec/state.c")
target_include_directories(brotlidec BEFORE PRIVATE "${_brotli_dir}/c/include")
target_compile_definitions(brotlidec PRIVATE ${_brotli_defs})
target_link_libraries(brotlidec PUBLIC brotlicommon)

add_library(brotlienc STATIC
    "${_brotli_dir}/c/enc/backward_references.c"
    "${_brotli_dir}/c/enc/backward_references_hq.c"
    "${_brotli_dir}/c/enc/bit_cost.c"
    "${_brotli_dir}/c/enc/block_splitter.c"
    "${_brotli_dir}/c/enc/brotli_bit_stream.c"
    "${_brotli_dir}/c/enc/cluster.c"
    "${_brotli_dir}/c/enc/command.c"
    "${_brotli_dir}/c/enc/compress_fragment.c"
    "${_brotli_dir}/c/enc/compress_fragment_two_pass.c"
    "${_brotli_dir}/c/enc/dictionary_hash.c"
    "${_brotli_dir}/c/enc/encode.c"
    "${_brotli_dir}/c/enc/encoder_dict.c"
    "${_brotli_dir}/c/enc/entropy_encode.c"
    "${_brotli_dir}/c/enc/fast_log.c"
    "${_brotli_dir}/c/enc/histogram.c"
    "${_brotli_dir}/c/enc/literal_cost.c"
    "${_brotli_dir}/c/enc/memory.c"
    "${_brotli_dir}/c/enc/metablock.c"
    "${_brotli_dir}/c/enc/static_dict.c"
    "${_brotli_dir}/c/enc/utf8_util.c")
target_include_directories(brotlienc BEFORE PRIVATE "${_brotli_dir}/c/include")
target_compile_definitions(brotlienc PRIVATE ${_brotli_defs})
target_link_libraries(brotlienc PUBLIC brotlicommon)
if (OS_LINUX)
    target_link_libraries(brotlienc PUBLIC m)
endif()

tp_stage_dir("${_brotli_dir}/c/include/brotli" brotli)

tp_alias(brotlicommon-static brotlicommon)
tp_alias(brotlidec-static brotlidec)
tp_alias(brotlienc-static brotlienc)
tp_alias(Brotli::brotlicommon brotlicommon)
tp_alias(Brotli::brotlidec brotlidec)
tp_alias(Brotli::brotlienc brotlienc)
