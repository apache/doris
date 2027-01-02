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

# bzip2 1.0.8.
# Targets: libbz2 (Doris, OUTPUT_NAME bz2 -> libbz2.a), bz2, BZip2::BZip2.
# Headers: <bzlib.h>
tp_require_source(BZIP)
set(_bzip_dir "${TP_BZIP_DIR}")

add_library(libbz2 STATIC
    "${_bzip_dir}/blocksort.c"
    "${_bzip_dir}/huffman.c"
    "${_bzip_dir}/crctable.c"
    "${_bzip_dir}/randtable.c"
    "${_bzip_dir}/compress.c"
    "${_bzip_dir}/decompress.c"
    "${_bzip_dir}/bzlib.c")
set_target_properties(libbz2 PROPERTIES OUTPUT_NAME bz2)
target_include_directories(libbz2 BEFORE PRIVATE "${_bzip_dir}")
target_compile_definitions(libbz2 PRIVATE _FILE_OFFSET_BITS=64)

tp_stage_files(. "${_bzip_dir}/bzlib.h")

tp_alias(bz2 libbz2)
tp_alias(BZip2::BZip2 libbz2)
