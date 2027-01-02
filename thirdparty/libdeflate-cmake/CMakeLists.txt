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

# libdeflate 1.19.
# Targets: deflate (Doris), libdeflate_static, libdeflate::libdeflate_static.
# Headers: <libdeflate.h>
tp_require_source(LIBDEFLATE)
set(_libdeflate_dir "${TP_LIBDEFLATE_DIR}")

add_library(deflate STATIC
    "${_libdeflate_dir}/lib/utils.c"
    "${_libdeflate_dir}/lib/arm/cpu_features.c"
    "${_libdeflate_dir}/lib/x86/cpu_features.c"
    "${_libdeflate_dir}/lib/deflate_compress.c"
    "${_libdeflate_dir}/lib/deflate_decompress.c"
    "${_libdeflate_dir}/lib/adler32.c"
    "${_libdeflate_dir}/lib/zlib_compress.c"
    "${_libdeflate_dir}/lib/zlib_decompress.c"
    "${_libdeflate_dir}/lib/crc32.c"
    "${_libdeflate_dir}/lib/gzip_compress.c"
    "${_libdeflate_dir}/lib/gzip_decompress.c")
target_include_directories(deflate BEFORE PRIVATE "${_libdeflate_dir}")

tp_stage_files(. "${_libdeflate_dir}/libdeflate.h")

tp_alias(libdeflate_static deflate)
tp_alias(libdeflate::libdeflate_static deflate)
