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

# lz4 1.9.4.
# Targets: lz4 (Doris), lz4_static, LZ4::lz4, LZ4::lz4_static.
# Headers staged at both <lz4/*.h> (Doris BE / golden tree) and <*.h> (Arrow / ORC).
tp_require_source(LZ4)
set(_lz4_dir "${TP_LZ4_DIR}")

add_library(lz4 STATIC
    "${_lz4_dir}/lib/lz4.c"
    "${_lz4_dir}/lib/lz4hc.c"
    "${_lz4_dir}/lib/lz4frame.c"
    "${_lz4_dir}/lib/lz4file.c"
    "${_lz4_dir}/lib/xxhash.c")
target_include_directories(lz4 BEFORE PRIVATE "${_lz4_dir}/lib")
# Namespace bundled xxhash symbols so they do not collide with libxxhash.a.
target_compile_definitions(lz4 PRIVATE XXH_NAMESPACE=LZ4_)

set(_lz4_hdrs
    "${_lz4_dir}/lib/lz4.h"
    "${_lz4_dir}/lib/lz4hc.h"
    "${_lz4_dir}/lib/lz4frame.h"
    "${_lz4_dir}/lib/lz4frame_static.h")
tp_stage_files(. ${_lz4_hdrs})
tp_stage_files(lz4 ${_lz4_hdrs})

tp_alias(lz4_static lz4)
tp_alias(LZ4::lz4 lz4)
tp_alias(LZ4::lz4_static lz4)
