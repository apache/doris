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

# xxhash (0.8.3). Matches upstream Makefile's libxxhash.a (xxhash.c) and
# stages all public headers Doris and third-party consumers expect.
# Targets: xxhash, xxHash::xxhash.
# Headers: <xxhash.h> <xxh3.h> <xxh_x86dispatch.h>
tp_require_source(XXHASH)
set(_xxhash_dir "${TP_XXHASH_DIR}")

add_library(xxhash STATIC "${_xxhash_dir}/xxhash.c")
target_include_directories(xxhash BEFORE PRIVATE "${_xxhash_dir}")

tp_stage_files(.
    "${_xxhash_dir}/xxhash.h"
    "${_xxhash_dir}/xxh3.h"
    "${_xxhash_dir}/xxh_x86dispatch.h")
tp_alias(xxHash::xxhash xxhash)
