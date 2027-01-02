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

# simdjson (3.11.6, patched by simdjson-3.0.1.patch).
# Targets: simdjson, simdjson::simdjson.
# Headers: <simdjson.h> <simdjson/**>
tp_require_source(SIMDJSON)
set(_simdjson_dir "${TP_SIMDJSON_DIR}")

add_library(simdjson STATIC "${_simdjson_dir}/src/simdjson.cpp")
target_include_directories(simdjson BEFORE PRIVATE
    "${_simdjson_dir}/include"
    "${_simdjson_dir}/src")
if (COMPILER_GCC AND ARCH_AMD64)
    target_compile_options(simdjson PRIVATE
        -mno-avx256-split-unaligned-load
        -mno-avx256-split-unaligned-store)
endif()
# Match build_simdjson: compile the archive with exceptions disabled and
# threads enabled; simdjson/portability.h defines bare `#define SIMDJSON_THREADS_ENABLED`
# on POSIX, so exporting `SIMDJSON_THREADS_ENABLED=1` publicly triggers
# -Wmacro-redefined against precompiled headers.
target_compile_definitions(simdjson
    PRIVATE SIMDJSON_EXCEPTIONS=0 SIMDJSON_THREADS_ENABLED=1)

find_package(Threads REQUIRED)
target_link_libraries(simdjson PUBLIC Threads::Threads)

tp_stage_files(. "${_simdjson_dir}/include/simdjson.h")
# Copy headers rather than symlinking include/simdjson so patch .orig backups
# in the unpacked source tree are not exposed under installed/include.
tp_stage_tree("${_simdjson_dir}/include/simdjson" simdjson)
tp_alias(simdjson::simdjson simdjson)
