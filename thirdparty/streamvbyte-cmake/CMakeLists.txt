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

# streamvbyte (1.0.0) - written directly because upstream CMakeLists.txt adds
# directory-wide -Wall via add_compile_options().
# Targets: streamvbyte.
# Headers: <streamvbyte.h> <streamvbytedelta.h> <streamvbyte_zigzag.h>
tp_require_source(STREAMVBYTE)
set(_streamvbyte_dir "${TP_STREAMVBYTE_DIR}")

add_library(streamvbyte STATIC
    "${_streamvbyte_dir}/src/streamvbyte_encode.c"
    "${_streamvbyte_dir}/src/streamvbyte_decode.c"
    "${_streamvbyte_dir}/src/streamvbyte_zigzag.c"
    "${_streamvbyte_dir}/src/streamvbytedelta_encode.c"
    "${_streamvbyte_dir}/src/streamvbytedelta_decode.c"
    "${_streamvbyte_dir}/src/streamvbyte_0124_encode.c"
    "${_streamvbyte_dir}/src/streamvbyte_0124_decode.c")
set_target_properties(streamvbyte PROPERTIES C_STANDARD 99)
target_include_directories(streamvbyte BEFORE PRIVATE
    "${_streamvbyte_dir}/include"
    "${_streamvbyte_dir}/src")
if (ARCH_AARCH64)
    # Upstream CMakeLists.txt defines __ARM_NEON__ on aarch64 for streamvbyte_isadetection.h.
    target_compile_definitions(streamvbyte PRIVATE __ARM_NEON__)
endif()

tp_stage_files(.
    "${_streamvbyte_dir}/include/streamvbyte.h"
    "${_streamvbyte_dir}/include/streamvbytedelta.h"
    "${_streamvbyte_dir}/include/streamvbyte_zigzag.h")
