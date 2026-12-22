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

# cpp-TimSort (single-file header download). Doris includes <gfx/timsort.hpp>.
set(_timsort_file "${TP_SOURCE_DIR}/${TP_TIMSORT_FILE}")
if (NOT EXISTS "${_timsort_file}")
    message(FATAL_ERROR
        "thirdparty source for TIMSORT (${TP_TIMSORT_FILE}) is missing under ${TP_SOURCE_DIR}.\n"
        "Run: bash thirdparty/download-thirdparty.sh TIMSORT")
endif()
tp_stage_files(gfx "${_timsort_file}")
add_library(timsort INTERFACE)
