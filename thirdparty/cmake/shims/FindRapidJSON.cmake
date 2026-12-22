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

# Redirect find_package(RapidJSON) calls (such as Arrow's FindRapidJSONAlt.cmake)
# to the staged headers from thirdparty/rapidjson-cmake/CMakeLists.txt.

if (TARGET rapidjson)
    set(RapidJSON_FOUND TRUE)
    set(RAPIDJSON_FOUND TRUE)
    set(RapidJSON_VERSION "1.1.0")
    set(RAPIDJSON_VERSION "1.1.0")

    set(RapidJSON_INCLUDE_DIR "${TP_INCLUDE_DIR}")
    set(RapidJSON_INCLUDE_DIRS "${TP_INCLUDE_DIR}")
    set(RAPIDJSON_INCLUDE_DIR "${TP_INCLUDE_DIR}")
    set(RAPIDJSON_INCLUDE_DIRS "${TP_INCLUDE_DIR}")

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(RapidJSON
        REQUIRED_VARS RapidJSON_INCLUDE_DIRS
        VERSION_VAR RapidJSON_VERSION)
endif()
