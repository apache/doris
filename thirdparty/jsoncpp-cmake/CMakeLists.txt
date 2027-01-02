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

# jsoncpp (1.9.5) - written directly because upstream CMakeLists.txt forces
# CMAKE_CXX_STANDARD=11 and adds directory-wide warning flags.
# Targets: jsoncpp, jsoncpp_static, jsoncpp_lib, JsonCpp::JsonCpp.
# Headers: <json/*.h>
tp_require_source(JSONCPP)
set(_jsoncpp_dir "${TP_JSONCPP_DIR}")

add_library(jsoncpp STATIC
    "${_jsoncpp_dir}/src/lib_json/json_reader.cpp"
    "${_jsoncpp_dir}/src/lib_json/json_value.cpp"
    "${_jsoncpp_dir}/src/lib_json/json_writer.cpp")
target_include_directories(jsoncpp BEFORE PRIVATE
    "${_jsoncpp_dir}/include"
    "${_jsoncpp_dir}/src/lib_json")

tp_stage_dir("${_jsoncpp_dir}/include/json" json)
tp_alias(jsoncpp_static jsoncpp)
tp_alias(jsoncpp_lib jsoncpp)
tp_alias(JsonCpp::JsonCpp jsoncpp)
