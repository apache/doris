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

# googletest / googlemock 1.12.1.
# Built from the upstream unity translation units (gtest-all.cc, gmock-all.cc)
# instead of add_subdirectory because upstream forces CMAKE_CXX_EXTENSIONS OFF
# and calls enable_testing().

tp_require_source(GTEST)
set(_gtest_dir "${TP_GTEST_DIR}/googletest")
set(_gmock_dir "${TP_GTEST_DIR}/googlemock")

tp_stage_dir("${_gtest_dir}/include/gtest" gtest)
tp_stage_dir("${_gmock_dir}/include/gmock" gmock)

find_package(Threads REQUIRED)

add_library(gtest STATIC "${_gtest_dir}/src/gtest-all.cc")
target_include_directories(gtest BEFORE PRIVATE "${_gtest_dir}/include" "${_gtest_dir}")
target_include_directories(gtest SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(gtest PUBLIC Threads::Threads)

add_library(gtest_main STATIC "${_gtest_dir}/src/gtest_main.cc")
target_include_directories(gtest_main BEFORE PRIVATE "${_gtest_dir}/include")
target_link_libraries(gtest_main PUBLIC gtest)

add_library(gmock STATIC "${_gmock_dir}/src/gmock-all.cc")
target_include_directories(gmock BEFORE PRIVATE
    "${_gmock_dir}/include"
    "${_gmock_dir}"
    "${_gtest_dir}/include")
target_include_directories(gmock SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(gmock PUBLIC gtest)

add_library(gmock_main STATIC "${_gmock_dir}/src/gmock_main.cc")
target_include_directories(gmock_main BEFORE PRIVATE
    "${_gmock_dir}/include"
    "${_gtest_dir}/include")
target_link_libraries(gmock_main PUBLIC gmock)

tp_alias(GTest::gtest gtest)
tp_alias(GTest::gtest_main gtest_main)
tp_alias(GTest::gmock gmock)
tp_alias(GTest::gmock_main gmock_main)
tp_alias(GTest::Main gtest_main)
