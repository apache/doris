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

# FlatBuffers 23.5.26.
# Hand-written instead of add_subdirectory because upstream defaults
# FLATBUFFERS_LIBCXX_WITH_CLANG=ON (forcing -stdlib=libc++ under Clang on Linux)
# and builds the flatc compiler; Arrow 24 ships pre-generated *_generated.h
# headers so flatc is not needed at build time.

tp_require_source(FLATBUFFERS)
set(_flatbuffers_dir "${TP_FLATBUFFERS_DIR}")

tp_stage_dir("${_flatbuffers_dir}/include/flatbuffers" flatbuffers)

add_library(flatbuffers STATIC
    "${_flatbuffers_dir}/src/idl_parser.cpp"
    "${_flatbuffers_dir}/src/idl_gen_text.cpp"
    "${_flatbuffers_dir}/src/reflection.cpp"
    "${_flatbuffers_dir}/src/util.cpp")
target_include_directories(flatbuffers BEFORE PRIVATE "${_flatbuffers_dir}/include")
target_include_directories(flatbuffers SYSTEM PUBLIC "${TP_INCLUDE_DIR}")

tp_alias(flatbuffers::flatbuffers flatbuffers)
tp_alias(FlatBuffers::FlatBuffers flatbuffers)

set(_flatbuffers_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/flatbuffers")
file(CONFIGURE OUTPUT "${_flatbuffers_cmake_dir}/flatbuffers-config.cmake" CONTENT [[
set(flatbuffers_FOUND TRUE)
set(FlatBuffers_FOUND TRUE)
]] @ONLY)
file(CONFIGURE OUTPUT "${_flatbuffers_cmake_dir}/flatbuffers-config-version.cmake" CONTENT [[
set(PACKAGE_VERSION "23.5.26")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(flatbuffers_DIR "${_flatbuffers_cmake_dir}" CACHE PATH "" FORCE)
set(FlatBuffers_DIR "${_flatbuffers_cmake_dir}" CACHE PATH "" FORCE)
