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

# RE2 2021-02-02 (with Doris re2-2021-02-02-ignore-replace.patch).

tp_require_source(RE2)
set(_re2_dir "${TP_RE2_DIR}")

tp_stage_files(re2
    "${_re2_dir}/re2/filtered_re2.h"
    "${_re2_dir}/re2/re2.h"
    "${_re2_dir}/re2/set.h"
    "${_re2_dir}/re2/stringpiece.h")

add_library(re2 STATIC
    "${_re2_dir}/re2/bitstate.cc"
    "${_re2_dir}/re2/compile.cc"
    "${_re2_dir}/re2/dfa.cc"
    "${_re2_dir}/re2/filtered_re2.cc"
    "${_re2_dir}/re2/mimics_pcre.cc"
    "${_re2_dir}/re2/nfa.cc"
    "${_re2_dir}/re2/onepass.cc"
    "${_re2_dir}/re2/parse.cc"
    "${_re2_dir}/re2/perl_groups.cc"
    "${_re2_dir}/re2/prefilter.cc"
    "${_re2_dir}/re2/prefilter_tree.cc"
    "${_re2_dir}/re2/prog.cc"
    "${_re2_dir}/re2/re2.cc"
    "${_re2_dir}/re2/regexp.cc"
    "${_re2_dir}/re2/set.cc"
    "${_re2_dir}/re2/simplify.cc"
    "${_re2_dir}/re2/stringpiece.cc"
    "${_re2_dir}/re2/tostring.cc"
    "${_re2_dir}/re2/unicode_casefold.cc"
    "${_re2_dir}/re2/unicode_groups.cc"
    "${_re2_dir}/util/rune.cc"
    "${_re2_dir}/util/strutil.cc")
target_include_directories(re2 BEFORE PRIVATE "${_re2_dir}")
target_include_directories(re2 SYSTEM PUBLIC "${TP_INCLUDE_DIR}")

find_package(Threads REQUIRED)
target_link_libraries(re2 PUBLIC Threads::Threads)

tp_alias(re2::re2 re2)

set(_re2_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/re2")
file(CONFIGURE OUTPUT "${_re2_cmake_dir}/re2Config.cmake" CONTENT [[
set(re2_FOUND TRUE)
set(RE2_FOUND TRUE)
set(RE2_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(RE2_LIBRARIES re2::re2)
]] @ONLY)
file(CONFIGURE OUTPUT "${_re2_cmake_dir}/re2ConfigVersion.cmake" CONTENT [[
set(PACKAGE_VERSION "2021.02.02")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(re2_DIR "${_re2_cmake_dir}" CACHE PATH "" FORCE)
