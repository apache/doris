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

# cctz (2.5) - written directly because upstream CMakeLists.txt forces -O3 into
# CMAKE_CXX_FLAGS at the end of the file.
# Targets: cctz, cctz::cctz.
# Headers: <cctz/civil_time.h> <cctz/civil_time_detail.h> <cctz/time_zone.h>
#          <cctz/zone_info_source.h>
tp_require_source(CCTZ)
set(_cctz_dir "${TP_CCTZ_DIR}")

add_library(cctz STATIC
    "${_cctz_dir}/src/civil_time_detail.cc"
    "${_cctz_dir}/src/time_zone_fixed.cc"
    "${_cctz_dir}/src/time_zone_format.cc"
    "${_cctz_dir}/src/time_zone_if.cc"
    "${_cctz_dir}/src/time_zone_impl.cc"
    "${_cctz_dir}/src/time_zone_info.cc"
    "${_cctz_dir}/src/time_zone_libc.cc"
    "${_cctz_dir}/src/time_zone_lookup.cc"
    "${_cctz_dir}/src/time_zone_posix.cc"
    "${_cctz_dir}/src/zone_info_source.cc")

target_include_directories(cctz BEFORE PRIVATE
    "${_cctz_dir}/include"
    "${_cctz_dir}/src")

if (COMPILER_CLANG)
    # Clang promotes -Welaborated-enum-base to an error in C++20 even under -w.
    target_compile_options(cctz PRIVATE -Wno-elaborated-enum-base)
endif()

if (OS_MACOSX)
    target_link_libraries(cctz PUBLIC "-framework CoreFoundation")
endif()

tp_stage_dir("${_cctz_dir}/include/cctz" cctz)
tp_alias(cctz::cctz cctz)
