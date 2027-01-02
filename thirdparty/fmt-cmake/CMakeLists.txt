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

# fmt (7.1.3).
# Targets: fmt, fmt::fmt, fmt-header-only, fmt::fmt-header-only.
# Headers: <fmt/*.h>
tp_require_source(FMT)
set(_fmt_dir "${TP_FMT_DIR}")

add_library(fmt STATIC
    "${_fmt_dir}/src/format.cc"
    "${_fmt_dir}/src/os.cc")
target_include_directories(fmt BEFORE PRIVATE "${_fmt_dir}/include")
# Linux (glibc) and macOS both provide strtod_l.
target_compile_definitions(fmt PUBLIC FMT_LOCALE)
tp_alias(fmt::fmt fmt)

add_library(fmt-header-only INTERFACE)
target_compile_definitions(fmt-header-only INTERFACE FMT_HEADER_ONLY=1)
tp_alias(fmt::fmt-header-only fmt-header-only)

tp_stage_dir("${_fmt_dir}/include/fmt" fmt)
