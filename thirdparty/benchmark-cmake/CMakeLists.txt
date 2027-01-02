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

# Google Benchmark 1.8.0.
# Upstream CMake resets CMAKE_CXX_STANDARD to 11, adds -Werror/-pedantic-errors,
# and executes try_run probes that fail with non-default toolchains/sanitizers
# (build_benchmark worked around this with -DHAVE_STD_REGEX=1).

tp_require_source(BENCHMARK)
set(_benchmark_dir "${TP_BENCHMARK_DIR}")

tp_stage_files(benchmark
    "${_benchmark_dir}/include/benchmark/benchmark.h"
    "${_benchmark_dir}/include/benchmark/export.h")

add_library(benchmark STATIC
    "${_benchmark_dir}/src/benchmark.cc"
    "${_benchmark_dir}/src/benchmark_api_internal.cc"
    "${_benchmark_dir}/src/benchmark_name.cc"
    "${_benchmark_dir}/src/benchmark_register.cc"
    "${_benchmark_dir}/src/benchmark_runner.cc"
    "${_benchmark_dir}/src/check.cc"
    "${_benchmark_dir}/src/colorprint.cc"
    "${_benchmark_dir}/src/commandlineflags.cc"
    "${_benchmark_dir}/src/complexity.cc"
    "${_benchmark_dir}/src/console_reporter.cc"
    "${_benchmark_dir}/src/counter.cc"
    "${_benchmark_dir}/src/csv_reporter.cc"
    "${_benchmark_dir}/src/json_reporter.cc"
    "${_benchmark_dir}/src/perf_counters.cc"
    "${_benchmark_dir}/src/reporter.cc"
    "${_benchmark_dir}/src/statistics.cc"
    "${_benchmark_dir}/src/string_util.cc"
    "${_benchmark_dir}/src/sysinfo.cc"
    "${_benchmark_dir}/src/timers.cc")
target_include_directories(benchmark BEFORE PRIVATE
    "${_benchmark_dir}/include"
    "${_benchmark_dir}/src")
target_include_directories(benchmark SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(benchmark
    PUBLIC BENCHMARK_STATIC_DEFINE
    PRIVATE HAVE_STD_REGEX HAVE_STEADY_CLOCK HAVE_THREAD_SAFETY_ATTRIBUTES)

find_package(Threads REQUIRED)
target_link_libraries(benchmark PUBLIC Threads::Threads)
if (OS_LINUX)
    target_compile_definitions(benchmark PRIVATE BENCHMARK_HAS_PTHREAD_AFFINITY)
    target_link_libraries(benchmark PUBLIC rt)
endif()

add_library(benchmark_main STATIC "${_benchmark_dir}/src/benchmark_main.cc")
target_include_directories(benchmark_main BEFORE PRIVATE "${_benchmark_dir}/include")
target_link_libraries(benchmark_main PUBLIC benchmark)

tp_alias(benchmark::benchmark benchmark)
tp_alias(benchmark::benchmark_main benchmark_main)

set(_benchmark_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/benchmark")
file(CONFIGURE OUTPUT "${_benchmark_cmake_dir}/benchmarkConfig.cmake" CONTENT [[
set(benchmark_FOUND TRUE)
]] @ONLY)
file(CONFIGURE OUTPUT "${_benchmark_cmake_dir}/benchmarkConfigVersion.cmake" CONTENT [[
set(PACKAGE_VERSION "1.8.0")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(benchmark_DIR "${_benchmark_cmake_dir}" CACHE PATH "" FORCE)
