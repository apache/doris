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

# Abseil C++ 20250512.1.
# Uses upstream CMake so every fine-grained absl::* target (and per-target
# runtime-dispatched AES flag on absl_random_internal_randen_hwaes_impl) matches
# the installed Abseil package layout expected by Doris, gRPC, S2, Arrow, and
# google-cloud-cpp.

tp_require_source(ABSEIL)
set(_abseil_dir "${TP_ABSEIL_DIR}")

# Stage all public headers and pin absl/base/options.h to the C++ standard
# Abseil is configured with (mirroring what upstream ABSL_ENABLE_INSTALL does)
# before adding the subdirectory, and prepend TP_INCLUDE_DIR to
# ABSL_COMMON_INCLUDE_DIRS so both Abseil itself and every consumer resolve the
# pinned options.h first.
tp_stage_tree("${_abseil_dir}/absl" absl PATTERNS "*.h" "*.inc" EXCLUDE "base/options.h")

file(READ "${_abseil_dir}/absl/base/options.h" _abseil_options_h)
if (CMAKE_CXX_STANDARD GREATER_EQUAL 20)
    string(REPLACE
        "#define ABSL_OPTION_USE_STD_ORDERING 2"
        "#define ABSL_OPTION_USE_STD_ORDERING 1"
        _abseil_options_h "${_abseil_options_h}")
endif()
if (CMAKE_CXX_STANDARD GREATER_EQUAL 17)
    foreach (_abseil_feat IN ITEMS ANY OPTIONAL STRING_VIEW VARIANT)
        string(REPLACE
            "#define ABSL_OPTION_USE_STD_${_abseil_feat} 2"
            "#define ABSL_OPTION_USE_STD_${_abseil_feat} 1"
            _abseil_options_h "${_abseil_options_h}")
    endforeach()
endif()
string(REGEX REPLACE
    "#define ABSL_OPTION_USE_STD_([^ ]*) 2"
    "#define ABSL_OPTION_USE_STD_\\1 0"
    _abseil_options_h "${_abseil_options_h}")
file(CONFIGURE OUTPUT "${TP_INCLUDE_DIR}/absl/base/options.h" CONTENT "${_abseil_options_h}")

set(ABSL_PROPAGATE_CXX_STD ON)
set(ABSL_ENABLE_INSTALL OFF)
set(ABSL_BUILD_TESTING OFF)
set(ABSL_BUILD_TEST_HELPERS OFF)
set(ABSL_USE_EXTERNAL_GOOGLETEST ON)
set(ABSL_FIND_GOOGLETEST OFF)
set(ABSL_USE_GOOGLETEST_HEAD OFF)
set(ABSL_USE_SYSTEM_INCLUDES ON)
set(ABSL_COMMON_INCLUDE_DIRS "${TP_INCLUDE_DIR}")

tp_add_subdirectory("${_abseil_dir}" abseil-build)

unset(ABSL_COMMON_INCLUDE_DIRS)

# Satisfy find_package(absl CONFIG REQUIRED) in be/, cloud/, grpc, s2, arrow,
# and google-cloud-cpp without needing a separate install step.
set(_abseil_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/absl")
file(CONFIGURE OUTPUT "${_abseil_cmake_dir}/abslConfig.cmake" CONTENT [[
set(absl_FOUND TRUE)
set(absl_VERSION "20250512")
]] @ONLY)
file(CONFIGURE OUTPUT "${_abseil_cmake_dir}/abslConfigVersion.cmake" CONTENT [[
set(PACKAGE_VERSION "20250512")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(absl_DIR "${_abseil_cmake_dir}" CACHE PATH "" FORCE)
