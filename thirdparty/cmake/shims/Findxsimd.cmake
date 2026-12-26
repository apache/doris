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

# Redirect find_package(xsimd) calls (such as Arrow's ThirdpartyToolchain.cmake)
# to the in-graph xsimd header-only target from thirdparty/xsimd-cmake/CMakeLists.txt.

if (TARGET xsimd)
    set(xsimd_FOUND TRUE)
    set(XSIMD_FOUND TRUE)
    set(xsimd_VERSION "14.0.0")
    set(XSIMD_VERSION "14.0.0")

    set(xsimd_INCLUDE_DIR "${TP_INCLUDE_DIR}")
    set(xsimd_INCLUDE_DIRS "${TP_INCLUDE_DIR}")
    set(XSIMD_INCLUDE_DIR "${TP_INCLUDE_DIR}")
    set(XSIMD_INCLUDE_DIRS "${TP_INCLUDE_DIR}")

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(xsimd
        REQUIRED_VARS xsimd_INCLUDE_DIRS
        VERSION_VAR xsimd_VERSION)
endif()
