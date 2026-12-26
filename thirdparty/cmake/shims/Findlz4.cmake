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

# Redirect find_package(lz4) calls (such as Arrow's Findlz4Alt.cmake) to the
# in-graph LZ4::lz4 / lz4 target from thirdparty/lz4-cmake/CMakeLists.txt.

if (TARGET lz4)
    if (DEFINED TP_INCLUDE_DIR AND TP_INCLUDE_DIR)
        set(_lz4_shim_inc "${TP_INCLUDE_DIR}")
    else()
        set(_lz4_shim_inc "${THIRDPARTY_DIR}/include")
    endif()

    set(lz4_FOUND TRUE)
    set(LZ4_FOUND TRUE)
    set(lz4_VERSION "1.9.4")
    set(LZ4_VERSION "1.9.4")

    set(lz4_INCLUDE_DIR "${_lz4_shim_inc}")
    set(lz4_INCLUDE_DIRS "${_lz4_shim_inc}")
    set(LZ4_INCLUDE_DIR "${_lz4_shim_inc}" CACHE PATH "" FORCE)
    set(LZ4_INCLUDE_DIRS "${_lz4_shim_inc}")

    set(lz4_LIBRARY LZ4::lz4)
    set(lz4_LIBRARIES LZ4::lz4)
    set(LZ4_LIBRARY LZ4::lz4 CACHE STRING "" FORCE)
    set(LZ4_LIBRARIES LZ4::lz4)
    set(LZ4_STATIC_LIB LZ4::lz4 CACHE STRING "" FORCE)
    unset(_lz4_shim_inc)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(lz4
        REQUIRED_VARS lz4_LIBRARY lz4_INCLUDE_DIR
        VERSION_VAR lz4_VERSION)
endif()
