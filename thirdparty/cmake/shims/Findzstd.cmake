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

# Redirect find_package(zstd) calls (such as Arrow's FindzstdAlt.cmake) to the
# in-graph zstd::libzstd_static / zstd target from thirdparty/zstd-cmake/CMakeLists.txt.

if (TARGET zstd)
    if (DEFINED TP_INCLUDE_DIR AND TP_INCLUDE_DIR)
        set(_zstd_shim_inc "${TP_INCLUDE_DIR}")
    else()
        set(_zstd_shim_inc "${THIRDPARTY_DIR}/include")
    endif()

    set(zstd_FOUND TRUE)
    set(Zstd_FOUND TRUE)
    set(ZSTD_FOUND TRUE)
    set(zstd_VERSION "1.5.7")
    set(ZSTD_VERSION "1.5.7")

    set(zstd_INCLUDE_DIR "${_zstd_shim_inc}")
    set(zstd_INCLUDE_DIRS "${_zstd_shim_inc}")
    set(ZSTD_INCLUDE_DIR "${_zstd_shim_inc}" CACHE PATH "" FORCE)
    set(ZSTD_INCLUDE_DIRS "${_zstd_shim_inc}")

    set(zstd_LIBRARY zstd::libzstd_static)
    set(zstd_LIBRARIES zstd::libzstd_static)
    set(ZSTD_LIBRARY zstd::libzstd_static CACHE STRING "" FORCE)
    set(ZSTD_LIBRARIES zstd::libzstd_static)
    set(ZSTD_STATIC_LIB zstd::libzstd_static CACHE STRING "" FORCE)
    unset(_zstd_shim_inc)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(zstd
        REQUIRED_VARS zstd_LIBRARY zstd_INCLUDE_DIR
        VERSION_VAR zstd_VERSION)
endif()
