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

# Redirect find_package(ZLIB) calls from upstream CMake projects (Arrow, ORC,
# CLucene) to the in-graph ZLIB::ZLIB / libz target from zlib.cmake.
# Also seeds ZLIB_INCLUDE_DIR and ZLIB_LIBRARY in the cache so subprojects like
# contrib/clucene that reset CMAKE_MODULE_PATH still resolve to our target.

if (TARGET ZLIB::ZLIB)
    if (DEFINED TP_INCLUDE_DIR AND TP_INCLUDE_DIR)
        set(_zlib_shim_inc "${TP_INCLUDE_DIR}")
    else()
        set(_zlib_shim_inc "${THIRDPARTY_DIR}/include")
    endif()

    set(ZLIB_FOUND TRUE)
    set(ZLIB_VERSION "1.3.1")
    set(ZLIB_VERSION_STRING "1.3.1")
    set(ZLIB_VERSION_MAJOR 1)
    set(ZLIB_VERSION_MINOR 3)
    set(ZLIB_VERSION_PATCH 1)

    set(ZLIB_INCLUDE_DIR "${_zlib_shim_inc}" CACHE PATH "" FORCE)
    set(ZLIB_INCLUDE_DIRS "${_zlib_shim_inc}")
    set(ZLIB_LIBRARY ZLIB::ZLIB CACHE STRING "" FORCE)
    set(ZLIB_LIBRARIES ZLIB::ZLIB)
    set(ZLIB_STATIC_LIB ZLIB::ZLIB CACHE STRING "" FORCE)
    unset(_zlib_shim_inc)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(ZLIB
        REQUIRED_VARS ZLIB_LIBRARY ZLIB_INCLUDE_DIR
        VERSION_VAR ZLIB_VERSION_STRING)
endif()
