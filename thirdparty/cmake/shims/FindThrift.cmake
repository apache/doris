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

# Redirect find_package(Thrift) calls (such as Arrow 24's FindThriftAlt.cmake)
# to the in-graph thrift targets from thirdparty/thrift-cmake/CMakeLists.txt and the
# host thrift compiler from host_tools.cmake.
#
# Note: Do NOT define target thrift::compiler here; Arrow 24's FindThriftAlt.cmake
# unconditionally calls add_executable(thrift::compiler IMPORTED) using
# THRIFT_COMPILER when Thrift_FOUND is TRUE.

if (TARGET thrift)
    set(_thrift_shim_inc "${TP_INCLUDE_DIR}")
    if (NOT _thrift_shim_inc)
        get_target_property(_thrift_shim_inc thrift INTERFACE_INCLUDE_DIRECTORIES)
    endif()

    set(Thrift_FOUND TRUE)
    set(THRIFT_FOUND TRUE)
    set(Thrift_VERSION "0.24.0")
    set(THRIFT_VERSION "0.24.0")

    set(Thrift_INCLUDE_DIR "${_thrift_shim_inc}")
    set(Thrift_INCLUDE_DIRS "${_thrift_shim_inc}")
    set(THRIFT_INCLUDE_DIR "${_thrift_shim_inc}")
    set(THRIFT_INCLUDE_DIRS "${_thrift_shim_inc}")

    set(Thrift_LIBRARY thrift::thrift)
    set(Thrift_LIBRARIES thrift::thrift)
    set(THRIFT_LIBRARY thrift::thrift)
    set(THRIFT_LIBRARIES thrift::thrift)
    set(THRIFT_STATIC_LIB thrift::thrift)

    if (TARGET thriftnb)
        set(THRIFT_NB_LIBRARY thriftnb)
        set(THRIFT_NB_STATIC_LIB thriftnb)
    endif()
    if (TARGET thriftz)
        set(THRIFT_Z_LIBRARY thriftz)
        set(THRIFT_Z_STATIC_LIB thriftz)
    endif()

    set(_thrift_shim_compiler "")
    if (TARGET tp_thrift)
        get_target_property(_thrift_shim_compiler tp_thrift IMPORTED_LOCATION)
    elseif (DEFINED TP_THRIFT_EXECUTABLE AND TP_THRIFT_EXECUTABLE)
        set(_thrift_shim_compiler "${TP_THRIFT_EXECUTABLE}")
    endif()
    if (_thrift_shim_compiler)
        set(THRIFT_COMPILER "${_thrift_shim_compiler}")
        set(Thrift_COMPILER "${_thrift_shim_compiler}")
        set(Thrift_COMPILER_FOUND TRUE)
    endif()

    unset(_thrift_shim_inc)
    unset(_thrift_shim_compiler)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(Thrift
        REQUIRED_VARS Thrift_LIBRARY Thrift_INCLUDE_DIR
        VERSION_VAR Thrift_VERSION)
endif()
