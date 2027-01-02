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

# Redirect find_package(gRPC) calls from upstream CMake projects (Arrow Flight,
# google-cloud-cpp, FlatBuffers) to the in-graph gRPC::* targets and the
# uninstrumented host grpc_cpp_plugin from host_tools.cmake.

if (TARGET grpc++ AND TARGET grpc)
    set(_grpc_shim_inc "${TP_INCLUDE_DIR}")
    if (NOT _grpc_shim_inc)
        get_target_property(_grpc_shim_inc grpc++ INTERFACE_INCLUDE_DIRECTORIES)
    endif()

    set(_grpc_shim_plugin "")
    if (TARGET gRPC::grpc_cpp_plugin)
        get_target_property(_grpc_shim_plugin gRPC::grpc_cpp_plugin IMPORTED_LOCATION)
    elseif (TARGET tp_grpc_cpp_plugin)
        get_target_property(_grpc_shim_plugin tp_grpc_cpp_plugin IMPORTED_LOCATION)
    elseif (DEFINED TP_GRPC_CPP_PLUGIN_EXECUTABLE AND TP_GRPC_CPP_PLUGIN_EXECUTABLE)
        set(_grpc_shim_plugin "${TP_GRPC_CPP_PLUGIN_EXECUTABLE}")
    endif()

    if (_grpc_shim_plugin AND NOT TARGET gRPC::grpc_cpp_plugin)
        add_executable(gRPC::grpc_cpp_plugin IMPORTED GLOBAL)
        set_target_properties(gRPC::grpc_cpp_plugin PROPERTIES
            IMPORTED_LOCATION "${_grpc_shim_plugin}")
    endif()

    set(gRPC_FOUND TRUE)
    set(GRPC_FOUND TRUE)
    set(gRPC_VERSION "1.54.3")
    set(GRPC_VERSION "1.54.3")

    set(gRPC_INCLUDE_DIR "${_grpc_shim_inc}")
    set(gRPC_INCLUDE_DIRS "${_grpc_shim_inc}")
    set(GRPC_INCLUDE_DIR "${_grpc_shim_inc}")
    set(GRPC_INCLUDE_DIRS "${_grpc_shim_inc}")

    if (_grpc_shim_plugin)
        set(GRPC_CPP_PLUGIN "${_grpc_shim_plugin}")
        set(gRPC_CPP_PLUGIN_EXECUTABLE "${_grpc_shim_plugin}")
    endif()

    unset(_grpc_shim_inc)
    unset(_grpc_shim_plugin)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(gRPC
        REQUIRED_VARS gRPC_INCLUDE_DIR
        VERSION_VAR gRPC_VERSION)
endif()
