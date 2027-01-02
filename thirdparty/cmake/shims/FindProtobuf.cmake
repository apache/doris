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

# FindProtobuf shim redirecting find_package(Protobuf) to the in-tree targets
# from thirdparty/protobuf-cmake/CMakeLists.txt and host protoc from host_tools.cmake.

if (TARGET protobuf)
    get_target_property(_pb_shim_inc protobuf INTERFACE_INCLUDE_DIRECTORIES)
    if (NOT _pb_shim_inc AND DEFINED TP_INCLUDE_DIR)
        set(_pb_shim_inc "${TP_INCLUDE_DIR}")
    endif()

    set(Protobuf_FOUND TRUE)
    set(PROTOBUF_FOUND TRUE)
    set(Protobuf_VERSION "3.21.11")
    set(PROTOBUF_VERSION "3.21.11")

    set(Protobuf_INCLUDE_DIR "${_pb_shim_inc}")
    set(Protobuf_INCLUDE_DIRS "${_pb_shim_inc}")
    set(PROTOBUF_INCLUDE_DIR "${_pb_shim_inc}" CACHE PATH "" FORCE)
    set(PROTOBUF_INCLUDE_DIRS "${_pb_shim_inc}")

    set(Protobuf_LIBRARY protobuf)
    set(Protobuf_LIBRARIES protobuf)
    set(PROTOBUF_LIBRARY protobuf CACHE STRING "" FORCE)
    set(PROTOBUF_LIBRARIES protobuf)
    set(PROTOBUF_STATIC_LIB protobuf CACHE STRING "" FORCE)

    if (TARGET protoc_lib)
        set(Protobuf_PROTOC_LIBRARY protoc_lib)
        set(Protobuf_PROTOC_LIBRARIES protoc_lib)
        set(PROTOBUF_PROTOC_LIBRARY protoc_lib CACHE STRING "" FORCE)
        set(PROTOBUF_PROTOC_LIBRARIES protoc_lib)
        set(PROTOC_LIBRARY protoc_lib CACHE STRING "" FORCE)
        set(PROTOC_STATIC_LIB protoc_lib CACHE STRING "" FORCE)
    endif()

    if (TARGET protobuf_lite)
        set(Protobuf_LITE_LIBRARY protobuf_lite)
        set(Protobuf_LITE_LIBRARIES protobuf_lite)
        set(PROTOBUF_LITE_LIBRARY protobuf_lite)
        set(PROTOBUF_LITE_LIBRARIES protobuf_lite)
    endif()

    set(_pb_shim_protoc "")
    if (TARGET tp_protoc)
        get_target_property(_pb_shim_protoc tp_protoc IMPORTED_LOCATION)
    elseif (DEFINED TP_PROTOC_EXECUTABLE AND TP_PROTOC_EXECUTABLE)
        set(_pb_shim_protoc "${TP_PROTOC_EXECUTABLE}")
    endif()
    if (_pb_shim_protoc)
        set(Protobuf_PROTOC_EXECUTABLE "${_pb_shim_protoc}")
        set(PROTOBUF_PROTOC_EXECUTABLE "${_pb_shim_protoc}")
        set(PROTOBUF_EXECUTABLE "${_pb_shim_protoc}")
    endif()
    unset(_pb_shim_inc)
    unset(_pb_shim_protoc)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(Protobuf
        REQUIRED_VARS Protobuf_LIBRARY Protobuf_INCLUDE_DIR
        VERSION_VAR Protobuf_VERSION)
endif()
