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

# Imports the native, uninstrumented host code generators built beforehand by
# thirdparty/build-host-tools.sh, and provides tp_protobuf_generate() for
# wrappers that compile .proto files at build time (brpc, grpc, arrow, orc).

if (DEFINED ENV{DORIS_HOST_TOOLS_DIR} AND NOT "$ENV{DORIS_HOST_TOOLS_DIR}" STREQUAL "")
    set(_tp_default_host_tools_dir "$ENV{DORIS_HOST_TOOLS_DIR}")
else()
    set(_tp_default_host_tools_dir "${TP_DIR}/build_host/bin")
endif()
set(DORIS_HOST_TOOLS_DIR "${_tp_default_host_tools_dir}" CACHE PATH
    "Directory containing uninstrumented host code generators (protoc, thrift, grpc_cpp_plugin, ragel)")

set(TP_PROTOC_EXECUTABLE "${DORIS_HOST_TOOLS_DIR}/protoc${CMAKE_EXECUTABLE_SUFFIX}")
set(TP_THRIFT_EXECUTABLE "${DORIS_HOST_TOOLS_DIR}/thrift${CMAKE_EXECUTABLE_SUFFIX}")
set(TP_GRPC_CPP_PLUGIN_EXECUTABLE "${DORIS_HOST_TOOLS_DIR}/grpc_cpp_plugin${CMAKE_EXECUTABLE_SUFFIX}")

option(DORIS_AUTO_BUILD_HOST_TOOLS
    "Automatically build uninstrumented host code generators via thirdparty/build-host-tools.sh when absent"
    ON)

set(_tp_missing_host_tools "")
foreach (_tp_tool_pair
        "protoc:${TP_PROTOC_EXECUTABLE}"
        "thrift:${TP_THRIFT_EXECUTABLE}"
        "grpc_cpp_plugin:${TP_GRPC_CPP_PLUGIN_EXECUTABLE}")
    string(REPLACE ":" ";" _tp_pair_list "${_tp_tool_pair}")
    list(GET _tp_pair_list 0 _tp_tool_name)
    list(GET _tp_pair_list 1 _tp_tool_path)
    if (NOT EXISTS "${_tp_tool_path}")
        list(APPEND _tp_missing_host_tools "${_tp_tool_name} (${_tp_tool_path})")
    endif()
endforeach()

if (_tp_missing_host_tools
        AND DORIS_AUTO_BUILD_HOST_TOOLS
        AND NOT CMAKE_CROSSCOMPILING
        AND "${DORIS_HOST_TOOLS_DIR}" STREQUAL "${TP_DIR}/build_host/bin"
        AND EXISTS "${TP_DIR}/build-host-tools.sh")
    message(STATUS "Bootstrapping uninstrumented host code generators in ${DORIS_HOST_TOOLS_DIR} ...")
    set(_tp_host_env
        "CMAKE_CMD=${CMAKE_COMMAND}"
        "CFLAGS="
        "CXXFLAGS="
        "LDFLAGS=")
    if (NOT DEFINED ENV{CC} AND CMAKE_C_COMPILER)
        list(APPEND _tp_host_env "CC=${CMAKE_C_COMPILER}")
    endif()
    if (NOT DEFINED ENV{CXX} AND CMAKE_CXX_COMPILER)
        list(APPEND _tp_host_env "CXX=${CMAKE_CXX_COMPILER}")
    endif()
    execute_process(
        COMMAND "${CMAKE_COMMAND}" -E env ${_tp_host_env}
                bash "${TP_DIR}/build-host-tools.sh"
        RESULT_VARIABLE _tp_host_build_rc)
    unset(_tp_host_env)
    if (_tp_host_build_rc EQUAL 0)
        set(_tp_missing_host_tools "")
        foreach (_tp_tool_pair
                "protoc:${TP_PROTOC_EXECUTABLE}"
                "thrift:${TP_THRIFT_EXECUTABLE}"
                "grpc_cpp_plugin:${TP_GRPC_CPP_PLUGIN_EXECUTABLE}")
            string(REPLACE ":" ";" _tp_pair_list "${_tp_tool_pair}")
            list(GET _tp_pair_list 0 _tp_tool_name)
            list(GET _tp_pair_list 1 _tp_tool_path)
            if (NOT EXISTS "${_tp_tool_path}")
                list(APPEND _tp_missing_host_tools "${_tp_tool_name} (${_tp_tool_path})")
            endif()
        endforeach()
    endif()
    unset(_tp_host_build_rc)
endif()

if (_tp_missing_host_tools)
    string(JOIN ", " _tp_missing_str ${_tp_missing_host_tools})
    message(FATAL_ERROR
        "Missing host code generator(s) in DORIS_HOST_TOOLS_DIR (${DORIS_HOST_TOOLS_DIR}): ${_tp_missing_str}\n"
        "Build them first by running:\n"
        "  bash thirdparty/build-host-tools.sh")
endif()

if (NOT TARGET tp_protoc)
    add_executable(tp_protoc IMPORTED GLOBAL)
endif()
set_target_properties(tp_protoc PROPERTIES IMPORTED_LOCATION "${TP_PROTOC_EXECUTABLE}")

if (NOT TARGET tp_thrift)
    add_executable(tp_thrift IMPORTED GLOBAL)
endif()
set_target_properties(tp_thrift PROPERTIES IMPORTED_LOCATION "${TP_THRIFT_EXECUTABLE}")

if (NOT TARGET tp_grpc_cpp_plugin)
    add_executable(tp_grpc_cpp_plugin IMPORTED GLOBAL)
endif()
set_target_properties(tp_grpc_cpp_plugin PROPERTIES IMPORTED_LOCATION "${TP_GRPC_CPP_PLUGIN_EXECUTABLE}")

set(_tp_ragel_candidate "${DORIS_HOST_TOOLS_DIR}/ragel${CMAKE_EXECUTABLE_SUFFIX}")
if (EXISTS "${_tp_ragel_candidate}")
    set(TP_RAGEL_EXECUTABLE "${_tp_ragel_candidate}")
    if (NOT TARGET tp_ragel)
        add_executable(tp_ragel IMPORTED GLOBAL)
    endif()
    set_target_properties(tp_ragel PROPERTIES IMPORTED_LOCATION "${TP_RAGEL_EXECUTABLE}")
else()
    set(TP_RAGEL_EXECUTABLE "")
endif()

unset(_tp_default_host_tools_dir)
unset(_tp_missing_host_tools)
unset(_tp_tool_pair)
unset(_tp_pair_list)
unset(_tp_tool_name)
unset(_tp_tool_path)
unset(_tp_ragel_candidate)

if (DEFINED TP_PROTOBUF_DIR AND IS_DIRECTORY "${TP_PROTOBUF_DIR}/src")
    set_property(GLOBAL PROPERTY _DORIS_TP_PROTOBUF_WELLKNOWN_DIR "${TP_PROTOBUF_DIR}/src")
elseif (DEFINED TP_INCLUDE_DIR AND IS_DIRECTORY "${TP_INCLUDE_DIR}")
    set_property(GLOBAL PROPERTY _DORIS_TP_PROTOBUF_WELLKNOWN_DIR "${TP_INCLUDE_DIR}")
endif()

# tp_protobuf_generate(<out_srcs_var> <out_hdrs_var>
#     PROTO_PATH <dir>
#     OUT_DIR    <dir>
#     PROTOS     <rel path>...
#     [IMPORT_DIRS <dir>...]
#     [GRPC])
#
# Adds build-time add_custom_command rules using host tp_protoc (and
# tp_grpc_cpp_plugin when GRPC is given) to generate .pb.cc/.pb.h (and
# .grpc.pb.cc/.grpc.pb.h with GRPC) under OUT_DIR. Well-known google/protobuf
# .proto imports are automatically on the proto search path.
function(tp_protobuf_generate OUT_SRCS OUT_HDRS)
    cmake_parse_arguments(_pg "GRPC" "PROTO_PATH;OUT_DIR" "PROTOS;IMPORT_DIRS" ${ARGN})
    if (NOT _pg_PROTO_PATH OR NOT _pg_OUT_DIR OR NOT _pg_PROTOS)
        message(FATAL_ERROR
            "tp_protobuf_generate requires PROTO_PATH, OUT_DIR and PROTOS")
    endif()

    set(_inc_args "-I${_pg_PROTO_PATH}")
    foreach (_imp IN LISTS _pg_IMPORT_DIRS)
        list(APPEND _inc_args "-I${_imp}")
    endforeach()
    get_property(_pg_global_wellknown GLOBAL PROPERTY _DORIS_TP_PROTOBUF_WELLKNOWN_DIR)
    if (DEFINED TP_PROTOBUF_DIR AND IS_DIRECTORY "${TP_PROTOBUF_DIR}/src")
        list(APPEND _inc_args "-I${TP_PROTOBUF_DIR}/src")
    elseif (DEFINED TP_INCLUDE_DIR AND IS_DIRECTORY "${TP_INCLUDE_DIR}")
        list(APPEND _inc_args "-I${TP_INCLUDE_DIR}")
    elseif (_pg_global_wellknown AND IS_DIRECTORY "${_pg_global_wellknown}")
        list(APPEND _inc_args "-I${_pg_global_wellknown}")
    endif()

    set(_srcs "")
    set(_hdrs "")
    foreach (_proto_rel IN LISTS _pg_PROTOS)
        string(REGEX REPLACE "\\.proto$" "" _stem "${_proto_rel}")
        set(_proto_abs "${_pg_PROTO_PATH}/${_proto_rel}")
        set(_pb_cc "${_pg_OUT_DIR}/${_stem}.pb.cc")
        set(_pb_h  "${_pg_OUT_DIR}/${_stem}.pb.h")

        get_filename_component(_out_subdir "${_pb_cc}" DIRECTORY)
        file(MAKE_DIRECTORY "${_out_subdir}")

        if (_pg_GRPC)
            set(_grpc_cc "${_pg_OUT_DIR}/${_stem}.grpc.pb.cc")
            set(_grpc_h  "${_pg_OUT_DIR}/${_stem}.grpc.pb.h")
            add_custom_command(
                OUTPUT  "${_pb_cc}" "${_pb_h}" "${_grpc_cc}" "${_grpc_h}"
                COMMAND "$<TARGET_FILE:tp_protoc>"
                        ${_inc_args}
                        "--cpp_out=${_pg_OUT_DIR}"
                        "--grpc_out=${_pg_OUT_DIR}"
                        "--plugin=protoc-gen-grpc=$<TARGET_FILE:tp_grpc_cpp_plugin>"
                        "${_proto_abs}"
                DEPENDS "${_proto_abs}" tp_protoc tp_grpc_cpp_plugin
                COMMENT "[protoc+grpc] ${_proto_rel}"
                VERBATIM)
            list(APPEND _srcs "${_pb_cc}" "${_grpc_cc}")
            list(APPEND _hdrs "${_pb_h}" "${_grpc_h}")
        else()
            add_custom_command(
                OUTPUT  "${_pb_cc}" "${_pb_h}"
                COMMAND "$<TARGET_FILE:tp_protoc>"
                        ${_inc_args}
                        "--cpp_out=${_pg_OUT_DIR}"
                        "${_proto_abs}"
                DEPENDS "${_proto_abs}" tp_protoc
                COMMENT "[protoc] ${_proto_rel}"
                VERBATIM)
            list(APPEND _srcs "${_pb_cc}")
            list(APPEND _hdrs "${_pb_h}")
        endif()
    endforeach()

    set(${OUT_SRCS} "${_srcs}" PARENT_SCOPE)
    set(${OUT_HDRS} "${_hdrs}" PARENT_SCOPE)
endfunction()
