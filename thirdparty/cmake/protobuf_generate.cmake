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
# Adds build-time add_custom_command rules using protoc (and
# grpc_cpp_plugin when GRPC is given) to generate .pb.cc/.pb.h (and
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
                COMMAND "$<TARGET_FILE:protoc>"
                        ${_inc_args}
                        "--cpp_out=${_pg_OUT_DIR}"
                        "--grpc_out=${_pg_OUT_DIR}"
                        "--plugin=protoc-gen-grpc=$<TARGET_FILE:grpc_cpp_plugin>"
                        "${_proto_abs}"
                DEPENDS "${_proto_abs}" protoc grpc_cpp_plugin
                COMMENT "[protoc+grpc] ${_proto_rel}"
                VERBATIM)
            list(APPEND _srcs "${_pb_cc}" "${_grpc_cc}")
            list(APPEND _hdrs "${_pb_h}" "${_grpc_h}")
        else()
            # Let protoc report transitive imports for incremental builds.
            set(_depfile "${_pg_OUT_DIR}/${_stem}.pb.d")
            add_custom_command(
                OUTPUT  "${_pb_cc}" "${_pb_h}"
                COMMAND "$<TARGET_FILE:protoc>"
                        ${_inc_args}
                        "--cpp_out=${_pg_OUT_DIR}"
                        "--dependency_out=${_depfile}"
                        "${_proto_abs}"
                DEPFILE "${_depfile}"
                DEPENDS "${_proto_abs}" protoc
                COMMENT "[protoc] ${_proto_rel}"
                VERBATIM)
            list(APPEND _srcs "${_pb_cc}")
            list(APPEND _hdrs "${_pb_h}")
        endif()
    endforeach()

    set(${OUT_SRCS} "${_srcs}" PARENT_SCOPE)
    set(${OUT_HDRS} "${_hdrs}" PARENT_SCOPE)
endfunction()
