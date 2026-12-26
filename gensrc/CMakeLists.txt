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

if (TARGET doris_gensrc)
    return()
endif()

if (NOT DEFINED DORIS_REPO_DIR)
    get_filename_component(DORIS_REPO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/.." ABSOLUTE)
endif()
if (NOT DEFINED GENSRC_DIR)
    set(GENSRC_DIR "${CMAKE_BINARY_DIR}/gensrc")
endif()

set(GEN_CPP_DIR "${GENSRC_DIR}/gen_cpp")
file(MAKE_DIRECTORY "${GEN_CPP_DIR}")

find_package(Python3 COMPONENTS Interpreter REQUIRED)

if (NOT TARGET tp_protoc OR NOT TARGET tp_thrift)
    message(FATAL_ERROR
        "gensrc/CMakeLists.txt requires imported host tool targets tp_protoc and tp_thrift "
        "(add thirdparty before gensrc)")
endif()

file(GLOB _gensrc_proto_inputs CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/proto/*.proto")
file(GLOB _gensrc_thrift_inputs CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/thrift/*.thrift")
set(_gensrc_inspector "${CMAKE_CURRENT_SOURCE_DIR}/script/inspect_gensrc_deps.py")
set(_gensrc_redactor "${CMAKE_CURRENT_SOURCE_DIR}/script/redact_file_encryption.py")
set(_gensrc_version_script "${CMAKE_CURRENT_SOURCE_DIR}/script/gen_build_version.sh")

# Directory membership is tracked via CONFIGURE_DEPENDS on the globs above. An
# edited .proto/.thrift makes Ninja inspect the schemas again (see below), and
# only a change of the output files or of the includes configures again.
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
    "${_gensrc_inspector}")

set(_gensrc_manifest "${GENSRC_DIR}/gensrc_manifest.cmake")
execute_process(
    COMMAND "${Python3_EXECUTABLE}" "${_gensrc_inspector}"
            "--gensrc-dir" "${CMAKE_CURRENT_SOURCE_DIR}"
            "--output" "${_gensrc_manifest}"
    RESULT_VARIABLE _gensrc_inspect_rc
    ERROR_VARIABLE _gensrc_inspect_err)
if (NOT _gensrc_inspect_rc EQUAL 0)
    message(FATAL_ERROR "Failed to inspect gensrc dependencies (exit ${_gensrc_inspect_rc}):\n${_gensrc_inspect_err}")
endif()
include("${_gensrc_manifest}")
add_custom_command(
    OUTPUT "${_gensrc_manifest}"
    COMMAND "${Python3_EXECUTABLE}" "${_gensrc_inspector}"
            "--gensrc-dir" "${CMAKE_CURRENT_SOURCE_DIR}"
            "--output" "${_gensrc_manifest}"
    DEPENDS ${_gensrc_proto_inputs} ${_gensrc_thrift_inputs} "${_gensrc_inspector}"
    COMMENT "[gensrc] Inspecting schemas"
    VERBATIM)
add_custom_target(doris_gensrc_manifest DEPENDS "${_gensrc_manifest}")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_gensrc_manifest}")

set(_all_gensrc_srcs "")
set(_all_gensrc_hdrs "")

# 1. Protobuf C++ code generation (parallel per .proto file).
foreach (_proto_name IN LISTS _GENSRC_PROTO_NAMES)
    string(REGEX REPLACE "\\.proto$" "" _stem "${_proto_name}")
    set(_proto_file "${_GENSRC_PROTO_FILE_${_stem}}")
    set(_proto_deps ${_GENSRC_PROTO_DEPS_${_stem}})
    set(_pb_cc "${GEN_CPP_DIR}/${_stem}.pb.cc")
    set(_pb_h  "${GEN_CPP_DIR}/${_stem}.pb.h")

    add_custom_command(
        OUTPUT  "${_pb_cc}" "${_pb_h}"
        COMMAND "$<TARGET_FILE:tp_protoc>"
                "--proto_path=${CMAKE_CURRENT_SOURCE_DIR}/proto"
                "--cpp_out=${GEN_CPP_DIR}"
                "${_proto_file}"
        DEPENDS "${_proto_file}" ${_proto_deps} tp_protoc
        COMMENT "[gensrc][protoc] ${_proto_name}"
        VERBATIM)

    list(APPEND _all_gensrc_srcs "${_pb_cc}")
    list(APPEND _all_gensrc_hdrs "${_pb_h}")
endforeach()

# 2. Thrift C++ code generation (parallel per .thrift file via isolated staging
#    directories so concurrent thrift runs never contend and PlanNodes_types.cpp
#    redaction is atomic before publishing to GEN_CPP_DIR).
foreach (_thrift_name IN LISTS _GENSRC_THRIFT_NAMES)
    string(REGEX REPLACE "\\.thrift$" "" _stem "${_thrift_name}")
    set(_thrift_file "${_GENSRC_THRIFT_FILE_${_stem}}")
    set(_thrift_deps ${_GENSRC_THRIFT_DEPS_${_stem}})
    set(_rel_srcs ${_GENSRC_THRIFT_SRCS_${_stem}})
    set(_rel_hdrs ${_GENSRC_THRIFT_HDRS_${_stem}})

    set(_stage_dir "${GENSRC_DIR}/thrift_stage/${_stem}")
    set(_staged_files "")
    set(_final_outputs "")
    foreach (_f IN LISTS _rel_srcs)
        list(APPEND _staged_files "${_stage_dir}/${_f}")
        list(APPEND _final_outputs "${GEN_CPP_DIR}/${_f}")
        list(APPEND _all_gensrc_srcs "${GEN_CPP_DIR}/${_f}")
    endforeach()
    foreach (_f IN LISTS _rel_hdrs)
        list(APPEND _staged_files "${_stage_dir}/${_f}")
        list(APPEND _final_outputs "${GEN_CPP_DIR}/${_f}")
        list(APPEND _all_gensrc_hdrs "${GEN_CPP_DIR}/${_f}")
    endforeach()

    if ("${_stem}" STREQUAL "PlanNodes")
        add_custom_command(
            OUTPUT  ${_final_outputs}
            COMMAND "${CMAKE_COMMAND}" -E rm -rf "${_stage_dir}"
            COMMAND "${CMAKE_COMMAND}" -E make_directory "${_stage_dir}"
            COMMAND "$<TARGET_FILE:tp_thrift>"
                    -I "${CMAKE_CURRENT_SOURCE_DIR}/thrift"
                    --gen cpp:moveable_types,no_skeleton
                    -out "${_stage_dir}"
                    --allow-64bit-consts
                    -strict
                    "${_thrift_file}"
            COMMAND "${Python3_EXECUTABLE}" "${_gensrc_redactor}"
                    --cpp "${_stage_dir}/PlanNodes_types.cpp"
            COMMAND "${CMAKE_COMMAND}" -E copy ${_staged_files} "${GEN_CPP_DIR}/"
            DEPENDS "${_thrift_file}" ${_thrift_deps} "${_gensrc_redactor}" tp_thrift
            COMMENT "[gensrc][thrift+redact] ${_thrift_name}"
            VERBATIM)
    else()
        add_custom_command(
            OUTPUT  ${_final_outputs}
            COMMAND "${CMAKE_COMMAND}" -E rm -rf "${_stage_dir}"
            COMMAND "${CMAKE_COMMAND}" -E make_directory "${_stage_dir}"
            COMMAND "$<TARGET_FILE:tp_thrift>"
                    -I "${CMAKE_CURRENT_SOURCE_DIR}/thrift"
                    --gen cpp:moveable_types,no_skeleton
                    -out "${_stage_dir}"
                    --allow-64bit-consts
                    -strict
                    "${_thrift_file}"
            COMMAND "${CMAKE_COMMAND}" -E copy ${_staged_files} "${GEN_CPP_DIR}/"
            DEPENDS "${_thrift_file}" ${_thrift_deps} tp_thrift
            COMMENT "[gensrc][thrift] ${_thrift_name}"
            VERBATIM)
    endif()
endforeach()

# 3. Build version headers (version.h & cloud_version.h).
#    Track git HEAD and DORIS_BUILD_VERSION_* / DORIS_FEATURE_LIST via a stamp
#    file that is only rewritten when values actually change, keeping unchanged
#    incremental Ninja runs at zero work.
execute_process(
    COMMAND git -C "${DORIS_REPO_DIR}" rev-parse HEAD
    OUTPUT_VARIABLE _doris_git_head
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET)
set(_version_stamp_value
    "HEAD=${_doris_git_head};"
    "PREFIX=$ENV{DORIS_BUILD_VERSION_PREFIX};"
    "MAJOR=$ENV{DORIS_BUILD_VERSION_MAJOR};"
    "MINOR=$ENV{DORIS_BUILD_VERSION_MINOR};"
    "PATCH=$ENV{DORIS_BUILD_VERSION_PATCH};"
    "HOTFIX=$ENV{DORIS_BUILD_VERSION_HOTFIX};"
    "RC=$ENV{DORIS_BUILD_VERSION_RC_VERSION};"
    "FEATURES=$ENV{DORIS_FEATURE_LIST};"
    "SOURCE_DATE_EPOCH=$ENV{SOURCE_DATE_EPOCH};"
    "REPRODUCIBLE=${DORIS_REPRODUCIBLE_BUILD}\n")
string(CONCAT _version_stamp_text ${_version_stamp_value})
set(_version_stamp_file "${GENSRC_DIR}/version.stamp")
set(_write_version_stamp TRUE)
if (EXISTS "${_version_stamp_file}")
    file(READ "${_version_stamp_file}" _existing_version_stamp)
    if ("${_existing_version_stamp}" STREQUAL "${_version_stamp_text}")
        set(_write_version_stamp FALSE)
    endif()
endif()
if (_write_version_stamp)
    file(WRITE "${_version_stamp_file}" "${_version_stamp_text}")
endif()

set(_version_h "${GEN_CPP_DIR}/version.h")
set(_cloud_version_h "${GEN_CPP_DIR}/cloud_version.h")
add_custom_command(
    OUTPUT  "${_version_h}" "${_cloud_version_h}"
    COMMAND "${CMAKE_COMMAND}" -E env
            "DORIS_HOME=${DORIS_REPO_DIR}"
            "DORIS_GEN_CPP_DIR=${GEN_CPP_DIR}"
            "DORIS_GEN_CPP_ONLY=1"
            "DORIS_FORCE_GEN_VERSION=1"
            "DORIS_REPRODUCIBLE_BUILD=${DORIS_REPRODUCIBLE_BUILD}"
            bash "${_gensrc_version_script}"
    DEPENDS "${_version_stamp_file}" "${_gensrc_version_script}"
    COMMENT "[gensrc] Generating version.h and cloud_version.h"
    VERBATIM)
list(APPEND _all_gensrc_hdrs "${_version_h}" "${_cloud_version_h}")

set(DORIS_GENSRC_SRCS "${_all_gensrc_srcs}" CACHE INTERNAL "Generated C++ source files under GEN_CPP_DIR")
set(DORIS_GENSRC_HDRS "${_all_gensrc_hdrs}" CACHE INTERNAL "Generated C++ header files under GEN_CPP_DIR")

add_custom_target(doris_gensrc DEPENDS ${_all_gensrc_srcs} ${_all_gensrc_hdrs})
