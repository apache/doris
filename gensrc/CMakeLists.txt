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

set(GEN_CPP_DIR "${GENSRC_DIR}/gen_cpp")
file(GLOB _protos CONFIGURE_DEPENDS RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}/proto"
    "${CMAKE_CURRENT_SOURCE_DIR}/proto/*.proto")
tp_protobuf_generate(_all_gensrc_srcs _all_gensrc_hdrs
    PROTO_PATH "${CMAKE_CURRENT_SOURCE_DIR}/proto"
    OUT_DIR    "${GEN_CPP_DIR}"
    PROTOS     ${_protos})

# Thrift services and constants determine the output filenames. Discover them
# before declaring the rules, without requiring a built compiler at configure time.
find_package(Python3 COMPONENTS Interpreter REQUIRED)
file(GLOB _thrift_inputs CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/thrift/*.thrift")
set(_inspector "${CMAKE_CURRENT_SOURCE_DIR}/script/inspect_gensrc_deps.py")
set(_manifest "${GENSRC_DIR}/thrift_manifest.cmake")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_inspector}" ${_thrift_inputs})
execute_process(
    COMMAND "${Python3_EXECUTABLE}" "${_inspector}"
            --gensrc-dir "${CMAKE_CURRENT_SOURCE_DIR}" --output "${_manifest}"
    COMMAND_ERROR_IS_FATAL ANY)
include("${_manifest}")

foreach (_name IN LISTS _GENSRC_THRIFT_NAMES)
    get_filename_component(_stem "${_name}" NAME_WLE)
    set(_input "${CMAKE_CURRENT_SOURCE_DIR}/thrift/${_name}")
    set(_deps ${_GENSRC_THRIFT_DEPS_${_stem}})
    set(_srcs ${_GENSRC_THRIFT_SRCS_${_stem}})
    set(_hdrs ${_GENSRC_THRIFT_HDRS_${_stem}})

    # Publish only complete outputs, after redacting PlanNodes.
    set(_stage "${GENSRC_DIR}/thrift_stage/${_stem}")
    set(_staged ${_srcs} ${_hdrs})
    list(TRANSFORM _staged PREPEND "${_stage}/")
    list(TRANSFORM _srcs PREPEND "${GEN_CPP_DIR}/")
    list(TRANSFORM _hdrs PREPEND "${GEN_CPP_DIR}/")
    set(_redact "")
    if (_stem STREQUAL "PlanNodes")
        set(_redactor "${CMAKE_CURRENT_SOURCE_DIR}/script/redact_file_encryption.py")
        set(_redact COMMAND "${Python3_EXECUTABLE}" "${_redactor}" --cpp "${_stage}/PlanNodes_types.cpp")
        list(APPEND _deps "${_redactor}")
    endif()

    add_custom_command(
        OUTPUT ${_srcs} ${_hdrs}
        COMMAND "${CMAKE_COMMAND}" -E rm -rf "${_stage}"
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${_stage}"
        COMMAND "$<TARGET_FILE:thrift_compiler>"
                -I "${CMAKE_CURRENT_SOURCE_DIR}/thrift"
                --gen cpp:moveable_types,no_skeleton -out "${_stage}"
                --allow-64bit-consts -strict "${_input}"
        ${_redact}
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different ${_staged} "${GEN_CPP_DIR}/"
        DEPENDS thrift_compiler "${_input}" ${_deps}
        COMMENT "[thrift] ${_name}"
        VERBATIM)
    list(APPEND _all_gensrc_srcs ${_srcs})
    list(APPEND _all_gensrc_hdrs ${_hdrs})
endforeach()

# Only update the version stamp when the build metadata changes.
execute_process(
    COMMAND git -C "${DORIS_REPO_DIR}" rev-parse HEAD
    OUTPUT_VARIABLE _doris_git_head
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET)
string(CONCAT _version_stamp_text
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
set(_version_stamp_file "${GENSRC_DIR}/version.stamp")
file(CONFIGURE OUTPUT "${_version_stamp_file}" CONTENT "${_version_stamp_text}" @ONLY)

set(_gensrc_version_script "${CMAKE_CURRENT_SOURCE_DIR}/script/gen_build_version.sh")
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

add_custom_target(doris_gensrc DEPENDS ${_all_gensrc_srcs} ${_all_gensrc_hdrs})
set(DORIS_GENSRC_SRCS "${_all_gensrc_srcs}" PARENT_SCOPE)
