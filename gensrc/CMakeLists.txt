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

find_program(GENSRC_MAKE NAMES gmake make REQUIRED)
file(MAKE_DIRECTORY "${GENSRC_DIR}/proto" "${GENSRC_DIR}/thrift")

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

# Ninja owns dependency tracking and parallelism. Both standalone make and
# CMake use the same recipes, with the tools and output under the build root.
foreach (_kind IN ITEMS proto thrift)
    string(TOUPPER "${_kind}" _upper)
    set(_makefile "${CMAKE_CURRENT_SOURCE_DIR}/${_kind}/Makefile")
    foreach (_name IN LISTS _GENSRC_${_upper}_NAMES)
        get_filename_component(_stem "${_name}" NAME_WLE)
        set(_deps ${_GENSRC_${_upper}_DEPS_${_stem}})
        if (_kind STREQUAL "proto")
            set(_tool protoc)
            set(_srcs "${_stem}.pb.cc")
            set(_hdrs "${_stem}.pb.h")
        else()
            set(_tool thrift_compiler)
            set(_srcs ${_GENSRC_THRIFT_SRCS_${_stem}})
            set(_hdrs ${_GENSRC_THRIFT_HDRS_${_stem}})
            if (_stem STREQUAL "PlanNodes")
                list(APPEND _deps "${_gensrc_redactor}")
            endif()
        endif()
        list(TRANSFORM _srcs PREPEND "${GEN_CPP_DIR}/")
        list(TRANSFORM _hdrs PREPEND "${GEN_CPP_DIR}/")
        list(GET _srcs 0 _primary)
        add_custom_command(
            OUTPUT ${_srcs} ${_hdrs}
            COMMAND "${GENSRC_MAKE}" -B -C "${GENSRC_DIR}/${_kind}" -f "${_makefile}" "${_primary}"
            DEPENDS "${_makefile}" "${CMAKE_CURRENT_SOURCE_DIR}/${_kind}/${_name}" ${_deps} ${_tool}
            COMMENT "[gensrc] ${_name}"
            VERBATIM)
        list(APPEND _all_gensrc_srcs ${_srcs})
        list(APPEND _all_gensrc_hdrs ${_hdrs})
    endforeach()
endforeach()

# Build version headers (version.h & cloud_version.h).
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
