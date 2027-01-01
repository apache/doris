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

# where to put generated libraries
set(LIBRARY_OUTPUT_PATH "${BUILD_DIR}/src/common_cpp")

file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS *.cpp)
list(REMOVE_ITEM SRC_FILES
    "${CMAKE_CURRENT_SOURCE_DIR}/cxa_thread_atexit_compat.cpp")
if(NOT BUILD_AZURE STREQUAL "ON")
    list(REMOVE_ITEM SRC_FILES
        "${CMAKE_CURRENT_SOURCE_DIR}/obj-storage/client/azure_obj_storage_client.cpp")
endif()
if (NOT DEFINED DORIS_COMMON_CPP_TARGET OR "${DORIS_COMMON_CPP_TARGET}" STREQUAL "")
    set(DORIS_COMMON_CPP_TARGET CommonCPP)
endif()
add_library(${DORIS_COMMON_CPP_TARGET} STATIC ${SRC_FILES})
# BE links its own __cxa_thread_atexit_impl when it builds glibc-compatibility. Target names are
# global, so in the unified graph that target also exists while Cloud, which does not link it, is
# configured.
set(_links_glibc_compatibility OFF)
if ("${DORIS_COMMON_CPP_TARGET}" STREQUAL "CommonCPP" AND TARGET glibc-compatibility-explicit)
    set(_links_glibc_compatibility ON)
endif()
if (OS_LINUX AND DORIS_IN_TREE_LIBCXX AND NOT _links_glibc_compatibility)
    # Link as an OBJECT target rather than an archive member so its strong hidden
    # __cxa_thread_atexit_impl definition takes precedence over -l:libc.so.6 from
    # doris_libcxx's INTERFACE_LINK_OPTIONS in every binary without BE's
    # glibc-compatibility objects (all Cloud builds/UTs and BE TSan/MSan builds),
    # keeping binaries compatible with CentOS 7 (glibc 2.17).
    add_library(${DORIS_COMMON_CPP_TARGET}_tsan_compat OBJECT
        "${CMAKE_CURRENT_SOURCE_DIR}/cxa_thread_atexit_compat.cpp")
    set_target_properties(${DORIS_COMMON_CPP_TARGET}_tsan_compat PROPERTIES
        POSITION_INDEPENDENT_CODE ON
        UNITY_BUILD OFF)
    target_sources(${DORIS_COMMON_CPP_TARGET} INTERFACE
        $<TARGET_OBJECTS:${DORIS_COMMON_CPP_TARGET}_tsan_compat>)
endif()
