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
    "${CMAKE_CURRENT_SOURCE_DIR}/cxa_thread_atexit_compat.cpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/msan_report_dedup.cpp")
if(NOT BUILD_AZURE STREQUAL "ON")
    list(REMOVE_ITEM SRC_FILES
        "${CMAKE_CURRENT_SOURCE_DIR}/obj-storage/client/azure_obj_storage_client.cpp")
endif()
if (NOT DEFINED DORIS_COMMON_CPP_TARGET OR "${DORIS_COMMON_CPP_TARGET}" STREQUAL "")
    set(DORIS_COMMON_CPP_TARGET CommonCPP)
endif()
add_library(${DORIS_COMMON_CPP_TARGET} STATIC ${SRC_FILES})
if (OS_LINUX AND DORIS_IN_TREE_LIBCXX AND NOT TARGET glibc-compatibility-explicit)
    # Link as an OBJECT target rather than an archive member so its strong hidden
    # __cxa_thread_atexit_impl definition takes precedence over -l:libc.so.6 from
    # doris_libcxx's INTERFACE_LINK_OPTIONS whenever BE's glibc-compatibility
    # object target is absent (all Cloud builds/UTs and BE TSan/MSan builds),
    # keeping binaries compatible with CentOS 7 (glibc 2.17).
    add_library(${DORIS_COMMON_CPP_TARGET}_tsan_compat OBJECT
        "${CMAKE_CURRENT_SOURCE_DIR}/cxa_thread_atexit_compat.cpp")
    set_target_properties(${DORIS_COMMON_CPP_TARGET}_tsan_compat PROPERTIES
        POSITION_INDEPENDENT_CODE ON
        UNITY_BUILD OFF)
    target_sources(${DORIS_COMMON_CPP_TARGET} INTERFACE
        $<TARGET_OBJECTS:${DORIS_COMMON_CPP_TARGET}_tsan_compat>)
endif()
if (OS_LINUX AND CMAKE_BUILD_TYPE STREQUAL "MSAN" AND CMAKE_SIZEOF_VOID_P EQUAL 8)
    # Compile without sanitizer instrumentation or libc builtin lowering so
    # __msan_default_options() can execute safely before MSan interceptors are
    # initialized and report deduplication never clobbers __msan_param_tls.
    add_library(${DORIS_COMMON_CPP_TARGET}_msan_dedup OBJECT
        "${CMAKE_CURRENT_SOURCE_DIR}/msan_report_dedup.cpp")
    set_target_properties(${DORIS_COMMON_CPP_TARGET}_msan_dedup PROPERTIES
        POSITION_INDEPENDENT_CODE ON
        UNITY_BUILD OFF)
    target_compile_options(${DORIS_COMMON_CPP_TARGET}_msan_dedup PRIVATE
        -fno-sanitize=all
        -fno-builtin)
    target_sources(${DORIS_COMMON_CPP_TARGET} INTERFACE
        $<TARGET_OBJECTS:${DORIS_COMMON_CPP_TARGET}_msan_dedup>)
    target_link_options(${DORIS_COMMON_CPP_TARGET} INTERFACE
        -Wl,--wrap=_ZN6__msan22PrintWarningWithOriginEmmj
        -Wl,--wrap=_ZN6__msan27ReportUMRInsideAddressRangeEPKcPKvmm)
endif()
