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

# Apache Hadoop 3.4.2.4 native C client (libhdfs) from doris-thirdparty.
# MSan unpoisoning across the uninstrumented libjvm.so JNI boundary is applied
# at download time via:
#   thirdparty/patches/source-build/doris-thirdparty-hadoop-3.4.2.4-for-doris/01-msan-jni-unpoison.patch
#
# Targets: hadoop_hdfs (libhdfs.a), alias: hdfs.
# Headers: <hadoop_hdfs_3_4/hdfs.h> and <hadoop_hdfs/hdfs.h>

tp_require_source(HADOOP_LIBS_3_4)
find_package(Threads REQUIRED)

set(_hdfs_native_src "${TP_HADOOP_LIBS_3_4_DIR}/hadoop-hdfs-project/hadoop-hdfs-native-client/src")
set(_hdfs_lib_dir "${_hdfs_native_src}/main/native/libhdfs")
set(_hdfs_xplat_dir "${_hdfs_native_src}/main/native/libhdfspp/lib/x-platform")
set(_hdfs_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/hadoop_hdfs")
file(MAKE_DIRECTORY "${_hdfs_bin_dir}")

# Stage under both hadoop_hdfs_3_4/ (used by BE and Cloud) and hadoop_hdfs/
# (historical symlink layout preserved by build_hadoop_libs_3_4).
tp_stage_files(hadoop_hdfs_3_4 "${_hdfs_lib_dir}/include/hdfs/hdfs.h")
tp_stage_files(hadoop_hdfs "${_hdfs_lib_dir}/include/hdfs/hdfs.h")

if (DEFINED ENABLE_HDFS_STORAGE_VAULT AND NOT ENABLE_HDFS_STORAGE_VAULT
        AND DEFINED DORIS_BUILD_BE AND NOT DORIS_BUILD_BE)
    # A build of Cloud alone without HDFS needs the header but no library, and so no JDK.
    return()
endif()

# Locate JNI headers (jni.h, jni_md.h) from DORIS_JAVA_HOME or $ENV{JAVA_HOME}.
set(_hdfs_java_home "${DORIS_JAVA_HOME}")
if (NOT _hdfs_java_home)
    set(_hdfs_java_home "$ENV{JAVA_HOME}")
endif()

set(_hdfs_jni_includes "")
if (_hdfs_java_home AND EXISTS "${_hdfs_java_home}/include/jni.h")
    list(APPEND _hdfs_jni_includes "${_hdfs_java_home}/include")
    if (OS_MACOSX AND IS_DIRECTORY "${_hdfs_java_home}/include/darwin")
        list(APPEND _hdfs_jni_includes "${_hdfs_java_home}/include/darwin")
    elseif (OS_LINUX AND IS_DIRECTORY "${_hdfs_java_home}/include/linux")
        list(APPEND _hdfs_jni_includes "${_hdfs_java_home}/include/linux")
    endif()
else()
    find_package(JNI REQUIRED)
    set(_hdfs_jni_includes ${JNI_INCLUDE_DIRS})
endif()

# Matches hadoop-hdfs-native-client/src/config.h.cmake. HAVE_EXPLICIT_BZERO is
# intentionally left undefined so syscall_linux.cc uses bzero() (glibc 2.17).
if (ARCH_AMD64)
    set(_hdfs_sse_def "#define HAVE_INTEL_SSE_INTRINSICS 1")
else()
    set(_hdfs_sse_def "/* #undef HAVE_INTEL_SSE_INTRINSICS */")
endif()
file(CONFIGURE OUTPUT "${_hdfs_bin_dir}/config.h" CONTENT [=[
#ifndef CONFIG_H
#define CONFIG_H

#define _FUSE_DFS_VERSION "0.1.0"
#define HAVE_BETTER_TLS 1
@_hdfs_sse_def@

#endif
]=] @ONLY)

set(_hdfs_srcs
    "${_hdfs_lib_dir}/exception.c"
    "${_hdfs_lib_dir}/jni_helper.c"
    "${_hdfs_lib_dir}/hdfs.c"
    "${_hdfs_lib_dir}/jclasses.c"
    "${_hdfs_lib_dir}/os/posix/mutexes.c"
    "${_hdfs_lib_dir}/os/posix/thread_local_storage.c"
    # x_platform_obj and x_platform_obj_c_api embedded into libhdfs.a in 3.4.2.
    "${_hdfs_xplat_dir}/syscall_linux.cc"
    "${_hdfs_xplat_dir}/utils.cc"
    "${_hdfs_xplat_dir}/dirent.cc"
    "${_hdfs_xplat_dir}/c-api/syscall.cc"
    "${_hdfs_xplat_dir}/c-api/dirent.cc")

set_source_files_properties(
    "${_hdfs_xplat_dir}/c-api/syscall.cc"
    "${_hdfs_xplat_dir}/c-api/dirent.cc"
    PROPERTIES COMPILE_DEFINITIONS "USE_X_PLATFORM_DIRENT")

add_library(hadoop_hdfs STATIC ${_hdfs_srcs})
set_target_properties(hadoop_hdfs PROPERTIES OUTPUT_NAME hdfs)

target_include_directories(hadoop_hdfs BEFORE PRIVATE
    "${_hdfs_bin_dir}"
    "${_hdfs_lib_dir}/include"
    "${_hdfs_lib_dir}"
    "${_hdfs_lib_dir}/os/posix"
    "${_hdfs_native_src}/main/native"
    "${_hdfs_native_src}/main/native/libhdfspp/lib")
target_include_directories(hadoop_hdfs SYSTEM PRIVATE ${_hdfs_jni_includes})

target_compile_definitions(hadoop_hdfs PRIVATE
    LIBHDFS_DLL_EXPORT
    _FILE_OFFSET_BITS=64)
if (OS_LINUX)
    target_compile_definitions(hadoop_hdfs PRIVATE _GNU_SOURCE)
endif()

# Matches hadoop-hdfs-native-client/src/CMakeLists.txt: keep internal C symbols
# hidden (public APIs carry LIBHDFS_DLL_EXPORT) and keep -fcommon for C globals.
target_compile_options(hadoop_hdfs PRIVATE
    $<$<COMPILE_LANGUAGE:C>:-fvisibility=hidden;-fcommon>)

target_link_libraries(hadoop_hdfs PUBLIC Threads::Threads ${CMAKE_DL_LIBS})

tp_alias(hdfs hadoop_hdfs)
