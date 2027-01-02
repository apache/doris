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

# libuuid (1.0.3, patched by libuuid-1.0.3.patch). Autotools project built with
# a generated config.h; randutils.c uses /dev/urandom + jrand48 (no getrandom).
# Targets: uuid, libuuid.
# Headers: <uuid/uuid.h>
tp_require_source(LIBUUID)
set(_libuuid_dir "${TP_LIBUUID_DIR}")
set(_libuuid_cfg_dir "${CMAKE_CURRENT_BINARY_DIR}/libuuid")

if (OS_MACOSX)
    set(_libuuid_os_defs "#define HAVE_NET_IF_DL_H 1
#define HAVE_SA_LEN 1
#define HAVE_SYS_SOCKIO_H 1")
else()
    set(_libuuid_os_defs "#define HAVE_LOFF_T 1
#define HAVE_PROGRAM_INVOCATION_SHORT_NAME 1
#define HAVE_SYS_SYSCALL_H 1")
endif()

file(CONFIGURE
    OUTPUT "${_libuuid_cfg_dir}/config.h"
    CONTENT "#ifndef DORIS_TP_LIBUUID_CONFIG_H
#define DORIS_TP_LIBUUID_CONFIG_H
#define HAVE_DECL__SC_HOST_NAME_MAX 1
#define HAVE_DLFCN_H 1
#define HAVE_ERR_H 1
#define HAVE_FCNTL_H 1
#define HAVE_FTRUNCATE 1
#define HAVE_GETTIMEOFDAY 1
#define HAVE_INTTYPES_H 1
#define HAVE_JRAND48 1
#define HAVE_LIMITS_H 1
#define HAVE_MEMORY_H 1
#define HAVE_MEMSET 1
#define HAVE_NETINET_IN_H 1
#define HAVE_NET_IF_H 1
#define HAVE_SOCKET 1
#define HAVE_SRANDOM 1
#define HAVE_STDINT_H 1
#define HAVE_STDLIB_H 1
#define HAVE_STRINGS_H 1
#define HAVE_STRING_H 1
#define HAVE_STRTOUL 1
#define HAVE_SYS_FILE_H 1
#define HAVE_SYS_IOCTL_H 1
#define HAVE_SYS_SOCKET_H 1
#define HAVE_SYS_STAT_H 1
#define HAVE_SYS_TIME_H 1
#define HAVE_SYS_TYPES_H 1
#define HAVE_SYS_UN_H 1
#define HAVE_TLS 1
#define HAVE_UNISTD_H 1
#define HAVE_USLEEP 1
#define STDC_HEADERS 1
#define PACKAGE \"libuuid\"
#define PACKAGE_VERSION \"1.0.3\"
#define PACKAGE_STRING \"libuuid 1.0.3\"
${_libuuid_os_defs}
#endif
"
    @ONLY)

add_library(uuid STATIC
    "${_libuuid_dir}/clear.c"
    "${_libuuid_dir}/compare.c"
    "${_libuuid_dir}/copy.c"
    "${_libuuid_dir}/gen_uuid.c"
    "${_libuuid_dir}/isnull.c"
    "${_libuuid_dir}/pack.c"
    "${_libuuid_dir}/parse.c"
    "${_libuuid_dir}/randutils.c"
    "${_libuuid_dir}/unpack.c"
    "${_libuuid_dir}/unparse.c"
    "${_libuuid_dir}/uuid_time.c")

target_include_directories(uuid BEFORE PRIVATE
    "${_libuuid_cfg_dir}"
    "${_libuuid_dir}")
target_compile_definitions(uuid PRIVATE HAVE_CONFIG_H)
if (OS_MACOSX)
    target_compile_definitions(uuid PRIVATE _DARWIN_C_SOURCE)
else()
    target_compile_definitions(uuid PRIVATE _GNU_SOURCE)
endif()

tp_stage_files(uuid "${_libuuid_dir}/uuid.h")
tp_alias(libuuid uuid)
