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

# libbacktrace (Ian Lance Taylor). Autotools project built with a generated
# config.h and backtrace-supported.h (ELF64 on Linux, Mach-O 64 on macOS).
# Targets: backtrace.
# Headers: <backtrace.h> <backtrace-supported.h>
tp_require_source(LIBBACKTRACE)
set(_libbacktrace_dir "${TP_LIBBACKTRACE_DIR}")
set(_libbacktrace_cfg_dir "${CMAKE_CURRENT_BINARY_DIR}/libbacktrace")

if (OS_MACOSX)
    set(_libbacktrace_format_src "${_libbacktrace_dir}/macho.c")
    set(_libbacktrace_os_defs "#define _DARWIN_USE_64_BIT_INODE 1
#define HAVE_MACH_O_DYLD_H 1")
else()
    set(_libbacktrace_format_src "${_libbacktrace_dir}/elf.c")
    set(_libbacktrace_os_defs "#ifndef _GNU_SOURCE
#define _GNU_SOURCE 1
#endif
#define BACKTRACE_ELF_SIZE 64
#define HAVE_DL_ITERATE_PHDR 1
#define HAVE_LINK_H 1
#define HAVE_CLOCK_GETTIME 1")
endif()

file(CONFIGURE
    OUTPUT "${_libbacktrace_cfg_dir}/config.h"
    CONTENT "#ifndef DORIS_TP_LIBBACKTRACE_CONFIG_H
#define DORIS_TP_LIBBACKTRACE_CONFIG_H
#define HAVE_ATOMIC_FUNCTIONS 1
#define HAVE_SYNC_FUNCTIONS 1
#define HAVE_GETIPINFO 1
#define HAVE_FCNTL 1
#define HAVE_LSTAT 1
#define HAVE_READLINK 1
#define HAVE_DECL_STRNLEN 1
#define HAVE_DECL_GETPAGESIZE 1
#define HAVE_DLFCN_H 1
#define HAVE_INTTYPES_H 1
#define HAVE_MEMORY_H 1
#define HAVE_STDINT_H 1
#define HAVE_STDLIB_H 1
#define HAVE_STRINGS_H 1
#define HAVE_STRING_H 1
#define HAVE_SYS_MMAN_H 1
#define HAVE_SYS_STAT_H 1
#define HAVE_SYS_TYPES_H 1
#define HAVE_UNISTD_H 1
#define STDC_HEADERS 1
${_libbacktrace_os_defs}
#endif
"
    @ONLY)

set(_libbacktrace_supported_content "#ifndef DORIS_TP_BACKTRACE_SUPPORTED_H
#define DORIS_TP_BACKTRACE_SUPPORTED_H
#define BACKTRACE_SUPPORTED 1
#define BACKTRACE_USES_MALLOC 0
#define BACKTRACE_SUPPORTS_THREADS 1
#define BACKTRACE_SUPPORTS_DATA 1
#endif
")
file(CONFIGURE
    OUTPUT "${_libbacktrace_cfg_dir}/backtrace-supported.h"
    CONTENT "${_libbacktrace_supported_content}"
    @ONLY)
tp_write_header(backtrace-supported.h "${_libbacktrace_supported_content}")

add_library(backtrace STATIC
    "${_libbacktrace_dir}/atomic.c"
    "${_libbacktrace_dir}/backtrace.c"
    "${_libbacktrace_dir}/dwarf.c"
    "${_libbacktrace_dir}/fileline.c"
    "${_libbacktrace_dir}/mmap.c"
    "${_libbacktrace_dir}/mmapio.c"
    "${_libbacktrace_dir}/posix.c"
    "${_libbacktrace_dir}/print.c"
    "${_libbacktrace_dir}/simple.c"
    "${_libbacktrace_dir}/sort.c"
    "${_libbacktrace_dir}/state.c"
    "${_libbacktrace_format_src}")

target_include_directories(backtrace BEFORE PRIVATE
    "${_libbacktrace_cfg_dir}"
    "${_libbacktrace_dir}")
target_compile_options(backtrace PRIVATE -funwind-tables)

tp_stage_files(. "${_libbacktrace_dir}/backtrace.h")
