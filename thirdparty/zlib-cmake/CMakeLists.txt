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

# zlib + minizip (zlib/contrib/minizip).
# Targets: libz (Doris), z (grpc's name for it), zlibstatic (contrib/clucene),
#          minizip.
# Headers: <zlib.h> <zconf.h> <minizip/{zip,unzip,ioapi,crypt,mztools}.h>
tp_require_source(ZLIB)
set(_zlib_dir "${TP_ZLIB_DIR}")

add_library(zlib_tp STATIC
    ${_zlib_dir}/adler32.c ${_zlib_dir}/compress.c ${_zlib_dir}/crc32.c
    ${_zlib_dir}/deflate.c ${_zlib_dir}/gzclose.c ${_zlib_dir}/gzlib.c
    ${_zlib_dir}/gzread.c ${_zlib_dir}/gzwrite.c ${_zlib_dir}/infback.c
    ${_zlib_dir}/inffast.c ${_zlib_dir}/inflate.c ${_zlib_dir}/inftrees.c
    ${_zlib_dir}/trees.c ${_zlib_dir}/uncompr.c ${_zlib_dir}/zutil.c)
set_target_properties(zlib_tp PROPERTIES OUTPUT_NAME z)
target_include_directories(zlib_tp BEFORE PRIVATE "${_zlib_dir}")
# What ./configure detects on every supported platform.
target_compile_definitions(zlib_tp PRIVATE HAVE_UNISTD_H HAVE_STDARG_H _LARGEFILE64_SOURCE=1 HAVE_HIDDEN)
tp_stage_files(. "${_zlib_dir}/zlib.h" "${_zlib_dir}/zconf.h")
tp_alias(libz zlib_tp)
tp_alias(z zlib_tp)
tp_alias(zlibstatic zlib_tp)
tp_alias(ZLIB::ZLIB zlib_tp)

set(_minizip_dir "${_zlib_dir}/contrib/minizip")
add_library(minizip STATIC
    ${_minizip_dir}/ioapi.c ${_minizip_dir}/mztools.c
    ${_minizip_dir}/unzip.c ${_minizip_dir}/zip.c)
target_include_directories(minizip BEFORE PRIVATE "${_minizip_dir}")
if (OS_MACOSX)
    # macOS has no fopen64 family; ioapi.c maps to the plain calls with this.
    target_compile_definitions(minizip PRIVATE USE_FILE32API)
endif()
target_link_libraries(minizip PUBLIC zlib_tp)
tp_stage_files(minizip
    "${_minizip_dir}/zip.h" "${_minizip_dir}/unzip.h" "${_minizip_dir}/ioapi.h"
    "${_minizip_dir}/crypt.h" "${_minizip_dir}/mztools.h")
