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

# Apache Arrow 24.0.0 + Parquet (direct ClickHouse-style source build: zero
# upstream ThirdpartyToolchain.cmake, zero Find*.cmake shims, zero ExternalProject).
#
# Real static targets (upstream names):
#   arrow_static            (libarrow.a)
#   arrow_compute_static    (libarrow_compute.a)
#   arrow_flight_static     (libarrow_flight.a)
#   arrow_flight_sql_static (libarrow_flight_sql.a)
#   arrow_dataset_static    (libarrow_dataset.a)
#   arrow_acero_static      (libarrow_acero.a)
#   parquet_static          (libparquet.a)
#
# Doris & upstream aliases:
#   arrow, arrow_compute, arrow_flight, arrow_flight_sql, arrow_dataset,
#   arrow_acero, parquet, Arrow::arrow_static, ArrowCompute::arrow_compute_static,
#   ArrowFlight::arrow_flight_static, ArrowFlightSql::arrow_flight_sql_static,
#   ArrowDataset::arrow_dataset_static, ArrowAcero::arrow_acero_static,
#   Parquet::parquet_static.

tp_require_source(ARROW)
find_package(Threads REQUIRED)

set(_arrow_cpp_dir "${TP_ARROW_DIR}/cpp")
set(_arrow_format_dir "${TP_ARROW_DIR}/format")
set(_arrow_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/arrow")
file(MAKE_DIRECTORY
    "${_arrow_gen_dir}/src/arrow/util"
    "${_arrow_gen_dir}/src/arrow/flight/sql"
    "${_arrow_gen_dir}/src/parquet")

# --- Generated configuration headers -----------------------------------------
file(CONFIGURE OUTPUT "${_arrow_gen_dir}/src/arrow/util/config.h" CONTENT [=[
#pragma once

#define ARROW_VERSION_MAJOR 24
#define ARROW_VERSION_MINOR 0
#define ARROW_VERSION_PATCH 0
#define ARROW_VERSION ((ARROW_VERSION_MAJOR * 1000) + ARROW_VERSION_MINOR) * 1000 + ARROW_VERSION_PATCH

#define ARROW_VERSION_STRING "24.0.0"

#define ARROW_SO_VERSION "2400"
#define ARROW_FULL_SO_VERSION "2400.0.0"

#define ARROW_CXX_COMPILER_ID "@CMAKE_CXX_COMPILER_ID@"
#define ARROW_CXX_COMPILER_VERSION "@CMAKE_CXX_COMPILER_VERSION@"

#define ARROW_BUILD_TYPE "@CMAKE_BUILD_TYPE@"

#define ARROW_PACKAGE_KIND ""

#define ARROW_COMPUTE
/* #undef ARROW_CSV */
/* #undef ARROW_CUDA */
#define ARROW_DATASET
#define ARROW_FILESYSTEM
#define ARROW_FLIGHT
#define ARROW_FLIGHT_SQL
#define ARROW_IPC
/* #undef ARROW_JEMALLOC */
/* #undef ARROW_JEMALLOC_VENDORED */
#define ARROW_JSON
/* #undef ARROW_MIMALLOC */
/* #undef ARROW_ORC */
#define ARROW_PARQUET
/* #undef ARROW_SUBSTRAIT */

/* #undef ARROW_AZURE */
#define ARROW_ENABLE_THREADING
/* #undef ARROW_GCS */
/* #undef ARROW_HDFS */
/* #undef ARROW_S3 */
#define ARROW_USE_GLOG
#define ARROW_USE_NATIVE_INT128
#define ARROW_WITH_BROTLI
/* #undef ARROW_WITH_BZ2 */
#define ARROW_WITH_LZ4
/* #undef ARROW_WITH_MUSL */
/* #undef ARROW_WITH_OPENTELEMETRY */
#define ARROW_WITH_RE2
#define ARROW_WITH_SNAPPY
/* #undef ARROW_WITH_UTF8PROC */
#define ARROW_WITH_ZLIB
#define ARROW_WITH_ZSTD
#define PARQUET_REQUIRE_ENCRYPTION
]=] @ONLY)

# Keep ARROW_CXX_COMPILER_FLAGS deterministic and empty so host paths never
# enter libarrow.a or perturb ccache across worktrees.
file(CONFIGURE OUTPUT "${_arrow_gen_dir}/src/arrow/util/config_internal.h" CONTENT [=[
#pragma once

#define ARROW_CXX_COMPILER_FLAGS ""

#define ARROW_GIT_ID "apache-arrow-24.0.0"
#define ARROW_GIT_DESCRIPTION "apache-arrow-24.0.0"
]=] @ONLY)

file(CONFIGURE OUTPUT "${_arrow_gen_dir}/src/parquet/parquet_version.h" CONTENT [=[
#ifndef PARQUET_VERSION_H
#define PARQUET_VERSION_H

#define PARQUET_VERSION_MAJOR 24
#define PARQUET_VERSION_MINOR 0
#define PARQUET_VERSION_PATCH 0

#define PARQUET_SO_VERSION "2400"
#define PARQUET_FULL_SO_VERSION "2400.0.0"

#define CREATED_BY_VERSION "parquet-cpp-arrow version 24.0.0"

#endif  // PARQUET_VERSION_H
]=] @ONLY)

# --- Generated Flight & FlightSQL Protobuf / gRPC sources --------------------
set(_arrow_proto_inc_args "-I${_arrow_format_dir}")
if (DEFINED TP_PROTOBUF_DIR AND IS_DIRECTORY "${TP_PROTOBUF_DIR}/src")
    list(APPEND _arrow_proto_inc_args "-I${TP_PROTOBUF_DIR}/src")
else()
    list(APPEND _arrow_proto_inc_args "-I${TP_INCLUDE_DIR}")
endif()

set(_flight_proto "${_arrow_format_dir}/Flight.proto")
set(_flight_out_dir "${_arrow_gen_dir}/src/arrow/flight")
set(_flight_pb_cc "${_flight_out_dir}/Flight.pb.cc")
set(_flight_pb_h "${_flight_out_dir}/Flight.pb.h")
set(_flight_grpc_cc "${_flight_out_dir}/Flight.grpc.pb.cc")
set(_flight_grpc_h "${_flight_out_dir}/Flight.grpc.pb.h")

add_custom_command(
    OUTPUT "${_flight_pb_cc}" "${_flight_pb_h}" "${_flight_grpc_cc}" "${_flight_grpc_h}"
    COMMAND "$<TARGET_FILE:tp_protoc>"
            ${_arrow_proto_inc_args}
            "--cpp_out=${_flight_out_dir}"
            "--grpc_out=${_flight_out_dir}"
            "--plugin=protoc-gen-grpc=$<TARGET_FILE:tp_grpc_cpp_plugin>"
            "${_flight_proto}"
    DEPENDS "${_flight_proto}" tp_protoc tp_grpc_cpp_plugin
    COMMENT "[arrow] Generating Flight.pb.{cc,h} and Flight.grpc.pb.{cc,h}"
    VERBATIM)
add_custom_target(arrow_flight_proto_gen
    DEPENDS "${_flight_pb_cc}" "${_flight_pb_h}" "${_flight_grpc_cc}" "${_flight_grpc_h}")

set(_flight_sql_proto "${_arrow_format_dir}/FlightSql.proto")
set(_flight_sql_out_dir "${_arrow_gen_dir}/src/arrow/flight/sql")
set(_flight_sql_pb_cc "${_flight_sql_out_dir}/FlightSql.pb.cc")
set(_flight_sql_pb_h "${_flight_sql_out_dir}/FlightSql.pb.h")

add_custom_command(
    OUTPUT "${_flight_sql_pb_cc}" "${_flight_sql_pb_h}"
    COMMAND "$<TARGET_FILE:tp_protoc>"
            ${_arrow_proto_inc_args}
            "--cpp_out=dllexport_decl=ARROW_FLIGHT_SQL_EXPORT:${_flight_sql_out_dir}"
            "${_flight_sql_proto}"
    DEPENDS "${_flight_sql_proto}" tp_protoc
    COMMENT "[arrow] Generating FlightSql.pb.{cc,h}"
    VERBATIM)
add_custom_target(arrow_flight_sql_proto_gen
    DEPENDS "${_flight_sql_pb_cc}" "${_flight_sql_pb_h}")

# --- Source lists & targets --------------------------------------------------
include("${CMAKE_CURRENT_SOURCE_DIR}/sources.cmake")

set(_arrow_common_defs "")
if (ARCH_AMD64)
    list(APPEND _arrow_common_defs
        ARROW_HAVE_SSE4_2
        ARROW_HAVE_RUNTIME_SSE4_2
        ARROW_HAVE_RUNTIME_AVX2
        ARROW_HAVE_RUNTIME_BMI2
        ARROW_HAVE_RUNTIME_AVX512)
elseif (ARCH_AARCH64)
    list(APPEND _arrow_common_defs ARROW_HAVE_NEON)
endif()

add_library(arrow_static STATIC ${_arrow_core_srcs})
add_library(arrow_compute_static STATIC ${_arrow_compute_srcs})
add_library(arrow_acero_static STATIC ${_arrow_acero_srcs})
add_library(arrow_dataset_static STATIC ${_arrow_dataset_srcs})
# Flight.grpc.pb.cc is #included directly by transport/grpc/protocol_grpc_internal.cc.
add_library(arrow_flight_static STATIC "${_flight_pb_cc}" ${_arrow_flight_srcs})
add_dependencies(arrow_flight_static arrow_flight_proto_gen)
# FlightSql.pb.cc is #included directly by sql/protocol_internal.cc.
add_library(arrow_flight_sql_static STATIC ${_arrow_flight_sql_srcs})
add_dependencies(arrow_flight_sql_proto_gen arrow_flight_proto_gen)
add_dependencies(arrow_flight_sql_static arrow_flight_sql_proto_gen)
add_library(parquet_static STATIC ${_parquet_srcs})

foreach (_arrow_tgt
        arrow_static
        arrow_compute_static
        arrow_acero_static
        arrow_dataset_static
        arrow_flight_static
        arrow_flight_sql_static
        parquet_static)
    set_target_properties(${_arrow_tgt} PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF)
    target_include_directories(${_arrow_tgt} BEFORE PRIVATE
        "${_arrow_gen_dir}/src"
        "${_arrow_cpp_dir}/src"
        "${_arrow_cpp_dir}/src/generated")
    target_include_directories(${_arrow_tgt} SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
    if (_arrow_common_defs)
        target_compile_definitions(${_arrow_tgt} PRIVATE ${_arrow_common_defs})
    endif()
    if (OS_MACOSX)
        target_compile_options(${_arrow_tgt} PRIVATE $<$<COMPILE_LANGUAGE:CXX>:-fno-aligned-new>)
    endif()
endforeach()

set_target_properties(arrow_static PROPERTIES OUTPUT_NAME arrow)
set_target_properties(arrow_compute_static PROPERTIES OUTPUT_NAME arrow_compute)
set_target_properties(arrow_acero_static PROPERTIES OUTPUT_NAME arrow_acero)
set_target_properties(arrow_dataset_static PROPERTIES OUTPUT_NAME arrow_dataset)
set_target_properties(arrow_flight_static PROPERTIES OUTPUT_NAME arrow_flight)
set_target_properties(arrow_flight_sql_static PROPERTIES OUTPUT_NAME arrow_flight_sql)
set_target_properties(parquet_static PROPERTIES OUTPUT_NAME parquet)

# Arrow 24's pre-generated IPC headers require its vendored FlatBuffers 24
# (Doris stages FlatBuffers 23.5.26 in TP_INCLUDE_DIR), and arrow/io uses its
# vendored hadoop/hdfs.h header.
target_include_directories(arrow_static BEFORE PRIVATE
    "${_arrow_cpp_dir}/thirdparty/flatbuffers/include"
    "${_arrow_cpp_dir}/thirdparty/hadoop/include")
target_compile_definitions(arrow_static PRIVATE
    ARROW_EXPORTING
    ARROW_WITH_BACKTRACE
    URI_STATIC_BUILD)
target_link_libraries(arrow_static
    PUBLIC
        Threads::Threads
        ${CMAKE_DL_LIBS}
        $<$<BOOL:${OS_LINUX}>:rt>
        brotlienc
        brotlidec
        brotlicommon
        lz4
        snappy
        libz
        zstd
        re2
        glog
        gflags
        openssl
        crypto
    PRIVATE
        Boost::headers
        rapidjson
        xsimd)

target_compile_definitions(arrow_compute_static PRIVATE ARROW_COMPUTE_EXPORTING)
target_link_libraries(arrow_compute_static
    PUBLIC arrow_static re2
    PRIVATE Boost::headers xsimd)

target_compile_definitions(arrow_acero_static PRIVATE ARROW_ACERO_EXPORTING)
target_link_libraries(arrow_acero_static
    PUBLIC arrow_compute_static arrow_static)

target_include_directories(arrow_dataset_static BEFORE PRIVATE
    "${_arrow_cpp_dir}/src/parquet")
target_compile_definitions(arrow_dataset_static PRIVATE
    ARROW_DS_EXPORTING
    THRIFT_STATIC_DEFINE)
target_link_libraries(arrow_dataset_static
    PUBLIC arrow_acero_static parquet_static arrow_compute_static arrow_static)

set(_arrow_flight_grpc_defs
    CARES_STATICLIB
    GRPC_ENABLE_ASYNC
    GRPC_NAMESPACE_FOR_TLS_CREDENTIALS_OPTIONS=grpc::experimental
    GRPC_USE_CERTIFICATE_VERIFIER
    GRPC_USE_TLS_CHANNEL_CREDENTIALS_OPTIONS)

target_compile_definitions(arrow_flight_static PRIVATE
    ARROW_FLIGHT_EXPORTING
    ${_arrow_flight_grpc_defs})
target_link_libraries(arrow_flight_static
    PUBLIC arrow_static grpc++ grpc protobuf cares openssl crypto)

target_compile_definitions(arrow_flight_sql_static PRIVATE
    ARROW_FLIGHT_SQL_EXPORTING
    ${_arrow_flight_grpc_defs})
target_link_libraries(arrow_flight_sql_static
    PUBLIC arrow_flight_static)

set(_parquet_thrift_major 0)
set(_parquet_thrift_minor 24)
if (DEFINED TP_THRIFT_NAME AND TP_THRIFT_NAME MATCHES "thrift-([0-9]+)\\.([0-9]+)")
    set(_parquet_thrift_major "${CMAKE_MATCH_1}")
    set(_parquet_thrift_minor "${CMAKE_MATCH_2}")
endif()

target_compile_definitions(parquet_static PRIVATE
    PARQUET_EXPORTING
    THRIFT_STATIC_DEFINE
    HAVE_INTTYPES_H
    HAVE_NETDB_H
    HAVE_NETINET_IN_H
    PARQUET_THRIFT_VERSION_MAJOR=${_parquet_thrift_major}
    PARQUET_THRIFT_VERSION_MINOR=${_parquet_thrift_minor})
target_link_libraries(parquet_static
    PUBLIC arrow_static thrift openssl crypto
    PRIVATE rapidjson xsimd)
if (TARGET lzo2)
    target_link_libraries(parquet_static PUBLIC lzo2)
endif()

# Doris target names (be/cmake/thirdparty.cmake) and upstream CMake aliases.
tp_alias(arrow arrow_static)
tp_alias(arrow_compute arrow_compute_static)
tp_alias(arrow_flight arrow_flight_static)
tp_alias(arrow_flight_sql arrow_flight_sql_static)
tp_alias(arrow_dataset arrow_dataset_static)
tp_alias(arrow_acero arrow_acero_static)
tp_alias(parquet parquet_static)

tp_alias(Arrow::arrow_static arrow_static)
tp_alias(ArrowCompute::arrow_compute_static arrow_compute_static)
tp_alias(ArrowFlight::arrow_flight_static arrow_flight_static)
tp_alias(ArrowFlightSql::arrow_flight_sql_static arrow_flight_sql_static)
tp_alias(ArrowDataset::arrow_dataset_static arrow_dataset_static)
tp_alias(ArrowAcero::arrow_acero_static arrow_acero_static)
tp_alias(Parquet::parquet_static parquet_static)

# --- Stage public headers matching golden thirdparty/installed/include --------
# Mirrors ARROW_INSTALL_ALL_HEADERS() across every enabled module directory:
# stage *.h and *.hpp whose basenames do not contain "internal".
set(_arrow_public_hdr_dirs
    arrow
    arrow/acero
    arrow/array
    arrow/c
    arrow/compute
    arrow/compute/row
    arrow/dataset
    arrow/extension
    arrow/filesystem
    arrow/flight
    arrow/flight/sql
    arrow/io
    arrow/ipc
    arrow/json
    arrow/tensor
    arrow/testing
    arrow/util
    arrow/vendored
    arrow/vendored/datetime
    arrow/vendored/double-conversion
    arrow/vendored/pcg
    arrow/vendored/portable-snippets
    arrow/vendored/safeint
    arrow/vendored/xxhash
    parquet
    parquet/api
    parquet/arrow
    parquet/encryption
    parquet/geospatial)

foreach (_arrow_rel_dir IN LISTS _arrow_public_hdr_dirs)
    file(GLOB _arrow_dir_hdrs
        "${_arrow_cpp_dir}/src/${_arrow_rel_dir}/*.h"
        "${_arrow_cpp_dir}/src/${_arrow_rel_dir}/*.hpp")
    set(_arrow_pub_hdrs "")
    foreach (_arrow_hdr IN LISTS _arrow_dir_hdrs)
        get_filename_component(_arrow_hdr_name "${_arrow_hdr}" NAME)
        if (NOT _arrow_hdr_name MATCHES "internal")
            list(APPEND _arrow_pub_hdrs "${_arrow_hdr}")
        endif()
    endforeach()
    if (_arrow_pub_hdrs)
        tp_stage_files("${_arrow_rel_dir}" ${_arrow_pub_hdrs})
    endif()
endforeach()

tp_stage_files(arrow/util "${_arrow_gen_dir}/src/arrow/util/config.h")
tp_stage_files(parquet "${_arrow_gen_dir}/src/parquet/parquet_version.h")

# Doris's native Parquet reader includes these two internal module decryptor
# headers directly (matching build_arrow() in build-thirdparty.sh).
tp_stage_files(parquet/encryption
    "${_arrow_cpp_dir}/src/parquet/encryption/encryption_internal.h"
    "${_arrow_cpp_dir}/src/parquet/encryption/internal_file_decryptor.h")
