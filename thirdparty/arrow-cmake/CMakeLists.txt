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

# Apache Arrow 24.0.0 + Parquet (in-graph static source build, zero ExternalProject).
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
set(_arrow_cpp_dir "${TP_ARROW_DIR}/cpp")
set(_arrow_bin_dir "${CMAKE_CURRENT_BINARY_DIR}/arrow-build")

# DefineOptions.cmake defaults ARROW_DEFINE_OPTIONS to OFF when Arrow is added
# via add_subdirectory(), which would leave ARROW_ENABLE_THREADING,
# ARROW_SIMD_LEVEL, ARROW_RUNTIME_SIMD_LEVEL, etc. undefined.
set(ARROW_DEFINE_OPTIONS ON)

# Force every dependency through SYSTEM -> our in-graph targets and shims, so
# Arrow's ThirdpartyToolchain.cmake never invokes ExternalProject or FetchContent.
set(ARROW_DEPENDENCY_SOURCE "SYSTEM")
set(ARROW_DEPENDENCY_USE_SHARED OFF)

set(absl_SOURCE "SYSTEM")
set(Boost_SOURCE "SYSTEM")
set(Brotli_SOURCE "SYSTEM")
set(c-ares_SOURCE "SYSTEM")
set(gflags_SOURCE "SYSTEM")
set(glog_SOURCE "SYSTEM")
set(GLOG_SOURCE "SYSTEM")
set(gRPC_SOURCE "SYSTEM")
set(lz4_SOURCE "SYSTEM")
set(Lz4_SOURCE "SYSTEM")
set(OpenSSL_SOURCE "SYSTEM")
set(Protobuf_SOURCE "SYSTEM")
set(RapidJSON_SOURCE "SYSTEM")
set(re2_SOURCE "SYSTEM")
set(Snappy_SOURCE "SYSTEM")
set(Thrift_SOURCE "SYSTEM")
set(xsimd_SOURCE "SYSTEM")
set(ZLIB_SOURCE "SYSTEM")
set(zstd_SOURCE "SYSTEM")

# Arrow's FindBrotliAlt.cmake does not delegate to find_package(Brotli) and
# otherwise searches disk for prebuilt archives; short-circuit it when our
# in-graph Brotli::* targets are already present.
if (TARGET Brotli::brotlicommon AND TARGET Brotli::brotlidec AND TARGET Brotli::brotlienc)
    set(BrotliAlt_FOUND TRUE)
endif()

# Arrow's FindProtobufAlt.cmake tries lowercase find_package(protobuf CONFIG)
# before find_package(Protobuf); disable the lowercase config lookup so a host
# protobuf-config.cmake can never shadow thirdparty/cmake/shims/FindProtobuf.cmake.
set(CMAKE_DISABLE_FIND_PACKAGE_protobuf TRUE)

# Prevent FindOpenSSLAlt.cmake on macOS from shelling out to brew --prefix.
set(OPENSSL_ROOT_DIR "${THIRDPARTY_DIR}")

# Avoid spawning git at configure time in DefineOptions.cmake.
set(ARROW_GIT_ID "apache-arrow-24.0.0")
set(ARROW_GIT_DESCRIPTION "apache-arrow-24.0.0")

# Feature set matching build_arrow() in build-thirdparty.sh, except ARROW_ORC=OFF
# (Doris uses contrib/apache-orc directly and has zero arrow/adapters/orc users).
set(ARROW_ORC OFF)
set(ARROW_PARQUET ON)
# Required so Parquet links real OpenSSL AES encryption instead of throwing stubs.
set(PARQUET_REQUIRE_ENCRYPTION ON)
set(PARQUET_BUILD_EXECUTABLES OFF)
set(PARQUET_BUILD_EXAMPLES OFF)
set(ARROW_IPC ON)
set(ARROW_JSON ON)
set(ARROW_COMPUTE ON)
set(ARROW_FILESYSTEM ON)
set(ARROW_DATASET ON)
set(ARROW_ACERO ON)
set(ARROW_FLIGHT ON)
set(ARROW_FLIGHT_SQL ON)
set(ARROW_FLIGHT_SQL_ODBC OFF)
set(ARROW_CSV OFF)
set(ARROW_SUBSTRAIT OFF)
set(ARROW_GANDIVA OFF)
set(ARROW_S3 OFF)
set(ARROW_GCS OFF)
set(ARROW_AZURE OFF)
set(ARROW_HDFS OFF)
set(ARROW_CUDA OFF)
set(ARROW_WITH_OPENTELEMETRY OFF)

set(ARROW_WITH_BROTLI ON)
set(ARROW_WITH_LZ4 ON)
set(ARROW_WITH_SNAPPY ON)
set(ARROW_WITH_ZLIB ON)
set(ARROW_WITH_ZSTD ON)
set(ARROW_WITH_RE2 ON)
set(ARROW_USE_GLOG ON)
set(ARROW_WITH_BZ2 OFF)
set(ARROW_WITH_UTF8PROC OFF)
set(ARROW_JEMALLOC OFF)
set(ARROW_MIMALLOC OFF)

set(ARROW_BUILD_SHARED OFF)
set(ARROW_BUILD_STATIC ON)
set(ARROW_BUILD_TESTS OFF)
set(ARROW_TESTING OFF)
set(ARROW_BUILD_BENCHMARKS OFF)
set(ARROW_BUILD_EXAMPLES OFF)
set(ARROW_BUILD_UTILITIES OFF)
set(ARROW_BUILD_INTEGRATION OFF)
set(ARROW_BUILD_CONFIG_SUMMARY_JSON OFF)

set(ARROW_BOOST_USE_SHARED OFF)
set(ARROW_GFLAGS_USE_SHARED OFF)
set(ARROW_OPENSSL_USE_SHARED OFF)
set(ARROW_PROTOBUF_USE_SHARED OFF)
set(ARROW_THRIFT_USE_SHARED OFF)
set(ARROW_GRPC_USE_SHARED OFF)
set(ARROW_LZ4_USE_SHARED OFF)
set(ARROW_ZSTD_USE_SHARED OFF)
set(ARROW_BROTLI_USE_SHARED OFF)
set(ARROW_BZ2_USE_SHARED OFF)
set(ARROW_SNAPPY_USE_SHARED OFF)

# Keep thirdparty/CMakeLists.txt and build_mode.cmake in sole control of
# ccache, warning suppression, optimization levels, and sanitizer flags.
set(ARROW_USE_CCACHE OFF)
set(ARROW_USE_SCCACHE OFF)
set(ARROW_USE_ASAN OFF)
set(ARROW_USE_TSAN OFF)
set(ARROW_USE_UBSAN OFF)
set(ARROW_GGDB_DEBUG OFF)
set(BUILD_WARNING_LEVEL "PRODUCTION")
set(ARROW_CXXFLAGS "-w")

if (CMAKE_BUILD_TYPE STREQUAL "DEBUG")
    # SetupCxxFlags.cmake appends -O0 to empty CMAKE_<LANG>_FLAGS_DEBUG; restore
    # the optimization flag chosen by build_mode.cmake (TP_MODE_OPT_FLAGS).
    if (TP_MODE_OPT_FLAGS MATCHES "(-O[0-3sgz])")
        set(ARROW_C_FLAGS_DEBUG "${CMAKE_MATCH_1}")
        set(ARROW_CXX_FLAGS_DEBUG "${CMAKE_MATCH_1}")
    endif()
endif()

tp_add_subdirectory("${_arrow_cpp_dir}" arrow-build)

# Clean up non-prefixed option variables from the shared thirdparty scope so
# later wrappers (aws_sdk, google_cloud_cpp, ...) do not see them.
foreach (_arrow_tmp_var
        ARROW_DEPENDENCY_SOURCE
        absl_SOURCE Boost_SOURCE Brotli_SOURCE c-ares_SOURCE gflags_SOURCE
        glog_SOURCE GLOG_SOURCE gRPC_SOURCE lz4_SOURCE Lz4_SOURCE OpenSSL_SOURCE
        Protobuf_SOURCE RapidJSON_SOURCE re2_SOURCE Snappy_SOURCE Thrift_SOURCE
        xsimd_SOURCE ZLIB_SOURCE zstd_SOURCE
        BrotliAlt_FOUND
        CMAKE_DISABLE_FIND_PACKAGE_protobuf
        OPENSSL_ROOT_DIR
        BUILD_WARNING_LEVEL
        ARROW_CXXFLAGS
        ARROW_C_FLAGS_DEBUG
        ARROW_CXX_FLAGS_DEBUG)
    unset(${_arrow_tmp_var})
endforeach()
unset(_arrow_tmp_var)

# Arrow 24's pre-generated IPC headers require its vendored FlatBuffers 24,
# whereas Doris stages FlatBuffers 23.5.26 in TP_INCLUDE_DIR. Place Arrow's
# vendored FlatBuffers include path before the directory-level -isystem TP_INCLUDE_DIR.
if (TARGET arrow_ipc)
    target_include_directories(arrow_ipc BEFORE PRIVATE
        "${_arrow_cpp_dir}/thirdparty/flatbuffers/include")
endif()

# Express transitive static link dependencies on parquet_static (OpenSSL for
# PARQUET_REQUIRE_ENCRYPTION and lzo2 for Doris's LZO page reader patch).
if (TARGET lzo2)
    target_link_libraries(parquet_static PUBLIC lzo2)
endif()
target_link_libraries(parquet_static PUBLIC openssl crypto)

foreach (_arrow_static_tgt
        arrow_static
        arrow_compute_static
        arrow_flight_static
        arrow_flight_sql_static
        arrow_dataset_static
        arrow_acero_static
        parquet_static)
    target_include_directories(${_arrow_static_tgt} SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
endforeach()
unset(_arrow_static_tgt)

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

# Generated public headers produced at configure time by Arrow/Parquet.
tp_stage_files(arrow/util "${_arrow_bin_dir}/src/arrow/util/config.h")
tp_stage_files(parquet "${_arrow_bin_dir}/src/parquet/parquet_version.h")

# Doris's native Parquet reader includes these two internal module decryptor
# headers directly (matching build_arrow() in build-thirdparty.sh).
tp_stage_files(parquet/encryption
    "${_arrow_cpp_dir}/src/parquet/encryption/encryption_internal.h"
    "${_arrow_cpp_dir}/src/parquet/encryption/internal_file_decryptor.h")

unset(_arrow_cpp_dir)
unset(_arrow_bin_dir)
unset(_arrow_public_hdr_dirs)
unset(_arrow_rel_dir)
unset(_arrow_dir_hdrs)
unset(_arrow_pub_hdrs)
unset(_arrow_hdr)
unset(_arrow_hdr_name)
