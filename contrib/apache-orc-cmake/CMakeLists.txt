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

# ClickHouse-style build wrapper for contrib/apache-orc (1.9.0-SNAPSHOT).
# Builds the `orc` static library directly against Doris's in-graph targets
# without running upstream ThirdpartyToolchain.cmake, ExternalProject, or
# CHECK_CXX_SOURCE_COMPILES / CHECK_CXX_SOURCE_RUNS probes.

find_package(Threads REQUIRED)

set(ORC_SOURCE_DIR "${CONTRIB_PATH}/apache-orc")
set(ORC_BINARY_DIR "${CMAKE_CURRENT_BINARY_DIR}")

file(MAKE_DIRECTORY
    "${ORC_BINARY_DIR}/c++/include/orc"
    "${ORC_BINARY_DIR}/c++/src")

set(ORC_VERSION "1.9.0-SNAPSHOT")
set(ORC_CXX_HAS_CSTDINT 1)
configure_file(
    "${ORC_SOURCE_DIR}/c++/include/orc/orc-config.hh.in"
    "${ORC_BINARY_DIR}/c++/include/orc/orc-config.hh"
    @ONLY)

set(HAS_PREAD 1)
set(HAS_STRPTIME 1)
set(HAS_DIAGNOSTIC_PUSH 1)
set(HAS_DOUBLE_TO_STRING 1)
set(HAS_INT64_TO_STRING 1)
set(HAS_PRE_1970 1)
set(HAS_POST_2038 1)
set(HAS_STD_ISNAN 1)
set(HAS_BUILTIN_OVERFLOW_CHECK 1)
set(NEEDS_Z_PREFIX 0)
configure_file(
    "${ORC_SOURCE_DIR}/c++/src/Adaptor.hh.in"
    "${ORC_BINARY_DIR}/c++/src/Adaptor.hh")

set(_orc_proto_h "${ORC_BINARY_DIR}/c++/src/orc_proto.pb.h")
set(_orc_proto_cc "${ORC_BINARY_DIR}/c++/src/orc_proto.pb.cc")

add_custom_command(
    OUTPUT "${_orc_proto_h}" "${_orc_proto_cc}"
    COMMAND "$<TARGET_FILE:tp_protoc>"
            "-I${ORC_SOURCE_DIR}/proto"
            "--cpp_out=${ORC_BINARY_DIR}/c++/src"
            "${ORC_SOURCE_DIR}/proto/orc_proto.proto"
    DEPENDS "${ORC_SOURCE_DIR}/proto/orc_proto.proto" tp_protoc
    COMMENT "[orc] Generating orc_proto.pb.{h,cc}"
    VERBATIM)
add_custom_target(orc_proto_headers DEPENDS "${_orc_proto_h}" "${_orc_proto_cc}")

# wrap/orc-proto-wrapper.cc #includes orc_proto.pb.cc directly.
set(ORC_SOURCES
    "${ORC_SOURCE_DIR}/c++/src/io/InputStream.cc"
    "${ORC_SOURCE_DIR}/c++/src/io/OutputStream.cc"
    "${ORC_SOURCE_DIR}/c++/src/sargs/ExpressionTree.cc"
    "${ORC_SOURCE_DIR}/c++/src/sargs/Literal.cc"
    "${ORC_SOURCE_DIR}/c++/src/sargs/PredicateLeaf.cc"
    "${ORC_SOURCE_DIR}/c++/src/sargs/SargsApplier.cc"
    "${ORC_SOURCE_DIR}/c++/src/sargs/SearchArgument.cc"
    "${ORC_SOURCE_DIR}/c++/src/sargs/TruthValue.cc"
    "${ORC_SOURCE_DIR}/c++/src/wrap/orc-proto-wrapper.cc"
    "${ORC_SOURCE_DIR}/c++/src/Adaptor.cc"
    "${ORC_SOURCE_DIR}/c++/src/BlockBuffer.cc"
    "${ORC_SOURCE_DIR}/c++/src/BloomFilter.cc"
    "${ORC_SOURCE_DIR}/c++/src/ByteRLE.cc"
    "${ORC_SOURCE_DIR}/c++/src/ColumnPrinter.cc"
    "${ORC_SOURCE_DIR}/c++/src/ColumnReader.cc"
    "${ORC_SOURCE_DIR}/c++/src/ColumnWriter.cc"
    "${ORC_SOURCE_DIR}/c++/src/Common.cc"
    "${ORC_SOURCE_DIR}/c++/src/Compression.cc"
    "${ORC_SOURCE_DIR}/c++/src/Exceptions.cc"
    "${ORC_SOURCE_DIR}/c++/src/Int128.cc"
    "${ORC_SOURCE_DIR}/c++/src/LzoDecompressor.cc"
    "${ORC_SOURCE_DIR}/c++/src/MemoryPool.cc"
    "${ORC_SOURCE_DIR}/c++/src/Murmur3.cc"
    "${ORC_SOURCE_DIR}/c++/src/OrcFile.cc"
    "${ORC_SOURCE_DIR}/c++/src/Reader.cc"
    "${ORC_SOURCE_DIR}/c++/src/RLEv1.cc"
    "${ORC_SOURCE_DIR}/c++/src/RLEV2Util.cc"
    "${ORC_SOURCE_DIR}/c++/src/RleDecoderV2.cc"
    "${ORC_SOURCE_DIR}/c++/src/RleEncoderV2.cc"
    "${ORC_SOURCE_DIR}/c++/src/RLE.cc"
    "${ORC_SOURCE_DIR}/c++/src/SchemaEvolution.cc"
    "${ORC_SOURCE_DIR}/c++/src/Statistics.cc"
    "${ORC_SOURCE_DIR}/c++/src/StripeStream.cc"
    "${ORC_SOURCE_DIR}/c++/src/Timezone.cc"
    "${ORC_SOURCE_DIR}/c++/src/TypeImpl.cc"
    "${ORC_SOURCE_DIR}/c++/src/Vector.cc"
    "${ORC_SOURCE_DIR}/c++/src/Writer.cc")

add_library(orc STATIC ${ORC_SOURCES})
add_dependencies(orc orc_proto_headers)
set_target_properties(orc PROPERTIES
    POSITION_INDEPENDENT_CODE ON
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON)
target_compile_definitions(orc PRIVATE ENABLE_METRICS=0)
target_compile_options(orc PRIVATE -fno-omit-frame-pointer -Wno-implicit-fallthrough -w)
target_include_directories(orc BEFORE PRIVATE
    "${ORC_SOURCE_DIR}/c++/src"
    "${ORC_BINARY_DIR}/c++/src")
target_include_directories(orc SYSTEM PUBLIC
    "$<BUILD_INTERFACE:${ORC_SOURCE_DIR}/c++/include>"
    "$<BUILD_INTERFACE:${ORC_BINARY_DIR}/c++/include>")
target_link_libraries(orc PUBLIC
    Threads::Threads
    protobuf
    libz
    deflate
    snappy
    lz4
    zstd)
