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

# Apache Avro C++ 1.12.1 (OCF and binary decoder for native Avro reads).
# Matches thirdparty/patches/avro-cpp-CMakeLists.txt + be/cmake/thirdparty.cmake.
# fmt 7.1.3 header compatibility is applied at download time via
# thirdparty/patches/source-build/avro-src-1.12.1/01-fmt7-compat.patch.
#
# Targets: avrocpp_s (libavrocpp_s.a), alias: avro.
# Headers: <avro/*.hh> <avro/buffer/*.hh> <avro/buffer/detail/*.hh>

tp_require_source(AVRO)
set(_avro_cpp_dir "${TP_AVRO_DIR}/lang/c++")

set(_avro_srcs
    "${_avro_cpp_dir}/impl/BinaryDecoder.cc"
    "${_avro_cpp_dir}/impl/BinaryEncoder.cc"
    "${_avro_cpp_dir}/impl/Compiler.cc"
    "${_avro_cpp_dir}/impl/CustomAttributes.cc"
    "${_avro_cpp_dir}/impl/DataFile.cc"
    "${_avro_cpp_dir}/impl/FileStream.cc"
    "${_avro_cpp_dir}/impl/Generic.cc"
    "${_avro_cpp_dir}/impl/GenericDatum.cc"
    "${_avro_cpp_dir}/impl/LogicalType.cc"
    "${_avro_cpp_dir}/impl/Node.cc"
    "${_avro_cpp_dir}/impl/NodeImpl.cc"
    "${_avro_cpp_dir}/impl/Resolver.cc"
    "${_avro_cpp_dir}/impl/ResolverSchema.cc"
    "${_avro_cpp_dir}/impl/Schema.cc"
    "${_avro_cpp_dir}/impl/Stream.cc"
    "${_avro_cpp_dir}/impl/Types.cc"
    "${_avro_cpp_dir}/impl/ValidSchema.cc"
    "${_avro_cpp_dir}/impl/Validator.cc"
    "${_avro_cpp_dir}/impl/Zigzag.cc"
    "${_avro_cpp_dir}/impl/json/JsonDom.cc"
    "${_avro_cpp_dir}/impl/json/JsonIO.cc"
    "${_avro_cpp_dir}/impl/parsing/JsonCodec.cc"
    "${_avro_cpp_dir}/impl/parsing/ResolvingDecoder.cc"
    "${_avro_cpp_dir}/impl/parsing/Symbol.cc"
    "${_avro_cpp_dir}/impl/parsing/ValidatingCodec.cc")

add_library(avrocpp_s STATIC ${_avro_srcs})
target_include_directories(avrocpp_s BEFORE PRIVATE
    "${_avro_cpp_dir}/include/avro"
    "${_avro_cpp_dir}/include"
    "${_avro_cpp_dir}/impl")
target_compile_definitions(avrocpp_s
    PRIVATE
        AVRO_SOURCE
        FMT_HEADER_ONLY
    PUBLIC
        SNAPPY_CODEC_AVAILABLE
        ZSTD_CODEC_AVAILABLE)
target_link_libraries(avrocpp_s
    PUBLIC
        snappy
        zstd
        libz
    PRIVATE
        fmt
        Boost::headers)

tp_stage_tree("${_avro_cpp_dir}/include/avro" avro)
tp_alias(avro avrocpp_s)
