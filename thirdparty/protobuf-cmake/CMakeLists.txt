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

# protobuf-21.11.
# Targets:
#   protobuf      (aliases: libprotobuf, protobuf::libprotobuf)
#   protoc_lib    (aliases: libprotoc, protobuf::libprotoc)  -- for ORC toolchain checks
#   protobuf_lite (aliases: libprotobuf-lite, protobuf::libprotobuf-lite)
# Headers: <google/protobuf/...> including well-known .proto files.

tp_require_source(PROTOBUF)
find_package(Threads REQUIRED)

set(_protobuf_dir "${TP_PROTOBUF_DIR}")
set(_protobuf_pb_dir "${_protobuf_dir}/src/google/protobuf")

set(_protobuf_lite_srcs
    "${_protobuf_pb_dir}/any_lite.cc"
    "${_protobuf_pb_dir}/arena.cc"
    "${_protobuf_pb_dir}/arenastring.cc"
    "${_protobuf_pb_dir}/arenaz_sampler.cc"
    "${_protobuf_pb_dir}/extension_set.cc"
    "${_protobuf_pb_dir}/generated_enum_util.cc"
    "${_protobuf_pb_dir}/generated_message_tctable_lite.cc"
    "${_protobuf_pb_dir}/generated_message_util.cc"
    "${_protobuf_pb_dir}/implicit_weak_message.cc"
    "${_protobuf_pb_dir}/inlined_string_field.cc"
    "${_protobuf_pb_dir}/io/coded_stream.cc"
    "${_protobuf_pb_dir}/io/io_win32.cc"
    "${_protobuf_pb_dir}/io/strtod.cc"
    "${_protobuf_pb_dir}/io/zero_copy_stream.cc"
    "${_protobuf_pb_dir}/io/zero_copy_stream_impl.cc"
    "${_protobuf_pb_dir}/io/zero_copy_stream_impl_lite.cc"
    "${_protobuf_pb_dir}/map.cc"
    "${_protobuf_pb_dir}/message_lite.cc"
    "${_protobuf_pb_dir}/parse_context.cc"
    "${_protobuf_pb_dir}/repeated_field.cc"
    "${_protobuf_pb_dir}/repeated_ptr_field.cc"
    "${_protobuf_pb_dir}/stubs/bytestream.cc"
    "${_protobuf_pb_dir}/stubs/common.cc"
    "${_protobuf_pb_dir}/stubs/int128.cc"
    "${_protobuf_pb_dir}/stubs/status.cc"
    "${_protobuf_pb_dir}/stubs/statusor.cc"
    "${_protobuf_pb_dir}/stubs/stringpiece.cc"
    "${_protobuf_pb_dir}/stubs/stringprintf.cc"
    "${_protobuf_pb_dir}/stubs/structurally_valid.cc"
    "${_protobuf_pb_dir}/stubs/strutil.cc"
    "${_protobuf_pb_dir}/stubs/time.cc"
    "${_protobuf_pb_dir}/wire_format_lite.cc")

set(_protobuf_full_srcs
    "${_protobuf_pb_dir}/any.cc"
    "${_protobuf_pb_dir}/any.pb.cc"
    "${_protobuf_pb_dir}/api.pb.cc"
    "${_protobuf_pb_dir}/compiler/importer.cc"
    "${_protobuf_pb_dir}/compiler/parser.cc"
    "${_protobuf_pb_dir}/descriptor.cc"
    "${_protobuf_pb_dir}/descriptor.pb.cc"
    "${_protobuf_pb_dir}/descriptor_database.cc"
    "${_protobuf_pb_dir}/duration.pb.cc"
    "${_protobuf_pb_dir}/dynamic_message.cc"
    "${_protobuf_pb_dir}/empty.pb.cc"
    "${_protobuf_pb_dir}/extension_set_heavy.cc"
    "${_protobuf_pb_dir}/field_mask.pb.cc"
    "${_protobuf_pb_dir}/generated_message_bases.cc"
    "${_protobuf_pb_dir}/generated_message_reflection.cc"
    "${_protobuf_pb_dir}/generated_message_tctable_full.cc"
    "${_protobuf_pb_dir}/io/gzip_stream.cc"
    "${_protobuf_pb_dir}/io/printer.cc"
    "${_protobuf_pb_dir}/io/tokenizer.cc"
    "${_protobuf_pb_dir}/map_field.cc"
    "${_protobuf_pb_dir}/message.cc"
    "${_protobuf_pb_dir}/reflection_ops.cc"
    "${_protobuf_pb_dir}/service.cc"
    "${_protobuf_pb_dir}/source_context.pb.cc"
    "${_protobuf_pb_dir}/struct.pb.cc"
    "${_protobuf_pb_dir}/stubs/substitute.cc"
    "${_protobuf_pb_dir}/text_format.cc"
    "${_protobuf_pb_dir}/timestamp.pb.cc"
    "${_protobuf_pb_dir}/type.pb.cc"
    "${_protobuf_pb_dir}/unknown_field_set.cc"
    "${_protobuf_pb_dir}/util/delimited_message_util.cc"
    "${_protobuf_pb_dir}/util/field_comparator.cc"
    "${_protobuf_pb_dir}/util/field_mask_util.cc"
    "${_protobuf_pb_dir}/util/internal/datapiece.cc"
    "${_protobuf_pb_dir}/util/internal/default_value_objectwriter.cc"
    "${_protobuf_pb_dir}/util/internal/error_listener.cc"
    "${_protobuf_pb_dir}/util/internal/field_mask_utility.cc"
    "${_protobuf_pb_dir}/util/internal/json_escaping.cc"
    "${_protobuf_pb_dir}/util/internal/json_objectwriter.cc"
    "${_protobuf_pb_dir}/util/internal/json_stream_parser.cc"
    "${_protobuf_pb_dir}/util/internal/object_writer.cc"
    "${_protobuf_pb_dir}/util/internal/proto_writer.cc"
    "${_protobuf_pb_dir}/util/internal/protostream_objectsource.cc"
    "${_protobuf_pb_dir}/util/internal/protostream_objectwriter.cc"
    "${_protobuf_pb_dir}/util/internal/type_info.cc"
    "${_protobuf_pb_dir}/util/internal/utility.cc"
    "${_protobuf_pb_dir}/util/json_util.cc"
    "${_protobuf_pb_dir}/util/message_differencer.cc"
    "${_protobuf_pb_dir}/util/time_util.cc"
    "${_protobuf_pb_dir}/util/type_resolver_util.cc"
    "${_protobuf_pb_dir}/wire_format.cc"
    "${_protobuf_pb_dir}/wrappers.pb.cc")

set(_protobuf_protoc_srcs
    "${_protobuf_pb_dir}/compiler/code_generator.cc"
    "${_protobuf_pb_dir}/compiler/command_line_interface.cc"
    "${_protobuf_pb_dir}/compiler/cpp/enum.cc"
    "${_protobuf_pb_dir}/compiler/cpp/enum_field.cc"
    "${_protobuf_pb_dir}/compiler/cpp/extension.cc"
    "${_protobuf_pb_dir}/compiler/cpp/field.cc"
    "${_protobuf_pb_dir}/compiler/cpp/file.cc"
    "${_protobuf_pb_dir}/compiler/cpp/generator.cc"
    "${_protobuf_pb_dir}/compiler/cpp/helpers.cc"
    "${_protobuf_pb_dir}/compiler/cpp/map_field.cc"
    "${_protobuf_pb_dir}/compiler/cpp/message.cc"
    "${_protobuf_pb_dir}/compiler/cpp/message_field.cc"
    "${_protobuf_pb_dir}/compiler/cpp/padding_optimizer.cc"
    "${_protobuf_pb_dir}/compiler/cpp/parse_function_generator.cc"
    "${_protobuf_pb_dir}/compiler/cpp/primitive_field.cc"
    "${_protobuf_pb_dir}/compiler/cpp/service.cc"
    "${_protobuf_pb_dir}/compiler/cpp/string_field.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_doc_comment.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_enum.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_enum_field.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_field_base.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_generator.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_helpers.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_map_field.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_message.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_message_field.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_primitive_field.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_reflection_class.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_repeated_enum_field.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_repeated_message_field.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_repeated_primitive_field.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_source_generator_base.cc"
    "${_protobuf_pb_dir}/compiler/csharp/csharp_wrapper_field.cc"
    "${_protobuf_pb_dir}/compiler/java/context.cc"
    "${_protobuf_pb_dir}/compiler/java/doc_comment.cc"
    "${_protobuf_pb_dir}/compiler/java/enum.cc"
    "${_protobuf_pb_dir}/compiler/java/enum_field.cc"
    "${_protobuf_pb_dir}/compiler/java/enum_field_lite.cc"
    "${_protobuf_pb_dir}/compiler/java/enum_lite.cc"
    "${_protobuf_pb_dir}/compiler/java/extension.cc"
    "${_protobuf_pb_dir}/compiler/java/extension_lite.cc"
    "${_protobuf_pb_dir}/compiler/java/field.cc"
    "${_protobuf_pb_dir}/compiler/java/file.cc"
    "${_protobuf_pb_dir}/compiler/java/generator.cc"
    "${_protobuf_pb_dir}/compiler/java/generator_factory.cc"
    "${_protobuf_pb_dir}/compiler/java/helpers.cc"
    "${_protobuf_pb_dir}/compiler/java/kotlin_generator.cc"
    "${_protobuf_pb_dir}/compiler/java/map_field.cc"
    "${_protobuf_pb_dir}/compiler/java/map_field_lite.cc"
    "${_protobuf_pb_dir}/compiler/java/message.cc"
    "${_protobuf_pb_dir}/compiler/java/message_builder.cc"
    "${_protobuf_pb_dir}/compiler/java/message_builder_lite.cc"
    "${_protobuf_pb_dir}/compiler/java/message_field.cc"
    "${_protobuf_pb_dir}/compiler/java/message_field_lite.cc"
    "${_protobuf_pb_dir}/compiler/java/message_lite.cc"
    "${_protobuf_pb_dir}/compiler/java/name_resolver.cc"
    "${_protobuf_pb_dir}/compiler/java/primitive_field.cc"
    "${_protobuf_pb_dir}/compiler/java/primitive_field_lite.cc"
    "${_protobuf_pb_dir}/compiler/java/service.cc"
    "${_protobuf_pb_dir}/compiler/java/shared_code_generator.cc"
    "${_protobuf_pb_dir}/compiler/java/string_field.cc"
    "${_protobuf_pb_dir}/compiler/java/string_field_lite.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_enum.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_enum_field.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_extension.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_field.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_file.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_generator.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_helpers.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_map_field.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_message.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_message_field.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_oneof.cc"
    "${_protobuf_pb_dir}/compiler/objectivec/objectivec_primitive_field.cc"
    "${_protobuf_pb_dir}/compiler/php/php_generator.cc"
    "${_protobuf_pb_dir}/compiler/plugin.cc"
    "${_protobuf_pb_dir}/compiler/plugin.pb.cc"
    "${_protobuf_pb_dir}/compiler/python/generator.cc"
    "${_protobuf_pb_dir}/compiler/python/helpers.cc"
    "${_protobuf_pb_dir}/compiler/python/pyi_generator.cc"
    "${_protobuf_pb_dir}/compiler/ruby/ruby_generator.cc"
    "${_protobuf_pb_dir}/compiler/subprocess.cc"
    "${_protobuf_pb_dir}/compiler/zip_writer.cc")

add_library(protobuf STATIC ${_protobuf_lite_srcs} ${_protobuf_full_srcs})
set_target_properties(protobuf PROPERTIES OUTPUT_NAME protobuf)
target_include_directories(protobuf BEFORE PRIVATE "${_protobuf_dir}/src")
target_include_directories(protobuf PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(protobuf PRIVATE GOOGLE_PROTOBUF_CMAKE_BUILD HAVE_ZLIB=1)
target_link_libraries(protobuf PUBLIC libz Threads::Threads)
tp_alias(libprotobuf protobuf)
tp_alias(protobuf::libprotobuf protobuf)

add_library(protoc_lib STATIC ${_protobuf_protoc_srcs})
set_target_properties(protoc_lib PROPERTIES OUTPUT_NAME protoc)
target_include_directories(protoc_lib BEFORE PRIVATE "${_protobuf_dir}/src")
target_include_directories(protoc_lib PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(protoc_lib PRIVATE
    GOOGLE_PROTOBUF_CMAKE_BUILD HAVE_ZLIB=1 LIBPROTOC_EXPORTS)
target_link_libraries(protoc_lib PUBLIC protobuf)
tp_alias(libprotoc protoc_lib)
tp_alias(protobuf::libprotoc protoc_lib)

add_library(protobuf_lite STATIC ${_protobuf_lite_srcs})
set_target_properties(protobuf_lite PROPERTIES OUTPUT_NAME protobuf-lite)
target_include_directories(protobuf_lite BEFORE PRIVATE "${_protobuf_dir}/src")
target_include_directories(protobuf_lite PUBLIC "${TP_INCLUDE_DIR}")
target_compile_definitions(protobuf_lite PRIVATE GOOGLE_PROTOBUF_CMAKE_BUILD)
target_link_libraries(protobuf_lite PUBLIC Threads::Threads)
tp_alias(libprotobuf-lite protobuf_lite)
tp_alias(protobuf::libprotobuf-lite protobuf_lite)

add_executable(protoc
    "${TP_CMAKE_DIR}/disable_lsan.c"
    "${_protobuf_pb_dir}/compiler/main.cc")
target_include_directories(protoc BEFORE PRIVATE "${_protobuf_dir}/src")
target_link_libraries(protoc PRIVATE protoc_lib ${DORIS_LIBCXX_LINK_LIBS})
if (OS_LINUX)
    # Keep pthread_create for std::call_once with static libstdc++ on glibc < 2.34.
    target_link_options(protoc PRIVATE -Wl,--undefined=pthread_create)
endif()
add_executable(protobuf::protoc ALIAS protoc)

# Stage the exact public header set upstream cmake/install.cmake installs
# (driven by cmake/extract_includes.bat.in) plus the 12 well-known .proto files,
# without symlinking include/google (shared with google_cloud_cpp).
file(STRINGS "${_protobuf_dir}/cmake/extract_includes.bat.in" _protobuf_extract_lines
    REGEX "^copy")
set(_protobuf_public_files "")
foreach (_protobuf_line IN LISTS _protobuf_extract_lines)
    string(REGEX REPLACE "^.* .+ include\\\\(.+)$" "\\1" _protobuf_rel "${_protobuf_line}")
    string(REPLACE "\\" "/" _protobuf_rel "${_protobuf_rel}")
    if (EXISTS "${_protobuf_dir}/src/${_protobuf_rel}")
        list(APPEND _protobuf_public_files "${_protobuf_rel}")
    endif()
endforeach()

list(APPEND _protobuf_public_files
    "google/protobuf/any.proto"
    "google/protobuf/api.proto"
    "google/protobuf/compiler/plugin.proto"
    "google/protobuf/descriptor.proto"
    "google/protobuf/duration.proto"
    "google/protobuf/empty.proto"
    "google/protobuf/field_mask.proto"
    "google/protobuf/source_context.proto"
    "google/protobuf/struct.proto"
    "google/protobuf/timestamp.proto"
    "google/protobuf/type.proto"
    "google/protobuf/wrappers.proto")

foreach (_protobuf_rel IN LISTS _protobuf_public_files)
    configure_file(
        "${_protobuf_dir}/src/${_protobuf_rel}"
        "${TP_INCLUDE_DIR}/${_protobuf_rel}"
        COPYONLY)
endforeach()
