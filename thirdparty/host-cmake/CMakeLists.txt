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

# Standalone host-tools project for Doris code generators:
#   protoc           (protobuf-21.11)
#   thrift           (thrift-0.24.0 compiler/cpp, all language generators)
#   grpc_cpp_plugin  (grpc-1.54.3 src/compiler, no grpc runtime)
#   ragel            (ragel-6.10, skipped gracefully when source dir is absent)
#
# Built with plain host flags (-O2, no sanitizers, host default C++ standard
# library) so code generation during ASAN/TSAN/MSAN builds runs at native speed
# without sanitizer false positives or instrumented-libc++ bootstrap cycles.

cmake_minimum_required(VERSION 3.25)
project(doris_host_tools LANGUAGES C CXX)

get_filename_component(_host_repo_tp_dir "${CMAKE_CURRENT_SOURCE_DIR}/.." ABSOLUTE)
get_filename_component(DORIS_REPO_DIR "${_host_repo_tp_dir}/.." ABSOLUTE)
include("${DORIS_REPO_DIR}/cmake/reproducible_build.cmake")

if (NOT TP_DIR)
    if (DEFINED ENV{DORIS_THIRDPARTY} AND NOT "$ENV{DORIS_THIRDPARTY}" STREQUAL "")
        set(_host_default_tp_dir "$ENV{DORIS_THIRDPARTY}")
    else()
        set(_host_default_tp_dir "${_host_repo_tp_dir}")
    endif()
    set(TP_DIR "${_host_default_tp_dir}" CACHE PATH "Doris thirdparty root directory")
else()
    set(TP_DIR "${TP_DIR}" CACHE PATH "Doris thirdparty root directory")
endif()
set(TP_SOURCE_DIR "${TP_DIR}/src")

if (EXISTS "${TP_DIR}/vars.sh")
    set(_host_vars_dir "${TP_DIR}")
else()
    set(_host_vars_dir "${_host_repo_tp_dir}")
endif()
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_host_vars_dir}/vars.sh")

execute_process(
    COMMAND bash "${_host_repo_tp_dir}/cmake/print_vars.sh" "${_host_vars_dir}"
    OUTPUT_VARIABLE _host_vars_out
    RESULT_VARIABLE _host_vars_rc)
if (NOT _host_vars_rc EQUAL 0)
    message(FATAL_ERROR "Failed to evaluate ${_host_vars_dir}/vars.sh")
endif()
string(REPLACE "\n" ";" _host_vars_lines "${_host_vars_out}")
foreach (_line IN LISTS _host_vars_lines)
    if (_line MATCHES "^([A-Za-z0-9_]+)=(.*)$")
        set(_k "${CMAKE_MATCH_1}")
        set(_v "${CMAKE_MATCH_2}")
        set(TP_${_k} "${_v}")
        if (_k MATCHES "^(.*)_SOURCE$" AND NOT _v STREQUAL "")
            set(TP_${CMAKE_MATCH_1}_DIR "${TP_SOURCE_DIR}/${_v}")
        endif()
    endif()
endforeach()

function(host_require_source pkg)
    if (NOT TP_${pkg}_DIR OR NOT IS_DIRECTORY "${TP_${pkg}_DIR}")
        message(FATAL_ERROR
            "thirdparty source for ${pkg} (${TP_${pkg}_SOURCE}) is missing under ${TP_SOURCE_DIR}.\n"
            "Run: bash thirdparty/download-thirdparty.sh")
    endif()
endfunction()

host_require_source(ZLIB)
host_require_source(PROTOBUF)
host_require_source(THRIFT)
host_require_source(GRPC)

# Discard any inherited sanitizer or custom stdlib flags from the caller's environment.
set(CMAKE_C_FLAGS "-O2 -DNDEBUG -w ${DORIS_PATH_REMAP_FLAGS_STR}")
set(CMAKE_CXX_FLAGS "-O2 -DNDEBUG -w ${DORIS_PATH_REMAP_FLAGS_STR}")
foreach (_cfg DEBUG RELEASE RELWITHDEBINFO MINSIZEREL)
    set(CMAKE_C_FLAGS_${_cfg} "")
    set(CMAKE_CXX_FLAGS_${_cfg} "")
endforeach()
set(CMAKE_EXE_LINKER_FLAGS "")
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS ON)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")

find_package(Threads REQUIRED)

# --- zlib (private static dep of host libprotobuf) ---------------------------
add_library(host_zlib STATIC
    "${TP_ZLIB_DIR}/adler32.c"
    "${TP_ZLIB_DIR}/compress.c"
    "${TP_ZLIB_DIR}/crc32.c"
    "${TP_ZLIB_DIR}/deflate.c"
    "${TP_ZLIB_DIR}/gzclose.c"
    "${TP_ZLIB_DIR}/gzlib.c"
    "${TP_ZLIB_DIR}/gzread.c"
    "${TP_ZLIB_DIR}/gzwrite.c"
    "${TP_ZLIB_DIR}/infback.c"
    "${TP_ZLIB_DIR}/inffast.c"
    "${TP_ZLIB_DIR}/inflate.c"
    "${TP_ZLIB_DIR}/inftrees.c"
    "${TP_ZLIB_DIR}/trees.c"
    "${TP_ZLIB_DIR}/uncompr.c"
    "${TP_ZLIB_DIR}/zutil.c")
target_include_directories(host_zlib PUBLIC "${TP_ZLIB_DIR}")
target_compile_definitions(host_zlib PRIVATE
    HAVE_UNISTD_H HAVE_STDARG_H _LARGEFILE64_SOURCE=1 HAVE_HIDDEN)

# --- protoc (protobuf-21.11) -------------------------------------------------
set(_pb "${TP_PROTOBUF_DIR}/src/google/protobuf")

add_library(host_libprotobuf STATIC
    # libprotobuf-lite sources
    "${_pb}/any_lite.cc"
    "${_pb}/arena.cc"
    "${_pb}/arenastring.cc"
    "${_pb}/arenaz_sampler.cc"
    "${_pb}/extension_set.cc"
    "${_pb}/generated_enum_util.cc"
    "${_pb}/generated_message_tctable_lite.cc"
    "${_pb}/generated_message_util.cc"
    "${_pb}/implicit_weak_message.cc"
    "${_pb}/inlined_string_field.cc"
    "${_pb}/io/coded_stream.cc"
    "${_pb}/io/io_win32.cc"
    "${_pb}/io/strtod.cc"
    "${_pb}/io/zero_copy_stream.cc"
    "${_pb}/io/zero_copy_stream_impl.cc"
    "${_pb}/io/zero_copy_stream_impl_lite.cc"
    "${_pb}/map.cc"
    "${_pb}/message_lite.cc"
    "${_pb}/parse_context.cc"
    "${_pb}/repeated_field.cc"
    "${_pb}/repeated_ptr_field.cc"
    "${_pb}/stubs/bytestream.cc"
    "${_pb}/stubs/common.cc"
    "${_pb}/stubs/int128.cc"
    "${_pb}/stubs/status.cc"
    "${_pb}/stubs/statusor.cc"
    "${_pb}/stubs/stringpiece.cc"
    "${_pb}/stubs/stringprintf.cc"
    "${_pb}/stubs/structurally_valid.cc"
    "${_pb}/stubs/strutil.cc"
    "${_pb}/stubs/time.cc"
    "${_pb}/wire_format_lite.cc"
    # libprotobuf full sources
    "${_pb}/any.cc"
    "${_pb}/any.pb.cc"
    "${_pb}/api.pb.cc"
    "${_pb}/compiler/importer.cc"
    "${_pb}/compiler/parser.cc"
    "${_pb}/descriptor.cc"
    "${_pb}/descriptor.pb.cc"
    "${_pb}/descriptor_database.cc"
    "${_pb}/duration.pb.cc"
    "${_pb}/dynamic_message.cc"
    "${_pb}/empty.pb.cc"
    "${_pb}/extension_set_heavy.cc"
    "${_pb}/field_mask.pb.cc"
    "${_pb}/generated_message_bases.cc"
    "${_pb}/generated_message_reflection.cc"
    "${_pb}/generated_message_tctable_full.cc"
    "${_pb}/io/gzip_stream.cc"
    "${_pb}/io/printer.cc"
    "${_pb}/io/tokenizer.cc"
    "${_pb}/map_field.cc"
    "${_pb}/message.cc"
    "${_pb}/reflection_ops.cc"
    "${_pb}/service.cc"
    "${_pb}/source_context.pb.cc"
    "${_pb}/struct.pb.cc"
    "${_pb}/stubs/substitute.cc"
    "${_pb}/text_format.cc"
    "${_pb}/timestamp.pb.cc"
    "${_pb}/type.pb.cc"
    "${_pb}/unknown_field_set.cc"
    "${_pb}/util/delimited_message_util.cc"
    "${_pb}/util/field_comparator.cc"
    "${_pb}/util/field_mask_util.cc"
    "${_pb}/util/internal/datapiece.cc"
    "${_pb}/util/internal/default_value_objectwriter.cc"
    "${_pb}/util/internal/error_listener.cc"
    "${_pb}/util/internal/field_mask_utility.cc"
    "${_pb}/util/internal/json_escaping.cc"
    "${_pb}/util/internal/json_objectwriter.cc"
    "${_pb}/util/internal/json_stream_parser.cc"
    "${_pb}/util/internal/object_writer.cc"
    "${_pb}/util/internal/proto_writer.cc"
    "${_pb}/util/internal/protostream_objectsource.cc"
    "${_pb}/util/internal/protostream_objectwriter.cc"
    "${_pb}/util/internal/type_info.cc"
    "${_pb}/util/internal/utility.cc"
    "${_pb}/util/json_util.cc"
    "${_pb}/util/message_differencer.cc"
    "${_pb}/util/time_util.cc"
    "${_pb}/util/type_resolver_util.cc"
    "${_pb}/wire_format.cc"
    "${_pb}/wrappers.pb.cc")
target_include_directories(host_libprotobuf PUBLIC "${TP_PROTOBUF_DIR}/src")
target_compile_definitions(host_libprotobuf PRIVATE GOOGLE_PROTOBUF_CMAKE_BUILD HAVE_ZLIB=1)
target_link_libraries(host_libprotobuf PUBLIC host_zlib Threads::Threads)

add_library(host_libprotoc STATIC
    "${_pb}/compiler/code_generator.cc"
    "${_pb}/compiler/command_line_interface.cc"
    "${_pb}/compiler/cpp/enum.cc"
    "${_pb}/compiler/cpp/enum_field.cc"
    "${_pb}/compiler/cpp/extension.cc"
    "${_pb}/compiler/cpp/field.cc"
    "${_pb}/compiler/cpp/file.cc"
    "${_pb}/compiler/cpp/generator.cc"
    "${_pb}/compiler/cpp/helpers.cc"
    "${_pb}/compiler/cpp/map_field.cc"
    "${_pb}/compiler/cpp/message.cc"
    "${_pb}/compiler/cpp/message_field.cc"
    "${_pb}/compiler/cpp/padding_optimizer.cc"
    "${_pb}/compiler/cpp/parse_function_generator.cc"
    "${_pb}/compiler/cpp/primitive_field.cc"
    "${_pb}/compiler/cpp/service.cc"
    "${_pb}/compiler/cpp/string_field.cc"
    "${_pb}/compiler/csharp/csharp_doc_comment.cc"
    "${_pb}/compiler/csharp/csharp_enum.cc"
    "${_pb}/compiler/csharp/csharp_enum_field.cc"
    "${_pb}/compiler/csharp/csharp_field_base.cc"
    "${_pb}/compiler/csharp/csharp_generator.cc"
    "${_pb}/compiler/csharp/csharp_helpers.cc"
    "${_pb}/compiler/csharp/csharp_map_field.cc"
    "${_pb}/compiler/csharp/csharp_message.cc"
    "${_pb}/compiler/csharp/csharp_message_field.cc"
    "${_pb}/compiler/csharp/csharp_primitive_field.cc"
    "${_pb}/compiler/csharp/csharp_reflection_class.cc"
    "${_pb}/compiler/csharp/csharp_repeated_enum_field.cc"
    "${_pb}/compiler/csharp/csharp_repeated_message_field.cc"
    "${_pb}/compiler/csharp/csharp_repeated_primitive_field.cc"
    "${_pb}/compiler/csharp/csharp_source_generator_base.cc"
    "${_pb}/compiler/csharp/csharp_wrapper_field.cc"
    "${_pb}/compiler/java/context.cc"
    "${_pb}/compiler/java/doc_comment.cc"
    "${_pb}/compiler/java/enum.cc"
    "${_pb}/compiler/java/enum_field.cc"
    "${_pb}/compiler/java/enum_field_lite.cc"
    "${_pb}/compiler/java/enum_lite.cc"
    "${_pb}/compiler/java/extension.cc"
    "${_pb}/compiler/java/extension_lite.cc"
    "${_pb}/compiler/java/field.cc"
    "${_pb}/compiler/java/file.cc"
    "${_pb}/compiler/java/generator.cc"
    "${_pb}/compiler/java/generator_factory.cc"
    "${_pb}/compiler/java/helpers.cc"
    "${_pb}/compiler/java/kotlin_generator.cc"
    "${_pb}/compiler/java/map_field.cc"
    "${_pb}/compiler/java/map_field_lite.cc"
    "${_pb}/compiler/java/message.cc"
    "${_pb}/compiler/java/message_builder.cc"
    "${_pb}/compiler/java/message_builder_lite.cc"
    "${_pb}/compiler/java/message_field.cc"
    "${_pb}/compiler/java/message_field_lite.cc"
    "${_pb}/compiler/java/message_lite.cc"
    "${_pb}/compiler/java/name_resolver.cc"
    "${_pb}/compiler/java/primitive_field.cc"
    "${_pb}/compiler/java/primitive_field_lite.cc"
    "${_pb}/compiler/java/service.cc"
    "${_pb}/compiler/java/shared_code_generator.cc"
    "${_pb}/compiler/java/string_field.cc"
    "${_pb}/compiler/java/string_field_lite.cc"
    "${_pb}/compiler/objectivec/objectivec_enum.cc"
    "${_pb}/compiler/objectivec/objectivec_enum_field.cc"
    "${_pb}/compiler/objectivec/objectivec_extension.cc"
    "${_pb}/compiler/objectivec/objectivec_field.cc"
    "${_pb}/compiler/objectivec/objectivec_file.cc"
    "${_pb}/compiler/objectivec/objectivec_generator.cc"
    "${_pb}/compiler/objectivec/objectivec_helpers.cc"
    "${_pb}/compiler/objectivec/objectivec_map_field.cc"
    "${_pb}/compiler/objectivec/objectivec_message.cc"
    "${_pb}/compiler/objectivec/objectivec_message_field.cc"
    "${_pb}/compiler/objectivec/objectivec_oneof.cc"
    "${_pb}/compiler/objectivec/objectivec_primitive_field.cc"
    "${_pb}/compiler/php/php_generator.cc"
    "${_pb}/compiler/plugin.cc"
    "${_pb}/compiler/plugin.pb.cc"
    "${_pb}/compiler/python/generator.cc"
    "${_pb}/compiler/python/helpers.cc"
    "${_pb}/compiler/python/pyi_generator.cc"
    "${_pb}/compiler/ruby/ruby_generator.cc"
    "${_pb}/compiler/subprocess.cc"
    "${_pb}/compiler/zip_writer.cc")
target_include_directories(host_libprotoc PUBLIC "${TP_PROTOBUF_DIR}/src")
target_compile_definitions(host_libprotoc PRIVATE
    GOOGLE_PROTOBUF_CMAKE_BUILD HAVE_ZLIB=1 LIBPROTOC_EXPORTS)
target_link_libraries(host_libprotoc PUBLIC host_libprotobuf)

add_executable(protoc "${_pb}/compiler/main.cc")
target_link_libraries(protoc PRIVATE host_libprotoc host_libprotobuf)
if (UNIX AND NOT APPLE)
    # Force libpthread into the link when static libstdc++ is used on glibc < 2.34,
    # otherwise std::call_once sees an unresolved weak pthread symbol and throws.
    target_link_options(protoc PRIVATE -Wl,--undefined=pthread_create)
endif()

# --- grpc_cpp_plugin (grpc-1.54.3 src/compiler) ------------------------------
set(_grpc_compiler "${TP_GRPC_DIR}/src/compiler")

add_library(host_grpc_plugin_support STATIC
    "${_grpc_compiler}/cpp_generator.cc"
    "${_grpc_compiler}/csharp_generator.cc"
    "${_grpc_compiler}/node_generator.cc"
    "${_grpc_compiler}/objective_c_generator.cc"
    "${_grpc_compiler}/php_generator.cc"
    "${_grpc_compiler}/proto_parser_helper.cc"
    "${_grpc_compiler}/python_generator.cc"
    "${_grpc_compiler}/ruby_generator.cc")
target_include_directories(host_grpc_plugin_support PUBLIC
    "${TP_GRPC_DIR}/include"
    "${TP_GRPC_DIR}")
target_link_libraries(host_grpc_plugin_support PUBLIC host_libprotoc host_libprotobuf)

add_executable(grpc_cpp_plugin "${_grpc_compiler}/cpp_plugin.cc")
target_link_libraries(grpc_cpp_plugin PRIVATE host_grpc_plugin_support host_libprotoc host_libprotobuf)
if (UNIX AND NOT APPLE)
    target_link_options(grpc_cpp_plugin PRIVATE -Wl,--undefined=pthread_create)
endif()

# --- thrift compiler (thrift-0.24.0 compiler/cpp) ----------------------------
# Uses the pre-generated bison/flex sources (thrifty.cc, thrifty.hh, thriftl.cc)
# shipped in the release tarball so host bison/flex versions cannot drift.
set(_tc "${TP_THRIFT_DIR}/compiler/cpp/src/thrift")

add_executable(thrift
    "${_tc}/thrifty.cc"
    "${_tc}/thriftl.cc"
    "${_tc}/audit/t_audit.cpp"
    "${_tc}/common.cc"
    "${_tc}/main.cc"
    "${_tc}/parse/parse.cc"
    "${_tc}/parse/t_typedef.cc"
    "${_tc}/generate/t_generator.cc"
    "${_tc}/generate/validator_parser.cc"
    "${_tc}/generate/go_validator_generator.cc"
    "${_tc}/generate/t_c_glib_generator.cc"
    "${_tc}/generate/t_cl_generator.cc"
    "${_tc}/generate/t_cpp_generator.cc"
    "${_tc}/generate/t_d_generator.cc"
    "${_tc}/generate/t_dart_generator.cc"
    "${_tc}/generate/t_delphi_generator.cc"
    "${_tc}/generate/t_erl_generator.cc"
    "${_tc}/generate/t_go_generator.cc"
    "${_tc}/generate/t_gv_generator.cc"
    "${_tc}/generate/t_haxe_generator.cc"
    "${_tc}/generate/t_html_generator.cc"
    "${_tc}/generate/t_java_generator.cc"
    "${_tc}/generate/t_javame_generator.cc"
    "${_tc}/generate/t_js_generator.cc"
    "${_tc}/generate/t_json_generator.cc"
    "${_tc}/generate/t_kotlin_generator.cc"
    "${_tc}/generate/t_lua_generator.cc"
    "${_tc}/generate/t_markdown_generator.cc"
    "${_tc}/generate/t_mmd_generator.cc"
    "${_tc}/generate/t_netstd_generator.cc"
    "${_tc}/generate/t_ocaml_generator.cc"
    "${_tc}/generate/t_perl_generator.cc"
    "${_tc}/generate/t_php_generator.cc"
    "${_tc}/generate/t_py_generator.cc"
    "${_tc}/generate/t_rb_generator.cc"
    "${_tc}/generate/t_rs_generator.cc"
    "${_tc}/generate/t_st_generator.cc"
    "${_tc}/generate/t_xml_generator.cc"
    "${_tc}/generate/t_xsd_generator.cc")
target_include_directories(thrift PRIVATE "${TP_THRIFT_DIR}/compiler/cpp/src")

# --- ragel (ragel-6.10; needed by hyperscan on x86_64) -----------------------
if (TP_RAGEL_DIR AND IS_DIRECTORY "${TP_RAGEL_DIR}")
    set(_ragel_cfg_dir "${CMAKE_CURRENT_BINARY_DIR}/ragel_gen")
    file(CONFIGURE OUTPUT "${_ragel_cfg_dir}/config.h" CONTENT
"/* Generated for Doris host ragel build. */
#define PACKAGE \"ragel\"
#define PACKAGE_BUGREPORT \"\"
#define PACKAGE_NAME \"ragel\"
#define PACKAGE_STRING \"ragel 6.10\"
#define PACKAGE_TARNAME \"ragel\"
#define PACKAGE_URL \"\"
#define PACKAGE_VERSION \"6.10\"
#define VERSION \"6.10\"
")
    set(_rg "${TP_RAGEL_DIR}/ragel")
    add_executable(ragel
        "${_rg}/main.cpp"
        "${_rg}/parsetree.cpp"
        "${_rg}/parsedata.cpp"
        "${_rg}/fsmstate.cpp"
        "${_rg}/fsmbase.cpp"
        "${_rg}/fsmattach.cpp"
        "${_rg}/fsmmin.cpp"
        "${_rg}/fsmgraph.cpp"
        "${_rg}/fsmap.cpp"
        "${_rg}/rlscan.cpp"
        "${_rg}/rlparse.cpp"
        "${_rg}/inputdata.cpp"
        "${_rg}/common.cpp"
        "${_rg}/redfsm.cpp"
        "${_rg}/gendata.cpp"
        "${_rg}/cdcodegen.cpp"
        "${_rg}/cdtable.cpp"
        "${_rg}/cdftable.cpp"
        "${_rg}/cdflat.cpp"
        "${_rg}/cdfflat.cpp"
        "${_rg}/cdgoto.cpp"
        "${_rg}/cdfgoto.cpp"
        "${_rg}/cdipgoto.cpp"
        "${_rg}/cdsplit.cpp"
        "${_rg}/javacodegen.cpp"
        "${_rg}/rubycodegen.cpp"
        "${_rg}/rubytable.cpp"
        "${_rg}/rubyftable.cpp"
        "${_rg}/rubyflat.cpp"
        "${_rg}/rubyfflat.cpp"
        "${_rg}/rbxgoto.cpp"
        "${_rg}/cscodegen.cpp"
        "${_rg}/cstable.cpp"
        "${_rg}/csftable.cpp"
        "${_rg}/csflat.cpp"
        "${_rg}/csfflat.cpp"
        "${_rg}/csgoto.cpp"
        "${_rg}/csfgoto.cpp"
        "${_rg}/csipgoto.cpp"
        "${_rg}/cssplit.cpp"
        "${_rg}/dotcodegen.cpp"
        "${_rg}/xmlcodegen.cpp"
        "${_rg}/gocodegen.cpp"
        "${_rg}/gotable.cpp"
        "${_rg}/goftable.cpp"
        "${_rg}/goflat.cpp"
        "${_rg}/gofflat.cpp"
        "${_rg}/gogoto.cpp"
        "${_rg}/gofgoto.cpp"
        "${_rg}/goipgoto.cpp"
        "${_rg}/gotablish.cpp"
        "${_rg}/mlcodegen.cpp"
        "${_rg}/mltable.cpp"
        "${_rg}/mlftable.cpp"
        "${_rg}/mlflat.cpp"
        "${_rg}/mlfflat.cpp"
        "${_rg}/mlgoto.cpp"
        "${_rg}/mlfgoto.cpp")
    target_include_directories(ragel BEFORE PRIVATE
        "${_ragel_cfg_dir}"
        "${_rg}"
        "${TP_RAGEL_DIR}/aapl")
else()
    message(STATUS "ragel source not present under ${TP_SOURCE_DIR}; skipping host ragel")
endif()

# --- adbc_driver_jni (uninstrumented JNI bridge for standalone FE builds) ----
set(_host_java_home "")
foreach (_host_jdk_candidate "${DORIS_JAVA_HOME}" "$ENV{DORIS_JAVA_HOME}" "${JAVA_HOME}" "$ENV{JAVA_HOME}")
    if (_host_jdk_candidate AND EXISTS "${_host_jdk_candidate}/include/jni.h")
        set(_host_java_home "${_host_jdk_candidate}")
        break()
    endif()
endforeach()
if (NOT _host_java_home)
    # build.sh --fe also accepts a JDK that is only on PATH.
    find_program(_host_javac javac)
    if (_host_javac)
        get_filename_component(_host_javac_real "${_host_javac}" REALPATH)
        get_filename_component(_host_jdk_candidate "${_host_javac_real}/../.." ABSOLUTE)
        if (EXISTS "${_host_jdk_candidate}/include/jni.h")
            set(_host_java_home "${_host_jdk_candidate}")
        endif()
    endif()
endif()
if (_host_java_home AND TP_ARROW_ADBC_DIR AND IS_DIRECTORY "${TP_ARROW_ADBC_DIR}")
    if (APPLE)
        set(_host_jni_md "darwin")
    else()
        set(_host_jni_md "linux")
    endif()
    add_library(adbc_driver_jni SHARED
        "${TP_ARROW_ADBC_DIR}/java/driver/jni/src/main/cpp/jni_wrapper.cc"
        "${TP_ARROW_ADBC_DIR}/c/driver_manager/adbc_driver_manager.cc"
        "${TP_ARROW_ADBC_DIR}/c/driver_manager/adbc_driver_manager_api.cc"
        "${TP_ARROW_ADBC_DIR}/c/driver_manager/adbc_driver_manager_driver_loading.cc"
        "${TP_ARROW_ADBC_DIR}/c/driver_manager/adbc_driver_manager_profiles.cc")
    set_target_properties(adbc_driver_jni PROPERTIES
        OUTPUT_NAME adbc_driver_jni
        LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/lib64")
    target_include_directories(adbc_driver_jni BEFORE PRIVATE
        "${_host_java_home}/include"
        "${_host_java_home}/include/${_host_jni_md}"
        "${TP_ARROW_ADBC_DIR}/java/driver/jni/doris_generated"
        "${TP_ARROW_ADBC_DIR}/c"
        "${TP_ARROW_ADBC_DIR}/c/include"
        "${TP_ARROW_ADBC_DIR}/c/vendor"
        "${TP_ARROW_ADBC_DIR}/c/driver")
    target_compile_definitions(adbc_driver_jni PRIVATE ADBC_EXPORTING ADBC_CONDA_BUILD=0)
    if (UNIX AND NOT APPLE)
        target_link_options(adbc_driver_jni PRIVATE -static-libstdc++ -static-libgcc)
    endif()
    target_link_libraries(adbc_driver_jni PRIVATE ${CMAKE_DL_LIBS})
endif()

# --- icu_make_dat (little-endian ICU data packer for native & cross builds) ---
if (TP_ICU_DIR AND IS_DIRECTORY "${TP_ICU_DIR}/icu4c/source")
    set(_host_icu_src "${TP_ICU_DIR}/icu4c/source")
    file(GLOB _host_icu_uc_srcs "${_host_icu_src}/common/*.cpp" "${_host_icu_src}/common/*.c")
    file(GLOB _host_icu_i18n_srcs "${_host_icu_src}/i18n/*.cpp" "${_host_icu_src}/i18n/*.c")
    list(SORT _host_icu_uc_srcs)
    list(SORT _host_icu_i18n_srcs)
    add_executable(icu_make_dat
        "${_host_repo_tp_dir}/icu-cmake/make_dat.cpp"
        "${_host_icu_src}/tools/toolutil/swapimpl.cpp"
        "${_host_icu_src}/stubdata/stubdata.cpp"
        ${_host_icu_uc_srcs}
        ${_host_icu_i18n_srcs})
    target_include_directories(icu_make_dat BEFORE PRIVATE
        "${_host_icu_src}/common"
        "${_host_icu_src}/i18n"
        "${_host_icu_src}/tools/toolutil")
    set(_host_icu_defs
        U_STATIC_IMPLEMENTATION
        "U_ATTRIBUTE_DEPRECATED="
        _REENTRANT
        U_HAVE_STRTOD_L=1
        U_COMMON_IMPLEMENTATION
        U_I18N_IMPLEMENTATION
        U_TOOLUTIL_IMPLEMENTATION)
    if (APPLE)
        list(APPEND _host_icu_defs U_HAVE_XLOCALE_H=1)
    else()
        list(APPEND _host_icu_defs U_HAVE_ELF_H=1 U_HAVE_XLOCALE_H=0)
    endif()
    target_compile_definitions(icu_make_dat PRIVATE ${_host_icu_defs})
    target_link_libraries(icu_make_dat PRIVATE
        Threads::Threads
        ${CMAKE_DL_LIBS}
        $<$<NOT:$<BOOL:${APPLE}>>:m>)
endif()
