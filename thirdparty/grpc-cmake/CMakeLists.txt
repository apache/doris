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

# gRPC 1.54.3 pure-CMake static build.
# Upstream CMakeLists.txt is not added via add_subdirectory because it invokes
# file(DOWNLOAD) into thirdparty/src for missing third_party/* proto subtrees,
# probes host libsystemd and selects its own third-party dependencies.
#
# Targets:
#   address_sorting   (gRPC::address_sorting)
#   gpr               (gRPC::gpr)
#   upb               (gRPC::upb)
#   grpc              (gRPC::grpc)
#   grpc_unsecure     (gRPC::grpc_unsecure)
#   grpc++            (gRPC::grpc++)
#   grpc++_unsecure   (gRPC::grpc++_unsecure)
#   grpc++_reflection (gRPC::grpc++_reflection)
#   grpc_cpp_plugin (gRPC::grpc_cpp_plugin)
# Headers: <grpc/...>, <grpcpp/...>, <grpc++/...>

tp_require_source(GRPC)
find_package(Threads REQUIRED)

set(_grpc_dir "${TP_GRPC_DIR}")
include("${CMAKE_CURRENT_LIST_DIR}/sources.cmake")

# --- Stage public headers & root certificates --------------------------------
foreach (_grpc_hdr_rel IN LISTS _grpc_public_hdrs)
    configure_file(
        "${_grpc_dir}/include/${_grpc_hdr_rel}"
        "${TP_INCLUDE_DIR}/${_grpc_hdr_rel}"
        COPYONLY)
endforeach()

if (EXISTS "${_grpc_dir}/etc/roots.pem")
    configure_file(
        "${_grpc_dir}/etc/roots.pem"
        "${THIRDPARTY_DIR}/share/grpc/roots.pem"
        COPYONLY)
endif()

# --- Common include paths and link dependencies ------------------------------
set(_grpc_priv_inc
    "${_grpc_dir}"
    "${_grpc_dir}/include"
    "${_grpc_dir}/third_party/address_sorting/include"
    "${_grpc_dir}/src/core/ext/upb-generated"
    "${_grpc_dir}/src/core/ext/upbdefs-generated"
    "${_grpc_dir}/third_party/upb"
    "${_grpc_dir}/third_party/xxhash")

set(_grpc_sys_libs ${CMAKE_DL_LIBS} m Threads::Threads)
if (OS_LINUX)
    list(APPEND _grpc_sys_libs rt)
endif()

set(_grpc_gpr_absl_libs
    absl::base
    absl::core_headers
    absl::flags
    absl::flags_marshalling
    absl::any_invocable
    absl::memory
    absl::random_random
    absl::status
    absl::cord
    absl::str_format
    absl::strings
    absl::synchronization
    absl::time
    absl::optional
    absl::variant)

set(_grpc_core_absl_libs
    absl::cleanup
    absl::flat_hash_map
    absl::flat_hash_set
    absl::inlined_vector
    absl::bind_front
    absl::function_ref
    absl::hash
    absl::type_traits
    absl::statusor
    absl::span
    absl::utility)

# --- address_sorting ---------------------------------------------------------
add_library(address_sorting STATIC ${_grpc_address_sorting_srcs})
target_include_directories(address_sorting BEFORE PRIVATE ${_grpc_priv_inc})
target_include_directories(address_sorting SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(address_sorting PUBLIC libz ${_grpc_sys_libs})
tp_alias(gRPC::address_sorting address_sorting)

# --- upb ---------------------------------------------------------------------
add_library(upb STATIC ${_grpc_upb_srcs})
target_include_directories(upb BEFORE PRIVATE ${_grpc_priv_inc})
target_include_directories(upb SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(upb PUBLIC libz ${_grpc_sys_libs})
tp_alias(gRPC::upb upb)

# --- gpr ---------------------------------------------------------------------
add_library(gpr STATIC ${_grpc_gpr_srcs})
target_include_directories(gpr BEFORE PRIVATE ${_grpc_priv_inc})
target_include_directories(gpr SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(gpr PUBLIC libz ${_grpc_gpr_absl_libs} ${_grpc_sys_libs})
tp_alias(gRPC::gpr gpr)

# --- grpc & grpc_unsecure (share 362 core objects) ---------------------------
add_library(_grpc_core_common_obj OBJECT ${_grpc_core_common_srcs})
target_include_directories(_grpc_core_common_obj BEFORE PRIVATE ${_grpc_priv_inc})
target_link_libraries(_grpc_core_common_obj PRIVATE
    gpr upb address_sorting cares re2 libz ${_grpc_core_absl_libs})

add_library(grpc STATIC
    $<TARGET_OBJECTS:_grpc_core_common_obj>
    ${_grpc_secure_only_srcs})
target_include_directories(grpc BEFORE PRIVATE ${_grpc_priv_inc})
target_include_directories(grpc SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(grpc PUBLIC
    gpr upb address_sorting cares re2 openssl crypto libz
    ${_grpc_core_absl_libs} ${_grpc_sys_libs})
if (OS_MACOSX)
    target_link_libraries(grpc PUBLIC "-framework CoreFoundation")
endif()
tp_alias(gRPC::grpc grpc)

add_library(grpc_unsecure STATIC
    $<TARGET_OBJECTS:_grpc_core_common_obj>
    ${_grpc_unsecure_only_srcs})
target_include_directories(grpc_unsecure BEFORE PRIVATE ${_grpc_priv_inc})
target_include_directories(grpc_unsecure SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(grpc_unsecure PUBLIC
    gpr upb address_sorting cares re2 libz
    ${_grpc_core_absl_libs} ${_grpc_sys_libs})
if (OS_MACOSX)
    target_link_libraries(grpc_unsecure PUBLIC "-framework CoreFoundation")
endif()
tp_alias(gRPC::grpc_unsecure grpc_unsecure)

# --- grpc++ & grpc++_unsecure (share 36 C++ objects) -------------------------
add_library(_grpc_cpp_common_obj OBJECT ${_grpc_cpp_common_srcs})
target_include_directories(_grpc_cpp_common_obj BEFORE PRIVATE ${_grpc_priv_inc})
target_link_libraries(_grpc_cpp_common_obj PRIVATE
    gpr upb address_sorting cares re2 protobuf libz ${_grpc_core_absl_libs})

add_library(grpc++ STATIC
    $<TARGET_OBJECTS:_grpc_cpp_common_obj>
    ${_grpc_cpp_secure_only_srcs})
target_include_directories(grpc++ BEFORE PRIVATE ${_grpc_priv_inc})
target_include_directories(grpc++ SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(grpc++ PUBLIC grpc protobuf libz ${_grpc_sys_libs})
tp_alias(gRPC::grpc++ grpc++)

add_library(grpc++_unsecure STATIC
    $<TARGET_OBJECTS:_grpc_cpp_common_obj>
    ${_grpc_cpp_unsecure_only_srcs})
target_include_directories(grpc++_unsecure BEFORE PRIVATE ${_grpc_priv_inc})
target_include_directories(grpc++_unsecure SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(grpc++_unsecure PUBLIC grpc_unsecure protobuf libz ${_grpc_sys_libs})
tp_alias(gRPC::grpc++_unsecure grpc++_unsecure)

set(_grpc_compiler "${TP_GRPC_DIR}/src/compiler")

add_library(grpc_plugin_support STATIC
    "${_grpc_compiler}/cpp_generator.cc"
    "${_grpc_compiler}/csharp_generator.cc"
    "${_grpc_compiler}/node_generator.cc"
    "${_grpc_compiler}/objective_c_generator.cc"
    "${_grpc_compiler}/php_generator.cc"
    "${_grpc_compiler}/proto_parser_helper.cc"
    "${_grpc_compiler}/python_generator.cc"
    "${_grpc_compiler}/ruby_generator.cc")
target_include_directories(grpc_plugin_support BEFORE PUBLIC
    "${TP_PROTOBUF_DIR}/src"
    "${TP_GRPC_DIR}/include"
    "${TP_GRPC_DIR}")
target_link_libraries(grpc_plugin_support PUBLIC protoc_lib)

add_executable(grpc_cpp_plugin
    "${TP_CMAKE_DIR}/disable_lsan.c"
    "${_grpc_compiler}/cpp_plugin.cc")
target_link_libraries(grpc_cpp_plugin PRIVATE grpc_plugin_support ${DORIS_LIBCXX_LINK_LIBS})
if (OS_LINUX)
    target_link_options(grpc_cpp_plugin PRIVATE -Wl,--undefined=pthread_create)
endif()
add_executable(gRPC::grpc_cpp_plugin ALIAS grpc_cpp_plugin)

# --- grpc++_reflection (uses protoc + grpc_cpp_plugin) -------------
set(_grpc_proto_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/grpc/gens")
tp_protobuf_generate(_grpc_refl_pb_srcs _grpc_refl_pb_hdrs
    GRPC
    PROTO_PATH "${_grpc_dir}"
    OUT_DIR    "${_grpc_proto_gen_dir}"
    PROTOS     "src/proto/grpc/reflection/v1alpha/reflection.proto")

add_library(grpc++_reflection STATIC
    ${_grpc_cpp_reflection_srcs}
    ${_grpc_refl_pb_srcs}
    ${_grpc_refl_pb_hdrs})
target_include_directories(grpc++_reflection BEFORE PRIVATE
    "${_grpc_proto_gen_dir}"
    ${_grpc_priv_inc})
target_include_directories(grpc++_reflection SYSTEM PUBLIC "${TP_INCLUDE_DIR}")
target_link_libraries(grpc++_reflection PUBLIC grpc++ protobuf libz ${_grpc_sys_libs})
tp_alias(gRPC::grpc++_reflection grpc++_reflection)
