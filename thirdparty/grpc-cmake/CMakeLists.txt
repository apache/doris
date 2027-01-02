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
# probes host libsystemd, and builds/runs an instrumented target grpc_cpp_plugin
# instead of using the uninstrumented host generator from host_tools.cmake.
#
# Targets (all STATIC):
#   address_sorting   (gRPC::address_sorting)
#   gpr               (gRPC::gpr)
#   upb               (gRPC::upb)
#   grpc              (gRPC::grpc)
#   grpc_unsecure     (gRPC::grpc_unsecure)
#   grpc++            (gRPC::grpc++)
#   grpc++_unsecure   (gRPC::grpc++_unsecure)
#   grpc++_reflection (gRPC::grpc++_reflection)
# Imported host generator:
#   gRPC::grpc_cpp_plugin (and grpc_cpp_plugin) -> ${TP_GRPC_CPP_PLUGIN_EXECUTABLE}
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

# --- grpc++_reflection (uses host protoc + host grpc_cpp_plugin) -------------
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

# --- Expose uninstrumented host grpc_cpp_plugin for Arrow Flight / GCP -------
if (DEFINED TP_GRPC_CPP_PLUGIN_EXECUTABLE AND TP_GRPC_CPP_PLUGIN_EXECUTABLE)
    if (NOT TARGET gRPC::grpc_cpp_plugin)
        add_executable(gRPC::grpc_cpp_plugin IMPORTED GLOBAL)
    endif()
    set_target_properties(gRPC::grpc_cpp_plugin PROPERTIES
        IMPORTED_LOCATION "${TP_GRPC_CPP_PLUGIN_EXECUTABLE}")

    if (NOT TARGET grpc_cpp_plugin)
        add_executable(grpc_cpp_plugin IMPORTED GLOBAL)
    endif()
    set_target_properties(grpc_cpp_plugin PROPERTIES
        IMPORTED_LOCATION "${TP_GRPC_CPP_PLUGIN_EXECUTABLE}")
endif()

# --- CMake package config stub for downstream find_package(gRPC) -------------
set(_grpc_cmake_dir "${THIRDPARTY_DIR}/lib/cmake/grpc")
file(CONFIGURE OUTPUT "${_grpc_cmake_dir}/gRPCConfig.cmake" CONTENT [[
set(gRPC_FOUND TRUE)
set(GRPC_FOUND TRUE)
set(gRPC_VERSION "1.54.3")
set(GRPC_VERSION "1.54.3")
set(gRPC_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(gRPC_INCLUDE_DIRS "@TP_INCLUDE_DIR@")
set(GRPC_INCLUDE_DIR "@TP_INCLUDE_DIR@")
set(GRPC_CPP_PLUGIN "@TP_GRPC_CPP_PLUGIN_EXECUTABLE@")
set(gRPC_CPP_PLUGIN_EXECUTABLE "@TP_GRPC_CPP_PLUGIN_EXECUTABLE@")
]] @ONLY)
file(CONFIGURE OUTPUT "${_grpc_cmake_dir}/gRPCConfigVersion.cmake" CONTENT [[
set(PACKAGE_VERSION "1.54.3")
if (PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
    set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
    set(PACKAGE_VERSION_COMPATIBLE TRUE)
    if (PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
        set(PACKAGE_VERSION_EXACT TRUE)
    endif()
endif()
]] @ONLY)
set(gRPC_DIR "${_grpc_cmake_dir}" CACHE PATH "" FORCE)
