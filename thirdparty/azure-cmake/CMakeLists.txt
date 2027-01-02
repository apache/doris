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

# Azure SDK for C++ (azure-core_1.16.0).
# Built directly without upstream add_subdirectory because upstream CMake
# invokes vcpkg integration (FetchContent), forces CMAKE_CXX_STANDARD=14, writes
# vcpkg portfile prep files, and only substitutes rtti.hpp placeholders inside
# install() rules (which are suppressed in-graph).
#
# Targets: azure-core, azure-identity, azure-storage-common, azure-storage-blobs
# Aliases: Azure::azure-core, Azure::azure-identity,
#          Azure::azure-storage-common, Azure::azure-storage-blobs
# Headers: <azure/**>

if (DEFINED BUILD_AZURE AND NOT BUILD_AZURE)
    return()
endif()

tp_require_source(AZURE)
find_package(Threads REQUIRED)

set(_azure_dir "${TP_AZURE_DIR}")
set(_azure_core_dir "${_azure_dir}/sdk/core/azure-core")
set(_azure_identity_dir "${_azure_dir}/sdk/identity/azure-identity")
set(_azure_storage_common_dir "${_azure_dir}/sdk/storage/azure-storage-common")
set(_azure_storage_blobs_dir "${_azure_dir}/sdk/storage/azure-storage-blobs")

# Upstream az_rtti_setup() substitutes @AZ_<PKG>_RTTI@ with "*/ + 1 /*" at
# install time so consumers including <azure/.../rtti.hpp> see RTTI enabled
# without needing -DAZ_RTTI on their own compile line.
function(_azure_stage_rtti_header src_dir rel_path rtti_var)
    set(${rtti_var} "*/ + 1 /*")
    file(READ "${src_dir}/inc/${rel_path}" _rtti_in)
    string(CONFIGURE "${_rtti_in}" _rtti_out @ONLY)
    tp_write_header("${rel_path}" "${_rtti_out}")
endfunction()

tp_stage_tree("${_azure_core_dir}/inc/azure" azure PATTERNS "*.hpp" EXCLUDE "core/rtti.hpp")
tp_stage_tree("${_azure_identity_dir}/inc/azure" azure PATTERNS "*.hpp" EXCLUDE "identity/rtti.hpp")
tp_stage_tree("${_azure_storage_common_dir}/inc/azure" azure PATTERNS "*.hpp" EXCLUDE "storage/common/rtti.hpp")
tp_stage_tree("${_azure_storage_blobs_dir}/inc/azure" azure PATTERNS "*.hpp" EXCLUDE "storage/blobs/rtti.hpp")

_azure_stage_rtti_header("${_azure_core_dir}" "azure/core/rtti.hpp" AZ_CORE_RTTI)
_azure_stage_rtti_header("${_azure_identity_dir}" "azure/identity/rtti.hpp" AZ_IDENTITY_RTTI)
_azure_stage_rtti_header("${_azure_storage_common_dir}" "azure/storage/common/rtti.hpp" AZ_STORAGE_COMMON_RTTI)
_azure_stage_rtti_header("${_azure_storage_blobs_dir}" "azure/storage/blobs/rtti.hpp" AZ_STORAGE_BLOBS_RTTI)

# --- azure-core --------------------------------------------------------------
add_library(azure-core STATIC
    "${_azure_core_dir}/src/azure_assert.cpp"
    "${_azure_core_dir}/src/base64.cpp"
    "${_azure_core_dir}/src/context.cpp"
    "${_azure_core_dir}/src/credentials/authorization_challenge_parser.cpp"
    "${_azure_core_dir}/src/cryptography/md5.cpp"
    "${_azure_core_dir}/src/cryptography/sha_hash.cpp"
    "${_azure_core_dir}/src/datetime.cpp"
    "${_azure_core_dir}/src/environment.cpp"
    "${_azure_core_dir}/src/environment_log_level_listener.cpp"
    "${_azure_core_dir}/src/etag.cpp"
    "${_azure_core_dir}/src/exception.cpp"
    "${_azure_core_dir}/src/http/bearer_token_authentication_policy.cpp"
    "${_azure_core_dir}/src/http/curl/curl.cpp"
    "${_azure_core_dir}/src/http/http.cpp"
    "${_azure_core_dir}/src/http/http_sanitizer.cpp"
    "${_azure_core_dir}/src/http/log_policy.cpp"
    "${_azure_core_dir}/src/http/policy.cpp"
    "${_azure_core_dir}/src/http/raw_response.cpp"
    "${_azure_core_dir}/src/http/request.cpp"
    "${_azure_core_dir}/src/http/request_activity_policy.cpp"
    "${_azure_core_dir}/src/http/retry_policy.cpp"
    "${_azure_core_dir}/src/http/telemetry_policy.cpp"
    "${_azure_core_dir}/src/http/transport_policy.cpp"
    "${_azure_core_dir}/src/http/url.cpp"
    "${_azure_core_dir}/src/http/user_agent.cpp"
    "${_azure_core_dir}/src/io/body_stream.cpp"
    "${_azure_core_dir}/src/io/random_access_file_body_stream.cpp"
    "${_azure_core_dir}/src/logger.cpp"
    "${_azure_core_dir}/src/operation_status.cpp"
    "${_azure_core_dir}/src/resource_identifier.cpp"
    "${_azure_core_dir}/src/tracing/tracing.cpp"
    "${_azure_core_dir}/src/uuid.cpp"
)
set_target_properties(azure-core PROPERTIES OUTPUT_NAME azure-core)
target_include_directories(azure-core BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_azure_core_dir}/src"
)
target_compile_definitions(azure-core
    PUBLIC AZ_RTTI
    PRIVATE _azure_BUILDING_SDK BUILD_CURL_HTTP_TRANSPORT_ADAPTER
)
target_compile_options(azure-core PRIVATE -fno-operator-names)
target_link_libraries(azure-core
    PUBLIC curl openssl crypto Threads::Threads
)
tp_alias(Azure::azure-core azure-core)

# --- azure-identity ----------------------------------------------------------
add_library(azure-identity STATIC
    "${_azure_identity_dir}/src/azure_cli_credential.cpp"
    "${_azure_identity_dir}/src/azure_pipelines_credential.cpp"
    "${_azure_identity_dir}/src/chained_token_credential.cpp"
    "${_azure_identity_dir}/src/client_assertion_credential.cpp"
    "${_azure_identity_dir}/src/client_certificate_credential.cpp"
    "${_azure_identity_dir}/src/client_credential_core.cpp"
    "${_azure_identity_dir}/src/client_secret_credential.cpp"
    "${_azure_identity_dir}/src/default_azure_credential.cpp"
    "${_azure_identity_dir}/src/environment_credential.cpp"
    "${_azure_identity_dir}/src/managed_identity_credential.cpp"
    "${_azure_identity_dir}/src/managed_identity_source.cpp"
    "${_azure_identity_dir}/src/tenant_id_resolver.cpp"
    "${_azure_identity_dir}/src/token_cache.cpp"
    "${_azure_identity_dir}/src/token_credential_impl.cpp"
    "${_azure_identity_dir}/src/workload_identity_credential.cpp"
)
set_target_properties(azure-identity PROPERTIES OUTPUT_NAME azure-identity)
target_include_directories(azure-identity BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_azure_identity_dir}/src"
)
target_compile_definitions(azure-identity
    PUBLIC AZ_RTTI
    PRIVATE _azure_BUILDING_SDK
)
target_compile_options(azure-identity PRIVATE -fno-operator-names)
target_link_libraries(azure-identity
    PUBLIC azure-core crypto
)
tp_alias(Azure::azure-identity azure-identity)

# --- azure-storage-common ----------------------------------------------------
add_library(azure-storage-common STATIC
    "${_azure_storage_common_dir}/src/account_sas_builder.cpp"
    "${_azure_storage_common_dir}/src/crypt.cpp"
    "${_azure_storage_common_dir}/src/file_io.cpp"
    "${_azure_storage_common_dir}/src/reliable_stream.cpp"
    "${_azure_storage_common_dir}/src/shared_key_policy.cpp"
    "${_azure_storage_common_dir}/src/storage_bearer_token_authentication_policy.cpp"
    "${_azure_storage_common_dir}/src/storage_credential.cpp"
    "${_azure_storage_common_dir}/src/storage_exception.cpp"
    "${_azure_storage_common_dir}/src/storage_per_retry_policy.cpp"
    "${_azure_storage_common_dir}/src/storage_switch_to_secondary_policy.cpp"
    "${_azure_storage_common_dir}/src/xml_wrapper.cpp"
)
set_target_properties(azure-storage-common PROPERTIES OUTPUT_NAME azure-storage-common)
target_include_directories(azure-storage-common BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_azure_storage_common_dir}/src"
)
target_compile_definitions(azure-storage-common
    PUBLIC AZ_RTTI
    PRIVATE _azure_BUILDING_SDK
)
target_compile_options(azure-storage-common PRIVATE -fno-operator-names)
target_link_libraries(azure-storage-common
    PUBLIC azure-core xml2 openssl crypto
)
tp_alias(Azure::azure-storage-common azure-storage-common)

# --- azure-storage-blobs -----------------------------------------------------
add_library(azure-storage-blobs STATIC
    "${_azure_storage_blobs_dir}/src/append_blob_client.cpp"
    "${_azure_storage_blobs_dir}/src/blob_batch.cpp"
    "${_azure_storage_blobs_dir}/src/blob_client.cpp"
    "${_azure_storage_blobs_dir}/src/blob_container_client.cpp"
    "${_azure_storage_blobs_dir}/src/blob_lease_client.cpp"
    "${_azure_storage_blobs_dir}/src/blob_options.cpp"
    "${_azure_storage_blobs_dir}/src/blob_responses.cpp"
    "${_azure_storage_blobs_dir}/src/blob_sas_builder.cpp"
    "${_azure_storage_blobs_dir}/src/blob_service_client.cpp"
    "${_azure_storage_blobs_dir}/src/block_blob_client.cpp"
    "${_azure_storage_blobs_dir}/src/page_blob_client.cpp"
    "${_azure_storage_blobs_dir}/src/private/avro_parser.cpp"
    "${_azure_storage_blobs_dir}/src/rest_client.cpp"
)
set_target_properties(azure-storage-blobs PROPERTIES OUTPUT_NAME azure-storage-blobs)
target_include_directories(azure-storage-blobs BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_azure_storage_blobs_dir}/src"
)
target_compile_definitions(azure-storage-blobs
    PUBLIC AZ_RTTI
    PRIVATE _azure_BUILDING_SDK
)
target_compile_options(azure-storage-blobs PRIVATE -fno-operator-names)
target_link_libraries(azure-storage-blobs
    PUBLIC azure-storage-common azure-core
)
tp_alias(Azure::azure-storage-blobs azure-storage-blobs)
