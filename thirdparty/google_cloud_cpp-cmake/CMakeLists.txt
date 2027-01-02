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

# google-cloud-cpp 2.45.0 (GOOGLE_CLOUD_CPP_ENABLE=oauth2).
# Built directly without upstream add_subdirectory because upstream CMake writes
# version_info.h, *.bzl, and MODULE.bazel into TP_SOURCE_DIR at configure time
# and registers global helper targets (doxygen-docs, all-docfx, testing_util).
#
# Targets: google_cloud_cpp_common, google_cloud_cpp_rest_internal,
#          google_cloud_cpp_oauth2
# Aliases: google-cloud-cpp::common, google-cloud-cpp::rest_internal,
#          google-cloud-cpp::oauth2
# Headers: <google/cloud/**> (staged under google/cloud only so google/protobuf
#          is untouched)

tp_require_source(GOOGLE_CLOUD_CPP)
find_package(Threads REQUIRED)

set(_gcp_dir "${TP_GOOGLE_CLOUD_CPP_DIR}")
set(_gcp_cloud_dir "${_gcp_dir}/google/cloud")
set(_gcp_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/google_cloud_cpp")
file(MAKE_DIRECTORY "${_gcp_gen_dir}")

function(_google_cloud_cpp_generate_files src_dir cloud_dir gen_dir pkg_source)
    if (pkg_source MATCHES "([0-9]+)\\.([0-9]+)\\.([0-9]+)")
        set(PROJECT_VERSION_MAJOR "${CMAKE_MATCH_1}")
        set(PROJECT_VERSION_MINOR "${CMAKE_MATCH_2}")
        set(PROJECT_VERSION_PATCH "${CMAKE_MATCH_3}")
    else()
        message(FATAL_ERROR "Cannot parse version from ${pkg_source}")
    endif()
    set(PROJECT_VERSION_PRE_RELEASE "")

    file(READ "${cloud_dir}/internal/version_info.h.in" _ver_in)
    string(CONFIGURE "${_ver_in}" _ver_out @ONLY)
    tp_write_header("google/cloud/internal/version_info.h" "${_ver_out}")

    string(TOUPPER "${CMAKE_BUILD_TYPE}" GOOGLE_CLOUD_CPP_BUILD_TYPE_UPPER)
    set(GOOGLE_CLOUD_CPP_BUILD_METADATA "")
    configure_file(
        "${cloud_dir}/internal/build_info.cc.in"
        "${gen_dir}/build_info.cc"
    )
endfunction()

_google_cloud_cpp_generate_files(
    "${_gcp_dir}" "${_gcp_cloud_dir}" "${_gcp_gen_dir}" "${TP_GOOGLE_CLOUD_CPP_SOURCE}")

# Stage the exact public headers of common, rest_internal, and oauth2 into
# ${TP_INCLUDE_DIR}/google/cloud/... (never symlinking ${TP_INCLUDE_DIR}/google).
tp_stage_files(google/cloud
    "${_gcp_cloud_dir}/access_token.h"
    "${_gcp_cloud_dir}/backoff_policy.h"
    "${_gcp_cloud_dir}/common_options.h"
    "${_gcp_cloud_dir}/credentials.h"
    "${_gcp_cloud_dir}/experimental_tag.h"
    "${_gcp_cloud_dir}/future.h"
    "${_gcp_cloud_dir}/future_generic.h"
    "${_gcp_cloud_dir}/future_void.h"
    "${_gcp_cloud_dir}/idempotency.h"
    "${_gcp_cloud_dir}/kms_key_name.h"
    "${_gcp_cloud_dir}/location.h"
    "${_gcp_cloud_dir}/log.h"
    "${_gcp_cloud_dir}/no_await_tag.h"
    "${_gcp_cloud_dir}/opentelemetry_options.h"
    "${_gcp_cloud_dir}/optional.h"
    "${_gcp_cloud_dir}/options.h"
    "${_gcp_cloud_dir}/polling_policy.h"
    "${_gcp_cloud_dir}/project.h"
    "${_gcp_cloud_dir}/rest_options.h"
    "${_gcp_cloud_dir}/retry_policy.h"
    "${_gcp_cloud_dir}/rpc_metadata.h"
    "${_gcp_cloud_dir}/ssl_certificate.h"
    "${_gcp_cloud_dir}/status.h"
    "${_gcp_cloud_dir}/status_or.h"
    "${_gcp_cloud_dir}/stream_range.h"
    "${_gcp_cloud_dir}/terminate_handler.h"
    "${_gcp_cloud_dir}/tracing_options.h"
    "${_gcp_cloud_dir}/universe_domain_options.h"
    "${_gcp_cloud_dir}/version.h"
)

tp_stage_files(google/cloud/internal
    "${_gcp_cloud_dir}/internal/absl_str_cat_quiet.h"
    "${_gcp_cloud_dir}/internal/absl_str_join_quiet.h"
    "${_gcp_cloud_dir}/internal/absl_str_replace_quiet.h"
    "${_gcp_cloud_dir}/internal/algorithm.h"
    "${_gcp_cloud_dir}/internal/api_client_header.h"
    "${_gcp_cloud_dir}/internal/attributes.h"
    "${_gcp_cloud_dir}/internal/auth_header_error.h"
    "${_gcp_cloud_dir}/internal/backoff_policy.h"
    "${_gcp_cloud_dir}/internal/base64_transforms.h"
    "${_gcp_cloud_dir}/internal/big_endian.h"
    "${_gcp_cloud_dir}/internal/binary_data_as_debug_string.h"
    "${_gcp_cloud_dir}/internal/build_info.h"
    "${_gcp_cloud_dir}/internal/call_context.h"
    "${_gcp_cloud_dir}/internal/clock.h"
    "${_gcp_cloud_dir}/internal/compiler_info.h"
    "${_gcp_cloud_dir}/internal/compute_engine_util.h"
    "${_gcp_cloud_dir}/internal/credentials_impl.h"
    "${_gcp_cloud_dir}/internal/curl_handle.h"
    "${_gcp_cloud_dir}/internal/curl_handle_factory.h"
    "${_gcp_cloud_dir}/internal/curl_http_payload.h"
    "${_gcp_cloud_dir}/internal/curl_impl.h"
    "${_gcp_cloud_dir}/internal/curl_options.h"
    "${_gcp_cloud_dir}/internal/curl_rest_client.h"
    "${_gcp_cloud_dir}/internal/curl_rest_response.h"
    "${_gcp_cloud_dir}/internal/curl_wrappers.h"
    "${_gcp_cloud_dir}/internal/curl_writev.h"
    "${_gcp_cloud_dir}/internal/debug_future_status.h"
    "${_gcp_cloud_dir}/internal/debug_string.h"
    "${_gcp_cloud_dir}/internal/detect_gcp.h"
    "${_gcp_cloud_dir}/internal/detect_gcp_impl.h"
    "${_gcp_cloud_dir}/internal/diagnostics_pop.inc"
    "${_gcp_cloud_dir}/internal/diagnostics_push.inc"
    "${_gcp_cloud_dir}/internal/disable_deprecation_warnings.inc"
    "${_gcp_cloud_dir}/internal/disable_msvc_crt_secure_warnings.inc"
    "${_gcp_cloud_dir}/internal/error_context.h"
    "${_gcp_cloud_dir}/internal/external_account_source_format.h"
    "${_gcp_cloud_dir}/internal/external_account_token_source_aws.h"
    "${_gcp_cloud_dir}/internal/external_account_token_source_file.h"
    "${_gcp_cloud_dir}/internal/external_account_token_source_url.h"
    "${_gcp_cloud_dir}/internal/filesystem.h"
    "${_gcp_cloud_dir}/internal/format_time_point.h"
    "${_gcp_cloud_dir}/internal/future_base.h"
    "${_gcp_cloud_dir}/internal/future_coroutines.h"
    "${_gcp_cloud_dir}/internal/future_fwd.h"
    "${_gcp_cloud_dir}/internal/future_impl.h"
    "${_gcp_cloud_dir}/internal/future_then_impl.h"
    "${_gcp_cloud_dir}/internal/getenv.h"
    "${_gcp_cloud_dir}/internal/group_options.h"
    "${_gcp_cloud_dir}/internal/http_header.h"
    "${_gcp_cloud_dir}/internal/http_payload.h"
    "${_gcp_cloud_dir}/internal/invocation_id_generator.h"
    "${_gcp_cloud_dir}/internal/invoke_result.h"
    "${_gcp_cloud_dir}/internal/ios_flags_saver.h"
    "${_gcp_cloud_dir}/internal/json_parsing.h"
    "${_gcp_cloud_dir}/internal/log_impl.h"
    "${_gcp_cloud_dir}/internal/make_jwt_assertion.h"
    "${_gcp_cloud_dir}/internal/make_status.h"
    "${_gcp_cloud_dir}/internal/noexcept_action.h"
    "${_gcp_cloud_dir}/internal/non_constructible.h"
    "${_gcp_cloud_dir}/internal/oauth2_access_token_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_anonymous_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_api_key_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_authorized_user_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_cached_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_compute_engine_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_credential_constants.h"
    "${_gcp_cloud_dir}/internal/oauth2_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_decorate_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_error_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_external_account_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_external_account_token_source.h"
    "${_gcp_cloud_dir}/internal/oauth2_google_application_default_credentials_file.h"
    "${_gcp_cloud_dir}/internal/oauth2_google_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_http_client_factory.h"
    "${_gcp_cloud_dir}/internal/oauth2_impersonate_service_account_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_logging_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_minimal_iam_credentials_rest.h"
    "${_gcp_cloud_dir}/internal/oauth2_refreshing_credentials_wrapper.h"
    "${_gcp_cloud_dir}/internal/oauth2_service_account_credentials.h"
    "${_gcp_cloud_dir}/internal/oauth2_universe_domain.h"
    "${_gcp_cloud_dir}/internal/opentelemetry.h"
    "${_gcp_cloud_dir}/internal/opentelemetry_context.h"
    "${_gcp_cloud_dir}/internal/pagination_range.h"
    "${_gcp_cloud_dir}/internal/parse_rfc3339.h"
    "${_gcp_cloud_dir}/internal/parse_service_account_p12_file.h"
    "${_gcp_cloud_dir}/internal/populate_common_options.h"
    "${_gcp_cloud_dir}/internal/populate_rest_options.h"
    "${_gcp_cloud_dir}/internal/port_platform.h"
    "${_gcp_cloud_dir}/internal/random.h"
    "${_gcp_cloud_dir}/internal/rest_carrier.h"
    "${_gcp_cloud_dir}/internal/rest_client.h"
    "${_gcp_cloud_dir}/internal/rest_context.h"
    "${_gcp_cloud_dir}/internal/rest_lro_helpers.h"
    "${_gcp_cloud_dir}/internal/rest_opentelemetry.h"
    "${_gcp_cloud_dir}/internal/rest_options.h"
    "${_gcp_cloud_dir}/internal/rest_parse_json_error.h"
    "${_gcp_cloud_dir}/internal/rest_request.h"
    "${_gcp_cloud_dir}/internal/rest_response.h"
    "${_gcp_cloud_dir}/internal/rest_retry_loop.h"
    "${_gcp_cloud_dir}/internal/rest_set_metadata.h"
    "${_gcp_cloud_dir}/internal/retry_info.h"
    "${_gcp_cloud_dir}/internal/retry_loop_helpers.h"
    "${_gcp_cloud_dir}/internal/retry_policy_impl.h"
    "${_gcp_cloud_dir}/internal/service_endpoint.h"
    "${_gcp_cloud_dir}/internal/sha256_hash.h"
    "${_gcp_cloud_dir}/internal/sha256_hmac.h"
    "${_gcp_cloud_dir}/internal/sha256_type.h"
    "${_gcp_cloud_dir}/internal/sign_using_sha256.h"
    "${_gcp_cloud_dir}/internal/status_payload_keys.h"
    "${_gcp_cloud_dir}/internal/status_utils.h"
    "${_gcp_cloud_dir}/internal/strerror.h"
    "${_gcp_cloud_dir}/internal/subject_token.h"
    "${_gcp_cloud_dir}/internal/throw_delegate.h"
    "${_gcp_cloud_dir}/internal/timer_queue.h"
    "${_gcp_cloud_dir}/internal/trace_propagator.h"
    "${_gcp_cloud_dir}/internal/traced_stream_range.h"
    "${_gcp_cloud_dir}/internal/tracing_http_payload.h"
    "${_gcp_cloud_dir}/internal/tracing_rest_client.h"
    "${_gcp_cloud_dir}/internal/tracing_rest_response.h"
    "${_gcp_cloud_dir}/internal/tuple.h"
    "${_gcp_cloud_dir}/internal/type_list.h"
    "${_gcp_cloud_dir}/internal/type_traits.h"
    "${_gcp_cloud_dir}/internal/unified_rest_credentials.h"
    "${_gcp_cloud_dir}/internal/url_encode.h"
    "${_gcp_cloud_dir}/internal/user_agent_prefix.h"
    "${_gcp_cloud_dir}/internal/utility.h"
)

tp_stage_files(google/cloud/internal/win32
    "${_gcp_cloud_dir}/internal/win32/win32_helpers.h"
)

tp_stage_files(google/cloud/oauth2
    "${_gcp_cloud_dir}/oauth2/access_token_generator.h"
)

# --- google_cloud_cpp_common -------------------------------------------------
add_library(google_cloud_cpp_common STATIC
    "${_gcp_gen_dir}/build_info.cc"
    "${_gcp_cloud_dir}/access_token.cc"
    "${_gcp_cloud_dir}/credentials.cc"
    "${_gcp_cloud_dir}/internal/api_client_header.cc"
    "${_gcp_cloud_dir}/internal/auth_header_error.cc"
    "${_gcp_cloud_dir}/internal/backoff_policy.cc"
    "${_gcp_cloud_dir}/internal/base64_transforms.cc"
    "${_gcp_cloud_dir}/internal/compiler_info.cc"
    "${_gcp_cloud_dir}/internal/compute_engine_util.cc"
    "${_gcp_cloud_dir}/internal/credentials_impl.cc"
    "${_gcp_cloud_dir}/internal/debug_future_status.cc"
    "${_gcp_cloud_dir}/internal/debug_string.cc"
    "${_gcp_cloud_dir}/internal/detect_gcp_impl.cc"
    "${_gcp_cloud_dir}/internal/error_context.cc"
    "${_gcp_cloud_dir}/internal/filesystem.cc"
    "${_gcp_cloud_dir}/internal/format_time_point.cc"
    "${_gcp_cloud_dir}/internal/future_impl.cc"
    "${_gcp_cloud_dir}/internal/future_then_impl.cc"
    "${_gcp_cloud_dir}/internal/getenv.cc"
    "${_gcp_cloud_dir}/internal/invocation_id_generator.cc"
    "${_gcp_cloud_dir}/internal/log_impl.cc"
    "${_gcp_cloud_dir}/internal/make_status.cc"
    "${_gcp_cloud_dir}/internal/noexcept_action.cc"
    "${_gcp_cloud_dir}/internal/opentelemetry.cc"
    "${_gcp_cloud_dir}/internal/opentelemetry_context.cc"
    "${_gcp_cloud_dir}/internal/parse_rfc3339.cc"
    "${_gcp_cloud_dir}/internal/populate_common_options.cc"
    "${_gcp_cloud_dir}/internal/random.cc"
    "${_gcp_cloud_dir}/internal/retry_loop_helpers.cc"
    "${_gcp_cloud_dir}/internal/retry_policy_impl.cc"
    "${_gcp_cloud_dir}/internal/service_endpoint.cc"
    "${_gcp_cloud_dir}/internal/sha256_hash.cc"
    "${_gcp_cloud_dir}/internal/sha256_hmac.cc"
    "${_gcp_cloud_dir}/internal/status_payload_keys.cc"
    "${_gcp_cloud_dir}/internal/status_utils.cc"
    "${_gcp_cloud_dir}/internal/strerror.cc"
    "${_gcp_cloud_dir}/internal/subject_token.cc"
    "${_gcp_cloud_dir}/internal/throw_delegate.cc"
    "${_gcp_cloud_dir}/internal/timer_queue.cc"
    "${_gcp_cloud_dir}/internal/trace_propagator.cc"
    "${_gcp_cloud_dir}/internal/url_encode.cc"
    "${_gcp_cloud_dir}/internal/user_agent_prefix.cc"
    "${_gcp_cloud_dir}/kms_key_name.cc"
    "${_gcp_cloud_dir}/location.cc"
    "${_gcp_cloud_dir}/log.cc"
    "${_gcp_cloud_dir}/options.cc"
    "${_gcp_cloud_dir}/project.cc"
    "${_gcp_cloud_dir}/status.cc"
    "${_gcp_cloud_dir}/terminate_handler.cc"
    "${_gcp_cloud_dir}/tracing_options.cc"
    "${_gcp_cloud_dir}/version.cc"
)
target_include_directories(google_cloud_cpp_common BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_gcp_dir}"
)
target_link_libraries(google_cloud_cpp_common PUBLIC
    absl::base
    absl::memory
    absl::optional
    absl::span
    absl::str_format
    absl::time
    absl::variant
    crypto
    Threads::Threads
)
tp_alias(google-cloud-cpp::common google_cloud_cpp_common)

# --- google_cloud_cpp_rest_internal ------------------------------------------
add_library(google_cloud_cpp_rest_internal STATIC
    "${_gcp_cloud_dir}/internal/binary_data_as_debug_string.cc"
    "${_gcp_cloud_dir}/internal/curl_handle.cc"
    "${_gcp_cloud_dir}/internal/curl_handle_factory.cc"
    "${_gcp_cloud_dir}/internal/curl_http_payload.cc"
    "${_gcp_cloud_dir}/internal/curl_impl.cc"
    "${_gcp_cloud_dir}/internal/curl_rest_client.cc"
    "${_gcp_cloud_dir}/internal/curl_rest_response.cc"
    "${_gcp_cloud_dir}/internal/curl_wrappers.cc"
    "${_gcp_cloud_dir}/internal/curl_writev.cc"
    "${_gcp_cloud_dir}/internal/external_account_source_format.cc"
    "${_gcp_cloud_dir}/internal/external_account_token_source_aws.cc"
    "${_gcp_cloud_dir}/internal/external_account_token_source_file.cc"
    "${_gcp_cloud_dir}/internal/external_account_token_source_url.cc"
    "${_gcp_cloud_dir}/internal/http_header.cc"
    "${_gcp_cloud_dir}/internal/json_parsing.cc"
    "${_gcp_cloud_dir}/internal/make_jwt_assertion.cc"
    "${_gcp_cloud_dir}/internal/oauth2_access_token_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_anonymous_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_api_key_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_authorized_user_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_cached_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_compute_engine_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_decorate_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_error_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_external_account_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_google_application_default_credentials_file.cc"
    "${_gcp_cloud_dir}/internal/oauth2_google_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_impersonate_service_account_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_logging_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_minimal_iam_credentials_rest.cc"
    "${_gcp_cloud_dir}/internal/oauth2_refreshing_credentials_wrapper.cc"
    "${_gcp_cloud_dir}/internal/oauth2_service_account_credentials.cc"
    "${_gcp_cloud_dir}/internal/oauth2_universe_domain.cc"
    "${_gcp_cloud_dir}/internal/openssl/parse_service_account_p12_file.cc"
    "${_gcp_cloud_dir}/internal/openssl/sign_using_sha256.cc"
    "${_gcp_cloud_dir}/internal/populate_rest_options.cc"
    "${_gcp_cloud_dir}/internal/rest_carrier.cc"
    "${_gcp_cloud_dir}/internal/rest_context.cc"
    "${_gcp_cloud_dir}/internal/rest_lro_helpers.cc"
    "${_gcp_cloud_dir}/internal/rest_opentelemetry.cc"
    "${_gcp_cloud_dir}/internal/rest_parse_json_error.cc"
    "${_gcp_cloud_dir}/internal/rest_request.cc"
    "${_gcp_cloud_dir}/internal/rest_response.cc"
    "${_gcp_cloud_dir}/internal/rest_set_metadata.cc"
    "${_gcp_cloud_dir}/internal/tracing_http_payload.cc"
    "${_gcp_cloud_dir}/internal/tracing_rest_client.cc"
    "${_gcp_cloud_dir}/internal/tracing_rest_response.cc"
    "${_gcp_cloud_dir}/internal/unified_rest_credentials.cc"
)
target_include_directories(google_cloud_cpp_rest_internal BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_gcp_dir}"
)
target_compile_definitions(google_cloud_cpp_rest_internal PUBLIC
    GOOGLE_CLOUD_CPP_HAVE_OPENSSL
)
target_link_libraries(google_cloud_cpp_rest_internal PUBLIC
    google_cloud_cpp_common
    absl::span
    nlohmann_json::nlohmann_json
    crc32c
    curl
    openssl
    crypto
    libz
    Threads::Threads
)
tp_alias(google-cloud-cpp::rest_internal google_cloud_cpp_rest_internal)

# --- google_cloud_cpp_oauth2 -------------------------------------------------
add_library(google_cloud_cpp_oauth2 STATIC
    "${_gcp_cloud_dir}/oauth2/access_token_generator.cc"
)
target_include_directories(google_cloud_cpp_oauth2 BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${_gcp_dir}"
)
target_link_libraries(google_cloud_cpp_oauth2 PUBLIC
    google_cloud_cpp_rest_internal
    google_cloud_cpp_common
)
tp_alias(google-cloud-cpp::oauth2 google_cloud_cpp_oauth2)
