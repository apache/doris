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

# Alibaba Cloud OpenAPI C++ SDK 1.36.1586 (BUILD_PRODUCT=core).
# Built directly without upstream add_subdirectory because upstream CMake forces
# CMAKE_CXX_STANDARD=11, defines an unprefixed `core` target, and writes
# Config.h into TP_SOURCE_DIR at configure time.
#
# Targets: ali-sdk (libalibabacloud-sdk-core.a), alibabacloud-sdk-core
# Headers: <alibabacloud/core/**>

tp_require_source(ALI_SDK)

set(_ali_sdk_dir "${TP_ALI_SDK_DIR}")
set(_ali_sdk_core_dir "${_ali_sdk_dir}/core")

function(_ali_sdk_stage_config_header sdk_dir core_dir)
    file(STRINGS "${sdk_dir}/VERSION" _ver LIMIT_COUNT 1)
    if (_ver MATCHES "^([0-9]+)\\.([0-9]+)\\.([0-9]+)")
        set(PROJECT_VERSION_MAJOR "${CMAKE_MATCH_1}")
        set(PROJECT_VERSION_MINOR "${CMAKE_MATCH_2}")
        set(PROJECT_VERSION_PATCH "${CMAKE_MATCH_3}")
    else()
        message(FATAL_ERROR "ali_sdk: cannot parse VERSION '${_ver}'")
    endif()
    file(READ "${core_dir}/src/Config.h.in" _cfg_in)
    string(CONFIGURE "${_cfg_in}" _cfg_out @ONLY)
    tp_write_header("alibabacloud/core/Config.h" "${_cfg_out}")
endfunction()

_ali_sdk_stage_config_header("${_ali_sdk_dir}" "${_ali_sdk_core_dir}")

tp_stage_files(alibabacloud/core
    "${_ali_sdk_core_dir}/include/alibabacloud/core/AlibabaCloud.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/AsyncCallerContext.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/ClientConfiguration.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/CommonClient.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/CommonRequest.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/CommonResponse.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/CoreClient.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/CoreExport.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/Credentials.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/CredentialsProvider.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/EndpointProvider.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/Error.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/Global.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/HmacSha1Signer.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/HttpClient.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/HttpMessage.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/HttpRequest.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/HttpResponse.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/InstanceProfileCredentialsProvider.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/NetworkProxy.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/Outcome.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/RoaServiceClient.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/RoaServiceRequest.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/RpcServiceClient.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/RpcServiceRequest.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/Runnable.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/ServiceRequest.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/ServiceResult.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/Signer.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/SimpleCredentialsProvider.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/StsAssumeRoleCredentialsProvider.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/Url.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/Utils.h"
)

tp_stage_files(alibabacloud/core/location
    "${_ali_sdk_core_dir}/include/alibabacloud/core/location/LocationClient.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/location/LocationRequest.h"
)

tp_stage_files(alibabacloud/core/location/model
    "${_ali_sdk_core_dir}/include/alibabacloud/core/location/model/DescribeEndpointsRequest.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/location/model/DescribeEndpointsResult.h"
)

tp_stage_files(alibabacloud/core/sts
    "${_ali_sdk_core_dir}/include/alibabacloud/core/sts/StsClient.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/sts/StsRequest.h"
)

tp_stage_files(alibabacloud/core/sts/model
    "${_ali_sdk_core_dir}/include/alibabacloud/core/sts/model/AssumeRoleRequest.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/sts/model/AssumeRoleResult.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/sts/model/GetCallerIdentityRequest.h"
    "${_ali_sdk_core_dir}/include/alibabacloud/core/sts/model/GetCallerIdentityResult.h"
)

add_library(ali-sdk STATIC
    "${_ali_sdk_core_dir}/src/AlibabaCloud.cc"
    "${_ali_sdk_core_dir}/src/AsyncCallerContext.cc"
    "${_ali_sdk_core_dir}/src/ClientConfiguration.cc"
    "${_ali_sdk_core_dir}/src/CommonClient.cc"
    "${_ali_sdk_core_dir}/src/CommonRequest.cc"
    "${_ali_sdk_core_dir}/src/CommonResponse.cc"
    "${_ali_sdk_core_dir}/src/CoreClient.cc"
    "${_ali_sdk_core_dir}/src/Credentials.cc"
    "${_ali_sdk_core_dir}/src/CredentialsProvider.cc"
    "${_ali_sdk_core_dir}/src/CurlHttpClient.cc"
    "${_ali_sdk_core_dir}/src/EcsMetadataFetcher.cc"
    "${_ali_sdk_core_dir}/src/EndpointProvider.cc"
    "${_ali_sdk_core_dir}/src/Error.cc"
    "${_ali_sdk_core_dir}/src/Executor.cc"
    "${_ali_sdk_core_dir}/src/HmacSha1Signer.cc"
    "${_ali_sdk_core_dir}/src/HttpClient.cc"
    "${_ali_sdk_core_dir}/src/HttpMessage.cc"
    "${_ali_sdk_core_dir}/src/HttpRequest.cc"
    "${_ali_sdk_core_dir}/src/HttpResponse.cc"
    "${_ali_sdk_core_dir}/src/InstanceProfileCredentialsProvider.cc"
    "${_ali_sdk_core_dir}/src/NetworkProxy.cc"
    "${_ali_sdk_core_dir}/src/Outcome.cc"
    "${_ali_sdk_core_dir}/src/RoaServiceClient.cc"
    "${_ali_sdk_core_dir}/src/RoaServiceRequest.cc"
    "${_ali_sdk_core_dir}/src/RpcServiceClient.cc"
    "${_ali_sdk_core_dir}/src/RpcServiceRequest.cc"
    "${_ali_sdk_core_dir}/src/Runnable.cc"
    "${_ali_sdk_core_dir}/src/ServiceRequest.cc"
    "${_ali_sdk_core_dir}/src/ServiceResult.cc"
    "${_ali_sdk_core_dir}/src/Signer.cc"
    "${_ali_sdk_core_dir}/src/SimpleCredentialsProvider.cc"
    "${_ali_sdk_core_dir}/src/StsAssumeRoleCredentialsProvider.cc"
    "${_ali_sdk_core_dir}/src/Url.cc"
    "${_ali_sdk_core_dir}/src/Utils.cc"
    "${_ali_sdk_core_dir}/src/location/LocationClient.cc"
    "${_ali_sdk_core_dir}/src/location/LocationRequest.cc"
    "${_ali_sdk_core_dir}/src/location/model/DescribeEndpointsRequest.cc"
    "${_ali_sdk_core_dir}/src/location/model/DescribeEndpointsResult.cc"
    "${_ali_sdk_core_dir}/src/sts/StsClient.cc"
    "${_ali_sdk_core_dir}/src/sts/StsRequest.cc"
    "${_ali_sdk_core_dir}/src/sts/model/AssumeRoleRequest.cc"
    "${_ali_sdk_core_dir}/src/sts/model/AssumeRoleResult.cc"
    "${_ali_sdk_core_dir}/src/sts/model/GetCallerIdentityRequest.cc"
    "${_ali_sdk_core_dir}/src/sts/model/GetCallerIdentityResult.cc"
)
set_target_properties(ali-sdk PROPERTIES OUTPUT_NAME alibabacloud-sdk-core)
target_include_directories(ali-sdk BEFORE PRIVATE
    "${TP_INCLUDE_DIR}"
    "${TP_INCLUDE_DIR}/alibabacloud/core"
    "${_ali_sdk_core_dir}/src"
)
# Utils.cc includes <uuid/uuid.h> and calls uuid_generate/uuid_unparse on all
# non-Windows platforms; linking Doris's in-graph libuuid target (`uuid`) works
# uniformly on Linux and macOS.
target_link_libraries(ali-sdk PUBLIC
    curl
    openssl
    crypto
    jsoncpp
    uuid
)
tp_alias(alibabacloud-sdk-core ali-sdk)
