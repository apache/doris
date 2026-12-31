// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "cpp/obj-storage/auth/oss/oss_auth.h"

#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/platform/Environment.h>

#include <algorithm>
#include <cctype>
#include <type_traits>
#include <variant>

namespace doris {
namespace {

Aws::String trim_env_value(Aws::String value) {
    const auto non_space = [](unsigned char c) { return !std::isspace(c); };
    value.erase(value.begin(), std::find_if(value.begin(), value.end(), non_space));
    value.erase(std::find_if(value.rbegin(), value.rend(), non_space).base(), value.end());
    return value;
}

// Match the native OSS SDK's environment variable names while using the AWS SDK
// to sign requests. Returning empty credentials falls back to unsigned anonymous
// access without consulting AWS environment variables, profiles, or metadata.
class OssEnvironmentCredentialsProvider : public Aws::Auth::AWSCredentialsProvider {
public:
    Aws::Auth::AWSCredentials GetAWSCredentials() override {
        auto ak = trim_env_value(Aws::Environment::GetEnv("OSS_ACCESS_KEY_ID"));
        auto sk = trim_env_value(Aws::Environment::GetEnv("OSS_ACCESS_KEY_SECRET"));
        if (ak.empty() || sk.empty()) {
            return {};
        }
        return {ak, sk, trim_env_value(Aws::Environment::GetEnv("OSS_SESSION_TOKEN"))};
    }
};

} // namespace

std::shared_ptr<Aws::Auth::AWSCredentialsProvider> create_oss_credentials_provider(
        const AccessKeyOrAnonymousObjStorageAuth& auth) {
    return std::visit(
            []<typename T>(const T& value) -> std::shared_ptr<Aws::Auth::AWSCredentialsProvider> {
                if constexpr (std::is_same_v<T, AccessKeyObjStorageAuth>) {
                    Aws::Auth::AWSCredentials credentials(value.access_key, value.secret_key);
                    if (!value.session_token.empty()) {
                        credentials.SetSessionToken(value.session_token);
                    }
                    return std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(
                            std::move(credentials));
                } else {
                    // Keyless OSS resolves process OSS_* env vars before falling back to anonymous.
                    return std::make_shared<OssEnvironmentCredentialsProvider>();
                }
            },
            auth);
}

} // namespace doris
