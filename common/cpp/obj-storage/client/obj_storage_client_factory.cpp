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

#include "cpp/obj-storage/client/obj_storage_client_factory.h"

#include <glog/logging.h>

#include <exception>
#include <type_traits>
#include <utility>

#include "cpp/obj-storage/client/bos_obj_storage_client.h"
#include "cpp/obj-storage/client/cos_obj_storage_client.h"
#include "cpp/obj-storage/client/gcp_obj_storage_client.h"
#include "cpp/obj-storage/client/obs_obj_storage_client.h"
#include "cpp/obj-storage/client/oss_obj_storage_client.h"
#include "cpp/obj-storage/client/s3_obj_storage_client.h"
#include "cpp/obj-storage/client/tos_obj_storage_client.h"
#ifdef USE_AZURE
#include "cpp/obj-storage/client/azure_obj_storage_client.h"
#endif

namespace doris {

ObjStorageClientFactory& ObjStorageClientFactory::instance() {
    static ObjStorageClientFactory factory;
    return factory;
}

ObjStorageClientBuildResult ObjStorageClientFactory::create(const ObjStorageClientConfig& config,
                                                            bool use_cache,
                                                            const std::string& bucket) {
    if (auto error = validate_obj_storage_config(config)) {
        return {.error = std::move(*error)};
    }

#ifdef BE_TEST
    {
        std::lock_guard l(_lock);
        if (_test_client_creator) {
            return {.client = _test_client_creator(config)};
        }
    }
#endif

    const auto* aws = std::get_if<AwsObjStorageConfig>(&config);
    const auto* keys = aws ? std::get_if<AccessKeyObjStorageAuth>(&aws->auth.source) : nullptr;
    const bool temporary = keys && !keys->session_token.empty();
    if (use_cache && temporary) {
        if (auto client = get_or_publish_session(config, bucket, nullptr)) {
            return {.client = std::move(client)};
        }
    } else if (use_cache) {
        std::lock_guard l(_lock);
        auto bucket_cache = _cache.find(bucket);
        if (bucket_cache != _cache.end()) {
            auto it = bucket_cache->second.find(config);
            if (it != bucket_cache->second.end()) {
                return {.client = it->second};
            }
        }
    }

    ObjStorageClientBuildResult result;
    try {
        result = std::visit(
                []<class C>(const C& settings) -> ObjStorageClientBuildResult {
                    if constexpr (std::is_same_v<C, AwsObjStorageConfig>) {
                        return S3ObjStorageClient::create(settings);
                    } else if constexpr (std::is_same_v<C, BosObjStorageConfig>) {
                        return BosObjStorageClient::create(settings);
                    } else if constexpr (std::is_same_v<C, CosObjStorageConfig>) {
                        return CosObjStorageClient::create(settings);
                    } else if constexpr (std::is_same_v<C, GcpObjStorageConfig>) {
                        return GcpObjStorageClient::create(settings);
                    } else if constexpr (std::is_same_v<C, ObsObjStorageConfig>) {
                        return ObsObjStorageClient::create(settings);
                    } else if constexpr (std::is_same_v<C, OssObjStorageConfig>) {
                        return OssObjStorageClient::create(settings);
                    } else if constexpr (std::is_same_v<C, TosObjStorageConfig>) {
                        return TosObjStorageClient::create(settings);
                    } else if constexpr (std::is_same_v<C, AzureObjStorageConfig>) {
#ifdef USE_AZURE
                        return AzureObjStorageClient::create(settings);
#else
                        return {.error = "Azure support is disabled in this build",
                                .unsupported = true};
#endif
                    }
                },
                config);
    } catch (const std::exception& ex) {
        result.error = ex.what();
    }
    if (!result.client) {
        if (!result.unsupported) {
            result.error = "failed to create object storage client: " + result.error;
        }
        return result;
    }
    LOG(INFO) << "create object storage client with " << obj_storage_config_to_string(config);

    if (use_cache && temporary) {
        return {.client = get_or_publish_session(config, bucket, result.client)};
    }
    if (use_cache) {
        std::lock_guard l(_lock);
        auto [it, _] = _cache[bucket].emplace(config, std::move(result.client));
        return {.client = it->second};
    }
    return result;
}

std::shared_ptr<ObjStorageClient> ObjStorageClientFactory::get_or_publish_session(
        const ObjStorageClientConfig& config, const std::string& bucket,
        const std::shared_ptr<ObjStorageClient>& candidate) {
    std::lock_guard l(_lock);
    // SDK construction runs outside the lock. Prefer a concurrent writer's live client.
    auto bucket_it = _sessions.find(bucket);
    if (bucket_it != _sessions.end()) {
        auto it = bucket_it->second.find(config);
        if (it != bucket_it->second.end()) {
            if (auto client = it->second.lock()) {
                return client;
            }
        }
    }
    if (!candidate) {
        return nullptr;
    }
    // Amortize the scan over as many new sessions as survived the previous sweep.
    // Otherwise concurrent exports make each cache miss scan every active writer.
    if (_sessions_until_cleanup == 0) {
        for (auto it = _sessions.begin(); it != _sessions.end();) {
            auto& entries = it->second;
            std::erase_if(entries, [](const auto& entry) { return entry.second.expired(); });
            if (entries.empty()) {
                it = _sessions.erase(it);
            } else {
                _sessions_until_cleanup += entries.size();
                ++it;
            }
        }
    } else {
        --_sessions_until_cleanup;
    }
    _sessions[bucket][config] = candidate;
    return candidate;
}

#ifdef BE_TEST
void ObjStorageClientFactory::set_client_creator_for_test(
        std::function<std::shared_ptr<ObjStorageClient>(const ObjStorageClientConfig&)> creator) {
    std::lock_guard l(_lock);
    _test_client_creator = std::move(creator);
}

void ObjStorageClientFactory::clear_client_creator_for_test() {
    std::lock_guard l(_lock);
    _test_client_creator = nullptr;
}
#endif

} // namespace doris
