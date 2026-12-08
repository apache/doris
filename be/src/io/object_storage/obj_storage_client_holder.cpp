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

#include "io/object_storage/obj_storage_client_holder.h"

#include <mutex>
#include <utility>

#include "common/logging.h"
#include "cpp/obj-storage/client/obj_storage_client_factory.h"
#include "cpp/obj-storage/rate_limit/rate_limited_obj_storage_client.h"
#include "util/s3_client_registry.h"

namespace doris::io {

ObjStorageClientHolder::ObjStorageClientHolder(
        ObjStorageClientConfig conf, std::shared_ptr<const ObjStorageRateLimitPolicy> policy,
        std::string bucket)
        : _rate_limit_policy(std::move(policy)),
          _bucket(std::move(bucket)),
          _conf(std::move(conf)) {}

ObjStorageClientHolder::~ObjStorageClientHolder() = default;

Result<std::shared_ptr<ObjStorageClient>> ObjStorageClientHolder::create_client(
        const ObjStorageClientConfig& conf, S3ClientScope* scope) const {
    // ExecEnv installs BE retention after initializing memory tracking. Standalone
    // tools keep the shared factory policy without constructing a tracked registry.
    ObjStorageClientBuildResult result;
    if (scope) {
        auto scoped = scope->get_or_create({.config = conf, .bucket = _bucket});
        if (!scoped.has_value()) {
            return ResultError(std::move(scoped).error());
        }
        result.client = std::move(scoped).value();
    } else {
        result = ObjStorageClientFactory::instance().create(conf, /*use_cache=*/true, _bucket);
    }
    if (!result.client) {
        if (result.unsupported) {
            return ResultError(Status::NotSupported("{}", result.error));
        }
        return ResultError(Status::InvalidArgument<false>(result.error));
    }
    if (_rate_limit_policy) {
        result.client = std::make_shared<RateLimitedObjStorageClient>(std::move(result.client),
                                                                      _rate_limit_policy);
    }
    return std::move(result.client);
}

Status ObjStorageClientHolder::init(S3ClientScope* scope) {
    _client = DORIS_TRY(create_client(_conf, scope));
    return Status::OK();
}

Status ObjStorageClientHolder::reset(const ObjStorageClientConfig& conf) {
    std::unique_lock update_lock(_update_mutex);
    if (!same_client_target(_conf, conf)) {
        return Status::InvalidArgument(
                "Cannot change storage target on an open object storage filesystem");
    }
    if (conf == _conf) {
        return Status::OK();
    }

    auto client = DORIS_TRY(create_client(conf));
    LOG(INFO) << "reset object storage client with new conf: "
              << obj_storage_config_to_string(conf);
    {
        std::lock_guard lock(_mtx);
        _client.swap(client);
        _conf = conf;
    }
    update_lock.unlock();
    return Status::OK();
}

} // namespace doris::io
