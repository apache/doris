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

#pragma once

#include <bthread/mutex.h>
#include <gen_cpp/cloud.pb.h>

#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "meta-store/txn_kv.h"
#include "meta-store/txn_kv_error.h"
#include "meta-store/versionstamp.h"

namespace doris::cloud {

struct SourceSnapshotInfo {
    std::string source_instance_id;
    Versionstamp source_snapshot_version;
};

struct InstanceSnapshotInfo {
    MultiVersionStatus multi_version_status = MultiVersionStatus::MULTI_VERSION_DISABLED;
    std::optional<SourceSnapshotInfo> source_snapshot;
};

// Manages per-instance snapshot and multi-version metadata (multi_version_status and
// clone source snapshot lineage), decoupled from compute resource management.
class InstanceSnapshotMeta {
public:
    explicit InstanceSnapshotMeta(std::shared_ptr<TxnKv> txn_kv = nullptr)
            : txn_kv_(std::move(txn_kv)) {}
    virtual ~InstanceSnapshotMeta() = default;

    // Scans all instances from TxnKv and populates the cache.
    // Returns 0 for success, non-zero for failure.
    virtual int init();

    // Refreshes a single instance from TxnKv (serialized by refresh_mtx_).
    virtual std::pair<TxnErrorCode, std::string> refresh_instance(const std::string& instance_id);

    // Executes `commit_fn` under refresh_mtx_ and, on TXN_OK, publishes `instance` to the cache
    // before releasing refresh_mtx_. Allows callers to coordinate commits across caches without
    // coupling InstanceSnapshotMeta to upper layers.
    template <typename Fn>
    TxnErrorCode commit_and_refresh_with(const std::string& instance_id,
                                         const InstanceInfoPB& instance, Fn&& commit_fn) {
        std::lock_guard<bthread::Mutex> refresh_lock(refresh_mtx_);
        TxnErrorCode err = std::forward<Fn>(commit_fn)();
        if (err == TxnErrorCode::TXN_OK) {
            publish_locked(instance_id, instance);
        }
        return err;
    }

    // Updates a single instance from an already-loaded InstanceInfoPB.
    virtual void update_instance(const std::string& instance_id, const InstanceInfoPB& instance);

    // Refreshes `instance_id` and, if it has an active clone source, walks its ancestor chain
    // via point-gets from TxnKv in a single transaction (serialized by refresh_mtx_).
    // Missing instances are evicted from the cache.
    // Returns 0 on success, non-zero on transient KV or parse error.
    int refresh_clone_chain(const std::string& instance_id);

    virtual bool is_version_read_enabled(std::string_view instance_id) const;

    virtual bool is_version_write_enabled(std::string_view instance_id) const;

    virtual MultiVersionStatus get_instance_multi_version_status(
            std::string_view instance_id) const;

    virtual bool get_source_snapshot_info(const std::string& instance_id,
                                          std::string* source_instance_id,
                                          Versionstamp* source_snapshot_version) const;

private:
    static InstanceSnapshotInfo extract_snapshot_info(const std::string& instance_id,
                                                      const InstanceInfoPB& instance);

    void publish_locked(const std::string& instance_id, const InstanceInfoPB& instance);

    // Serializes KV reads, commits, and evictions through cache publication;
    // never acquired by hot-path readers on mtx_. Lock order: refresh_mtx_ -> mtx_.
    bthread::Mutex refresh_mtx_;
    mutable std::shared_mutex mtx_;
    std::unordered_map<std::string, InstanceSnapshotInfo> instances_;
    std::shared_ptr<TxnKv> txn_kv_;
};

} // namespace doris::cloud
