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

#include "meta-store/instance_snapshot_meta.h"

#include <fmt/format.h>

#include <mutex>
#include <unordered_set>
#include <vector>

#include "common/defer.h"
#include "common/logging.h"
#include "common/string_util.h"
#include "meta-store/keys.h"

namespace doris::cloud {

InstanceSnapshotInfo InstanceSnapshotMeta::extract_snapshot_info(const std::string& instance_id,
                                                                 const InstanceInfoPB& instance) {
    InstanceSnapshotInfo info;
    if (instance.has_multi_version_status()) {
        info.multi_version_status = instance.multi_version_status();
    }

    if (instance.has_source_instance_id() && !instance.source_instance_id().empty()) {
        // Instances that have completed snapshot compact should not carry a clone source link.
        if (instance.snapshot_compact_status() != SnapshotCompactStatus::SNAPSHOT_COMPACT_DONE) {
            Versionstamp versionstamp;
            if (!Versionstamp::from_string(instance.source_snapshot_id(), &versionstamp)) {
                LOG(WARNING) << "invalid source_snapshot_id, instance_id=" << instance_id
                             << " source_snapshot_id=" << instance.source_snapshot_id()
                             << " source_instance_id=" << instance.source_instance_id();
            } else {
                info.source_snapshot =
                        SourceSnapshotInfo {instance.source_instance_id(), versionstamp};
            }
        }
    }

    return info;
}

int InstanceSnapshotMeta::init() {
    if (!txn_kv_) {
        LOG(WARNING) << "failed to init InstanceSnapshotMeta, txn_kv is null";
        return -1;
    }

    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        LOG(WARNING) << "failed to init txn in InstanceSnapshotMeta::init, err=" << err;
        return -1;
    }

    InstanceKeyInfo key0_info {""};
    InstanceKeyInfo key1_info {"\xff"};
    std::string key0;
    std::string key1;
    instance_key(key0_info, &key0);
    instance_key(key1_info, &key1);

    std::unique_ptr<RangeGetIterator> it;
    int num_instances = 0;
    DORIS_CLOUD_DEFER_COPY(key0, key1) {
        LOG(INFO) << "InstanceSnapshotMeta::init get instances, num_instances=" << num_instances
                  << " range=[" << hex(key0) << "," << hex(key1) << "]";
    };

    std::unordered_map<std::string, InstanceSnapshotInfo> new_instances;
    constexpr int limit = 10000;
    while (it == nullptr || it->more()) {
        err = txn->get(key0, key1, &it, false, limit);
        if (err == TxnErrorCode::TXN_TOO_OLD) {
            LOG(WARNING) << "failed to get instance in InstanceSnapshotMeta::init, err=txn too old"
                         << " already read " << num_instances << " instances";
            err = txn_kv_->create_txn(&txn);
            if (err == TxnErrorCode::TXN_OK) {
                err = txn->get(key0, key1, &it, false, limit);
            }
        }
        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "failed to get instances in InstanceSnapshotMeta::init, err=" << err;
            return -1;
        }

        while (it->has_next()) {
            auto [k, v] = it->next();
            if (!it->has_next()) {
                key0 = k;
            }

            InstanceInfoPB inst;
            if (!inst.ParseFromArray(v.data(), v.size())) {
                LOG(WARNING) << "malformed instance in InstanceSnapshotMeta::init, key=" << hex(k);
                return -1;
            }

            std::string_view key(k);
            std::string instance_id;
            if (!decode_instance_key(&key, &instance_id)) {
                LOG(WARNING) << "failed to decode instance key in InstanceSnapshotMeta::init, key="
                             << hex(k);
                return -2;
            }
            if (!instance_id.empty()) {
                new_instances.insert_or_assign(instance_id,
                                               extract_snapshot_info(instance_id, inst));
            }
            ++num_instances;
        }
        key0.push_back('\x00');
    }

    {
        std::lock_guard<bthread::Mutex> refresh_lock(refresh_mtx_);
        std::unique_lock l(mtx_);
        instances_.swap(new_instances);
    }
    return 0;
}

std::pair<TxnErrorCode, std::string> InstanceSnapshotMeta::refresh_instance(
        const std::string& instance_id) {
    if (!txn_kv_) {
        return {TxnErrorCode::TXN_INVALID_ARGUMENT, "txn_kv is null"};
    }

    std::lock_guard<bthread::Mutex> refresh_lock(refresh_mtx_);

    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        std::string msg =
                fmt::format("failed to create txn, instance_id={}, err={}", instance_id, err);
        LOG(WARNING) << msg;
        return {err, std::move(msg)};
    }

    std::string key;
    instance_key({instance_id}, &key);
    std::string val;
    err = txn->get(key, &val);
    if (err != TxnErrorCode::TXN_OK) {
        std::string msg =
                fmt::format("failed to get instance, instance_id={}, err={}", instance_id, err);
        LOG(WARNING) << msg;
        return {err, std::move(msg)};
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        std::string msg = fmt::format("malformed instance info, instance_id={}, key={}",
                                      instance_id, hex(key));
        LOG(WARNING) << msg;
        return {TxnErrorCode::TXN_INVALID_DATA, std::move(msg)};
    }

    publish_locked(instance_id, instance);
    return {TxnErrorCode::TXN_OK, "OK"};
}

void InstanceSnapshotMeta::publish_locked(const std::string& instance_id,
                                          const InstanceInfoPB& instance) {
    auto info = extract_snapshot_info(instance_id, instance);
    std::unique_lock l(mtx_);
    instances_.insert_or_assign(instance_id, std::move(info));
}

void InstanceSnapshotMeta::update_instance(const std::string& instance_id,
                                           const InstanceInfoPB& instance) {
    std::lock_guard<bthread::Mutex> refresh_lock(refresh_mtx_);
    publish_locked(instance_id, instance);
}

int InstanceSnapshotMeta::refresh_clone_chain(const std::string& instance_id) {
    if (instance_id.empty()) {
        return 0;
    }
    if (!txn_kv_) {
        LOG(WARNING) << "failed to refresh clone chain, txn_kv is null, instance_id="
                     << instance_id;
        return -1;
    }

    std::lock_guard<bthread::Mutex> refresh_lock(refresh_mtx_);

    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        LOG(WARNING) << "failed to create txn in refresh_clone_chain, instance_id=" << instance_id
                     << " err=" << err;
        return -1;
    }

    std::vector<std::pair<std::string, InstanceSnapshotInfo>> updates;
    std::vector<std::string> erases;
    std::unordered_set<std::string> visited;
    std::string current_id = instance_id;

    while (!current_id.empty() && !visited.contains(current_id)) {
        visited.insert(current_id);
        std::string key;
        instance_key({current_id}, &key);
        std::string val;
        err = txn->get(key, &val);
        if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
            LOG(WARNING) << "instance not found in refresh_clone_chain, root_instance_id="
                         << instance_id << " missing_instance_id=" << current_id;
            erases.push_back(current_id);
            break;
        }
        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "failed to get instance in refresh_clone_chain, root_instance_id="
                         << instance_id << " target_instance_id=" << current_id << " err=" << err;
            return -1;
        }

        InstanceInfoPB current_pb;
        if (!current_pb.ParseFromString(val)) {
            LOG(WARNING) << "malformed instance in refresh_clone_chain, root_instance_id="
                         << instance_id << " target_instance_id=" << current_id
                         << " key=" << hex(key);
            return -1;
        }

        auto info = extract_snapshot_info(current_id, current_pb);
        std::string next_id =
                info.source_snapshot.has_value() ? info.source_snapshot->source_instance_id : "";
        updates.emplace_back(std::move(current_id), std::move(info));
        current_id = std::move(next_id);
    }

    {
        std::unique_lock l(mtx_);
        for (auto& [id, info] : updates) {
            instances_.insert_or_assign(std::move(id), std::move(info));
        }
        for (const auto& id : erases) {
            instances_.erase(id);
        }
    }
    return 0;
}

bool InstanceSnapshotMeta::is_version_read_enabled(std::string_view instance_id) const {
    MultiVersionStatus status = get_instance_multi_version_status(instance_id);
    return status == MultiVersionStatus::MULTI_VERSION_READ_WRITE ||
           status == MultiVersionStatus::MULTI_VERSION_ENABLED;
}

bool InstanceSnapshotMeta::is_version_write_enabled(std::string_view instance_id) const {
    MultiVersionStatus status = get_instance_multi_version_status(instance_id);
    return status == MultiVersionStatus::MULTI_VERSION_WRITE_ONLY ||
           status == MultiVersionStatus::MULTI_VERSION_READ_WRITE ||
           status == MultiVersionStatus::MULTI_VERSION_ENABLED;
}

MultiVersionStatus InstanceSnapshotMeta::get_instance_multi_version_status(
        std::string_view instance_id) const {
    std::shared_lock l(mtx_);
    auto it = instances_.find(std::string(instance_id));
    if (it != instances_.end()) {
        return it->second.multi_version_status;
    }
    return MultiVersionStatus::MULTI_VERSION_DISABLED;
}

bool InstanceSnapshotMeta::get_source_snapshot_info(const std::string& instance_id,
                                                    std::string* source_instance_id,
                                                    Versionstamp* source_snapshot_version) const {
    std::shared_lock l(mtx_);
    auto it = instances_.find(instance_id);
    if (it == instances_.end() || !it->second.source_snapshot.has_value()) {
        return false;
    }
    *source_instance_id = it->second.source_snapshot->source_instance_id;
    *source_snapshot_version = it->second.source_snapshot->source_snapshot_version;
    return true;
}

} // namespace doris::cloud
