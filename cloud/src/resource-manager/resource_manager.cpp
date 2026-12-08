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

#include "resource_manager.h"

#include <gen_cpp/cloud.pb.h>

#include <chrono>
#include <mutex>
#include <regex>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

#include "common/logging.h"
#include "common/string_util.h"
#include "common/util.h"
#include "cpp/sync_point.h"
#include "meta-service/meta_service_helper.h"
#include "meta-store/keys.h"
#include "meta-store/txn_kv_error.h"
#include "snapshot/snapshot_manager.h"

namespace doris::cloud {

static std::atomic_int64_t seq = 0;

namespace {

// Scans all InstanceKeyInfo entries strictly within the caller's single FDB transaction.
int scan_all_instances_in_txn(Transaction* txn,
                              std::unordered_map<std::string, InstanceInfoPB>* instances) {
    InstanceKeyInfo key0_info {""};
    InstanceKeyInfo key1_info {"\xff"}; // instance id are human readable strings
    std::string key0;
    std::string key1;
    instance_key(key0_info, &key0);
    instance_key(key1_info, &key1);

    std::unique_ptr<RangeGetIterator> it;
    while (it == nullptr || it->more()) {
        TxnErrorCode err = txn->get(key0, key1, &it, false, 10000);
        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "internal error, failed to get instance, err=" << err;
            return -1;
        }

        while (it->has_next()) {
            auto [k, v] = it->next();
            if (!it->has_next()) {
                key0 = k;
            }
            InstanceInfoPB inst;
            if (!inst.ParseFromArray(v.data(), v.size())) {
                LOG(WARNING) << "malformed instance, unable to deserialize, key=" << hex(k);
                return -1;
            }

            std::string_view key(k);
            std::string instance_id;
            if (!decode_instance_key(&key, &instance_id)) {
                LOG(WARNING) << "failed to decode instance key, key=" << hex(k);
                return -2;
            }
            instances->emplace(std::move(instance_id), std::move(inst));
        }
        key0.push_back('\x00'); // Update to next smallest key for iteration
    }
    return 0;
}

// Reject characters that FE (java.util.Properties + resolveEnvValue + trim) or BE
// (Properties::load + trim + replaceenv) would alter or split when reloading from conf files.
bool is_valid_config_roundtrip_cloud_unique_id(std::string_view id) {
    if (id.empty()) {
        return false;
    }
    for (unsigned char ch : id) {
        if (ch <= 0x20 || ch >= 0x7f || ch == '\\' || ch == '$' || ch == '#') {
            return false;
        }
    }
    return true;
}

std::pair<MetaServiceCode, std::string> validate_rotate_cloud_unique_id_requests(
        const std::vector<RotateCloudUniqueIdNodeReq>& req_nodes,
        std::vector<std::string>* unique_instance_ids) {
    if (req_nodes.empty()) {
        return {MetaServiceCode::INVALID_ARGUMENT, "nodes must not be empty"};
    }

    std::unordered_set<std::string> seen_node_keys;
    std::unordered_map<std::string, std::string> batch_id_to_instance;
    std::unordered_set<std::string> seen_instances;
    for (const auto& req : req_nodes) {
        if (req.instance_id.empty()) {
            return {MetaServiceCode::INVALID_ARGUMENT, "instance_id must not be empty"};
        }
        if (req.cluster_id.empty() && req.cluster_name.empty()) {
            return {MetaServiceCode::INVALID_ARGUMENT,
                    "cluster_id or cluster_name must not be empty"};
        }
        if (req.host.empty()) {
            return {MetaServiceCode::INVALID_ARGUMENT, "host must not be empty"};
        }
        if (req.port <= 0 || req.port > 65535) {
            return {MetaServiceCode::INVALID_ARGUMENT, "port must be in range [1, 65535]"};
        }
        if (req.new_cloud_unique_id.empty()) {
            return {MetaServiceCode::INVALID_ARGUMENT, "new_cloud_unique_id must not be empty"};
        }
        if (!is_valid_config_roundtrip_cloud_unique_id(req.new_cloud_unique_id)) {
            return {MetaServiceCode::INVALID_ARGUMENT,
                    "new_cloud_unique_id must contain only printable non-whitespace ASCII "
                    "characters excluding backslash, dollar, and hash"};
        }
        auto [is_degraded, encoded_instance_id] =
                ResourceManager::get_instance_id_by_cloud_unique_id(req.new_cloud_unique_id);
        if (is_degraded && encoded_instance_id != req.instance_id) {
            return {MetaServiceCode::INVALID_ARGUMENT,
                    "new_cloud_unique_id encodes a different instance_id"};
        }

        std::string node_key = fmt::format("{}\x1f{}\x1f{}\x1f{}\x1f{}", req.instance_id,
                                           req.cluster_id, req.cluster_name, req.host, req.port);
        if (!seen_node_keys.insert(node_key).second) {
            return {MetaServiceCode::INVALID_ARGUMENT,
                    fmt::format("duplicate node in request: instance_id={} cluster_id={} "
                                "cluster_name={} host={} port={}",
                                req.instance_id, req.cluster_id, req.cluster_name, req.host,
                                req.port)};
        }

        auto [id_it, inserted] =
                batch_id_to_instance.emplace(req.new_cloud_unique_id, req.instance_id);
        if (!inserted && id_it->second != req.instance_id) {
            return {MetaServiceCode::INVALID_ARGUMENT,
                    "new_cloud_unique_id cannot be shared across different instances"};
        }

        if (seen_instances.insert(req.instance_id).second) {
            unique_instance_ids->push_back(req.instance_id);
        }
    }
    return {MetaServiceCode::OK, ""};
}

struct RotationTarget {
    ClusterPB* cluster = nullptr;
    NodeInfoPB* node = nullptr;
};

bool has_active_previous_cloud_unique_id(const NodeInfoPB& node, int64_t now_ms,
                                         int64_t* expire_at_ms = nullptr) {
    if (!node.has_previous_cloud_unique_id() || node.previous_cloud_unique_id().empty() ||
        !node.has_cloud_unique_id_mtime()) {
        return false;
    }
    int64_t exp = node.cloud_unique_id_mtime() + ResourceManager::kCloudUniqueIdGracePeriodMs;
    if (expire_at_ms != nullptr) {
        *expire_at_ms = exp;
    }
    return now_ms < exp;
}

std::pair<MetaServiceCode, std::string> check_cross_instance_id_occupancy_map(
        const std::unordered_map<std::string, InstanceInfoPB>& all_instances,
        const std::unordered_map<std::string_view, std::string_view>& target_id_to_instance,
        int64_t cur_ms, MetaServiceCode conflict_code, std::string_view conflict_msg_prefix) {
    auto has_conflict = [&](std::string_view existing_id, std::string_view owner_inst_id) {
        if (existing_id.empty()) {
            return false;
        }
        auto it = target_id_to_instance.find(existing_id);
        return it != target_id_to_instance.end() && it->second != owner_inst_id;
    };

    for (const auto& [inst_id, inst_pb] : all_instances) {
        if (inst_pb.has_status() && inst_pb.status() == InstanceInfoPB::DELETED) {
            continue;
        }
        for (const auto& cluster : inst_pb.clusters()) {
            for (const auto& node : cluster.nodes()) {
                if (has_conflict(node.cloud_unique_id(), inst_id) ||
                    (has_active_previous_cloud_unique_id(node, cur_ms) &&
                     has_conflict(node.previous_cloud_unique_id(), inst_id))) {
                    return {conflict_code,
                            fmt::format("{} is already occupied by another instance, "
                                        "instance_id={} cluster_name={} cluster_id={}",
                                        conflict_msg_prefix, inst_id, cluster.cluster_name(),
                                        cluster.cluster_id())};
                }
            }
        }
    }
    return {MetaServiceCode::OK, ""};
}

std::pair<MetaServiceCode, std::string> locate_rotation_target_node(
        InstanceInfoPB& inst_pb, const RotateCloudUniqueIdNodeReq& req, RotationTarget& target) {
    target = {};
    ClusterPB* target_cluster = nullptr;
    int cluster_match_count = 0;
    for (auto& cluster : *inst_pb.mutable_clusters()) {
        bool matches = false;
        if (!req.cluster_id.empty()) {
            matches = (cluster.cluster_id() == req.cluster_id) &&
                      (req.cluster_name.empty() || cluster.cluster_name() == req.cluster_name);
        } else {
            matches = (cluster.cluster_name() == req.cluster_name);
        }
        if (matches) {
            target_cluster = &cluster;
            ++cluster_match_count;
        }
    }
    if (cluster_match_count == 0) {
        return {MetaServiceCode::CLUSTER_NOT_FOUND,
                fmt::format("cluster not found, instance_id={} cluster_id={} cluster_name={}",
                            req.instance_id, req.cluster_id, req.cluster_name)};
    }
    if (cluster_match_count > 1) {
        return {MetaServiceCode::INVALID_ARGUMENT,
                fmt::format("cluster selector is not unique, instance_id={} cluster_id={} "
                            "cluster_name={}",
                            req.instance_id, req.cluster_id, req.cluster_name)};
    }
    if (!target_cluster->has_type() || (target_cluster->type() != ClusterPB::SQL &&
                                        target_cluster->type() != ClusterPB::COMPUTE)) {
        return {MetaServiceCode::INVALID_ARGUMENT,
                fmt::format("unsupported cluster type for cloud_unique_id rotation, "
                            "instance_id={} cluster_id={} cluster_name={}",
                            req.instance_id, req.cluster_id, req.cluster_name)};
    }

    NodeInfoPB* matched_node = nullptr;
    int match_count = 0;
    for (auto& node : *target_cluster->mutable_nodes()) {
        bool port_match =
                (target_cluster->type() == ClusterPB::SQL)
                        ? (node.has_edit_log_port() && node.edit_log_port() == req.port)
                        : (node.has_heartbeat_port() && node.heartbeat_port() == req.port);
        if (!port_match) {
            continue;
        }
        bool host_match = (node.has_host() && node.host() == req.host) ||
                          (node.has_ip() && node.ip() == req.host);
        if (!host_match) {
            continue;
        }
        matched_node = &node;
        ++match_count;
    }
    if (match_count == 0) {
        return {MetaServiceCode::INVALID_ARGUMENT,
                fmt::format("node not found, instance_id={} cluster_id={} cluster_name={} "
                            "host={} port={}",
                            req.instance_id, req.cluster_id, req.cluster_name, req.host, req.port)};
    }
    if (match_count > 1) {
        return {MetaServiceCode::INVALID_ARGUMENT,
                fmt::format("node location is not unique, instance_id={} cluster_id={} "
                            "cluster_name={} host={} port={}",
                            req.instance_id, req.cluster_id, req.cluster_name, req.host, req.port)};
    }
    target = {target_cluster, matched_node};
    return {MetaServiceCode::OK, ""};
}

std::pair<MetaServiceCode, std::string> apply_node_cloud_unique_id_rotation(
        ClusterPB& target_cluster, NodeInfoPB& matched_node, const std::string& new_id,
        int64_t cur_ms, int64_t* effective_mtime_ms, bool* changed) {
    *changed = false;
    if (matched_node.cloud_unique_id() == new_id) {
        // Idempotent retry: preserve existing mtime and expiry without reviving expired IDs.
        *effective_mtime_ms =
                matched_node.has_cloud_unique_id_mtime()
                        ? matched_node.cloud_unique_id_mtime()
                        : (matched_node.has_mtime() ? matched_node.mtime() * 1000 : 0);
        return {MetaServiceCode::OK, ""};
    }

    if (has_active_previous_cloud_unique_id(matched_node, cur_ms)) {
        return {MetaServiceCode::INVALID_ARGUMENT,
                "Previous cloud_unique_id grace period has not ended"};
    }

    // Intentionally keep only a single previous generation (no unbounded revoked ID history).
    // Under the default enable_check_instance_id=true whitelist check, generations older than
    // previous (e.g. A after A -> B -> C) are already rejected without a persisted blacklist.
    // Non-default weak paths (enable_check_instance_id=false or get_cluster with explicit
    // instance_id) already accept arbitrary unregistered IDs and only reject the immediate
    // expired previous_cloud_unique_id.
    std::string old_id = matched_node.cloud_unique_id();
    matched_node.set_previous_cloud_unique_id(old_id);
    matched_node.set_cloud_unique_id(new_id);
    matched_node.set_cloud_unique_id_mtime(cur_ms);
    matched_node.set_mtime(cur_ms / 1000);
    target_cluster.set_mtime(cur_ms / 1000);
    *effective_mtime_ms = cur_ms;
    *changed = true;
    return {MetaServiceCode::OK, ""};
}

} // namespace

int64_t ResourceManager::now_ms() {
    int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::system_clock::now().time_since_epoch())
                          .count();
    TEST_SYNC_POINT_CALLBACK("ResourceManager::now_ms", &now);
    return now;
}

// Reads the global instance update key (so concurrent writers conflict on FDB commit because
// atomic_add alone adds no read conflict), scans all instances inside the caller's transaction,
// and verifies none of target_id_to_instance are owned by another active instance.
std::pair<MetaServiceCode, std::string> ResourceManager::check_cross_instance_id_ownership_in_txn(
        Transaction* txn,
        const std::unordered_map<std::string_view, std::string_view>& target_id_to_instance,
        int64_t cur_ms, MetaServiceCode conflict_code, std::string_view conflict_msg_prefix,
        std::unordered_map<std::string, InstanceInfoPB>* all_instances_out) {
    std::string update_key_val;
    TxnErrorCode update_get_err =
            txn->get(system_meta_service_instance_update_key(), &update_key_val);
    if (update_get_err != TxnErrorCode::TXN_OK &&
        update_get_err != TxnErrorCode::TXN_KEY_NOT_FOUND) {
        LOG(WARNING) << "failed to read instance update key for cross-instance ownership check, "
                        "err="
                     << update_get_err;
        return {MetaServiceCode::KV_TXN_GET_ERR, "failed to read instance update key"};
    }

    std::unordered_map<std::string, InstanceInfoPB> local_instances;
    auto* instances_ptr = all_instances_out != nullptr ? all_instances_out : &local_instances;
    if (scan_all_instances_in_txn(txn, instances_ptr) != 0) {
        return {MetaServiceCode::KV_TXN_GET_ERR, "failed to scan instances"};
    }

    return check_cross_instance_id_occupancy_map(*instances_ptr, target_id_to_instance, cur_ms,
                                                 conflict_code, conflict_msg_prefix);
}

bool ResourceManager::is_node_cloud_unique_id_valid(const NodeInfoPB& node,
                                                    std::string_view cloud_unique_id,
                                                    int64_t now_ms) {
    if (cloud_unique_id.empty()) {
        return false;
    }
    if (node.cloud_unique_id() == cloud_unique_id) {
        return true;
    }
    return has_active_previous_cloud_unique_id(node, now_ms) &&
           node.previous_cloud_unique_id() == cloud_unique_id;
}

// Checks only the immediate expired previous_cloud_unique_id generation; older generations
// after A -> B -> C are rejected by the default enable_check_instance_id=true whitelist check
// without maintaining an unbounded persisted revocation history.
bool ResourceManager::is_node_cloud_unique_id_expired_previous(const NodeInfoPB& node,
                                                               std::string_view cloud_unique_id,
                                                               int64_t now_ms) {
    if (cloud_unique_id.empty()) {
        return false;
    }
    return node.has_previous_cloud_unique_id() &&
           node.previous_cloud_unique_id() == cloud_unique_id && node.has_cloud_unique_id_mtime() &&
           now_ms >= node.cloud_unique_id_mtime() + kCloudUniqueIdGracePeriodMs;
}

bool ResourceManager::is_expired_previous_cloud_unique_id(const std::string& cloud_unique_id,
                                                          const std::string& instance_id) {
    if (cloud_unique_id.empty() || instance_id.empty() || txn_kv_ == nullptr) {
        return false;
    }
    InstanceInfoPB instance;
    auto [code, msg] = get_instance(nullptr, instance_id, &instance);
    if (code != TxnErrorCode::TXN_OK) {
        return false;
    }
    int64_t cur_ms = now_ms();
    bool has_expired_previous = false;
    for (const auto& cluster : instance.clusters()) {
        for (const auto& node : cluster.nodes()) {
            if (is_node_cloud_unique_id_valid(node, cloud_unique_id, cur_ms)) {
                return false;
            }
            if (is_node_cloud_unique_id_expired_previous(node, cloud_unique_id, cur_ms)) {
                has_expired_previous = true;
            }
        }
    }
    return has_expired_previous;
}

int ResourceManager::init() {
    // Scan all instances
    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        LOG(INFO) << "failed to init txn, err=" << err;
        return -1;
    }

    InstanceKeyInfo key0_info {""};
    InstanceKeyInfo key1_info {"\xff"}; // instance id are human readable strings
    std::string key0;
    std::string key1;
    instance_key(key0_info, &key0);
    instance_key(key1_info, &key1);

    std::unique_ptr<RangeGetIterator> it;

    int num_instances = 0;
    DORIS_CLOUD_DEFER_COPY(key0, key1) {
        LOG(INFO) << "get instances, num_instances=" << num_instances << " range=[" << hex(key0)
                  << "," << hex(key1) << "]";
    };

    //                     instance_id  instance
    std::vector<std::tuple<std::string, InstanceInfoPB>> instances;
    int limit = 10000;
    TEST_SYNC_POINT_CALLBACK("ResourceManager:init:limit", &limit);
    while (it == nullptr /* may be not init */ || it->more()) {
        TxnErrorCode err = txn->get(key0, key1, &it, false, limit);
        TEST_SYNC_POINT_CALLBACK("ResourceManager:init:get_err", &err);
        if (err == TxnErrorCode::TXN_TOO_OLD) {
            LOG(WARNING) << "failed to get instance, err=txn too old, "
                         << " already read " << instances.size() << " instance, "
                         << " now fallback to non snapshot scan";
            err = txn_kv_->create_txn(&txn);
            if (err == TxnErrorCode::TXN_OK) {
                err = txn->get(key0, key1, &it);
            }
        }
        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "internal error, failed to get instance, err=" << err;
            return -1;
        }

        while (it->has_next()) {
            auto [k, v] = it->next();
            if (!it->has_next()) key0 = k;
            LOG(INFO) << "range get instance_key=" << hex(k);
            instances.emplace_back("", InstanceInfoPB {});
            auto& [instance_id, inst] = instances.back();

            if (!inst.ParseFromArray(v.data(), v.size())) {
                LOG(WARNING) << "malformed instance, unable to deserialize, key=" << hex(k);
                return -1;
            }

            std::string_view key(k);
            if (!decode_instance_key(&key, &instance_id)) {
                LOG(WARNING) << "failed to decode instance key, key=" << hex(k);
                return -2;
            }

            LOG(INFO) << "get an instance, instance_id=" << instance_id;

            ++num_instances;
        }
        key0.push_back('\x00'); // Update to next smallest key for iteration
    }

    int64_t cur_ms = now_ms();
    std::unique_lock l(mtx_);
    for (auto& [inst_id, inst] : instances) {
        for (auto& c : inst.clusters()) {
            add_cluster_to_index_no_lock(inst_id, c, cur_ms);
        }
        if (inst.has_multi_version_status()) {
            instance_multi_version_status_[inst_id] = inst.multi_version_status();
        }
    }

    return 0;
}

std::string ResourceManager::get_node(const std::string& cloud_unique_id,
                                      std::vector<NodeInfo>* nodes) {
    // FIXME(gavin): refresh the all instance if there is a miss?
    //               Or we can refresh all instances regularly to reduce
    //               read amplification.
    std::shared_lock l(mtx_);
    auto [s, e] = node_info_.equal_range(cloud_unique_id);
    if (s == node_info_.end() || s->first != cloud_unique_id) {
        LOG(INFO) << "cloud_unique_id not found in node cache";
        return "cloud_unique_id not found";
    }
    int64_t cur_ms = now_ms();
    nodes->reserve(nodes->size() + node_info_.count(cloud_unique_id));
    bool found = false;
    for (auto i = s; i != e; ++i) {
        if (i->second.is_previous && cur_ms >= i->second.expire_at_ms) {
            continue;
        }
        nodes->emplace_back(i->second); // Just copy, it's cheap
        found = true;
    }
    if (!found) {
        LOG(INFO) << "cloud_unique_id not found in node cache";
        return "cloud_unique_id not found";
    }
    return "";
}

bool ResourceManager::check_cluster_params_valid(const ClusterPB& cluster, std::string* err,
                                                 bool check_master_num, bool check_cluster_name,
                                                 std::string_view creating_instance_id) {
    // Check if the cluster has a type
    if (!cluster.has_type()) {
        *err = "cluster must have type arg";
        return false;
    }

    // Validate cluster name
    if (!validate_cluster_name(cluster, err, check_cluster_name)) {
        return false;
    }

    // Validate nodes
    if (!validate_nodes(cluster, err, check_master_num, creating_instance_id)) {
        return false;
    }

    // Validate virtual cluster specifics
    if (ClusterPB::VIRTUAL == cluster.type()) {
        if (!validate_virtual_cluster(cluster, err)) {
            return false;
        }
    }

    return true;
}

bool ResourceManager::validate_cluster_name(const ClusterPB& cluster, std::string* err,
                                            bool check_cluster_name) {
    if (check_cluster_name && (!cluster.has_cluster_name() || cluster.cluster_name() == "")) {
        *err = "not have cluster name";
        return false;
    }
    const char* cluster_pattern_str = "^[a-zA-Z][a-zA-Z0-9_]*$";
    std::regex txt_regex(cluster_pattern_str);
    if (config::enable_cluster_name_check && cluster.has_cluster_name() &&
        !std::regex_match(cluster.cluster_name(), txt_regex)) {
        *err = "cluster name not regex with ^[a-zA-Z][a-zA-Z0-9_]*$, please check it";
        return false;
    }
    return true;
}

static std::string node_log_endpoint(const NodeInfoPB& node) {
    return fmt::format("node_host={} node_ip={} edit_log_port={} heartbeat_port={}", node.host(),
                       node.ip(), node.edit_log_port(), node.heartbeat_port());
}

bool ResourceManager::validate_nodes(const ClusterPB& cluster, std::string* err,
                                     bool check_master_num, std::string_view creating_instance_id) {
    std::stringstream ss;
    bool no_err = true;
    int master_num = 0;
    int follower_num = 0;

    for (auto& n : cluster.nodes()) {
        // check here cloud_unique_id
        std::string cloud_unique_id = n.cloud_unique_id();
        auto [is_degrade_format, instance_id] = get_instance_id_by_cloud_unique_id(cloud_unique_id);
        if (is_degrade_format && !creating_instance_id.empty() &&
            instance_id != creating_instance_id) {
            *err = "derived initial FE identity does not match the instance";
            return false;
        }
        if (config::enable_check_instance_id && is_degrade_format && creating_instance_id.empty()) {
            InstanceInfoPB instance;
            auto [code, msg] = get_instance(nullptr, instance_id, &instance);
            { TEST_SYNC_POINT_CALLBACK("is_instance_id_registered", &code); }
            if (code == TxnErrorCode::TXN_KEY_NOT_FOUND) {
                *err = fmt::format(
                        "cloud_unique_id uses degraded format but instance is not "
                        "registered, instance_id={} {}",
                        instance_id, node_log_endpoint(n));
                LOG(WARNING) << *err;
                return false;
            }
            if (instance.has_status() && instance.status() == InstanceInfoPB::DELETED) {
                *err = fmt::format(
                        "instance status has been set delete, plz check it, "
                        "instance_id={} recycle_state={} {}",
                        instance_id, InstanceRecycleState_Name(instance.recycle_state()),
                        node_log_endpoint(n));
                LOG(WARNING) << *err;
                return false;
            }
        }
        if (ClusterPB::SQL == cluster.type() && n.has_edit_log_port() && n.edit_log_port() &&
            n.has_node_type() &&
            (n.node_type() == NodeInfoPB_NodeType_FE_MASTER ||
             n.node_type() == NodeInfoPB_NodeType_FE_OBSERVER ||
             n.node_type() == NodeInfoPB_NodeType_FE_FOLLOWER)) {
            master_num += n.node_type() == NodeInfoPB_NodeType_FE_MASTER ? 1 : 0;
            follower_num += n.node_type() == NodeInfoPB_NodeType_FE_FOLLOWER ? 1 : 0;
            continue;
        } else if (ClusterPB::COMPUTE == cluster.type() && n.has_heartbeat_port() &&
                   n.heartbeat_port()) {
            continue;
        } else if (ClusterPB::VIRTUAL) {
            continue;
        }
        ss << "check cluster params failed, edit_log_port is required for frontends while "
              "heartbeat_port is required for backends, "
           << node_log_endpoint(n) << " node_type=" << n.node_type();
        *err = ss.str();
        no_err = false;
        break;
    }

    if (check_master_num && ClusterPB::SQL == cluster.type()) {
        no_err = validate_master_follower_count(master_num, follower_num, err);
    }

    return no_err;
}

bool ResourceManager::validate_master_follower_count(int master_num, int follower_num,
                                                     std::string* err) {
    std::stringstream ss;
    if (master_num > 0 && follower_num > 0) {
        ss << "cluster is SQL type, and use multi follower mode, cant set master node, master "
              "count: "
           << master_num << " follower count: " << follower_num;
        *err = ss.str();
        return false;
    } else if (!follower_num && master_num != 1) {
        ss << "cluster is SQL type, must have only one master node, now master count: "
           << master_num;
        *err = ss.str();
        return false;
    }
    return true;
}

void set_default_failover_threshold(doris::cloud::ClusterPolicy& policy) {
    // if not set failover_failure_threshold in api, set here default value
    if (!policy.has_failover_failure_threshold()) {
        policy.set_failover_failure_threshold(3);
    }
    // if not set unhealthy_node_threshold_percent in api, set here default value
    if (!policy.has_unhealthy_node_threshold_percent()) {
        policy.set_unhealthy_node_threshold_percent(100);
    }
}

bool ResourceManager::validate_virtual_cluster(const ClusterPB& cluster, std::string* err) {
    if (cluster.nodes().size() || cluster.mysql_user_name().size() ||
        cluster.has_public_endpoint() || cluster.has_private_endpoint() ||
        cluster.has_cluster_status()) {
        *err = "Inconsistent virtual cluster args";
        LOG(WARNING) << *err;
        return false;
    }

    if ((cluster.cluster_names().size() && !cluster.has_cluster_policy()) ||
        (cluster.cluster_names().size() == 0 && cluster.has_cluster_policy())) {
        *err = "subcgs and policy must be Incoming at the same time or do not transmit at the same "
               "time";
        LOG(WARNING) << *err;
        return false;
    }
    // Validate cluster names
    if (cluster.cluster_names().size()) {
        // Currently, the number of sub clusters is limited to 2
        if (cluster.cluster_names().size() != 2) {
            *err = "Currently, just support two sub clusters";
            LOG(WARNING) << *err;
            return false;
        }

        for (const auto& sub_cluster : cluster.cluster_names()) {
            if (!std::regex_match(sub_cluster, std::regex("^[a-zA-Z][a-zA-Z0-9_]*$"))) {
                *err = "cluster name " + sub_cluster +
                       " does not match regex ^[a-zA-Z][a-zA-Z0-9_]*$";
                LOG(WARNING) << *err;
                return false;
            }
        }
    }

    // Validate cluster policy
    if (cluster.has_cluster_policy()) {
        const auto& policy = cluster.cluster_policy();
        if (!policy.has_type()) {
            *err = "plz set cluster policy type, use virtual cluster policy";
            LOG(WARNING) << *err;
            return false;
        }
        if (policy.type() != ClusterPolicy::ActiveStandby) {
            *err = "cluster policy type must be ActiveStandby";
            LOG(WARNING) << *err;
            return false;
        }
        if ((policy.active_cluster_name().empty() && !policy.standby_cluster_names().empty()) ||
            (!policy.active_cluster_name().empty() && policy.standby_cluster_names().empty())) {
            *err = "Inconsistent cluster policy: active_cluster_name must be set if "
                   "standby_cluster_names are present, and vice versa.";
            LOG(WARNING) << *err;
            return false;
        }
        if (policy.active_cluster_name().empty() ||
            std::find(cluster.cluster_names().begin(), cluster.cluster_names().end(),
                      policy.active_cluster_name()) == cluster.cluster_names().end()) {
            *err = "active_cluster_name must not be empty and must be in cluster_names";
            LOG(WARNING) << *err;
            return false;
        }
        for (const auto& standby_name : policy.standby_cluster_names()) {
            if (std::find(cluster.cluster_names().begin(), cluster.cluster_names().end(),
                          standby_name) == cluster.cluster_names().end()) {
                *err = "standby_cluster_name " + standby_name + " must be in cluster_names";
                LOG(WARNING) << *err;
                return false;
            }
            if (standby_name == policy.active_cluster_name()) {
                *err = "active_cluster_name is same of standby_cluster_name";
                LOG(WARNING) << *err;
                return false;
            }
        }

        set_default_failover_threshold(const_cast<std::decay_t<decltype(policy)>&>(policy));

        if (policy.failover_failure_threshold() <= 0 ||
            policy.unhealthy_node_threshold_percent() > INT64_MAX) {
            *err = "failover_failure_threshold must be greater than 0 and less than max(int64)";
            LOG(WARNING) << *err;
            return false;
        }
        if (policy.unhealthy_node_threshold_percent() <= 0 ||
            policy.unhealthy_node_threshold_percent() > 100) {
            *err = "unhealthy_node_threshold_percent must be greater than 0 and less than or equal "
                   "to 100";
            LOG(WARNING) << *err;
            return false;
        }
    }
    return true;
}

std::pair<bool, std::string> ResourceManager::get_instance_id_by_cloud_unique_id(
        const std::string& cloud_unique_id) {
    auto v = split(cloud_unique_id, ':');
    if (v.size() != 3) return {false, ""};
    // degraded format check it
    int version = std::atoi(v[0].c_str());
    if (version != 1) return {false, ""};
    return {true, v[1]};
}

bool ResourceManager::is_instance_id_registered(const std::string& instance_id) {
    // check kv
    auto [c0, m0] = get_instance(nullptr, instance_id, nullptr);
    { TEST_SYNC_POINT_CALLBACK("is_instance_id_registered", &c0); }
    if (c0 != TxnErrorCode::TXN_OK) {
        LOG(WARNING) << "failed to check instance instance_id=" << instance_id
                     << ", code=" << format_as(c0) << ", info=" + m0;
    }
    return c0 != TxnErrorCode::TXN_KEY_NOT_FOUND;
}

/**
 * Gets addr and port from NodeInfoPB
 * @param node
 * @return <addr, port>
 */
static std::pair<std::string, int32_t> get_node_endpoint_from_cluster(const ClusterPB::Type& type,
                                                                      const NodeInfoPB& node) {
    std::string addr = node.has_host() ? node.host() : (node.has_ip() ? node.ip() : "");
    int32_t port = (ClusterPB::SQL == type)
                           ? node.edit_log_port()
                           : (ClusterPB::COMPUTE == type ? node.heartbeat_port() : -1);
    return std::make_pair(addr, port);
}

/**
 * Gets nodes endpoint from InstanceInfoPB which are registered
 * @param instance
 * @return <fe_nodes, be_nodes>
 */
static std::pair<std::set<std::string>, std::set<std::string>> get_nodes_endpoint_registered(
        const InstanceInfoPB& instance) {
    std::set<std::string> instance_sql_node_endpoints;
    std::set<std::string> instance_compute_node_endpoints;
    for (auto& instance_cluster : instance.clusters()) {
        for (auto& node : instance_cluster.nodes()) {
            const auto& [addr, port] =
                    get_node_endpoint_from_cluster(instance_cluster.type(), node);
            if (ClusterPB::SQL == instance_cluster.type()) {
                instance_sql_node_endpoints.insert(addr + ":" + std::to_string(port));
            } else if (ClusterPB::COMPUTE == instance_cluster.type()) {
                instance_compute_node_endpoints.insert(addr + ":" + std::to_string(port));
            }
        }
    }
    return std::make_pair(instance_sql_node_endpoints, instance_compute_node_endpoints);
}

/**
 * When add_cluster or add_node, check its node has been registered
 * @param cluster type, for check port
 * @param node, which node to add
 * @param registered_fes, that fes has been registered in kv
 * @param registered_bes, that bes has been registered in kv
 * @return <error_code, err_msg>, if error_code == OK, check pass
 */
static std::pair<MetaServiceCode, std::string> check_node_has_been_registered(
        const ClusterPB::Type& type, const NodeInfoPB& node,
        std::set<std::string> fe_endpoints_registered,
        std::set<std::string> be_endpoints_registered) {
    const auto& [addr, port] = get_node_endpoint_from_cluster(type, node);
    std::stringstream ss;
    std::string msg;
    if (addr == "" || port == -1) {
        ss << "add node input args node invalid, cluster_type=" << type << " "
           << node_log_endpoint(node);
        LOG(WARNING) << ss.str();
        msg = ss.str();
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
    }

    std::string node_endpoint = addr + ":" + std::to_string(port);

    if (type == ClusterPB::SQL) {
        if (fe_endpoints_registered.count(node_endpoint)) {
            ss << "sql node endpoint has been added, registered fe node=" << node_endpoint;
            LOG(WARNING) << ss.str();
            msg = ss.str();
            return std::make_pair(MetaServiceCode::ALREADY_EXISTED, msg);
        }
    } else if (type == ClusterPB::COMPUTE) {
        if (be_endpoints_registered.count(node_endpoint)) {
            ss << "compute node endpoint has been added, registered be node=" << node_endpoint;
            LOG(WARNING) << ss.str();
            msg = ss.str();
            return std::make_pair(MetaServiceCode::ALREADY_EXISTED, msg);
        }
    }
    return std::make_pair(MetaServiceCode::OK, "");
}

std::pair<MetaServiceCode, std::string> ResourceManager::add_cluster(const std::string& instance_id,
                                                                     const ClusterInfo& cluster) {
    std::string msg;
    std::stringstream ss;

    DORIS_CLOUD_DEFER {
        LOG(INFO) << "add_cluster err=" << msg;
    };

    // just check cluster_name not empty in add_cluster
    if (!check_cluster_params_valid(cluster.cluster, &msg, true, true)) {
        LOG(WARNING) << msg;
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
    }

    // FIXME(gavin): ensure atomicity of the entire process of adding cluster.
    //               Inserting a placeholer to node_info_ before persistence
    //               and updating it after persistence for the cloud_unique_id
    //               to add is a fairly fine solution.
    {
        int64_t cur_ms = now_ms();
        std::shared_lock l(mtx_);
        // Check uniqueness of cloud_unique_id to add, cloud unique ids are not
        // shared between instances
        for (auto& i : cluster.cluster.nodes()) {
            // check cloud_unique_id in the same instance
            auto [start, end] = node_info_.equal_range(i.cloud_unique_id());
            if (start == node_info_.end() || start->first != i.cloud_unique_id()) continue;
            for (auto it = start; it != end; ++it) {
                if (it->second.is_previous && cur_ms >= it->second.expire_at_ms) {
                    continue;
                }
                if (it->second.instance_id != instance_id) {
                    // different instance, but has same cloud_unique_id
                    ss << "cloud_unique_id is already occupied by an instance,"
                       << " instance_id=" << it->second.instance_id
                       << " cluster_name=" << it->second.cluster_name
                       << " cluster_id=" << it->second.cluster_id << " " << node_log_endpoint(i);
                    msg = ss.str();
                    LOG(INFO) << msg;
                    return std::make_pair(MetaServiceCode::ALREADY_EXISTED, msg);
                }
            }
        }
    }

    std::unique_ptr<Transaction> txn0;
    TxnErrorCode err = txn_kv_->create_txn(&txn0);
    if (err != TxnErrorCode::TXN_OK) {
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return std::make_pair(cast_as<ErrCategory::CREATE>(err), msg);
    }

    std::shared_ptr<Transaction> txn(txn0.release());
    InstanceInfoPB instance;
    auto [c0, m0] = get_instance(txn, instance_id, &instance);
    if (c0 != TxnErrorCode::TXN_OK) {
        msg = "failed to get instance, info " + m0;
        LOG(WARNING) << msg << " err=" << c0;
        return std::make_pair(cast_as<ErrCategory::READ>(c0), msg);
    }

    if (instance.status() == InstanceInfoPB::DELETED) {
        msg = "instance status has been set delete, plz check it";
        return std::make_pair(MetaServiceCode::CLUSTER_NOT_FOUND, msg);
    }

    {
        std::unordered_map<std::string_view, std::string_view> target_ids;
        for (const auto& n : cluster.cluster.nodes()) {
            if (!n.cloud_unique_id().empty()) {
                target_ids.emplace(n.cloud_unique_id(), instance_id);
            }
        }
        if (!target_ids.empty()) {
            auto [own_code, own_msg] = check_cross_instance_id_ownership_in_txn(
                    txn.get(), target_ids, now_ms(), MetaServiceCode::ALREADY_EXISTED,
                    "cloud_unique_id");
            if (own_code != MetaServiceCode::OK) {
                LOG(INFO) << own_msg;
                return std::make_pair(own_code, std::move(own_msg));
            }
        }
    }

    auto& req_cluster = cluster.cluster;
    LOG(INFO) << "add cluster, instance_id=" << instance_id
              << " cluster_id=" << req_cluster.cluster_id()
              << " cluster_name=" << req_cluster.cluster_name()
              << " cluster_type=" << req_cluster.type()
              << " node_count=" << req_cluster.nodes_size();

    // Check id and name, they need to be unique
    // One cluster id per name, name is alias of cluster id
    std::vector<ClusterPB> clusters_in_instance;
    for (auto& i : instance.clusters()) {
        clusters_in_instance.emplace_back(i);
    }
    for (auto& i : clusters_in_instance) {
        if (i.cluster_id() == cluster.cluster.cluster_id()) {
            ss << "try to add a existing cluster id,"
               << " existing_cluster_id=" << i.cluster_id();
            msg = ss.str();
            return std::make_pair(MetaServiceCode::ALREADY_EXISTED, msg);
        }

        if (i.cluster_name() == req_cluster.cluster_name()) {
            ss << "try to add a existing cluster name,"
               << " existing_cluster_name=" << i.cluster_name();
            msg = ss.str();
            return std::make_pair(MetaServiceCode::ALREADY_EXISTED, msg);
        }
    }

    // modify cluster's node info
    auto now_time = std::chrono::system_clock::now();
    uint64_t time =
            std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch()).count();

    const auto& [fe_endpoints_registered, be_endpoints_registered] =
            get_nodes_endpoint_registered(instance);

    for (auto& n : req_cluster.nodes()) {
        auto& node = const_cast<std::decay_t<decltype(n)>&>(n);
        node.set_ctime(time);
        node.set_mtime(time);
        // Check duplicated nodes, one node cannot deploy on multiple clusters
        // diff instance_cluster's nodes and req_cluster's nodes
        for (auto& n : req_cluster.nodes()) {
            const auto& [c1, m1] = check_node_has_been_registered(
                    req_cluster.type(), n, fe_endpoints_registered, be_endpoints_registered);
            if (c1 != MetaServiceCode::OK) {
                return std::make_pair(c1, m1);
            }
        }
    }
    // vitrual cluster
    if (cluster.cluster.type() == ClusterPB::VIRTUAL) {
        // if has cluster_names, check it's cluster has been added
        std::vector<std::string> check_clusters_vec(cluster.cluster.cluster_names().begin(),
                                                    cluster.cluster.cluster_names().end());
        auto validation_result = validate_sub_clusters(check_clusters_vec, clusters_in_instance);
        if (validation_result.first != MetaServiceCode::OK) {
            return validation_result;
        }
    }

    auto to_add_cluster = instance.add_clusters();
    to_add_cluster->CopyFrom(cluster.cluster);
    // create compute cluster, set it status normal as default value
    if (cluster.cluster.type() == ClusterPB::COMPUTE) {
        to_add_cluster->set_cluster_status(ClusterStatus::NORMAL);
    }
    to_add_cluster->set_ctime(time);
    to_add_cluster->set_mtime(time);
    LOG(INFO) << "instance " << instance_id << " has " << instance.clusters().size() << " clusters";

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        return std::make_pair(MetaServiceCode::PROTOBUF_SERIALIZE_ERR, msg);
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_key=" << hex(key) << " instance_id=" << instance_id;
    TEST_SYNC_POINT("ResourceManager::add_cluster:before_commit");
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        msg = "failed to commit kv txn";
        LOG(WARNING) << msg << " err=" << err;
        return std::make_pair(cast_as<ErrCategory::COMMIT>(err), msg);
    }

    refresh_instance(instance_id, instance);

    return std::make_pair(MetaServiceCode::OK, "");
}

/**
 * The current implementation is to add fe clusters through HTTP API,
 * such as follower nodes `ABC` in the cluster, and then immediately drop follower node `A`, while fe is not yet pulled up,
 * which may result in the formation of a multi master fe cluster
 * This function provides a simple protection mechanism that does not allow dropping the fe node within 5 minutes after adding it through the API(add_cluster/add_node).
 * If you bypass this protection and do the behavior described above, god bless you.
 * @param node, which fe node to drop
 * @return true, can drop. false , within ctime 5 mins, can't drop
 */
static bool is_sql_node_exceeded_safe_drop_time(const NodeInfoPB& node) {
    int64_t ctime = node.ctime();
    // protect time 5mins
    int64_t exceed_time = 5 * 60;
    TEST_SYNC_POINT_CALLBACK("resource_manager::set_safe_drop_time", &exceed_time);
    exceed_time = ctime + exceed_time;
    auto now_time = std::chrono::system_clock::now();
    int64_t current_time =
            std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch()).count();
    return current_time > exceed_time;
}

std::pair<MetaServiceCode, std::string> ResourceManager::drop_cluster(
        const std::string& instance_id, const ClusterInfo& cluster) {
    std::stringstream ss;
    std::string msg;

    std::string cluster_id = cluster.cluster.has_cluster_id() ? cluster.cluster.cluster_id() : "";
    if (cluster_id.empty()) {
        ss << "missing cluster_id=" << cluster_id;
        msg = ss.str();
        LOG(INFO) << msg;
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
    }

    std::unique_ptr<Transaction> txn0;
    TxnErrorCode err = txn_kv_->create_txn(&txn0);
    if (err != TxnErrorCode::TXN_OK) {
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return std::make_pair(cast_as<ErrCategory::CREATE>(err), msg);
    }

    std::shared_ptr<Transaction> txn(txn0.release());
    InstanceInfoPB instance;
    auto [c0, m0] = get_instance(txn, instance_id, &instance);
    if (c0 == TxnErrorCode::TXN_KEY_NOT_FOUND) {
        msg = m0;
        LOG(WARNING) << msg;
        return std::make_pair(MetaServiceCode::CLUSTER_NOT_FOUND, msg);
    }
    if (c0 != TxnErrorCode::TXN_OK) {
        msg = m0;
        LOG(WARNING) << msg;
        return std::make_pair(cast_as<ErrCategory::READ>(c0), msg);
    }

    if (instance.status() == InstanceInfoPB::DELETED) {
        msg = "instance status has been set delete, plz check it";
        return std::make_pair(MetaServiceCode::CLUSTER_NOT_FOUND, msg);
    }

    bool found = false;
    int idx = -1;
    std::string cache_err_help_msg =
            "Ms nodes memory cache may be inconsistent, pls check registry key may be contain "
            "127.0.0.1, and call get_instance api get instance info from fdb";
    ClusterPB to_del;
    // Check id, they need to be unique
    // One cluster id per name, name is alias of cluster id
    for (auto& i : instance.clusters()) {
        ++idx;
        if (i.cluster_id() == cluster.cluster.cluster_id()) {
            if (i.type() == ClusterPB::SQL) {
                for (auto& fe_node : i.nodes()) {
                    // check drop fe cluster
                    if (config::enable_check_fe_drop_in_safe_time &&
                        !is_sql_node_exceeded_safe_drop_time(fe_node)) {
                        ss << "drop fe cluster not in safe time, try later, instance_id="
                           << instance_id << " cluster_id=" << i.cluster_id() << " "
                           << node_log_endpoint(fe_node) << " node_ctime=" << fe_node.ctime();
                        msg = ss.str();
                        LOG(WARNING) << msg;
                        return std::make_pair(MetaServiceCode::CLUSTER_NOT_FOUND, msg);
                    }
                }
            }
            to_del.CopyFrom(i);
            LOG(INFO) << "found a cluster to drop,"
                      << " instance_id=" << instance_id << " cluster_id=" << i.cluster_id()
                      << " cluster_name=" << i.cluster_name();
            found = true;
            break;
        }
    }

    if (!found) {
        ss << "failed to find cluster to drop,"
           << " instance_id=" << instance_id << " cluster_id=" << cluster.cluster.cluster_id()
           << " cluster_name=" << cluster.cluster.cluster_name()
           << " help Msg=" << cache_err_help_msg;
        msg = ss.str();
        LOG(WARNING) << msg;
        return std::make_pair(MetaServiceCode::CLUSTER_NOT_FOUND, msg);
    }

    // Checks whether the deleted cluster belongs to a virtual cluster.
    // If so, drop failed, need drop virtual cluster first
    for (auto& c : instance.clusters()) {
        if (ClusterPB::VIRTUAL == c.type() &&
            std::find(c.cluster_names().begin(), c.cluster_names().end(), to_del.cluster_name()) !=
                    c.cluster_names().end()) {
            ss << "failed to drop cluster, this cluster owned by virtual cluster="
               << c.cluster_name()
               << " if you want drop this cluster, please drop virtual cluster=" << c.cluster_name()
               << " firstly";
            msg = ss.str();
            LOG(WARNING) << msg;
            return std::make_pair(MetaServiceCode::ALREADY_EXISTED, msg);
        }
    }

    InstanceInfoPB new_instance(instance);
    new_instance.mutable_clusters()->DeleteSubrange(idx, 1); // Remove it

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    val = new_instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        LOG(WARNING) << msg;
        return std::make_pair(MetaServiceCode::PROTOBUF_SERIALIZE_ERR, msg);
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_key=" << hex(key) << " instance_id=" << instance_id;
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        msg = "failed to commit kv txn";
        LOG(WARNING) << msg << " err=" << err;
        return std::make_pair(cast_as<ErrCategory::COMMIT>(err), msg);
    }

    refresh_instance(instance_id, new_instance);

    return std::make_pair(MetaServiceCode::OK, "");
}

std::string ResourceManager::update_cluster(
        const std::string& instance_id, const ClusterInfo& cluster,
        std::function<bool(const ClusterPB&)> filter,
        std::function<std::string(ClusterPB&, std::vector<ClusterPB>& clusters_in_instance)> action,
        bool replace_if_existing_empty_target_cluster, bool allow_cluster_name_fallback) {
    std::stringstream ss;
    std::string msg;

    std::string cluster_id = cluster.cluster.has_cluster_id() ? cluster.cluster.cluster_id() : "";
    std::string cluster_name =
            cluster.cluster.has_cluster_name() ? cluster.cluster.cluster_name() : "";
    const bool can_fallback_to_name = allow_cluster_name_fallback && !cluster_name.empty();
    if (cluster_id.empty() && !can_fallback_to_name) {
        ss << "missing cluster_id=" << cluster_id;
        msg = ss.str();
        LOG(INFO) << msg;
        return msg;
    }

    std::unique_ptr<Transaction> txn0;
    TxnErrorCode err = txn_kv_->create_txn(&txn0);
    if (err != TxnErrorCode::TXN_OK) {
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return msg;
    }

    std::shared_ptr<Transaction> txn(txn0.release());
    InstanceInfoPB instance;
    auto [c0, m0] = get_instance(txn, instance_id, &instance);
    if (c0 != TxnErrorCode::TXN_OK) {
        msg = m0;
        return msg;
    }

    if (instance.status() == InstanceInfoPB::DELETED) {
        msg = "instance status has been set delete, plz check it";
        return msg;
    }

    std::vector<ClusterPB> clusters_in_instance;
    // collect cluster in instance pb for check
    for (auto& i : instance.clusters()) {
        clusters_in_instance.emplace_back(i);
    }

    bool found = false;
    int idx = -1;
    // Check id and name, they need to be unique
    // One cluster id per name, name is alias of cluster id
    for (auto& i : instance.clusters()) {
        ++idx;
        if (filter(i)) {
            LOG(INFO) << "found a cluster to update,"
                      << " instance_id=" << instance_id << " cluster_id=" << i.cluster_id()
                      << " cluster_name=" << i.cluster_name();
            found = true;
            break;
        }
    }

    if (!found) {
        ss << "failed to find cluster to update,"
           << " instance_id=" << instance_id << " cluster_id=" << cluster.cluster.cluster_id()
           << " cluster_name=" << cluster.cluster.cluster_name();
        msg = ss.str();
        return msg;
    }

    auto& clusters = const_cast<std::decay_t<decltype(instance.clusters())>&>(instance.clusters());

    // check cluster_name is empty cluster, if empty and replace_if_existing_empty_target_cluster == true, drop it
    if (replace_if_existing_empty_target_cluster) {
        auto it = std::find_if(clusters_in_instance.begin(), clusters_in_instance.end(),
                               [&cluster_name](const auto& cluster) {
                                   return cluster_name == cluster.cluster_name();
                               });
        if (it != clusters_in_instance.end()) {
            // found it, if it's an empty cluster, drop it from instance
            int idx = -1;
            for (auto& cluster : instance.clusters()) {
                idx++;
                if (cluster.cluster_name() == cluster_name) {
                    // Check if cluster is empty (has no nodes)
                    if (cluster.nodes_size() == 0) {
                        // Remove empty cluster from instance
                        auto& clusters = const_cast<std::decay_t<decltype(instance.clusters())>&>(
                                instance.clusters());
                        clusters.DeleteSubrange(idx, 1);
                        // Remove cluster name from set
                        clusters_in_instance.erase(it);
                        LOG(INFO) << "remove empty cluster due to it is the target of a "
                                     "rename_cluster, cluster_name="
                                  << cluster_name;
                    }
                    break;
                }
            }
        }
    }

    // do update
    ClusterPB original = clusters[idx];
    msg = action(clusters[idx], clusters_in_instance);
    if (!msg.empty()) {
        return msg;
    }
    ClusterPB now = clusters[idx];
    auto now_time = std::chrono::system_clock::now();
    uint64_t time =
            std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch()).count();
    now.set_mtime(time);
    auto cluster_json_for_log = [](ClusterPB cluster) {
        mask_cluster_cloud_unique_ids(cluster);
        return proto_to_json(cluster);
    };
    LOG(INFO) << "before update cluster original: " << cluster_json_for_log(original)
              << " after update now: " << cluster_json_for_log(now);

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        return msg;
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instanace_key=" << hex(key) << " instance_id=" << instance_id;
    TxnErrorCode err_code = txn->commit();
    if (err_code != TxnErrorCode::TXN_OK) {
        msg = "failed to commit kv txn";
        LOG(WARNING) << msg << " err=" << msg;
        return msg;
    }

    LOG(INFO) << "update cluster instance_id=" << instance_id;

    refresh_instance(instance_id, instance);
    TEST_INJECTION_POINT("ResourceManager::node_update:after_refresh");

    return msg;
}

void ResourceManager::add_cluster_to_index_no_lock(const std::string& instance_id,
                                                   const ClusterPB& c, int64_t cur_ms) {
    auto type = c.has_type() ? c.type() : -1;
    Role role = (type == ClusterPB::SQL
                         ? Role::SQL_SERVER
                         : (type == ClusterPB::COMPUTE ? Role::COMPUTE_NODE : Role::UNDEFINED));
    LOG(INFO) << "add cluster to index, instance_id=" << instance_id << " cluster_type=" << type
              << " cluster_name=" << c.cluster_name() << " cluster_id=" << c.cluster_id();

    for (auto& i : c.nodes()) {
        bool existed = node_info_.count(i.cloud_unique_id());
        NodeInfo n {.role = role,
                    .instance_id = instance_id,
                    .cluster_name = c.cluster_name(),
                    .cluster_id = c.cluster_id(),
                    .node_info = i,
                    .is_previous = false,
                    .expire_at_ms = 0};
        LOG(WARNING) << (existed ? "duplicated cloud_unique_id " : "")
                     << "instance_id=" << instance_id << " cluster_id=" << c.cluster_id()
                     << " node_host=" << i.host() << " node_ip=" << i.ip()
                     << " heartbeat_port=" << i.heartbeat_port()
                     << " edit_log_port=" << i.edit_log_port();
        node_info_.insert({i.cloud_unique_id(), std::move(n)});

        int64_t expire_at_ms = 0;
        if (has_active_previous_cloud_unique_id(i, cur_ms, &expire_at_ms)) {
            NodeInfo prev {.role = role,
                           .instance_id = instance_id,
                           .cluster_name = c.cluster_name(),
                           .cluster_id = c.cluster_id(),
                           .node_info = i,
                           .is_previous = true,
                           .expire_at_ms = expire_at_ms};
            node_info_.insert({i.previous_cloud_unique_id(), std::move(prev)});
        }
    }
}

std::pair<TxnErrorCode, std::string> ResourceManager::get_instance(std::shared_ptr<Transaction> txn,
                                                                   const std::string& instance_id,
                                                                   InstanceInfoPB* inst_pb) {
    std::pair<TxnErrorCode, std::string> ec {TxnErrorCode::TXN_OK, ""};
    [[maybe_unused]] auto& [code, msg] = ec;
    std::stringstream ss;

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    if (txn == nullptr) {
        std::unique_ptr<Transaction> txn0;
        TxnErrorCode err = txn_kv_->create_txn(&txn0);
        if (err != TxnErrorCode::TXN_OK) {
            code = err;
            msg = "failed to create txn";
            LOG(WARNING) << msg << " err=" << err;
            return ec;
        }
        txn.reset(txn0.release());
    }

    TxnErrorCode err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key) << " instance_id=" << instance_id;

    if (err != TxnErrorCode::TXN_OK) {
        code = err;
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return ec;
    }

    if (inst_pb != nullptr && !inst_pb->ParseFromString(val)) {
        code = TxnErrorCode::TXN_UNIDENTIFIED_ERROR;
        msg = "failed to parse InstanceInfoPB, instance_id=" + instance_id;
        return ec;
    }

    return ec;
}

// check instance pb is valid
// check in drop nodes
// In the mode of managing cluster nodes through SQL, FE knows the master node of the current system, so it cannot delete the current master node (SQL error)
// However, in the mode of managing cluster nodes through HTTP, MS cannot know which node in the current FE cluster is the master node, so some SOP operations are required for cloud control
// 1. First, check the status of the nodes in the current FE cluster
// 2. Drop non master nodes
// 3. If you want to drop the master node, you need to find a way to switch the master node to another follower node and then drop it again
bool is_instance_valid(const InstanceInfoPB& instance) {
    // check has fe node
    for (auto& c : instance.clusters()) {
        if (c.has_type() && c.type() == ClusterPB::SQL) {
            int master = 0;
            int follower = 0;
            for (auto& n : c.nodes()) {
                if (n.node_type() == NodeInfoPB::FE_MASTER) {
                    master++;
                } else if (n.node_type() == NodeInfoPB::FE_FOLLOWER) {
                    follower++;
                }
            }
            if (master > 1 || (master == 0 && follower == 0)) {
                return false;
            }
            return true;
        }
    }
    // check others ...
    return true;
}

std::string ResourceManager::modify_nodes(const std::string& instance_id,
                                          const std::vector<NodeInfo>& to_add,
                                          const std::vector<NodeInfo>& to_del,
                                          MetaServiceCode* code) {
    std::string msg;
    std::stringstream ss;
    auto set_code = [&](MetaServiceCode c) {
        if (code != nullptr) {
            *code = c;
        }
    };
    DORIS_CLOUD_DEFER {
        LOG(INFO) << "modify_nodes err=" << msg;
    };

    if ((to_add.size() && to_del.size()) || (!to_add.size() && !to_del.size())) {
        msg = "to_add and to_del both empty or both not empty";
        LOG(WARNING) << msg;
        return msg;
    }

    std::unique_ptr<Transaction> txn0;
    TxnErrorCode err = txn_kv_->create_txn(&txn0);
    if (err != TxnErrorCode::TXN_OK) {
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        set_code(cast_as<ErrCategory::CREATE>(err));
        return msg;
    }

    std::shared_ptr<Transaction> txn(txn0.release());
    InstanceInfoPB instance;
    auto [c0, m0] = get_instance(txn, instance_id, &instance);
    TEST_SYNC_POINT_CALLBACK("modify_nodes:get_instance", &c0, &instance);
    if (c0 != TxnErrorCode::TXN_OK) {
        msg = m0;
        return msg;
    }

    if (instance.status() == InstanceInfoPB::DELETED) {
        msg = "instance status has been set delete, plz check it";
        LOG(WARNING) << msg;
        return msg;
    }

    LOG(INFO) << "modify nodes, instance_id=" << instance_id << " add_count=" << to_add.size()
              << " drop_count=" << to_del.size();
    if (!to_add.empty()) {
        std::unordered_map<std::string_view, std::string_view> target_ids;
        for (const auto& add_node : to_add) {
            if (!add_node.node_info.cloud_unique_id().empty()) {
                target_ids.emplace(add_node.node_info.cloud_unique_id(), instance_id);
            }
        }
        if (!target_ids.empty()) {
            auto [own_code, own_msg] = check_cross_instance_id_ownership_in_txn(
                    txn.get(), target_ids, now_ms(), MetaServiceCode::ALREADY_EXISTED,
                    "cloud_unique_id");
            if (own_code != MetaServiceCode::OK) {
                LOG(INFO) << own_msg;
                if (own_code == MetaServiceCode::KV_TXN_GET_ERR) {
                    set_code(own_code);
                }
                return own_msg;
            }
        }
        // add nodes
        // Check duplicated nodes, one node cannot deploy on multiple clusters
        // diff instance's nodes and to_add nodes
        const auto& [fe_endpoints_registered, be_endpoints_registered] =
                get_nodes_endpoint_registered(instance);
        for (auto& add_node : to_add) {
            const ClusterPB::Type type =
                    add_node.role == Role::SQL_SERVER ? ClusterPB::SQL : ClusterPB::COMPUTE;
            const auto& [c1, m1] = check_node_has_been_registered(
                    type, add_node.node_info, fe_endpoints_registered, be_endpoints_registered);
            if (c1 != MetaServiceCode::OK) {
                return m1;
            }
        }
    }
    // a vector save (origin_cluster , changed_cluster), to update ms mem
    std::vector<std::pair<ClusterPB, ClusterPB>> change_from_to_clusters;
    using modify_impl_func = std::function<std::string(const ClusterPB& c, const NodeInfo& n)>;
    using check_func = std::function<std::string(const NodeInfo& n)>;
    auto modify_func = [&](const NodeInfo& node, check_func check,
                           modify_impl_func action) -> std::string {
        std::string cluster_id = node.cluster_id;
        std::string cluster_name = node.cluster_name;

        {
            std::shared_lock l(mtx_);
            msg = check(node);
            if (msg != "") {
                return msg;
            }
        }

        LOG(INFO) << "modify node, instance_id=" << instance_id << " cluster_id=" << cluster_id
                  << " cluster_name=" << cluster_name << " " << node_log_endpoint(node.node_info)
                  << " node_status=" << node.node_info.status();

        for (auto& c : instance.clusters()) {
            if ((c.has_cluster_name() && c.cluster_name() == cluster_name) ||
                (c.has_cluster_id() && c.cluster_id() == cluster_id)) {
                msg = action(c, node);
                if (msg != "") {
                    return msg;
                }
                auto now_time = std::chrono::system_clock::now();
                uint64_t time = std::chrono::duration_cast<std::chrono::seconds>(
                                        now_time.time_since_epoch())
                                        .count();
                ClusterPB modify_cluster = const_cast<std::decay_t<decltype(c)>&>(c);
                modify_cluster.set_mtime(time);
            }
        }
        return "";
    };

    // check in ms mem cache
    check_func check_to_add = [&](const NodeInfo& n) -> std::string {
        std::string err;
        std::stringstream s;
        int64_t cur_ms = now_ms();
        auto [start, end] = node_info_.equal_range(n.node_info.cloud_unique_id());
        if (start == node_info_.end() || start->first != n.node_info.cloud_unique_id()) {
            return "";
        }
        for (auto it = start; it != end; ++it) {
            if (it->second.is_previous && cur_ms >= it->second.expire_at_ms) {
                continue;
            }
            if (it->second.instance_id != n.instance_id) {
                // different instance, but has same cloud_unique_id
                s << "cloud_unique_id is already occupied by an instance,"
                  << " instance_id=" << it->second.instance_id
                  << " cluster_name=" << it->second.cluster_name
                  << " cluster_id=" << it->second.cluster_id << " "
                  << node_log_endpoint(n.node_info);
                err = s.str();
                LOG(INFO) << err;
                return err;
            }
        }
        return "";
    };

    // modify kv
    modify_impl_func modify_to_add = [&](const ClusterPB& c, const NodeInfo& n) -> std::string {
        std::string err;
        std::stringstream s;
        ClusterPB copied_original_cluster;
        ClusterPB copied_cluster;
        bool is_compute_node = n.node_info.has_heartbeat_port();
        for (auto it = c.nodes().begin(); it != c.nodes().end(); ++it) {
            if (it->has_ip() && n.node_info.has_ip()) {
                std::string c_endpoint = it->ip() + ":" +
                                         (is_compute_node ? std::to_string(it->heartbeat_port())
                                                          : std::to_string(it->edit_log_port()));
                std::string n_endpoint =
                        n.node_info.ip() + ":" +
                        (is_compute_node ? std::to_string(n.node_info.heartbeat_port())
                                         : std::to_string(n.node_info.edit_log_port()));
                if (c_endpoint == n_endpoint) {
                    // replicate request, do nothing
                    return "";
                }
            }

            if (it->has_host() && n.node_info.has_host()) {
                std::string c_endpoint_host =
                        it->host() + ":" +
                        (is_compute_node ? std::to_string(it->heartbeat_port())
                                         : std::to_string(it->edit_log_port()));
                std::string n_endpoint_host =
                        n.node_info.host() + ":" +
                        (is_compute_node ? std::to_string(n.node_info.heartbeat_port())
                                         : std::to_string(n.node_info.edit_log_port()));
                if (c_endpoint_host == n_endpoint_host) {
                    // replicate request, do nothing
                    return "";
                }
            }
        }

        // add ctime and mtime
        auto& node = const_cast<std::decay_t<decltype(n.node_info)>&>(n.node_info);
        auto now_time = std::chrono::system_clock::now();
        uint64_t time =
                std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch())
                        .count();
        if (!node.has_ctime()) {
            node.set_ctime(time);
        }
        node.set_mtime(time);
        copied_original_cluster.CopyFrom(c);
        auto& change_cluster = const_cast<std::decay_t<decltype(c)>&>(c);
        change_cluster.add_nodes()->CopyFrom(node);
        copied_cluster.CopyFrom(change_cluster);
        change_from_to_clusters.emplace_back(std::move(copied_original_cluster),
                                             std::move(copied_cluster));
        return "";
    };

    for (auto& it : to_add) {
        msg = modify_func(it, check_to_add, modify_to_add);
        if (msg != "") {
            LOG(WARNING) << msg;
            return msg;
        }
    }

    std::string cache_err_help_msg =
            "Ms nodes memory cache may be inconsistent, pls check registry key may be contain "
            "127.0.0.1, and call get_instance api get instance info from fdb";

    // check in ms mem cache
    check_func check_to_del = [&](const NodeInfo& n) -> std::string {
        std::string err;
        std::stringstream s;
        auto [start, end] = node_info_.equal_range(n.node_info.cloud_unique_id());
        if (start == node_info_.end() || start->first != n.node_info.cloud_unique_id()) {
            s << "node cloud_unique_id not found in cache, instance_id=" << n.instance_id
              << " cluster_name=" << n.cluster_name << " cluster_id=" << n.cluster_id << " "
              << node_log_endpoint(n.node_info) << " help Msg=" << cache_err_help_msg;
            err = s.str();
            LOG(WARNING) << err;
            return std::string("not found ,") + err;
        }

        int64_t cur_ms = now_ms();
        bool found = false;
        for (auto it = start; it != end; ++it) {
            if (it->second.is_previous && cur_ms >= it->second.expire_at_ms) {
                continue;
            }
            const auto& m_node = it->second.node_info;
            if (m_node.has_ip() && n.node_info.has_ip()) {
                std::string m_endpoint =
                        m_node.ip() + ":" +
                        (m_node.has_heartbeat_port() ? std::to_string(m_node.heartbeat_port())
                                                     : std::to_string(m_node.edit_log_port()));

                std::string n_endpoint = n.node_info.ip() + ":" +
                                         (n.node_info.has_heartbeat_port()
                                                  ? std::to_string(n.node_info.heartbeat_port())
                                                  : std::to_string(n.node_info.edit_log_port()));

                if (m_endpoint == n_endpoint) {
                    found = true;
                    break;
                }
            }

            if (m_node.has_host() && n.node_info.has_host()) {
                std::string m_endpoint_host =
                        m_node.host() + ":" +
                        (m_node.has_heartbeat_port() ? std::to_string(m_node.heartbeat_port())
                                                     : std::to_string(m_node.edit_log_port()));

                std::string n_endpoint_host =
                        n.node_info.host() + ":" +
                        (n.node_info.has_heartbeat_port()
                                 ? std::to_string(n.node_info.heartbeat_port())
                                 : std::to_string(n.node_info.edit_log_port()));

                if (m_endpoint_host == n_endpoint_host) {
                    found = true;
                    break;
                }
            }
        }
        if (!found) {
            s << "cloud_unique_id can not find to drop node,"
              << " instance_id=" << n.instance_id << " cluster_name=" << n.cluster_name
              << " cluster_id=" << n.cluster_id << " " << node_log_endpoint(n.node_info)
              << " help Msg=" << cache_err_help_msg;
            err = s.str();
            LOG(WARNING) << err;
            return std::string("not found ,") + err;
        }
        return "";
    };

    // modify kv
    modify_impl_func modify_to_del = [&](const ClusterPB& c, const NodeInfo& n) -> std::string {
        std::string err;
        std::stringstream s;
        ClusterPB copied_original_cluster;
        ClusterPB copied_cluster;

        bool found = false;
        int idx = -1;
        // ni: to drop node
        const auto& ni = n.node_info;
        // c.nodes: cluster registered nodes
        NodeInfoPB copy_node;
        int64_t cur_ms = now_ms();
        for (auto& cn : c.nodes()) {
            idx++;
            if (cn.has_ip() && ni.has_ip()) {
                std::string cn_endpoint =
                        cn.ip() + ":" +
                        (cn.has_heartbeat_port() ? std::to_string(cn.heartbeat_port())
                                                 : std::to_string(cn.edit_log_port()));

                std::string ni_endpoint =
                        ni.ip() + ":" +
                        (ni.has_heartbeat_port() ? std::to_string(ni.heartbeat_port())
                                                 : std::to_string(ni.edit_log_port()));

                if ((ni.cloud_unique_id() == cn.cloud_unique_id() ||
                     is_node_cloud_unique_id_valid(cn, ni.cloud_unique_id(), cur_ms)) &&
                    cn_endpoint == ni_endpoint) {
                    copy_node.CopyFrom(cn);
                    found = true;
                    break;
                }
            }

            if (cn.has_host() && ni.has_host()) {
                std::string cn_endpoint_host =
                        cn.host() + ":" +
                        (cn.has_heartbeat_port() ? std::to_string(cn.heartbeat_port())
                                                 : std::to_string(cn.edit_log_port()));

                std::string ni_endpoint_host =
                        ni.host() + ":" +
                        (ni.has_heartbeat_port() ? std::to_string(ni.heartbeat_port())
                                                 : std::to_string(ni.edit_log_port()));

                if ((ni.cloud_unique_id() == cn.cloud_unique_id() ||
                     is_node_cloud_unique_id_valid(cn, ni.cloud_unique_id(), cur_ms)) &&
                    cn_endpoint_host == ni_endpoint_host) {
                    copy_node.CopyFrom(cn);
                    found = true;
                    break;
                }
            }
        }

        if (!found) {
            s << "failed to find node to drop,"
              << " instance_id=" << instance.instance_id() << " cluster_id=" << c.cluster_id()
              << " cluster_name=" << c.cluster_name() << " " << node_log_endpoint(ni)
              << " registered_nodes=" << c.nodes_size() << " help Msg =" << cache_err_help_msg;
            err = s.str();
            LOG(WARNING) << err;
            return std::string("not found ,") + err;
        }

        // check drop fe node
        if (ClusterPB::SQL == c.type() && config::enable_check_fe_drop_in_safe_time &&
            !is_sql_node_exceeded_safe_drop_time(copy_node)) {
            s << "drop fe node not in safe time, try later, instance_id=" << instance_id
              << " cluster_id=" << c.cluster_id() << " " << node_log_endpoint(copy_node)
              << " node_ctime=" << copy_node.ctime();
            err = s.str();
            LOG(WARNING) << err;
            return err;
        }
        copied_original_cluster.CopyFrom(c);
        auto& change_nodes = const_cast<std::decay_t<decltype(c.nodes())>&>(c.nodes());
        change_nodes.DeleteSubrange(idx, 1); // Remove it
        copied_cluster.CopyFrom(c);
        change_from_to_clusters.emplace_back(std::move(copied_original_cluster),
                                             std::move(copied_cluster));
        return "";
    };

    for (auto& it : to_del) {
        msg = modify_func(it, check_to_del, modify_to_del);
        if (msg != "") {
            LOG(WARNING) << msg;
            return msg;
        }
    }

    // here, instance has been changed, not save in fdb
    if ((!to_add.empty() || !to_del.empty()) && !is_instance_valid(instance)) {
        msg = "instance invalid, cant modify, plz check";
        LOG(WARNING) << msg;
        return msg;
    }

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        return msg;
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_key=" << hex(key) << " instance_id=" << instance_id;
    TEST_SYNC_POINT("ResourceManager::modify_nodes:before_commit");
    TxnErrorCode err_code = txn->commit();
    if (err_code != TxnErrorCode::TXN_OK) {
        msg = "failed to commit kv txn";
        LOG(WARNING) << msg << " err=" << err_code;
        set_code(cast_as<ErrCategory::COMMIT>(err_code));
        return msg;
    }

    refresh_instance(instance_id, instance);
    TEST_INJECTION_POINT("ResourceManager::node_update:after_refresh");

    return "";
}

std::pair<MetaServiceCode, std::string> ResourceManager::refresh_instance(
        const std::string& instance_id) {
    LOG(INFO) << "begin to refresh instance, instance_id=" << instance_id << " seq=" << ++seq;
    std::pair<MetaServiceCode, std::string> ret0 {MetaServiceCode::OK, "OK"};
    auto& [code, msg] = ret0;
    DORIS_CLOUD_DEFER {
        LOG(INFO) << (std::get<0>(ret0) == MetaServiceCode::OK ? "succ to " : "failed to ")
                  << "refresh_instance, instance_id=" << instance_id
                  << " code=" << std::get<0>(ret0) << " msg=" << std::get<1>(ret0);
    };

    std::unique_ptr<Transaction> txn0;
    TxnErrorCode err = txn_kv_->create_txn(&txn0);
    if (err != TxnErrorCode::TXN_OK) {
        code = MetaServiceCode::KV_TXN_CREATE_ERR;
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return ret0;
    }
    std::shared_ptr<Transaction> txn(txn0.release());
    InstanceInfoPB instance;
    auto [c0, m0] = get_instance(txn, instance_id, &instance);
    if (c0 != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(c0);
        msg = m0;
        return ret0;
    }

    refresh_instance(instance_id, instance);
    LOG(INFO) << "finish refreshing instance, instance_id=" << instance_id << " seq=" << seq;

    return ret0;
}

void ResourceManager::refresh_instance(const std::string& instance_id,
                                       const InstanceInfoPB& instance) {
    bool is_successor_instance = instance.has_original_instance_id();
    std::string predecessor_instance_id =
            is_successor_instance ? instance.predecessor_instance_id() : "";

    std::lock_guard l(mtx_);
    for (auto i = node_info_.begin(); i != node_info_.end();) {
        // erase all nodes belong to this instance_id
        if (i->second.instance_id == instance_id ||
            // ... or, if is_successor_instance, erase nodes belong to predecessor_instance_id
            (is_successor_instance && i->second.instance_id == predecessor_instance_id)) {
            i = node_info_.erase(i);
        } else {
            ++i;
        }
    }

    // If successor_instance_id is set, it means this instance has a successor instance,
    // so we do not need to add its clusters to the index again.
    if (!instance.has_successor_instance_id()) {
        int64_t cur_ms = now_ms();
        for (int i = 0; i < instance.clusters_size(); ++i) {
            add_cluster_to_index_no_lock(instance_id, instance.clusters(i), cur_ms);
        }
    }

    if (instance.has_multi_version_status()) {
        instance_multi_version_status_[instance_id] = instance.multi_version_status();
    } else {
        instance_multi_version_status_.erase(instance_id);
    }

    if (instance.has_source_instance_id() && !instance.source_instance_id().empty()) {
        // Instances that have completed snapshot compact should not be in the map
        if (instance.snapshot_compact_status() == SnapshotCompactStatus::SNAPSHOT_COMPACT_DONE) {
            instance_source_snapshot_info_.erase(instance_id);
            return;
        }
        Versionstamp versionstamp;
        if (!SnapshotManager::parse_snapshot_versionstamp(instance.source_snapshot_id(),
                                                          &versionstamp)) {
            LOG(WARNING) << "invalid source_snapshot_id, instance_id=" << instance_id
                         << " source_snapshot_id=" << instance.source_snapshot_id()
                         << " source_instance_id=" << instance.source_instance_id();
            return;
        }
        instance_source_snapshot_info_.insert_or_assign(
                instance_id, std::make_pair(instance.source_instance_id(), versionstamp));
    } else {
        instance_source_snapshot_info_.erase(instance_id);
    }
}

bool ResourceManager::is_version_read_enabled(std::string_view instance_id) const {
    MultiVersionStatus status = get_instance_multi_version_status(instance_id);
    return status == MultiVersionStatus::MULTI_VERSION_READ_WRITE ||
           status == MultiVersionStatus::MULTI_VERSION_ENABLED;
}

bool ResourceManager::is_version_write_enabled(std::string_view instance_id) const {
    MultiVersionStatus status = get_instance_multi_version_status(instance_id);
    return status == MultiVersionStatus::MULTI_VERSION_WRITE_ONLY ||
           status == MultiVersionStatus::MULTI_VERSION_READ_WRITE ||
           status == MultiVersionStatus::MULTI_VERSION_ENABLED;
}

MultiVersionStatus ResourceManager::get_instance_multi_version_status(
        std::string_view instance_id) const {
    std::shared_lock lock(mtx_);
    auto it = instance_multi_version_status_.find(std::string(instance_id));
    if (it != instance_multi_version_status_.end()) {
        return it->second;
    }

    // Default to disabled if not found or not set
    return MultiVersionStatus::MULTI_VERSION_DISABLED;
}

std::pair<MetaServiceCode, std::string> ResourceManager::validate_sub_clusters(
        const std::vector<std::string>& check_clusters,
        const std::vector<ClusterPB>& clusters_in_instance) {
    std::string msg;
    for (const auto& check_cluster : check_clusters) {
        auto it = std::find_if(clusters_in_instance.begin(), clusters_in_instance.end(),
                               [&check_cluster](const auto& cluster) {
                                   return check_cluster == cluster.cluster_name();
                               });
        if (it == clusters_in_instance.end()) {
            msg = "sub cluster " + check_cluster +
                  " not been added in instance, plz add it before create virtual cluster";
            LOG(WARNING) << msg;
            return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
        }
        // sub cluster type must be COMPUTE
        if (ClusterPB::COMPUTE != it->type()) {
            msg = "sub cluster " + check_cluster + " 's type must be eq COMPUTE";
            LOG(WARNING) << msg;
            return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
        }
        // check one cluster can only be mounted by one virtual cluster at most.
        for (const auto& cluster_in_instance : clusters_in_instance) {
            if (ClusterPB::VIRTUAL == cluster_in_instance.type()) {
                auto it = std::find_if(
                        cluster_in_instance.cluster_names().begin(),
                        cluster_in_instance.cluster_names().end(),
                        [&check_cluster](const auto& cluster) { return check_cluster == cluster; });
                if (it != cluster_in_instance.cluster_names().end()) {
                    msg = "sub cluster " + check_cluster +
                          " has been add by other vcg=" + cluster_in_instance.cluster_name();
                    LOG(WARNING) << msg;
                    return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
                }
            }
        }
    }

    return std::make_pair(MetaServiceCode::OK, "");
}

bool ResourceManager::get_source_snapshot_info(const std::string& instance_id,
                                               std::string* source_instance_id,
                                               Versionstamp* snapshot_versionstamp) {
    std::shared_lock l(mtx_);
    auto it = instance_source_snapshot_info_.find(instance_id);
    if (it == instance_source_snapshot_info_.end()) {
        return false;
    }
    *source_instance_id = it->second.first;
    *snapshot_versionstamp = it->second.second;
    return true;
}

std::pair<MetaServiceCode, std::string> ResourceManager::rotate_cloud_unique_id(
        const std::vector<RotateCloudUniqueIdNodeReq>& req_nodes,
        std::vector<RotateCloudUniqueIdNodeResult>* result,
        std::vector<std::string>* modified_instances) {
    // 1. Validate request structure, duplicates, and cross-instance collisions within the batch.
    std::vector<std::string> unique_instance_ids;
    if (auto [code, msg] =
                validate_rotate_cloud_unique_id_requests(req_nodes, &unique_instance_ids);
        code != MetaServiceCode::OK) {
        return {code, std::move(msg)};
    }

    int64_t cur_ms = now_ms();

    // 2. Open a single FDB transaction, read the instance update key so concurrent rotations
    //    conflict on commit (atomic_add alone adds no read conflict in FDB), and scan all
    //    instances authoritatively in the same transaction to enforce cross-instance uniqueness.
    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        LOG(WARNING) << "failed to create txn for rotate_cloud_unique_id, err=" << err;
        return {MetaServiceCode::KV_TXN_CREATE_ERR, "Failed to persist cloud_unique_id rotation"};
    }

    std::unordered_map<std::string_view, std::string_view> target_id_to_instance;
    target_id_to_instance.reserve(req_nodes.size());
    for (const auto& req : req_nodes) {
        target_id_to_instance.emplace(req.new_cloud_unique_id, req.instance_id);
    }

    // 3. Read the instance update key, scan all instances, and verify cross-instance ownership
    //    authoritatively in the same FDB transaction.
    std::unordered_map<std::string, InstanceInfoPB> all_instances;
    if (auto [code, msg] = check_cross_instance_id_ownership_in_txn(
                txn.get(), target_id_to_instance, cur_ms, MetaServiceCode::INVALID_ARGUMENT,
                "new_cloud_unique_id", &all_instances);
        code != MetaServiceCode::OK) {
        if (code == MetaServiceCode::KV_TXN_GET_ERR) {
            return {code, "Failed to persist cloud_unique_id rotation"};
        }
        return {code, std::move(msg)};
    }

    for (const auto& inst_id : unique_instance_ids) {
        auto it = all_instances.find(inst_id);
        if (it == all_instances.end()) {
            return {MetaServiceCode::CLUSTER_NOT_FOUND,
                    fmt::format("instance not found, instance_id={}", inst_id)};
        }
        if (it->second.has_status() && it->second.status() == InstanceInfoPB::DELETED) {
            return {MetaServiceCode::CLUSTER_NOT_FOUND,
                    fmt::format("instance has been deleted, instance_id={}", inst_id)};
        }
    }

    // 4. Locate every node uniquely and stage all transitions before committing.
    std::vector<RotateCloudUniqueIdNodeResult> staged_result;
    staged_result.reserve(req_nodes.size());
    std::unordered_set<std::string> dirty_instances;
    std::unordered_set<const NodeInfoPB*> seen_target_nodes;
    for (const auto& req : req_nodes) {
        RotationTarget target;
        if (auto [code, msg] =
                    locate_rotation_target_node(all_instances.at(req.instance_id), req, target);
            code != MetaServiceCode::OK) {
            return {code, std::move(msg)};
        }
        if (!seen_target_nodes.insert(target.node).second) {
            return {MetaServiceCode::INVALID_ARGUMENT,
                    fmt::format("duplicate target node in request: instance_id={} cluster_id={} "
                                "cluster_name={} host={} port={}",
                                req.instance_id, target.cluster->cluster_id(),
                                target.cluster->cluster_name(), req.host, req.port)};
        }

        int64_t effective_mtime_ms = 0;
        bool changed = false;
        if (auto [code, msg] = apply_node_cloud_unique_id_rotation(*target.cluster, *target.node,
                                                                   req.new_cloud_unique_id, cur_ms,
                                                                   &effective_mtime_ms, &changed);
            code != MetaServiceCode::OK) {
            return {code, std::move(msg)};
        }
        if (changed) {
            dirty_instances.insert(req.instance_id);
        }

        staged_result.push_back({.instance_id = req.instance_id,
                                 .cluster_id = target.cluster->cluster_id(),
                                 .cluster_name = target.cluster->cluster_name(),
                                 .host = req.host,
                                 .port = req.port,
                                 .mtime = effective_mtime_ms});
    }

    // 5. Commit all modified instances atomically in one FDB transaction.
    if (!dirty_instances.empty()) {
        for (const auto& inst_id : unique_instance_ids) {
            if (!dirty_instances.contains(inst_id)) {
                continue;
            }
            std::string key;
            instance_key({inst_id}, &key);
            std::string val = all_instances.at(inst_id).SerializeAsString();
            if (val.empty()) {
                return {MetaServiceCode::PROTOBUF_SERIALIZE_ERR,
                        "Failed to persist cloud_unique_id rotation"};
            }
            txn->put(key, val);
        }
        txn->atomic_add(system_meta_service_instance_update_key(), 1);
        TEST_SYNC_POINT("ResourceManager::rotate_cloud_unique_id:before_commit");
        err = TxnErrorCode::TXN_OK;
        TEST_SYNC_POINT_CALLBACK("ResourceManager::rotate_cloud_unique_id:commit", &err);
        if (err == TxnErrorCode::TXN_OK) {
            err = txn->commit();
        }
        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "failed to commit rotate_cloud_unique_id txn, err=" << err;
            return {MetaServiceCode::KV_TXN_COMMIT_ERR,
                    "Failed to persist cloud_unique_id rotation"};
        }

        for (const auto& inst_id : unique_instance_ids) {
            if (!dirty_instances.contains(inst_id)) {
                continue;
            }
            refresh_instance(inst_id, all_instances.at(inst_id));
            if (modified_instances != nullptr) {
                modified_instances->push_back(inst_id);
            }
        }
    }

    if (result != nullptr) {
        *result = std::move(staged_result);
    }
    return {MetaServiceCode::OK, "OK"};
}

} // namespace doris::cloud
