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

#include <brpc/channel.h>
#include <butil/guid.h>
#include <fmt/core.h>
#include <gen_cpp/cloud.pb.h>
#include <google/protobuf/util/message_differencer.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <initializer_list>
#include <numeric>
#include <queue>
#include <regex>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_set>

#include "client/client_connection_provider.h"
#include "common/auth/obj_credential.h"
#include "common/bvars.h"
#include "common/config.h"
#include "common/encryption_util.h"
#include "common/logging.h"
#include "common/network_util.h"
#include "common/stats.h"
#include "common/string_util.h"
#include "cpp/sync_point.h"
#include "meta-service/meta_service.h"
#include "meta-service/meta_service_helper.h"
#include "meta-store/keys.h"
#include "meta-store/meta_reader.h"
#include "meta-store/txn_kv.h"
#include "meta-store/txn_kv_error.h"

using namespace std::chrono;

namespace {
constexpr char pattern_str[] = "^[a-zA-Z][0-9a-zA-Z_]*$";

bool is_valid_storage_vault_name(const std::string& str) {
    const std::regex pattern(pattern_str);
    return std::regex_match(str, pattern);
}
} // namespace

namespace doris::cloud {

static CredProviderTypePB get_cred_provider_type(const ObjectStoreInfoPB& obj) {
    return obj.has_cred_provider_type() ? obj.cred_provider_type()
                                        : CredProviderTypePB::INSTANCE_PROFILE;
}

static std::string_view print_cluster_status(const ClusterStatus& status) {
    switch (status) {
    case ClusterStatus::UNKNOWN:
        return "UNKNOWN";
    case ClusterStatus::NORMAL:
        return "NORMAL";
    case ClusterStatus::SUSPENDED:
        return "SUSPENDED";
    case ClusterStatus::TO_RESUME:
        return "TO_RESUME";
    case ClusterStatus::MANUAL_SHUTDOWN:
        return "MANUAL_SHUTDOWN";
    default:
        return "UNKNOWN";
    }
}

static int encrypt_ak_sk_helper(const std::string plain_ak, const std::string plain_sk,
                                EncryptionInfoPB* encryption_info, AkSkPair* cipher_ak_sk_pair,
                                MetaServiceCode& code, std::string& msg) {
    std::string key;
    int64_t key_id;
    int ret = get_newest_encryption_key_for_ak_sk(&key_id, &key);
    TEST_SYNC_POINT_CALLBACK("encrypt_ak_sk:get_encryption_key", &ret, &key, &key_id);
    if (ret != 0) {
        msg = "failed to get encryption key";
        code = MetaServiceCode::ERR_ENCRYPT;
        LOG(WARNING) << msg;
        return -1;
    }
    auto& encryption_method = get_encryption_method_for_ak_sk();
    AkSkPair plain_ak_sk_pair {plain_ak, plain_sk};
    ret = encrypt_ak_sk(plain_ak_sk_pair, encryption_method, key, cipher_ak_sk_pair);
    if (ret != 0) {
        msg = "failed to encrypt";
        code = MetaServiceCode::ERR_ENCRYPT;
        LOG(WARNING) << msg;
        return -1;
    }
    encryption_info->set_key_id(key_id);
    encryption_info->set_encryption_method(encryption_method);
    return 0;
}

static int decrypt_ak_sk_helper(std::string_view cipher_ak, std::string_view cipher_sk,
                                const EncryptionInfoPB& encryption_info, AkSkPair* plain_ak_sk_pair,
                                MetaServiceCode& code, std::string& msg) {
    int ret = decrypt_ak_sk_helper(cipher_ak, cipher_sk, encryption_info, plain_ak_sk_pair);
    if (ret != 0) {
        msg = "failed to decrypt";
        code = MetaServiceCode::ERR_DECPYPT;
    }
    return ret;
}

int decrypt_instance_info(InstanceInfoPB& instance, const std::string& instance_id,
                          MetaServiceCode& code, std::string& msg,
                          std::shared_ptr<Transaction>& txn) {
    for (auto& obj_info : *instance.mutable_obj_info()) {
        if (obj_info.has_encryption_info()) {
            AkSkPair plain_ak_sk_pair;
            int ret = decrypt_ak_sk_helper(obj_info.ak(), obj_info.sk(), obj_info.encryption_info(),
                                           &plain_ak_sk_pair, code, msg);
            if (ret != 0) return -1;
            obj_info.set_ak(std::move(plain_ak_sk_pair.first));
            obj_info.set_sk(std::move(plain_ak_sk_pair.second));
        }
    }
    if (instance.has_ram_user() && instance.ram_user().has_encryption_info()) {
        auto& ram_user = *instance.mutable_ram_user();
        AkSkPair plain_ak_sk_pair;
        int ret = decrypt_ak_sk_helper(ram_user.ak(), ram_user.sk(), ram_user.encryption_info(),
                                       &plain_ak_sk_pair, code, msg);
        if (ret != 0) return -1;
        ram_user.set_ak(std::move(plain_ak_sk_pair.first));
        ram_user.set_sk(std::move(plain_ak_sk_pair.second));
    }

    std::string val;
    TxnErrorCode err = txn->get(system_meta_service_arn_info_key(), &val);
    if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
        // For compatibility, use arn_info of config
        RamUserPB iam_user;
        iam_user.set_user_id(config::arn_id);
        iam_user.set_external_id(instance_id);
        iam_user.set_ak(config::arn_ak);
        iam_user.set_sk(config::arn_sk);
        instance.mutable_iam_user()->CopyFrom(iam_user);
    } else if (err == TxnErrorCode::TXN_OK) {
        RamUserPB iam_user;
        if (!iam_user.ParseFromString(val)) {
            code = MetaServiceCode::PROTOBUF_PARSE_ERR;
            msg = "failed to parse RamUserPB";
            LOG(WARNING) << msg;
            return -1;
        }
        AkSkPair plain_ak_sk_pair;
        int ret = decrypt_ak_sk_helper(iam_user.ak(), iam_user.sk(), iam_user.encryption_info(),
                                       &plain_ak_sk_pair, code, msg);
        if (ret != 0) return -1;
        iam_user.set_ak(std::move(plain_ak_sk_pair.first));
        iam_user.set_sk(std::move(plain_ak_sk_pair.second));
        instance.mutable_iam_user()->CopyFrom(iam_user);
    } else {
        code = cast_as<ErrCategory::READ>(err);
        msg = fmt::format("failed to get arn_info_key, err={}", err);
        LOG(WARNING) << msg;
        return -1;
    }

    for (auto& stage : *instance.mutable_stages()) {
        if (stage.has_obj_info() && stage.obj_info().has_encryption_info()) {
            auto& obj_info = *stage.mutable_obj_info();
            AkSkPair plain_ak_sk_pair;
            int ret = decrypt_ak_sk_helper(obj_info.ak(), obj_info.sk(), obj_info.encryption_info(),
                                           &plain_ak_sk_pair, code, msg);
            if (ret != 0) return -1;
            obj_info.set_ak(std::move(plain_ak_sk_pair.first));
            obj_info.set_sk(std::move(plain_ak_sk_pair.second));
        }
    }
    return 0;
}

static int decrypt_and_update_ak_sk(ObjectStoreInfoPB& obj_info, MetaServiceCode& code,
                                    std::string& msg) {
    if (obj_info.has_encryption_info()) {
        AkSkPair plain_ak_sk_pair;
        if (int ret = decrypt_ak_sk_helper(obj_info.ak(), obj_info.sk(), obj_info.encryption_info(),
                                           &plain_ak_sk_pair, code, msg);
            ret != 0) {
            return ret;
        }
        obj_info.set_ak(std::move(plain_ak_sk_pair.first));
        obj_info.set_sk(std::move(plain_ak_sk_pair.second));
    }
    return 0;
};

// Asynchronously notify refresh instance in background thread
static void async_notify_refresh_instance(
        std::shared_ptr<TxnKv> txn_kv, const std::string& instance_id, bool include_self,
        std::function<void(const KVStats&)> stats_handler = nullptr) {
    auto f = new std::function<void()>([instance_id, include_self, txn_kv = std::move(txn_kv),
                                        stats_handler = std::move(stats_handler)] {
        KVStats stats;
        notify_refresh_instance(txn_kv, instance_id, &stats, include_self);
        if (stats_handler) {
            stats_handler(stats);
        }
    });
    bthread_t bid;
    if (bthread_start_background(&bid, nullptr, run_bthread_work, f) != 0) {
        LOG(WARNING) << "notify refresh instance inplace, instance_id=" << instance_id;
        run_bthread_work(f);
    }
}

// Find all instances that need cascade update using BFS traversal
// Returns 0 on success, -1 on error
// Uses separate read-only transactions to avoid read conflicts with the main write transaction
static int collect_direct_derived_instances(TxnKv* txn_kv, const std::string& source_instance_id,
                                            std::vector<std::string>* derived_ids) {
    if (!derived_ids) {
        return -1;
    }
    derived_ids->clear();

    if (source_instance_id.empty()) {
        return 0;
    }

    constexpr Versionstamp kMinVersionstamp = Versionstamp::min();

    std::string key_start =
            versioned::snapshot_reference_key_prefix(source_instance_id, kMinVersionstamp);
    std::string key_end =
            versioned::snapshot_reference_key_prefix(source_instance_id + '\x00', kMinVersionstamp);
    std::string current_start = key_start;

    std::unique_ptr<RangeGetIterator> it;
    while (true) {
        std::unique_ptr<Transaction> read_txn;
        TxnErrorCode err = txn_kv->create_txn(&read_txn);
        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "failed to create read transaction for snapshot reference scan, err="
                         << err << " source_instance_id=" << source_instance_id;
            return -1;
        }

        err = read_txn->get(current_start, key_end, &it);
        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "failed to scan snapshot reference keys, err=" << err
                         << " source_instance_id=" << source_instance_id;
            return -1;
        }

        while (it->has_next()) {
            auto [key, value] = it->next();
            std::string derived_id;
            std::string_view key_view = key;
            if (versioned::decode_snapshot_ref_key(&key_view, nullptr, nullptr, &derived_id) &&
                !derived_id.empty()) {
                derived_ids->push_back(std::move(derived_id));
            } else {
                LOG(WARNING) << "failed to decode snapshot reference key for source_instance_id="
                             << source_instance_id << " key=" << hex(key);
            }
        }

        if (!it->more()) {
            break;
        }

        current_start = it->next_begin_key();
        if (current_start.empty() || current_start >= key_end) {
            break;
        }
    }

    return 0;
}

static int find_cascade_instances(TxnKv* txn_kv, const std::string& root_instance_id,
                                  std::vector<std::string>* out) {
    std::queue<std::string> to_visit;
    std::unordered_set<std::string> visited;
    std::vector<std::string> direct_children;

    to_visit.push(root_instance_id);
    visited.insert(root_instance_id);

    while (!to_visit.empty()) {
        std::string current_instance_id = to_visit.front();
        to_visit.pop();

        if (collect_direct_derived_instances(txn_kv, current_instance_id, &direct_children) != 0) {
            LOG(WARNING) << "failed to collect derived instances for source_instance_id="
                         << current_instance_id;
            return -1;
        }

        for (auto& derived_id : direct_children) {
            if (derived_id.empty() || visited.contains(derived_id)) {
                continue;
            }

            out->push_back(derived_id);
            to_visit.push(derived_id);
            visited.insert(derived_id);
            LOG(INFO) << "found derived instance: " << derived_id
                      << " from source: " << current_instance_id;
        }
    }

    LOG(INFO) << "find_cascade_instances completed, found " << out->size()
              << " instances to cascade from root: " << root_instance_id;
    return 0;
}

static int find_storage_vault_position_by_id(const InstanceInfoPB& instance,
                                             std::string_view vault_id) {
    auto id_itr =
            std::find(instance.resource_ids().begin(), instance.resource_ids().end(), vault_id);
    if (id_itr == instance.resource_ids().end()) {
        return -1;
    }
    return static_cast<int>(id_itr - instance.resource_ids().begin());
}

static int find_storage_vault_id_by_name(const InstanceInfoPB& instance,
                                         std::string_view vault_name, std::string* vault_id) {
    auto name_itr = std::find_if(
            instance.storage_vault_names().begin(), instance.storage_vault_names().end(),
            [&](const auto& current_name) { return current_name == vault_name; });
    if (name_itr == instance.storage_vault_names().end()) {
        return -1;
    }
    int pos = static_cast<int>(name_itr - instance.storage_vault_names().begin());
    *vault_id = instance.resource_ids().Get(pos);
    return 0;
}

static int alter_instance_obj_store_info_by_id(InstanceInfoPB& instance,
                                               std::string_view target_obj_id, std::string_view ak,
                                               std::string_view sk, std::string_view role_arn,
                                               std::string_view external_id,
                                               const EncryptionInfoPB& encryption_info,
                                               MetaServiceCode& code, std::string& msg) {
    auto& obj_info = const_cast<std::decay_t<decltype(instance.obj_info())>&>(instance.obj_info());
    for (auto& it : obj_info) {
        if (it.id() != target_obj_id) {
            continue;
        }

        if (role_arn.empty()) {
            if (has_obj_credential(it) && (ak.empty() || sk.empty())) {
                code = MetaServiceCode::INVALID_ARGUMENT;
                msg = "nonempty access key and secret key are required to replace native "
                      "credentials";
                return -1;
            }
            // Resubmitting keys must also repair a previously persisted mixed auth state.
            if (it.ak() == ak && it.sk() == sk && !has_obj_credential(it)) {
                code = MetaServiceCode::OK;
                msg = "ak/sk not changed";
                return 1;
            }
            it.clear_role_arn();
            it.clear_external_id();
            it.clear_cred_provider_type();
            it.clear_credential();

            it.set_ak(std::string(ak));
            it.set_sk(std::string(sk));
            it.mutable_encryption_info()->CopyFrom(encryption_info);
        } else {
            if (!ak.empty() || !sk.empty()) {
                code = MetaServiceCode::INVALID_ARGUMENT;
                msg = "invaild argument, both set ak/sk and role_arn is not allowed";
                LOG(INFO) << msg;
                return -1;
            }

            if (it.provider() != ObjectStoreInfoPB::S3) {
                code = MetaServiceCode::INVALID_ARGUMENT;
                msg = "role_arn is only supported for s3 provider";
                LOG(INFO) << msg << " provider=" << it.provider();
                return -1;
            }

            if (it.role_arn() == role_arn && it.external_id() == external_id) {
                code = MetaServiceCode::OK;
                msg = "ak/sk not changed";
                return 1;
            }
            it.clear_ak();
            it.clear_sk();
            it.clear_encryption_info();

            it.set_role_arn(std::string(role_arn));
            it.set_external_id(std::string(external_id));
            it.set_cred_provider_type(CredProviderTypePB::INSTANCE_PROFILE);
        }

        auto now_time = std::chrono::system_clock::now();
        uint64_t time =
                std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch())
                        .count();
        it.set_mtime(time);
        return 0;
    }

    code = MetaServiceCode::INVALID_ARGUMENT;
    msg = fmt::format("obj info id={} not found", target_obj_id);
    return -1;
}

static std::string invalid_field_names(
        std::initializer_list<std::pair<bool, std::string_view>> fields) {
    std::string names;
    for (const auto& [invalid, name] : fields) {
        if (invalid) {
            if (!names.empty()) {
                names += ", ";
            }
            names += name;
        }
    }
    return names;
}

static std::string empty_ram_user_fields(const RamUserPB& ram_user) {
    return invalid_field_names({{ram_user.user_id().empty(), "user_id"},
                                {ram_user.ak().empty(), "ak"},
                                {ram_user.sk().empty(), "sk"}});
}

// Helper function to update AK/SK for a single instance
// Returns 0 on success, -1 on error
static int update_instance_ak_sk(InstanceInfoPB& instance, const UpdateAkSkRequest* request,
                                 uint64_t time, MetaServiceCode& code, std::string& msg) {
    // Update ram_user if has ram_user
    if (request->has_ram_user()) {
        const auto& ram_user = request->ram_user();
        if (auto fields = empty_ram_user_fields(ram_user); !fields.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "ram_user fields must not be empty: " + fields;
            return -1;
        }
        if (!instance.has_ram_user()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "instance doesn't have ram user info";
            return -1;
        }
        EncryptionInfoPB encryption_info;
        AkSkPair cipher_ak_sk_pair;
        if (encrypt_ak_sk_helper(ram_user.ak(), ram_user.sk(), &encryption_info, &cipher_ak_sk_pair,
                                 code, msg) != 0) {
            return -1;
        }
        const auto& [ak, sk] = cipher_ak_sk_pair;
        auto& instance_ram_user = *instance.mutable_ram_user();
        if (ram_user.user_id() != instance_ram_user.user_id()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "ram user_id err";
            return -1;
        }
        if (instance_ram_user.ak() == ak && instance_ram_user.sk() == sk) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "ak sk eq original, please check it";
            return -1;
        }
        instance_ram_user.set_ak(std::move(cipher_ak_sk_pair.first));
        instance_ram_user.set_sk(std::move(cipher_ak_sk_pair.second));
        instance_ram_user.mutable_encryption_info()->CopyFrom(encryption_info);
    }

    // Update internal_bucket_user
    bool has_found_alter_obj_info = false;
    for (int i = 0; i < request->internal_bucket_user_size(); ++i) {
        const auto& alter_bucket_user = request->internal_bucket_user(i);
        auto missing = invalid_field_names({{!alter_bucket_user.has_user_id(), "user_id"},
                                            {!alter_bucket_user.has_ak(), "ak"},
                                            {!alter_bucket_user.has_sk(), "sk"}});
        if (!missing.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = fmt::format("internal_bucket_user[{}] is missing: {}", i, missing);
            return -1;
        }
        std::string user_id = alter_bucket_user.user_id();
        EncryptionInfoPB encryption_info;
        AkSkPair cipher_ak_sk_pair;
        if (encrypt_ak_sk_helper(alter_bucket_user.ak(), alter_bucket_user.sk(), &encryption_info,
                                 &cipher_ak_sk_pair, code, msg) != 0) {
            return -1;
        }
        const auto& [ak, sk] = cipher_ak_sk_pair;
        auto& obj_info =
                const_cast<std::decay_t<decltype(instance.obj_info())>&>(instance.obj_info());
        for (auto& it : obj_info) {
            if (!it.has_user_id()) {
                has_found_alter_obj_info = true;
                // For compatibility, obj_info without a user_id only allow
                // single internal_bucket_user to modify it.
                if (request->internal_bucket_user_size() != 1) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    msg = fmt::format(
                            "updating obj_info without user_id requires exactly one "
                            "internal_bucket_user, got {}",
                            request->internal_bucket_user_size());
                    return -1;
                }
                if (has_obj_credential(it) && (ak.empty() || sk.empty())) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    msg = "nonempty access key and secret key are required to replace native "
                          "credentials";
                    return -1;
                }
                if (it.ak() == ak && it.sk() == sk && !has_obj_credential(it)) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    msg = "ak sk eq original, please check it";
                    return -1;
                }
                it.set_mtime(time);
                it.set_user_id(user_id);
                it.set_ak(ak);
                it.set_sk(sk);
                it.clear_credential();
                it.mutable_encryption_info()->CopyFrom(encryption_info);
                continue;
            }
            if (it.user_id() == user_id) {
                has_found_alter_obj_info = true;
                if (has_obj_credential(it) && (ak.empty() || sk.empty())) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    msg = "nonempty access key and secret key are required to replace native "
                          "credentials";
                    return -1;
                }
                if (it.ak() == ak && it.sk() == sk && !has_obj_credential(it)) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    msg = "ak sk eq original, please check it";
                    return -1;
                }
                it.set_mtime(time);
                it.set_ak(ak);
                it.set_sk(sk);
                it.clear_credential();
                it.mutable_encryption_info()->CopyFrom(encryption_info);
            }
        }
    }

    if (!request->internal_bucket_user().empty() && !has_found_alter_obj_info) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "fail to find the alter obj info";
        return -1;
    }

    return 0;
}

void MetaServiceImpl::get_obj_store_info(google::protobuf::RpcController* controller,
                                         const GetObjStoreInfoRequest* request,
                                         GetObjStoreInfoResponse* response,
                                         ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(get_obj_store_info, get);
    TEST_SYNC_POINT_CALLBACK("obj-store-info_sk_response", &response);
    TEST_SYNC_POINT_RETURN_WITH_VOID("obj-store-info_sk_response_return");
    // Prepare data
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(get_obj_store_info)
    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }
    for (auto& obj_info : *instance.mutable_obj_info()) {
        if (auto ret = decrypt_and_update_ak_sk(obj_info, code, msg); ret != 0) {
            return;
        }
    }

    response->set_enable_storage_vault(instance.enable_storage_vault());

    // Iterate all the resources to return to the rpc caller
    if (!instance.resource_ids().empty()) {
        std::string storage_vault_start = storage_vault_key({instance.instance_id(), ""});
        std::string storage_vault_end = storage_vault_key({instance.instance_id(), "\xff"});
        std::unique_ptr<RangeGetIterator> it;
        while (it == nullptr /* may be not init */ || it->more()) {
            TxnErrorCode err = txn->get(storage_vault_start, storage_vault_end, &it);
            if (err != TxnErrorCode::TXN_OK) {
                code = cast_as<ErrCategory::READ>(err);
                msg = fmt::format("internal error, failed to get storage vault, err={}", err);
                LOG(WARNING) << msg;
                return;
            }

            while (it->has_next()) {
                auto [k, v] = it->next();
                auto* vault = response->add_storage_vault();
                if (!vault->ParseFromArray(v.data(), v.size())) {
                    code = MetaServiceCode::PROTOBUF_PARSE_ERR;
                    msg = fmt::format("malformed storage vault, unable to deserialize key={}",
                                      hex(k));
                    LOG(WARNING) << msg << " key=" << hex(k);
                    return;
                }
                if (!it->has_next()) {
                    storage_vault_start = k;
                }
            }
            storage_vault_start.push_back('\x00'); // Update to next smallest key for iteration
        }
    }
    for (auto& vault : *response->mutable_storage_vault()) {
        if (vault.has_obj_info()) {
            if (auto ret = decrypt_and_update_ak_sk(*vault.mutable_obj_info(), code, msg);
                ret != 0) {
                return;
            }
        }
    }

    response->mutable_obj_info()->CopyFrom(instance.obj_info());
    if (instance.has_default_storage_vault_id()) {
        response->set_default_storage_vault_id(instance.default_storage_vault_id());
        response->set_default_storage_vault_name(instance.default_storage_vault_name());
    }
}

// The next available vault id would be max(max(obj info id), max(vault id)) + 1.
static std::string next_available_vault_id(const InstanceInfoPB& instance) {
    int vault_id = 0;
    auto max = [](int prev, const auto& last) {
        int last_id = 0;
        std::string_view value = "0";
        if constexpr (std::is_same_v<std::decay_t<decltype(last)>, ObjectStoreInfoPB>) {
            value = last.id();
        } else if constexpr (std::is_same_v<std::decay_t<decltype(last)>, std::string>) {
            value = last;
        }
        if (auto [_, ec] = std::from_chars(value.data(), value.data() + value.size(), last_id);
            ec != std::errc {}) [[unlikely]] {
            LOG_WARNING("Invalid resource id format: {}", value);
            last_id = 0;
            DCHECK(false);
        }
        return std::max(prev, last_id);
    };
    auto prev = std::accumulate(
            instance.resource_ids().begin(), instance.resource_ids().end(),
            std::accumulate(instance.obj_info().begin(), instance.obj_info().end(), vault_id, max),
            max);
    return std::to_string(prev + 1);
}

namespace detail {

// Validate and normalize hdfs prefix. Return true if prefix is valid.
bool normalize_hdfs_prefix(std::string& prefix) {
    if (prefix.empty()) {
        return true;
    }

    if (prefix.find("://") != std::string::npos) {
        // Should not contain scheme
        return false;
    }

    trim(prefix);
    return true;
}

// Validate and normalize hdfs fs_name. Return true if fs_name is valid.
bool normalize_hdfs_fs_name(std::string& fs_name) {
    if (fs_name.empty()) {
        return false;
    }

    // Should check scheme existence?
    trim(fs_name);
    return !fs_name.empty();
}

} // namespace detail

// Validate the object key layout of a storage vault, see `StorageResource` in BE.
// Absent path format means version 0.
static bool validate_path_format(const StorageVaultPB& vault, MetaServiceCode& code,
                                 std::string& msg) {
    if (!vault.has_path_format()) {
        return true;
    }
    const auto& path_format = vault.path_format();
    if (path_format.path_version() != 0 && path_format.path_version() != 1) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("vault_name={} invalid path_version={}, only 0 and 1 are supported",
                          vault.name(), path_format.path_version());
        return false;
    }
    if (path_format.path_version() == 1 && path_format.shard_num() <= 0) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format(
                "vault_name={} invalid shard_num={}, it must be positive when "
                "path_version is 1",
                vault.name(), path_format.shard_num());
        return false;
    }
    return true;
}

// The object key layout version a stored vault is written with. Object vaults created before
// `obj_path_format_effective` existed were written with version 0 whatever `path_format` said.
static int64_t effective_path_version(const StorageVaultPB& vault) {
    if (vault.has_obj_info() && !vault.obj_path_format_effective()) {
        return 0;
    }
    return vault.path_format().path_version();
}

// An S3 root (bucket and prefix) must hold a single path_version: v0 tablet 10005 and v1 shard
// 10005 are both data/10005/, and recycling the tablet would delete the other vault's objects.
// The endpoint is not compared, one bucket has several endpoint names (e.g. http/https).
static bool check_s3_root_path_version(Transaction* txn, const InstanceInfoPB& instance,
                                       const std::string& bucket, std::string prefix,
                                       int64_t path_version, MetaServiceCode& code,
                                       std::string& msg) {
    // Prefixes are stored trimmed, e.g. "/shared/" as "shared"
    trim(prefix);
    auto same_root = [&](const ObjectStoreInfoPB& obj) {
        std::string obj_prefix = obj.prefix();
        trim(obj_prefix);
        return obj.bucket() == bucket && obj_prefix == prefix;
    };
    auto reject = [&](std::string_view name, int64_t existing_path_version) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format(
                "storage {} already uses bucket={} prefix={} with path_version={}, a vault with "
                "path_version={} must use a different bucket or prefix",
                name, bucket, prefix, existing_path_version, path_version);
        return false;
    };
    // Legacy obj infos have no path format, they use path_version 0
    for (const auto& obj : instance.obj_info()) {
        if (same_root(obj) && path_version != 0) {
            return reject(fmt::format("obj_info id={}", obj.id()), 0);
        }
    }
    std::string start = storage_vault_key({instance.instance_id(), ""});
    std::string end = storage_vault_key({instance.instance_id(), "\xff"});
    std::unique_ptr<RangeGetIterator> it;
    while (it == nullptr /* may be not init */ || it->more()) {
        TxnErrorCode err = txn->get(start, end, &it);
        if (err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::READ>(err);
            msg = fmt::format("failed to get storage vault, err={}", err);
            return false;
        }
        while (it->has_next()) {
            auto [k, v] = it->next();
            StorageVaultPB vault;
            if (!vault.ParseFromArray(v.data(), v.size())) {
                code = MetaServiceCode::PROTOBUF_PARSE_ERR;
                msg = fmt::format("malformed storage vault, key={}", hex(k));
                return false;
            }
            if (vault.has_obj_info() && same_root(vault.obj_info()) &&
                effective_path_version(vault) != path_version) {
                return reject(fmt::format("vault {}", vault.name()), effective_path_version(vault));
            }
            if (!it->has_next()) {
                start = k;
            }
        }
        start.push_back('\x00'); // Update to next smallest key for iteration
    }
    return true;
}

static int add_hdfs_storage_vault(InstanceInfoPB& instance, Transaction* txn,
                                  StorageVaultPB& hdfs_param, MetaServiceCode& code,
                                  std::string& msg) {
#ifndef ENABLE_HDFS_STORAGE_VAULT
    code = MetaServiceCode::INVALID_ARGUMENT;
    msg = fmt::format(
            "HDFS is disabled (via the ENABLE_HDFS_STORAGE_VAULT build option), "
            "but HDFS storage vaults were detected: {}",
            hdfs_param.name());
    LOG(ERROR) << "HDFS is disabled (via the ENABLE_HDFS_STORAGE_VAULT build option), "
               << "but HDFS storage vaults were detected: " << hdfs_param.name();
    return -1;
#endif

    if (!hdfs_param.has_hdfs_info()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("vault_name={} passed invalid argument", hdfs_param.name());
        return -1;
    }

    using namespace detail;
    // Check and normalize hdfs conf
    auto* prefix = hdfs_param.mutable_hdfs_info()->mutable_prefix();
    if (!normalize_hdfs_prefix(*prefix)) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("invalid prefix: {}", *prefix);
        return -1;
    }
    if (config::enable_distinguish_hdfs_path) {
        auto uuid_suffix = butil::GenerateGUID();
        if (uuid_suffix.empty()) [[unlikely]] {
            code = MetaServiceCode::UNDEFINED_ERR;
            msg = fmt::format("failed to generate one suffix for hdfs prefix: {}", *prefix);
            return -1;
        }
        *prefix = fmt::format("{}_{}", *prefix, uuid_suffix);
    }

    auto* fs_name = hdfs_param.mutable_hdfs_info()->mutable_build_conf()->mutable_fs_name();
    if (!normalize_hdfs_fs_name(*fs_name)) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("invalid fs_name: {}", *fs_name);
        return -1;
    }

    std::string key;
    std::string vault_id = next_available_vault_id(instance);
    storage_vault_key({instance.instance_id(), vault_id}, &key);
    hdfs_param.set_id(vault_id);
    std::string val = hdfs_param.SerializeAsString();
    txn->put(key, val);
    LOG_INFO("try to put storage vault_id={}, vault_name={}, vault_key={}", vault_id,
             hdfs_param.name(), hex(key));
    instance.mutable_resource_ids()->Add(std::move(vault_id));
    *instance.mutable_storage_vault_names()->Add() = hdfs_param.name();
    return 0;
}

static bool has_non_empty_role_arn(const ObjectStoreInfoPB& obj) {
    return obj.has_role_arn() && !obj.role_arn().empty();
}

static bool use_credential_provider(const ObjectStoreInfoPB& obj) {
    return obj.has_cred_provider_type() || has_non_empty_role_arn(obj) || has_obj_credential(obj);
}

static void create_object_info_with_encrypt(const InstanceInfoPB& instance, ObjectStoreInfoPB* obj,
                                            bool sse_enabled, MetaServiceCode& code,
                                            std::string& msg) {
    std::string plain_ak = obj->has_ak() ? obj->ak() : "";
    std::string plain_sk = obj->has_sk() ? obj->sk() : "";
    std::string bucket = obj->has_bucket() ? obj->bucket() : "";
    std::string prefix = obj->has_prefix() ? obj->prefix() : "";
    // format prefix, such as `/aa/bb/`, `aa/bb//`, `//aa/bb`, `  /aa/bb` -> `aa/bb`
    trim(prefix);
    std::string endpoint = obj->has_endpoint() ? obj->endpoint() : "";
    std::string external_endpoint = obj->has_external_endpoint() ? obj->external_endpoint() : "";
    std::string region = obj->has_region() ? obj->region() : "";

    if (has_obj_credential(*obj)) {
        if (auto error = validate_and_normalize_obj_credential(obj); error.has_value()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = *error;
            return;
        }
    } else if (obj->has_role_arn()) {
        auto invalid = invalid_field_names(
                {{obj->role_arn().empty(), "role_arn"},
                 {!obj->has_provider() || obj->provider() != ObjectStoreInfoPB::S3,
                  "provider (must be S3)"},
                 {bucket.empty(), "bucket"},
                 {endpoint.empty(), "endpoint"},
                 {region.empty(), "region"}});
        if (!invalid.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "invalid object storage fields: " + invalid;
            return;
        }
        if (!obj->has_cred_provider_type()) {
            obj->set_cred_provider_type(CredProviderTypePB::INSTANCE_PROFILE);
        }
    } else {
        // ATTN: prefix may be empty
        auto invalid = invalid_field_names({{plain_ak.empty(), "ak"},
                                            {plain_sk.empty(), "sk"},
                                            {bucket.empty(), "bucket"},
                                            {endpoint.empty(), "endpoint"},
                                            {region.empty(), "region"},
                                            {!obj->has_provider(), "provider"},
                                            {external_endpoint.empty(), "external_endpoint"}});
        if (!invalid.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "missing or empty object storage fields: " + invalid;
            return;
        }

        EncryptionInfoPB encryption_info;
        AkSkPair cipher_ak_sk_pair;
        auto ret = encrypt_ak_sk_helper(plain_ak, plain_sk, &encryption_info, &cipher_ak_sk_pair,
                                        code, msg);
        TEST_SYNC_POINT_CALLBACK("create_object_info_with_encrypt", &ret, &code, &msg);
        if (ret != 0) {
            return;
        }
        obj->set_ak(std::move(cipher_ak_sk_pair.first));
        obj->set_sk(std::move(cipher_ak_sk_pair.second));
        obj->mutable_encryption_info()->CopyFrom(encryption_info);
    }

    obj->set_bucket(bucket);
    obj->set_prefix(prefix);
    obj->set_endpoint(endpoint);
    obj->set_external_endpoint(external_endpoint);
    obj->set_region(region);
    obj->set_id(next_available_vault_id(instance));
    auto now_time = std::chrono::system_clock::now();
    uint64_t time =
            std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch()).count();
    obj->set_ctime(time);
    obj->set_mtime(time);
    obj->set_sse_enabled(sse_enabled);
}

static int add_vault_into_instance(InstanceInfoPB& instance, Transaction* txn,
                                   StorageVaultPB& vault_param, MetaServiceCode& code,
                                   std::string& msg) {
    if (std::find_if(instance.storage_vault_names().begin(), instance.storage_vault_names().end(),
                     [&vault_param](const auto& name) { return name == vault_param.name(); }) !=
        instance.storage_vault_names().end()) {
        code = MetaServiceCode::ALREADY_EXISTED;
        msg = fmt::format("vault_name={} already created", vault_param.name());
        return -1;
    }

    if (!validate_path_format(vault_param, code, msg)) {
        return -1;
    }

    if (vault_param.has_hdfs_info()) {
        return add_hdfs_storage_vault(instance, txn, vault_param, code, msg);
    }

    // The built-in vault (create_instance, ADD_BUILT_IN_VAULT) is also an S3 root
    const auto& obj = vault_param.obj_info();
    if (!check_s3_root_path_version(txn, instance, obj.bucket(), obj.prefix(),
                                    vault_param.path_format().path_version(), code, msg)) {
        return -1;
    }

    create_object_info_with_encrypt(instance, vault_param.mutable_obj_info(), true, code, msg);
    if (code != MetaServiceCode::OK) {
        return -1;
    }

    vault_param.mutable_obj_info()->CopyFrom(vault_param.obj_info());
    vault_param.set_id(vault_param.obj_info().id());
    vault_param.set_obj_path_format_effective(true);
    auto vault_key = storage_vault_key({instance.instance_id(), vault_param.obj_info().id()});
    *instance.mutable_resource_ids()->Add() = vault_param.id();
    *instance.mutable_storage_vault_names()->Add() = vault_param.name();
    LOG_INFO("try to put storage vault_id={}, vault_name={}, vault_key={}", vault_param.id(),
             vault_param.name(), hex(vault_key));
    txn->put(vault_key, vault_param.SerializeAsString());
    return 0;
}

static int remove_hdfs_storage_vault(InstanceInfoPB& instance, Transaction* txn,
                                     const StorageVaultPB& hdfs_info, MetaServiceCode& code,
                                     std::string& msg) {
    std::string_view vault_name = hdfs_info.name();
    auto name_iter = std::find_if(instance.storage_vault_names().begin(),
                                  instance.storage_vault_names().end(),
                                  [&](const auto& name) { return vault_name == name; });
    if (name_iter == instance.storage_vault_names().end()) {
        code = MetaServiceCode::STORAGE_VAULT_NOT_FOUND;
        msg = fmt::format("vault_name={} not found", vault_name);
        return -1;
    }
    auto vault_idx = name_iter - instance.storage_vault_names().begin();
    auto vault_id_iter = instance.resource_ids().begin() + vault_idx;
    std::string_view vault_id = *vault_id_iter;
    std::string vault_key = storage_vault_key({instance.instance_id(), vault_id});

    txn->remove(vault_key);
    instance.mutable_storage_vault_names()->DeleteSubrange(vault_idx, 1);
    instance.mutable_resource_ids()->DeleteSubrange(vault_idx, 1);
    LOG(INFO) << "remove storage_vault_key=" << hex(vault_key);

    return 0;
}

// Log vault message and origin default storage vault message for potential tracing
static void set_default_vault_log_helper(const InstanceInfoPB& instance,
                                         std::string_view vault_name, std::string_view vault_id) {
    auto vault_msg = fmt::format("instance {} tries to set default vault as {}, id {}",
                                 instance.instance_id(), vault_id, vault_name);
    if (instance.has_default_storage_vault_id()) {
        vault_msg = fmt::format("{}, origin default vault name {}, vault id {}", vault_msg,
                                instance.default_storage_vault_name(),
                                instance.default_storage_vault_id());
    }
    LOG(INFO) << vault_msg;
}

static bool vault_exist(const InstanceInfoPB& instance, const std::string& new_vault_name) {
    for (auto& name : instance.storage_vault_names()) {
        if (new_vault_name == name) {
            return true;
        }
    }
    return false;
}

static int alter_hdfs_storage_vault_by_id(InstanceInfoPB& instance,
                                          std::unique_ptr<Transaction>& txn,
                                          std::string_view target_vault_id,
                                          const StorageVaultPB& vault, MetaServiceCode& code,
                                          std::string& msg, AlterObjStoreInfoResponse* response) {
    if (!vault.has_hdfs_info()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "There is no hdfs vault provided";
        msg = ss.str();
        return -1;
    }
    const auto& hdfs_info = vault.hdfs_info();
    if (hdfs_info.has_prefix() || !hdfs_info.has_build_conf() ||
        hdfs_info.build_conf().has_fs_name()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "You can not alter prefix or fs name because it might lose previoud written data";
        msg = ss.str();
        return -1;
    }
    const auto& name = vault.name();
    int pos = find_storage_vault_position_by_id(instance, target_vault_id);
    if (pos < 0) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "invalid storage vault id, not found, id =" << target_vault_id;
        msg = ss.str();
        return -1;
    }
    auto* storage_vault_names = instance.mutable_storage_vault_names();
    auto* name_ptr = storage_vault_names->Mutable(pos);
    DCHECK(name_ptr != nullptr);
    const std::string old_name = *name_ptr;
    if (old_name != name) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("storage vault id={} name mismatch, expected={}, actual={}",
                          target_vault_id, name, old_name);
        return -1;
    }
    std::string vault_id = instance.resource_ids().Get(pos);
    auto vault_key = storage_vault_key({instance.instance_id(), vault_id});
    std::string val;

    auto err = txn->get(vault_key, &val);
    LOG(INFO) << "get vault_key=" << hex(vault_key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        std::stringstream ss;
        ss << "failed to get storage vault, vault_id=" << vault_id << ", vault_name="
           << "" << name << " err=" << err;
        msg = ss.str();
        return -1;
    }
    StorageVaultPB new_vault;
    new_vault.ParseFromString(val);

    if (!new_vault.has_hdfs_info()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << name << " is not hdfs storage vault";
        msg = ss.str();
        return -1;
    }

    auto origin_vault_info = new_vault.DebugString();
    if (vault.has_alter_name()) {
        if (!is_valid_storage_vault_name(vault.alter_name())) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            std::stringstream ss;
            ss << "invalid storage vault name =" << vault.alter_name() << " the name must satisfy "
               << pattern_str;
            msg = ss.str();
            return -1;
        }

        if (vault_exist(instance, vault.alter_name())) {
            code = MetaServiceCode::ALREADY_EXISTED;
            msg = fmt::format("vault_name={} already existed", vault.alter_name());
            return -1;
        }

        new_vault.set_name(vault.alter_name());
        *name_ptr = vault.alter_name();
        if (instance.default_storage_vault_id() == vault_id) {
            instance.set_default_storage_vault_name(vault.alter_name());
        }
    }
    auto* alter_hdfs_info = new_vault.mutable_hdfs_info();
    if (hdfs_info.build_conf().has_hdfs_kerberos_keytab()) {
        alter_hdfs_info->mutable_build_conf()->set_hdfs_kerberos_keytab(
                hdfs_info.build_conf().hdfs_kerberos_keytab());
    }
    if (hdfs_info.build_conf().has_hdfs_kerberos_principal()) {
        alter_hdfs_info->mutable_build_conf()->set_hdfs_kerberos_principal(
                hdfs_info.build_conf().hdfs_kerberos_principal());
    }
    if (hdfs_info.build_conf().has_user()) {
        alter_hdfs_info->mutable_build_conf()->set_user(hdfs_info.build_conf().user());
    }
    if (0 != hdfs_info.build_conf().hdfs_confs_size()) {
        alter_hdfs_info->mutable_build_conf()->mutable_hdfs_confs()->Add(
                hdfs_info.build_conf().hdfs_confs().begin(),
                hdfs_info.build_conf().hdfs_confs().end());
    }
    auto new_vault_info = new_vault.DebugString();

    val = new_vault.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return -1;
    }

    txn->put(vault_key, val);
    LOG(INFO) << "put vault_id=" << vault_id << ", vault_key=" << hex(vault_key)
              << ", origin vault=" << origin_vault_info << ", new_vault=" << new_vault_info;

    DCHECK_EQ(new_vault.id(), vault_id);
    response->set_storage_vault_id(new_vault.id());
    return 0;
}

static int alter_hdfs_storage_vault(InstanceInfoPB& instance, std::unique_ptr<Transaction>& txn,
                                    const StorageVaultPB& vault, MetaServiceCode& code,
                                    std::string& msg, AlterObjStoreInfoResponse* response) {
    std::string vault_id;
    if (find_storage_vault_id_by_name(instance, vault.name(), &vault_id) != 0) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "invalid storage vault name, not found, name =" << vault.name();
        msg = ss.str();
        return -1;
    }
    return alter_hdfs_storage_vault_by_id(instance, txn, vault_id, vault, code, msg, response);
}

static int alter_s3_storage_vault_by_id(InstanceInfoPB& instance, std::unique_ptr<Transaction>& txn,
                                        std::string_view target_vault_id,
                                        const StorageVaultPB& vault, MetaServiceCode& code,
                                        std::string& msg, AlterObjStoreInfoResponse* response) {
    if (!vault.has_obj_info()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "There is no s3 vault provided";
        msg = ss.str();
        return -1;
    }
    const auto& obj_info = vault.obj_info();
    if (obj_info.has_bucket() || obj_info.has_endpoint() || obj_info.has_prefix() ||
        obj_info.has_provider()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "Bucket, endpoint, prefix and provider can not be altered";
        msg = ss.str();
        return -1;
    }

    const auto& name = vault.name();
    int pos = find_storage_vault_position_by_id(instance, target_vault_id);
    if (pos < 0) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "invalid storage vault id, not found, id =" << target_vault_id;
        msg = ss.str();
        return -1;
    }
    // Apply all mutations to a candidate. The caller can safely abandon the
    // transaction on any validation/serialization error without leaking a
    // partial rename into the InstanceInfoPB it later persists.
    InstanceInfoPB candidate_instance = instance;
    auto* storage_vault_names = candidate_instance.mutable_storage_vault_names();
    auto* name_ptr = storage_vault_names->Mutable(pos);
    DCHECK(name_ptr != nullptr);
    const std::string old_name = *name_ptr;
    if (old_name != name) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("storage vault id={} name mismatch, expected={}, actual={}",
                          target_vault_id, name, old_name);
        return -1;
    }
    std::string vault_id = candidate_instance.resource_ids().Get(pos);
    auto vault_key = storage_vault_key({candidate_instance.instance_id(), vault_id});
    std::string val;

    auto err = txn->get(vault_key, &val);
    LOG(INFO) << "get vault_key=" << hex(vault_key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        std::stringstream ss;
        ss << "failed to get storage vault, vault_id=" << vault_id << ", vault_name="
           << "" << name << " err=" << err;
        msg = ss.str();
        return -1;
    }
    StorageVaultPB new_vault;
    new_vault.ParseFromString(val);
    if (!new_vault.has_obj_info()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << name << " is not s3 storage vault";
        msg = ss.str();
        return -1;
    }

    auto origin_vault_info = new_vault.DebugString();

    if (vault.has_alter_name()) {
        if (!is_valid_storage_vault_name(vault.alter_name())) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            std::stringstream ss;
            ss << "invalid storage vault name =" << vault.alter_name() << " the name must satisfy "
               << pattern_str;
            msg = ss.str();
            return -1;
        }

        if (vault_exist(candidate_instance, vault.alter_name())) {
            code = MetaServiceCode::ALREADY_EXISTED;
            msg = fmt::format("vault_name={} already existed", vault.alter_name());
            return -1;
        }

        new_vault.set_name(vault.alter_name());
        *name_ptr = vault.alter_name();
        if (candidate_instance.default_storage_vault_id() == vault_id) {
            candidate_instance.set_default_storage_vault_name(vault.alter_name());
        }
    }

    if ((obj_info.has_role_arn() || obj_info.has_cred_provider_type() ||
         has_obj_credential(obj_info)) &&
        (obj_info.has_ak() || obj_info.has_sk())) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "invalid argument, access keys cannot be combined with role or credentials";
        LOG(WARNING) << msg;
        return -1;
    }

    if (obj_info.has_ak() ^ obj_info.has_sk()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "Accesskey and secretkey must be alter together";
        msg = ss.str();
        return -1;
    }

    if (obj_info.has_ak()) {
        if (has_obj_credential(new_vault.obj_info()) &&
            (obj_info.ak().empty() || obj_info.sk().empty())) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "Replacing native credentials requires nonempty accesskey and secretkey";
            return -1;
        }
        EncryptionInfoPB encryption_info = new_vault.obj_info().encryption_info();
        AkSkPair new_ak_sk_pair {new_vault.obj_info().ak(), new_vault.obj_info().sk()};

        // ak and sk must be altered together, there is check before.
        auto ret = encrypt_ak_sk_helper(obj_info.ak(), obj_info.sk(), &encryption_info,
                                        &new_ak_sk_pair, code, msg);
        if (ret != 0) {
            msg = "failed to encrypt";
            code = MetaServiceCode::ERR_ENCRYPT;
            LOG(WARNING) << msg;
            return -1;
        }
        new_vault.mutable_obj_info()->clear_role_arn();
        new_vault.mutable_obj_info()->clear_external_id();
        new_vault.mutable_obj_info()->clear_cred_provider_type();
        new_vault.mutable_obj_info()->clear_credential();

        new_vault.mutable_obj_info()->set_ak(new_ak_sk_pair.first);
        new_vault.mutable_obj_info()->set_sk(new_ak_sk_pair.second);
        new_vault.mutable_obj_info()->mutable_encryption_info()->CopyFrom(encryption_info);
    }

    if (obj_info.has_role_arn() || obj_info.has_cred_provider_type()) {
        // Only selecting AWS authentication replaces other credentials. Clearing
        // an unused role must preserve static keys and native GCP credentials.
        if (!obj_info.role_arn().empty() || obj_info.has_cred_provider_type()) {
            new_vault.mutable_obj_info()->clear_ak();
            new_vault.mutable_obj_info()->clear_sk();
            new_vault.mutable_obj_info()->clear_encryption_info();
            new_vault.mutable_obj_info()->clear_credential();
        }

        if (obj_info.has_role_arn()) {
            if (obj_info.role_arn().empty()) {
                new_vault.mutable_obj_info()->clear_role_arn();
                // An external ID has no meaning without a role. Clearing the role
                // explicitly clears its dependent value as well.
                new_vault.mutable_obj_info()->clear_external_id();
            } else {
                new_vault.mutable_obj_info()->set_role_arn(obj_info.role_arn());
                if (!new_vault.obj_info().has_cred_provider_type() &&
                    !obj_info.has_cred_provider_type()) {
                    new_vault.mutable_obj_info()->set_cred_provider_type(
                            CredProviderTypePB::INSTANCE_PROFILE);
                }
            }
        }
        if (obj_info.has_cred_provider_type()) {
            new_vault.mutable_obj_info()->set_cred_provider_type(obj_info.cred_provider_type());
        }
    }

    // external_id is an independent ALTER field. It may be changed without
    // requiring FE to resend role_arn and cred_provider_type.
    if (obj_info.has_external_id()) {
        if (obj_info.external_id().empty()) {
            new_vault.mutable_obj_info()->clear_external_id();
        } else {
            new_vault.mutable_obj_info()->set_external_id(obj_info.external_id());
        }
    }

    if (has_obj_credential(obj_info)) {
        if (auto error = apply_obj_credential(obj_info, new_vault.mutable_obj_info());
            error.has_value()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = *error;
            return -1;
        }
    }

    if (obj_info.has_use_path_style()) {
        new_vault.mutable_obj_info()->set_use_path_style(obj_info.use_path_style());
    }

    if (auto error = validate_obj_authentication(new_vault.obj_info()); error.has_value()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = *error;
        return -1;
    }

    auto now_time = std::chrono::system_clock::now();
    uint64_t time =
            std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch()).count();
    new_vault.mutable_obj_info()->set_mtime(time);

    auto new_vault_info = new_vault.DebugString();
    val = new_vault.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return -1;
    }

    txn->put(vault_key, val);
    instance.Swap(&candidate_instance);
    LOG(INFO) << "put vault_id=" << vault_id << ", vault_key=" << hex(vault_key)
              << ", origin vault=" << encryt_sk(hide_ak(origin_vault_info))
              << ", new vault=" << encryt_sk(hide_ak(new_vault_info));

    DCHECK_EQ(new_vault.id(), vault_id);
    response->set_storage_vault_id(new_vault.id());
    return 0;
}

static int alter_s3_storage_vault(InstanceInfoPB& instance, std::unique_ptr<Transaction>& txn,
                                  const StorageVaultPB& vault, MetaServiceCode& code,
                                  std::string& msg, AlterObjStoreInfoResponse* response) {
    std::string vault_id;
    if (find_storage_vault_id_by_name(instance, vault.name(), &vault_id) != 0) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        std::stringstream ss;
        ss << "invalid storage vault name, not found, name =" << vault.name();
        msg = ss.str();
        return -1;
    }
    return alter_s3_storage_vault_by_id(instance, txn, vault_id, vault, code, msg, response);
}

struct ObjectStorageDesc {
    std::string& ak;
    std::string& sk;
    std::string& bucket;
    std::string& prefix;
    std::string& endpoint;
    std::string& external_endpoint;
    std::string& region;
    bool& use_path_style;

    std::string& role_arn;
    std::string& external_id;
};

static int extract_object_storage_info(const AlterObjStoreInfoRequest* request,
                                       MetaServiceCode& code, std::string& msg,
                                       ObjectStorageDesc& obj_desc,
                                       EncryptionInfoPB& encryption_info,
                                       AkSkPair& cipher_ak_sk_pair) {
    if (!request->has_obj() && (!request->has_vault() || !request->vault().has_obj_info())) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "obj or vault.obj_info is required";
        return -1;
    }

    const auto& obj = request->has_obj() ? request->obj() : request->vault().obj_info();

    if (const auto size = obj.ByteSizeLong(); size > 1024) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("object storage configuration exceeds 1024 bytes, got {}", size);
        return -1;
    }

    auto& [ak, sk, bucket, prefix, endpoint, external_endpoint, region, use_path_style, role_arn,
           external_id] = obj_desc;

    bool native_obj_add =
            request->op() == AlterObjStoreInfoRequest::ADD_OBJ_INFO && has_obj_credential(obj);
    if (native_obj_add) {
        if (auto error = validate_obj_credential(obj); error.has_value()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = *error;
            return -1;
        }
    }
    bool use_credential_provider_for_add =
            (request->op() == AlterObjStoreInfoRequest::ADD_S3_VAULT &&
             use_credential_provider(obj)) ||
            native_obj_add;
    if (!obj.has_role_arn() && !use_credential_provider_for_add) {
        auto missing = invalid_field_names({{!obj.has_ak(), "ak"}, {!obj.has_sk(), "sk"}});
        if (!missing.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = fmt::format("{} is missing: {}", request->has_obj() ? "obj" : "vault.obj_info",
                              missing);
            LOG(INFO) << msg;
            return -1;
        }

        std::string plain_ak = obj.has_ak() ? obj.ak() : "";
        std::string plain_sk = obj.has_sk() ? obj.sk() : "";
        auto ret = encrypt_ak_sk_helper(plain_ak, plain_sk, &encryption_info, &cipher_ak_sk_pair,
                                        code, msg);
        if (ret != 0) {
            return -1;
        }

        ak = cipher_ak_sk_pair.first;
        sk = cipher_ak_sk_pair.second;
    } else {
        if (obj.has_ak() || obj.has_sk()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "invaild argument, both set ak/sk and role_arn is not allowed";
            return -1;
        }

        role_arn = obj.has_role_arn() ? obj.role_arn() : "";
        external_id = obj.has_external_id() ? obj.external_id() : "";
    }
    TEST_SYNC_POINT_CALLBACK("extract_object_storage_info:get_aksk_pair", &cipher_ak_sk_pair);
    bucket = obj.has_bucket() ? obj.bucket() : "";
    prefix = obj.has_prefix() ? obj.prefix() : "";
    endpoint = obj.has_endpoint() ? obj.endpoint() : "";
    external_endpoint = obj.has_external_endpoint() ? obj.external_endpoint() : "";
    region = obj.has_region() ? obj.region() : "";
    use_path_style = obj.use_path_style();
    return 0;
}

static ObjectStoreInfoPB object_info_pb_factory(ObjectStorageDesc& obj_desc,
                                                const ObjectStoreInfoPB& obj,
                                                InstanceInfoPB& instance,
                                                EncryptionInfoPB& encryption_info,
                                                AkSkPair& cipher_ak_sk_pair) {
    ObjectStoreInfoPB last_item;
    auto& [ak, sk, bucket, prefix, endpoint, external_endpoint, region, use_path_style, role_arn,
           external_id] = obj_desc;
    auto now_time = std::chrono::system_clock::now();
    uint64_t time =
            std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch()).count();
    last_item.set_ctime(time);
    last_item.set_mtime(time);
    last_item.set_id(next_available_vault_id(instance));
    if (obj.has_user_id()) {
        last_item.set_user_id(obj.user_id());
    }

    if (!use_credential_provider(obj)) {
        last_item.set_ak(std::move(cipher_ak_sk_pair.first));
        last_item.set_sk(std::move(cipher_ak_sk_pair.second));
        last_item.mutable_encryption_info()->CopyFrom(encryption_info);
    } else {
        if (has_non_empty_role_arn(obj)) {
            last_item.set_role_arn(role_arn);
            last_item.set_external_id(external_id);
        }
        if (obj.has_cred_provider_type() || has_non_empty_role_arn(obj)) {
            last_item.set_cred_provider_type(get_cred_provider_type(obj));
        }
        copy_obj_credential(obj, &last_item);
    }
    last_item.set_bucket(bucket);
    // format prefix, such as `/aa/bb/`, `aa/bb//`, `//aa/bb`, `  /aa/bb` -> `aa/bb`
    trim(prefix);
    last_item.set_prefix(prefix);
    last_item.set_endpoint(endpoint);
    last_item.set_external_endpoint(external_endpoint);
    last_item.set_region(region);
    last_item.set_provider(obj.provider());
    last_item.set_sse_enabled(instance.sse_enabled());
    last_item.set_use_path_style(use_path_style);

    return last_item;
}

void MetaServiceImpl::alter_storage_vault(google::protobuf::RpcController* controller,
                                          const AlterObjStoreInfoRequest* request,
                                          AlterObjStoreInfoResponse* response,
                                          ::google::protobuf::Closure* done) {
    std::string ak, sk, bucket, prefix, endpoint, external_endpoint, region, role_arn, external_id;
    bool use_path_style;
    EncryptionInfoPB encryption_info;
    AkSkPair cipher_ak_sk_pair;
    RPC_PREPROCESS(alter_storage_vault, get, put, del);
    switch (request->op()) {
    case AlterObjStoreInfoRequest::ADD_S3_VAULT:
    case AlterObjStoreInfoRequest::DROP_S3_VAULT: {
        auto tmp_desc = ObjectStorageDesc {ak,       sk,
                                           bucket,   prefix,
                                           endpoint, external_endpoint,
                                           region,   use_path_style,
                                           role_arn, external_id};
        if (0 != extract_object_storage_info(request, code, msg, tmp_desc, encryption_info,
                                             cipher_ak_sk_pair)) {
            return;
        }
    } break;
    case AlterObjStoreInfoRequest::ADD_BUILT_IN_VAULT: {
        // It should at least has one hdfs info or obj info inside storage vault
        if ((!request->has_vault())) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "storage vault is required";
            return;
        }
        break;
    }
    case AlterObjStoreInfoRequest::ADD_HDFS_INFO:
    case AlterObjStoreInfoRequest::DROP_HDFS_INFO:
    case AlterObjStoreInfoRequest::SET_DEFAULT_VAULT: {
        if (!request->has_vault()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "vault is required";
            return;
        }
        if (!request->vault().has_name()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "vault.name is required";
            return;
        }
        break;
    }
    case AlterObjStoreInfoRequest::ALTER_S3_VAULT:
        break;
    case AlterObjStoreInfoRequest::ALTER_HDFS_VAULT:
        break;
    case AlterObjStoreInfoRequest::UNSET_DEFAULT_VAULT:
        break;
    case AlterObjStoreInfoRequest::UNKNOWN: {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "unknown alter operation";
        return;
    } break;
    default:
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("unknown alter operation, op={}", static_cast<int>(request->op()));
        LOG(WARNING) << msg;
        return;
    }

    // TODO(dx): check s3 info right

    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(alter_obj_store_info)
    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    if (instance.status() == InstanceInfoPB::DELETED) {
        code = MetaServiceCode::CLUSTER_NOT_FOUND;
        msg = "instance status has been set delete, plz check it";
        return;
    }

    bool supports_cascade = request->op() == AlterObjStoreInfoRequest::ALTER_S3_VAULT ||
                            request->op() == AlterObjStoreInfoRequest::ALTER_HDFS_VAULT;
    std::string root_vault_id;
    if (supports_cascade &&
        find_storage_vault_id_by_name(instance, request->vault().name(), &root_vault_id) != 0) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("invalid storage vault name, not found, name ={}",
                          request->vault().name());
        return;
    }

    switch (request->op()) {
    case AlterObjStoreInfoRequest::ADD_S3_VAULT: {
        if (!instance.enable_storage_vault()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "Storage vault doesn't support storage vault";
            return;
        }
        auto& obj = request->has_obj() ? request->obj() : request->vault().obj_info();
        if (!obj.has_provider()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "object storage provider is required";
            return;
        }
        if (!validate_path_format(request->vault(), code, msg)) {
            return;
        }
        if (instance.obj_info().size() >= 10) {
            code = MetaServiceCode::UNDEFINED_ERR;
            msg = "this instance history has greater than 10 objs, please new another instance";
            return;
        }
        // ATTN: prefix may be empty
        const bool requires_ak_sk = !use_credential_provider(obj);
        auto invalid = invalid_field_names({{requires_ak_sk && ak.empty(), "ak"},
                                            {requires_ak_sk && sk.empty(), "sk"},
                                            {bucket.empty(), "bucket"},
                                            {endpoint.empty(), "endpoint"},
                                            {region.empty(), "region"}});
        if (!invalid.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "missing or empty vault object storage fields: " + invalid;
            return;
        }

        if (use_credential_provider(obj)) {
            bool valid_aws = (obj.has_cred_provider_type() || has_non_empty_role_arn(obj)) &&
                             !has_obj_credential(obj) && obj.has_provider() &&
                             obj.provider() == ObjectStoreInfoPB::S3;
            bool valid_credential =
                    has_obj_credential(obj) && !validate_obj_credential(obj).has_value();
            if (!valid_aws && !valid_credential) {
                code = MetaServiceCode::INVALID_ARGUMENT;
                msg = "s3 conf info err with credentials_provider_type, please check it";
                return;
            }
        }

        auto& objs = instance.obj_info();
        for (auto& it : objs) {
            if (bucket == it.bucket() && prefix == it.prefix() && endpoint == it.endpoint() &&
                region == it.region() && ak == it.ak() && sk == it.sk() &&
                obj.provider() == it.provider() && external_endpoint == it.external_endpoint() &&
                obj.has_credential() == it.has_credential() &&
                google::protobuf::util::MessageDifferencer::Equivalent(obj.credential(),
                                                                       it.credential())) {
                // err, anything not changed
                code = MetaServiceCode::INVALID_ARGUMENT;
                msg = "original obj infos has a same conf, please check it";
                return;
            }
        }
        if (!check_s3_root_path_version(txn.get(), instance, bucket, prefix,
                                        request->vault().path_format().path_version(), code, msg)) {
            return;
        }
        // calc id
        auto tmp_tuple = ObjectStorageDesc {ak,       sk,
                                            bucket,   prefix,
                                            endpoint, external_endpoint,
                                            region,   use_path_style,
                                            role_arn, external_id};
        ObjectStoreInfoPB last_item = object_info_pb_factory(tmp_tuple, obj, instance,
                                                             encryption_info, cipher_ak_sk_pair);
        if (instance.storage_vault_names().end() !=
            std::find_if(instance.storage_vault_names().begin(),
                         instance.storage_vault_names().end(),
                         [&](const std::string& candidate_name) {
                             return candidate_name == request->vault().name();
                         })) {
            code = MetaServiceCode::ALREADY_EXISTED;
            msg = fmt::format("vault_name={} already created", request->vault().name());
            return;
        }
        StorageVaultPB vault;
        vault.set_id(last_item.id());
        vault.set_name(request->vault().name());
        *instance.mutable_resource_ids()->Add() = vault.id();
        *instance.mutable_storage_vault_names()->Add() = vault.name();
        vault.mutable_obj_info()->MergeFrom(last_item);
        if (request->vault().has_path_format()) {
            vault.mutable_path_format()->CopyFrom(request->vault().path_format());
        }
        vault.set_obj_path_format_effective(true);
        auto vault_key = storage_vault_key({instance.instance_id(), last_item.id()});
        txn->put(vault_key, vault.SerializeAsString());
        if (request->has_set_as_default_storage_vault() &&
            request->set_as_default_storage_vault()) {
            response->set_default_storage_vault_replaced(instance.has_default_storage_vault_id());
            set_default_vault_log_helper(instance, vault.name(), vault.id());
            instance.set_default_storage_vault_id(vault.id());
            instance.set_default_storage_vault_name(vault.name());
        }
        response->set_storage_vault_id(vault.id());
        LOG_INFO("try to put storage vault_id={}, vault_name={}, vault_key={}", vault.id(),
                 vault.name(), hex(vault_key));
    } break;
    case AlterObjStoreInfoRequest::ADD_HDFS_INFO: {
        if (auto ret = add_vault_into_instance(
                    instance, txn.get(), const_cast<StorageVaultPB&>(request->vault()), code, msg);
            ret != 0) {
            return;
        }
        if (request->has_set_as_default_storage_vault() &&
            request->set_as_default_storage_vault()) {
            response->set_default_storage_vault_replaced(instance.has_default_storage_vault_id());
            set_default_vault_log_helper(instance, *instance.storage_vault_names().rbegin(),
                                         *instance.resource_ids().rbegin());
            instance.set_default_storage_vault_id(*instance.resource_ids().rbegin());
            instance.set_default_storage_vault_name(*instance.storage_vault_names().rbegin());
        }
        response->set_storage_vault_id(request->vault().id());
        break;
    }
    case AlterObjStoreInfoRequest::ADD_BUILT_IN_VAULT: {
        // If the resource ids is empty then it would be the first vault
        if (!instance.resource_ids().empty()) {
            std::stringstream ss;
            code = MetaServiceCode::INVALID_ARGUMENT;
            ss << "Default vault can not be modified";
            msg = ss.str();
            return;
        }
        if (auto ret = add_vault_into_instance(
                    instance, txn.get(), const_cast<StorageVaultPB&>(request->vault()), code, msg);
            ret != 0) {
            return;
        }
        return;
    }
    case AlterObjStoreInfoRequest::DROP_HDFS_INFO: {
        if (auto ret = remove_hdfs_storage_vault(instance, txn.get(), request->vault(), code, msg);
            ret != 0) {
            return;
        }
        break;
    }
    case AlterObjStoreInfoRequest::SET_DEFAULT_VAULT: {
        const auto& name = request->vault().name();
        auto name_itr = std::find_if(instance.storage_vault_names().begin(),
                                     instance.storage_vault_names().end(),
                                     [&](const auto& vault_name) { return name == vault_name; });
        if (name_itr == instance.storage_vault_names().end()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            ss << "invalid storage vault name, name =" << name;
            msg = ss.str();
            return;
        }
        auto pos = name_itr - instance.storage_vault_names().begin();
        std::string vault_id = instance.resource_ids().begin()[pos];
        response->set_default_storage_vault_replaced(instance.has_default_storage_vault_id());
        set_default_vault_log_helper(instance, name, vault_id);
        instance.set_default_storage_vault_id(vault_id);
        instance.set_default_storage_vault_name(name);
        response->set_storage_vault_id(vault_id);
        break;
    }
    case AlterObjStoreInfoRequest::UNSET_DEFAULT_VAULT: {
        LOG_INFO("unset instance's default vault, instance id {}, previous default vault {}, id {}",
                 instance.instance_id(), instance.default_storage_vault_name(),
                 instance.default_storage_vault_id());
        instance.clear_default_storage_vault_id();
        instance.clear_default_storage_vault_name();
        break;
    }
    case AlterObjStoreInfoRequest::ALTER_S3_VAULT: {
        if (alter_s3_storage_vault(instance, txn, request->vault(), code, msg, response) != 0) {
            return;
        }
        break;
    }
    case AlterObjStoreInfoRequest::ALTER_HDFS_VAULT: {
        alter_hdfs_storage_vault(instance, txn, request->vault(), code, msg, response);
        break;
    }
    case AlterObjStoreInfoRequest::DROP_S3_VAULT:
        [[fallthrough]];
    default: {
        code = MetaServiceCode::INVALID_ARGUMENT;
        ss << "invalid request op, op=" << request->op();
        msg = ss.str();
        return;
    }
    }

    LOG(INFO) << "instance " << instance_id << " has " << instance.obj_info().size()
              << " s3 history entries";

    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return;
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_id=" << instance_id << " instance_key=" << hex(key);
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
        return;
    }

    async_notify_refresh_instance(txn_kv_, instance_id, true);

    if (!supports_cascade) {
        return;
    }

    if (!instance.has_snapshot_switch_status() ||
        instance.snapshot_switch_status() == SNAPSHOT_SWITCH_DISABLED) {
        LOG(INFO) << "snapshot disabled for instance_id=" << instance_id
                  << ", skip cascade updating derived instances after alter_storage_vault";
        return;
    }

    std::vector<std::string> cascade_instance_ids;
    if (find_cascade_instances(txn_kv_.get(), instance_id, &cascade_instance_ids) != 0) {
        LOG(WARNING) << "failed to find derived instances for storage vault cascade, instance_id="
                     << instance_id;
        return;
    }

    for (const auto& cascade_id : cascade_instance_ids) {
        std::unique_ptr<Transaction> cascade_txn;
        TxnErrorCode cascade_err = txn_kv_->create_txn(&cascade_txn);
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::CREATE>(cascade_err);
            msg = fmt::format(
                    "failed to create txn for derived storage vault update, instance_id={}, "
                    "err={}",
                    cascade_id, cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        std::string cascade_key;
        std::string cascade_val;
        instance_key({cascade_id}, &cascade_key);
        cascade_err = cascade_txn->get(cascade_key, &cascade_val);
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::READ>(cascade_err);
            msg = fmt::format(
                    "failed to get derived instance for storage vault update, instance_id={}, "
                    "err={}",
                    cascade_id, cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        InstanceInfoPB cascade_instance;
        if (!cascade_instance.ParseFromString(cascade_val)) {
            code = MetaServiceCode::PROTOBUF_PARSE_ERR;
            msg = fmt::format(
                    "failed to parse derived InstanceInfoPB for storage vault update, "
                    "instance_id={}",
                    cascade_id);
            LOG(WARNING) << msg;
            return;
        }

        MetaServiceCode cascade_code = MetaServiceCode::OK;
        std::string cascade_msg;
        AlterObjStoreInfoResponse cascade_response;
        int ret = -1;
        if (request->op() == AlterObjStoreInfoRequest::ALTER_S3_VAULT) {
            ret = alter_s3_storage_vault_by_id(cascade_instance, cascade_txn, root_vault_id,
                                               request->vault(), cascade_code, cascade_msg,
                                               &cascade_response);
        } else if (request->op() == AlterObjStoreInfoRequest::ALTER_HDFS_VAULT) {
            ret = alter_hdfs_storage_vault_by_id(cascade_instance, cascade_txn, root_vault_id,
                                                 request->vault(), cascade_code, cascade_msg,
                                                 &cascade_response);
        }
        if (ret != 0) {
            code = cascade_code;
            msg = fmt::format(
                    "failed to cascade storage vault update, instance_id={}, vault_id={}, msg={}",
                    cascade_id, root_vault_id, cascade_msg);
            LOG(WARNING) << msg << " code=" << static_cast<int>(code);
            return;
        }

        cascade_val = cascade_instance.SerializeAsString();
        if (cascade_val.empty()) {
            code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
            msg = fmt::format(
                    "failed to serialize derived instance after storage vault update, "
                    "instance_id={}",
                    cascade_id);
            LOG(WARNING) << msg;
            return;
        }

        cascade_txn->atomic_add(system_meta_service_instance_update_key(), 1);
        cascade_txn->put(cascade_key, cascade_val);
        cascade_err = cascade_txn->commit();
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::COMMIT>(cascade_err);
            msg = fmt::format(
                    "failed to commit derived storage vault update, instance_id={}, err={}",
                    cascade_id, cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        async_notify_refresh_instance(txn_kv_, cascade_id, true);
        LOG(INFO) << "cascade storage vault update finished, root_instance_id=" << instance_id
                  << " derived_instance_id=" << cascade_id << " vault_id=" << root_vault_id;
    }
}

void MetaServiceImpl::alter_obj_store_info(google::protobuf::RpcController* controller,
                                           const AlterObjStoreInfoRequest* request,
                                           AlterObjStoreInfoResponse* response,
                                           ::google::protobuf::Closure* done) {
    std::string ak, sk, bucket, prefix, endpoint, external_endpoint, region, role_arn, external_id;
    bool use_path_style;
    EncryptionInfoPB encryption_info;
    AkSkPair cipher_ak_sk_pair;
    RPC_PREPROCESS(alter_obj_store_info, get, put);
    switch (request->op()) {
    case AlterObjStoreInfoRequest::ADD_OBJ_INFO:
    case AlterObjStoreInfoRequest::LEGACY_UPDATE_AK_SK:
    case AlterObjStoreInfoRequest::ALTER_OBJ_INFO:
    case AlterObjStoreInfoRequest::UPDATE_AK_SK: {
        auto tmp_desc = ObjectStorageDesc {ak,       sk,
                                           bucket,   prefix,
                                           endpoint, external_endpoint,
                                           region,   use_path_style,
                                           role_arn, external_id};
        if (0 != extract_object_storage_info(request, code, msg, tmp_desc, encryption_info,
                                             cipher_ak_sk_pair)) {
            return;
        }
    } break;
    case AlterObjStoreInfoRequest::UNKNOWN: {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "unknown alter operation";
        return;
    } break;
    default:
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = fmt::format("unknown alter operation, op={}", static_cast<int>(request->op()));
        LOG(WARNING) << msg;
        return;
    }

    // TODO(dx): check s3 info right

    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(alter_obj_store_info)
    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    if (instance.status() == InstanceInfoPB::DELETED) {
        code = MetaServiceCode::CLUSTER_NOT_FOUND;
        msg = "instance status has been set delete, plz check it";
        return;
    }

    bool supports_cascade = request->op() == AlterObjStoreInfoRequest::ALTER_OBJ_INFO ||
                            request->op() == AlterObjStoreInfoRequest::LEGACY_UPDATE_AK_SK;
    std::string root_obj_id =
            request->has_obj() && request->obj().has_id() ? request->obj().id() : "0";

    switch (request->op()) {
    case AlterObjStoreInfoRequest::LEGACY_UPDATE_AK_SK:
    case AlterObjStoreInfoRequest::ALTER_OBJ_INFO: {
        int idx = std::stoi(root_obj_id);
        if (idx < 1 || idx > instance.obj_info().size()) {
            // err
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "id invalid, please check it";
            return;
        }
        int ret = alter_instance_obj_store_info_by_id(instance, root_obj_id, ak, sk, role_arn,
                                                      external_id, encryption_info, code, msg);
        if (ret != 0) {
            if (ret > 0) {
                return;
            }
            return;
        }
    } break;
    case AlterObjStoreInfoRequest::ADD_OBJ_INFO: {
        if (instance.enable_storage_vault()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "Storage vault doesn't support add obj info";
            return;
        }
        auto& obj = request->has_obj() ? request->obj() : request->vault().obj_info();
        if (!obj.has_provider()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "object storage provider is required";
            return;
        }
        if (instance.obj_info().size() >= 10) {
            code = MetaServiceCode::UNDEFINED_ERR;
            msg = "this instance history has greater than 10 objs, please new another instance";
            return;
        }
        const bool requires_ak_sk = role_arn.empty() && !has_obj_credential(obj);
        auto invalid = invalid_field_names({{requires_ak_sk && ak.empty(), "ak"},
                                            {requires_ak_sk && sk.empty(), "sk"},
                                            {bucket.empty(), "bucket"},
                                            {endpoint.empty(), "endpoint"},
                                            {region.empty(), "region"},
                                            {prefix.empty(), "prefix"}});
        if (!invalid.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "missing or empty object storage fields: " + invalid;
            return;
        }

        auto& objs = instance.obj_info();
        for (auto& it : objs) {
            if (bucket == it.bucket() && prefix == it.prefix() && endpoint == it.endpoint() &&
                region == it.region() && ak == it.ak() && sk == it.sk() &&
                obj.provider() == it.provider() && external_endpoint == it.external_endpoint() &&
                obj.has_credential() == it.has_credential() &&
                google::protobuf::util::MessageDifferencer::Equivalent(obj.credential(),
                                                                       it.credential())) {
                // err, anything not changed
                code = MetaServiceCode::INVALID_ARGUMENT;
                msg = "original obj infos has a same conf, please check it";
                return;
            }
        }
        // calc id
        auto tmp_tuple = ObjectStorageDesc {ak,       sk,
                                            bucket,   prefix,
                                            endpoint, external_endpoint,
                                            region,   use_path_style,
                                            role_arn, external_id};
        ObjectStoreInfoPB last_item = object_info_pb_factory(tmp_tuple, obj, instance,
                                                             encryption_info, cipher_ak_sk_pair);
        instance.add_obj_info()->CopyFrom(last_item);
        LOG_INFO("Instance {} tries to put obj info", instance.instance_id());
    } break;
    default: {
        code = MetaServiceCode::INVALID_ARGUMENT;
        ss << "invalid request op, op=" << request->op();
        msg = ss.str();
        return;
    }
    }

    LOG(INFO) << "instance " << instance_id << " has " << instance.obj_info().size()
              << " s3 history entries";

    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return;
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_id=" << instance_id << " instance_key=" << hex(key);
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
        return;
    }

    async_notify_refresh_instance(txn_kv_, instance_id, true);

    if (!supports_cascade) {
        return;
    }

    if (!instance.has_snapshot_switch_status() ||
        instance.snapshot_switch_status() == SNAPSHOT_SWITCH_DISABLED) {
        LOG(INFO) << "snapshot disabled for instance_id=" << instance_id
                  << ", skip cascade updating derived instances after alter_obj_store_info";
        return;
    }

    std::vector<std::string> cascade_instance_ids;
    if (find_cascade_instances(txn_kv_.get(), instance_id, &cascade_instance_ids) != 0) {
        LOG(WARNING) << "failed to find derived instances for obj store cascade, instance_id="
                     << instance_id;
        return;
    }

    for (const auto& cascade_id : cascade_instance_ids) {
        std::unique_ptr<Transaction> cascade_txn;
        TxnErrorCode cascade_err = txn_kv_->create_txn(&cascade_txn);
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::CREATE>(cascade_err);
            msg = fmt::format(
                    "failed to create txn for derived obj store update, instance_id={}, err={}",
                    cascade_id, cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        std::string cascade_key;
        std::string cascade_val;
        instance_key({cascade_id}, &cascade_key);
        cascade_err = cascade_txn->get(cascade_key, &cascade_val);
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::READ>(cascade_err);
            msg = fmt::format(
                    "failed to get derived instance for obj store update, instance_id={}, err={}",
                    cascade_id, cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        InstanceInfoPB cascade_instance;
        if (!cascade_instance.ParseFromString(cascade_val)) {
            code = MetaServiceCode::PROTOBUF_PARSE_ERR;
            msg = fmt::format(
                    "failed to parse derived InstanceInfoPB for obj store update, instance_id={}",
                    cascade_id);
            LOG(WARNING) << msg;
            return;
        }

        MetaServiceCode cascade_code = MetaServiceCode::OK;
        std::string cascade_msg;
        int ret = alter_instance_obj_store_info_by_id(cascade_instance, root_obj_id, ak, sk,
                                                      role_arn, external_id, encryption_info,
                                                      cascade_code, cascade_msg);
        if (ret != 0) {
            if (ret < 0) {
                code = cascade_code;
                msg = fmt::format(
                        "failed to cascade obj store update, instance_id={}, obj_info_id={}, "
                        "msg={}",
                        cascade_id, root_obj_id, cascade_msg);
                LOG(WARNING) << msg << " code=" << static_cast<int>(code);
                return;
            }
        }

        cascade_val = cascade_instance.SerializeAsString();
        if (cascade_val.empty()) {
            code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
            msg = fmt::format(
                    "failed to serialize derived instance after obj store update, instance_id={}",
                    cascade_id);
            LOG(WARNING) << msg;
            return;
        }

        cascade_txn->atomic_add(system_meta_service_instance_update_key(), 1);
        cascade_txn->put(cascade_key, cascade_val);
        cascade_err = cascade_txn->commit();
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::COMMIT>(cascade_err);
            msg = fmt::format("failed to commit derived obj store update, instance_id={}, err={}",
                              cascade_id, cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        async_notify_refresh_instance(txn_kv_, cascade_id, true);
        LOG(INFO) << "cascade obj store update finished, root_instance_id=" << instance_id
                  << " derived_instance_id=" << cascade_id << " obj_info_id=" << root_obj_id;
    }
}

void MetaServiceImpl::update_ak_sk(google::protobuf::RpcController* controller,
                                   const UpdateAkSkRequest* request, UpdateAkSkResponse* response,
                                   ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(update_ak_sk, get, put);
    instance_id = request->has_instance_id() ? request->instance_id() : "";
    if (instance_id.empty()) {
        msg = "instance id not set";
        code = MetaServiceCode::INVALID_ARGUMENT;
        return;
    }
    if (!request->has_ram_user() && request->internal_bucket_user().empty()) {
        msg = "nothing to update";
        code = MetaServiceCode::INVALID_ARGUMENT;
        return;
    }
    RPC_RATE_LIMIT(update_ak_sk)

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    if (instance.status() == InstanceInfoPB::DELETED) {
        code = MetaServiceCode::CLUSTER_NOT_FOUND;
        msg = "instance status has been set delete, plz check it";
        return;
    }

    auto now_time = std::chrono::system_clock::now();
    uint64_t time =
            std::chrono::duration_cast<std::chrono::seconds>(now_time.time_since_epoch()).count();

    // Update instance using helper function
    if (update_instance_ak_sk(instance, request, time, code, msg) != 0) {
        return;
    }

    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return;
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_id=" << instance_id << " instance_key=" << hex(key);

    // Commit root instance first to avoid transaction timeout
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit root instance kv txn, err={}", err);
        LOG(WARNING) << msg;
        return;
    }

    LOG(INFO) << "updated credentials for instance_id=" << instance_id;
    async_notify_refresh_instance(txn_kv_, instance_id, true);

    // Cascade update to derived instances using separate transactions
    // update_ak_sk is idempotent, so it's safe to use independent transactions
    if (!instance.has_snapshot_switch_status() ||
        instance.snapshot_switch_status() == SNAPSHOT_SWITCH_DISABLED) {
        LOG(INFO) << "snapshot disabled for instance_id=" << instance_id
                  << ", skip cascade updating derived instances";
        return;
    }

    std::vector<std::string> cascade_instance_ids;
    if (find_cascade_instances(txn_kv_.get(), instance_id, &cascade_instance_ids) != 0) {
        LOG(WARNING) << "failed to find derived instances for cascade update, instance_id="
                     << instance_id << ", root instance already updated successfully";
        return;
    }

    std::string cascade_ids_str;
    for (size_t i = 0; i < cascade_instance_ids.size(); ++i) {
        if (i > 0) cascade_ids_str += ", ";
        cascade_ids_str += cascade_instance_ids[i];
    }
    LOG(INFO) << "Found " << cascade_instance_ids.size()
              << " derived instances to cascade update: [" << cascade_ids_str << "]";

    for (const auto& cascade_id : cascade_instance_ids) {
        // Use a separate transaction for each derived instance
        std::unique_ptr<Transaction> cascade_txn;
        TxnErrorCode cascade_err = txn_kv_->create_txn(&cascade_txn);
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::CREATE>(cascade_err);
            msg = fmt::format("failed to create txn for derived instance, instance_id={}, err={}",
                              cascade_id, cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        InstanceKeyInfo cascade_key_info {cascade_id};
        std::string cascade_key;
        std::string cascade_val;
        instance_key(cascade_key_info, &cascade_key);

        cascade_err = cascade_txn->get(cascade_key, &cascade_val);
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::READ>(cascade_err);
            msg = fmt::format("failed to get derived instance, instance_id={}, err={}", cascade_id,
                              cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        InstanceInfoPB cascade_instance;
        if (!cascade_instance.ParseFromString(cascade_val)) {
            code = MetaServiceCode::PROTOBUF_PARSE_ERR;
            msg = fmt::format("failed to parse InstanceInfoPB for derived instance_id={}",
                              cascade_id);
            LOG(WARNING) << msg;
            return;
        }

        // Update the cascade instance using helper function
        MetaServiceCode cascade_code = MetaServiceCode::OK;
        std::string cascade_msg;
        if (update_instance_ak_sk(cascade_instance, request, time, cascade_code, cascade_msg) !=
            0) {
            code = cascade_code;
            msg = fmt::format("failed to update derived instance, instance_id={}, msg={}",
                              cascade_id, cascade_msg);
            LOG(WARNING) << msg << " code=" << static_cast<int>(code);
            return;
        }

        cascade_val = cascade_instance.SerializeAsString();
        if (cascade_val.empty()) {
            code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
            msg = fmt::format("failed to serialize derived instance, instance_id={}", cascade_id);
            LOG(WARNING) << msg;
            return;
        }

        cascade_txn->put(cascade_key, cascade_val);

        cascade_err = cascade_txn->commit();
        if (cascade_err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::COMMIT>(cascade_err);
            msg = fmt::format("failed to commit derived instance txn, instance_id={}, err={}",
                              cascade_id, cascade_err);
            LOG(WARNING) << msg;
            return;
        }

        async_notify_refresh_instance(txn_kv_, cascade_id, true);
        LOG(INFO) << "updated credentials for derived instance_id=" << cascade_id;
    }
}

void MetaServiceImpl::create_instance(google::protobuf::RpcController* controller,
                                      const CreateInstanceRequest* request,
                                      CreateInstanceResponse* response,
                                      ::google::protobuf::Closure* done) {
    create_instance_impl(controller, request, response, done, nullptr);
}

void MetaServiceImpl::bootstrap_instance(google::protobuf::RpcController* controller,
                                         const BootstrapInstanceRequest* request,
                                         CreateInstanceResponse* response,
                                         ::google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    CreateInstanceRequest create_request;
    create_request.set_instance_id(request->instance_id());
    create_request.set_name(request->instance_id());
    create_instance_impl(controller, &create_request, response, nullptr,
                         &request->initial_fe_cluster());
}

static bool add_initial_fe_cluster(ResourceManager& resource_mgr, const ClusterPB& cluster,
                                   InstanceInfoPB& instance, std::string& msg) {
    const auto& instance_id = instance.instance_id();
    if (cluster.type() != ClusterPB::SQL || cluster.cluster_id().empty() ||
        cluster.nodes_size() != 1 || cluster.nodes(0).node_type() != NodeInfoPB::FE_MASTER) {
        msg = "initial_fe_cluster must be a SQL cluster with one FE master";
        return false;
    }
    const auto& node = cluster.nodes(0);
    if ((node.ip().empty() && node.host().empty()) || node.edit_log_port() <= 0 ||
        node.edit_log_port() > 65535 || node.cloud_unique_id().empty()) {
        msg = "initial FE requires an address, a valid edit log port and a cloud_unique_id";
        return false;
    }
    if (!resource_mgr.check_cluster_params_valid(cluster, &msg, true, true, instance_id)) {
        return false;
    }
    std::vector<NodeInfo> nodes;
    resource_mgr.get_node(node.cloud_unique_id(), &nodes);
    if (std::any_of(nodes.begin(), nodes.end(), [&](const auto& registered) {
            return registered.instance_id != instance_id;
        })) {
        msg = "initial FE cloud_unique_id belongs to another instance";
        return false;
    }
    for (const auto& existing : instance.clusters()) {
        if (existing.cluster_id() == cluster.cluster_id() ||
            existing.cluster_name() == cluster.cluster_name()) {
            msg = "initial FE cluster id or name already exists";
            return false;
        }
    }
    const auto now = duration_cast<seconds>(system_clock::now().time_since_epoch()).count();
    auto* initial_cluster = instance.add_clusters();
    initial_cluster->CopyFrom(cluster);
    initial_cluster->set_ctime(now);
    initial_cluster->set_mtime(now);
    initial_cluster->mutable_nodes(0)->set_ctime(now);
    initial_cluster->mutable_nodes(0)->set_mtime(now);
    return true;
}

void MetaServiceImpl::create_instance_impl(google::protobuf::RpcController* controller,
                                           const CreateInstanceRequest* request,
                                           CreateInstanceResponse* response,
                                           ::google::protobuf::Closure* done,
                                           const ClusterPB* initial_fe_cluster) {
    TEST_SYNC_POINT_CALLBACK("create_instance_sk_request",
                             const_cast<CreateInstanceRequest**>(&request));
    RPC_PREPROCESS(create_instance, get, put);
    TEST_SYNC_POINT_RETURN_WITH_VOID("create_instance_sk_request_return");
    if (request->has_ram_user()) {
        if (auto fields = empty_ram_user_fields(request->ram_user()); !fields.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "ram_user fields must not be empty: " + fields;
            return;
        }
    }
    instance_id = request->instance_id();
    // Prepare data
    InstanceInfoPB instance;
    instance.set_instance_id(instance_id);
    instance.set_user_id(request->has_user_id() ? request->user_id() : "");
    instance.set_name(request->has_name() ? request->name() : "");
    instance.set_status(InstanceInfoPB::NORMAL);
    instance.set_sse_enabled(request->sse_enabled());
    instance.set_enable_storage_vault(!request->has_obj_info());
    if (request->has_obj_info()) {
        create_object_info_with_encrypt(instance,
                                        const_cast<ObjectStoreInfoPB*>(&request->obj_info()),
                                        request->sse_enabled(), code, msg);
        if (code != MetaServiceCode::OK) {
            return;
        }
        instance.mutable_obj_info()->Add()->MergeFrom(request->obj_info());
    }
    if (request->has_ram_user()) {
        auto& ram_user = request->ram_user();
        EncryptionInfoPB encryption_info;
        AkSkPair cipher_ak_sk_pair;
        if (encrypt_ak_sk_helper(ram_user.ak(), ram_user.sk(), &encryption_info, &cipher_ak_sk_pair,
                                 code, msg) != 0) {
            return;
        }
        RamUserPB new_ram_user;
        new_ram_user.CopyFrom(ram_user);
        new_ram_user.set_ak(std::move(cipher_ak_sk_pair.first));
        new_ram_user.set_sk(std::move(cipher_ak_sk_pair.second));
        new_ram_user.mutable_encryption_info()->CopyFrom(encryption_info);
        instance.mutable_ram_user()->CopyFrom(new_ram_user);
    }
    if (config::enable_multi_version_status) {
        instance.set_multi_version_status(MultiVersionStatus::MULTI_VERSION_READ_WRITE);
        instance.set_snapshot_switch_status(SNAPSHOT_SWITCH_OFF);
        if (config::enable_cluster_snapshot) {
            instance.set_snapshot_switch_status(SNAPSHOT_SWITCH_ON);
            instance.set_snapshot_interval_seconds(config::snapshot_min_interval_seconds);
            instance.set_max_reserved_snapshot(1);
        }
    }

    if (instance.instance_id().empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "instance id not set";
        return;
    }

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);
    err = txn->get(key, &val);
    if (err == TxnErrorCode::TXN_OK && initial_fe_cluster != nullptr) {
        // HTTP provisioning may create the instance and vault before the first FE starts.
        if (!instance.ParseFromString(val)) {
            code = MetaServiceCode::PROTOBUF_PARSE_ERR;
            msg = "failed to parse InstanceInfoPB";
            return;
        }
        if (instance.status() == InstanceInfoPB::DELETED) {
            code = MetaServiceCode::CLUSTER_NOT_FOUND;
            msg = "instance status has been set delete, plz check it";
            return;
        }
        if (std::any_of(instance.clusters().begin(), instance.clusters().end(),
                        [](const auto& cluster) { return cluster.type() == ClusterPB::SQL; })) {
            code = MetaServiceCode::ALREADY_EXISTED;
            msg = "initial FE cluster already existed";
            return;
        }
    } else if (err != TxnErrorCode::TXN_KEY_NOT_FOUND) {
        code = err == TxnErrorCode::TXN_OK ? MetaServiceCode::ALREADY_EXISTED
                                           : cast_as<ErrCategory::READ>(err);
        msg = err == TxnErrorCode::TXN_OK ? "instance already existed" : "failed to check instance";
        LOG(WARNING) << msg << ", instance_id=" << instance_id << " err=" << err;
        return;
    }

    if (initial_fe_cluster != nullptr &&
        !add_initial_fe_cluster(*resource_mgr_, *initial_fe_cluster, instance, msg)) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        return;
    }

    if (request->has_vault()) {
        auto& param = const_cast<StorageVaultPB&>(request->vault());
        param.set_name(BUILT_IN_STORAGE_VAULT_NAME.data());
        if (0 != add_vault_into_instance(instance, txn.get(), param, code, msg)) {
            return;
        }
    }

    val = instance.SerializeAsString();
    if (val.empty()) {
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        msg = "failed to serialize";
        LOG(ERROR) << msg;
        return;
    }

    for (auto& obj_info : *instance.mutable_obj_info()) {
        obj_info.set_ak(hide_access_key(obj_info.ak()));
    }

    LOG(INFO) << "create instance_id=" << instance_id;

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_id=" << request->instance_id() << " instance_key=" << hex(key);
    const bool bootstrap = initial_fe_cluster != nullptr;
    err = bootstrap ? resource_mgr_->commit_and_refresh(*txn, instance_id, instance)
                    : txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
    }

    const bool include_self = err != TxnErrorCode::TXN_OK || !bootstrap;
    async_notify_refresh_instance(
            txn_kv_, request->instance_id(), include_self,
            [instance_id = request->instance_id()](const KVStats& stats) {
                if (config::use_detailed_metrics && !instance_id.empty()) {
                    g_bvar_rpc_kv_create_instance_get_bytes.put({instance_id}, stats.get_bytes);
                    g_bvar_rpc_kv_create_instance_get_counter.put({instance_id}, stats.get_counter);
                }
            });
}

std::pair<MetaServiceCode, std::string> handle_snapshot_switch(const std::string& instance_id,
                                                               const std::string& value,
                                                               InstanceInfoPB* instance) {
    const std::string& property_name =
            AlterInstanceRequest::SnapshotProperty_Name(AlterInstanceRequest::ENABLE_SNAPSHOT);
    if (value != "true" && value != "false") {
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT,
                              "Invalid value for " + property_name + " property: " + value +
                                      ", expected 'true' or 'false'" +
                                      ", instance_id: " + instance_id);
    }

    // Check if snapshot is not ready (UNSUPPORTED state)
    if (!instance->has_snapshot_switch_status() ||
        instance->snapshot_switch_status() == SNAPSHOT_SWITCH_DISABLED) {
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT,
                              "Snapshot is not ready, instance_id: " + instance_id);
    } else if (value == "false" && instance->snapshot_switch_status() == SNAPSHOT_SWITCH_OFF) {
        return std::make_pair(
                MetaServiceCode::INVALID_ARGUMENT,
                "Snapshot is already set to SNAPSHOT_SWITCH_OFF, instance_id: " + instance_id);
    } else if (value == "true" && instance->multi_version_status() != MULTI_VERSION_READ_WRITE) {
        // If the multi_version_status is not READ_WRITE, cannot enable snapshot because the
        // operation logs will be recycled directly since min_versionstamp is not set when multi
        // version status is WRITE_ONLY
        std::string url =
                "${MS_ENDPOINT}/MetaService/http/"
                "set_multi_version_status?multi_version_status=MULTI_VERSION_READ_WRITE";
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT,
                              fmt::format("Cannot enable snapshot when multi_version_status is not "
                                          "MULTI_VERSION_READ_WRITE. Consider enabling "
                                          "MULTI_VERSION_READ_WRITE status by curl {}",
                                          instance_id));
    } else if (value == "true") {
        instance->set_snapshot_switch_status(SNAPSHOT_SWITCH_ON);

        // Set default values when first enabling snapshot
        if (!instance->has_snapshot_interval_seconds() ||
            instance->snapshot_interval_seconds() == 0) {
            instance->set_snapshot_interval_seconds(config::snapshot_min_interval_seconds);
            LOG(INFO) << "Set default snapshot_interval_seconds to "
                      << config::snapshot_min_interval_seconds << " for instance " << instance_id;
        }
        if (!instance->has_max_reserved_snapshot()) {
            // Disable auto snapshot by default
            instance->set_max_reserved_snapshot(0);
            LOG(INFO) << "Set default max_reserved_snapshots to 0 for instance " << instance_id;
        }
    } else {
        instance->set_snapshot_switch_status(SNAPSHOT_SWITCH_OFF);
    }

    LOG(INFO) << "Set snapshot " + property_name + " to " + value + " for instance " + instance_id;

    return std::make_pair(MetaServiceCode::OK, "");
}

std::pair<MetaServiceCode, std::string> handle_max_reserved_snapshots(
        const std::string& instance_id, const std::string& value, InstanceInfoPB* instance) {
    const std::string& property_name = AlterInstanceRequest::SnapshotProperty_Name(
            AlterInstanceRequest::MAX_RESERVED_SNAPSHOTS);

    int max_snapshots;
    try {
        max_snapshots = std::stoi(value);
        if (max_snapshots < 0) {
            return std::make_pair(MetaServiceCode::INVALID_ARGUMENT,
                                  property_name + " must be non-negative, got: " + value);
        }
        if (max_snapshots > config::snapshot_max_reserved_num) {
            return std::make_pair(MetaServiceCode::INVALID_ARGUMENT,
                                  property_name + " too large, maximum is " +
                                          std::to_string(config::snapshot_max_reserved_num) +
                                          ", got: " + value);
        }
    } catch (const std::exception& e) {
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT,
                              "Invalid numeric value for max_reserved_snapshots: " + value);
    }

    instance->set_max_reserved_snapshot(max_snapshots);

    LOG(INFO) << "Set " + property_name + " to " + value + " for instance " + instance_id;

    return std::make_pair(MetaServiceCode::OK, "");
}

std::pair<MetaServiceCode, std::string> handle_snapshot_intervals(const std::string& instance_id,
                                                                  const std::string& value,
                                                                  InstanceInfoPB* instance) {
    const std::string& property_name = AlterInstanceRequest::SnapshotProperty_Name(
            AlterInstanceRequest::SNAPSHOT_INTERVAL_SECONDS);

    int intervals;
    try {
        intervals = std::stoi(value);
        if (intervals < config::snapshot_min_interval_seconds) {
            return std::make_pair(MetaServiceCode::INVALID_ARGUMENT,
                                  property_name + " too small, minimum is " +
                                          std::to_string(config::snapshot_min_interval_seconds) +
                                          " seconds, got: " + value);
        }
    } catch (const std::exception& e) {
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT,
                              "Invalid numeric value for " + property_name + ": " + value);
    }

    instance->set_snapshot_interval_seconds(intervals);

    LOG(INFO) << "Set " + property_name + " to " + value + " seconds for instance " + instance_id;

    return std::make_pair(MetaServiceCode::OK, "");
}

static std::pair<MetaServiceCode, std::string> get_instance_info(Transaction* txn,
                                                                 const std::string& instance_id,
                                                                 InstanceInfoPB* instance) {
    std::string instance_val;
    TxnErrorCode err = txn->get(instance_key({instance_id}), &instance_val);
    if (err != TxnErrorCode::TXN_OK) {
        return {cast_as<ErrCategory::READ>(err),
                fmt::format("failed to get instance, instance_id={}, err={}", instance_id, err)};
    }
    if (!instance->ParseFromString(instance_val)) {
        return {MetaServiceCode::PROTOBUF_PARSE_ERR,
                fmt::format("failed to parse instance proto, instance_id={}", instance_id)};
    }
    return {MetaServiceCode::OK, ""};
}

// Traverses the predecessor chain of the given instance, populating `predecessors` with the
// instance info of each predecessor.
static std::pair<MetaServiceCode, std::string> get_predecessor_instances(
        Transaction* txn, const InstanceInfoPB& instance,
        std::vector<InstanceInfoPB>* predecessors) {
    std::string instance_id = instance.original_instance_id();
    while (!instance_id.empty() && instance_id != instance.instance_id()) {
        InstanceInfoPB current_instance;
        auto [code, msg] = get_instance_info(txn, instance_id, &current_instance);
        if (code != MetaServiceCode::OK) {
            return {code, std::move(msg)};
        }
        instance_id = current_instance.successor_instance_id();
        predecessors->emplace_back(std::move(current_instance));
    }
    return {MetaServiceCode::OK, ""};
}

static std::pair<MetaServiceCode, std::string> ensure_all_snapshot_recycled(
        Transaction* txn, const std::string& instance_id,
        std::optional<std::reference_wrapper<std::unordered_set<std::string>>>
                exclude_snapshot_set) {
    MetaReader meta_reader(instance_id);
    std::vector<std::pair<SnapshotPB, Versionstamp>> snapshots;
    TxnErrorCode err = meta_reader.get_snapshots(txn, &snapshots);
    if (err != TxnErrorCode::TXN_OK) {
        std::string msg = fmt::format("failed to get snapshots, err={}", err);
        LOG(WARNING) << msg << " instance_id=" << instance_id;
        return {cast_as<ErrCategory::READ>(err), std::move(msg)};
    }
    for (auto& [snapshot, versionstamp] : snapshots) {
        std::string snapshot_id = SnapshotManager::serialize_snapshot_id(versionstamp);
        if (exclude_snapshot_set.has_value() &&
            exclude_snapshot_set.value().get().count(snapshot_id) > 0) {
            continue;
        }
        if (snapshot.status() != SnapshotStatus::SNAPSHOT_RECYCLED) {
            std::string msg = fmt::format(
                    "failed to drop instance, instance has snapshots, snapshot_id={}", snapshot_id);
            LOG(WARNING) << msg << " instance_id=" << instance_id
                         << " snapshot=" << proto_to_json(snapshot);
            return {MetaServiceCode::INVALID_ARGUMENT, std::move(msg)};
        }
    }
    return {MetaServiceCode::OK, ""};
}

static std::pair<MetaServiceCode, std::string> drop_single_instance(const std::string& instance_id,
                                                                    Transaction* txn,
                                                                    InstanceInfoPB* instance) {
    auto [code, msg] = ensure_all_snapshot_recycled(txn, instance_id, std::nullopt);
    if (code != MetaServiceCode::OK) {
        return {code, std::move(msg)};
    }

    instance->set_status(InstanceInfoPB::DELETED);
    instance->set_mtime(duration_cast<seconds>(system_clock::now().time_since_epoch()).count());
    if (!instance->has_recycle_state()) {
        instance->set_recycle_state(INSTANCE_RECYCLE_STATE_DATA_CLEANUP_PENDING);
        instance->set_recycle_state_update_time_ms(
                duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
    }

    std::string serialized = instance->SerializeAsString();
    if (serialized.empty()) {
        std::string msg = "failed to serialize";
        LOG(ERROR) << msg;
        return {MetaServiceCode::PROTOBUF_SERIALIZE_ERR, std::move(msg)};
    }
    LOG(INFO) << "drop instance_id=" << instance_id;

    if (instance->has_source_instance_id() && instance->has_source_snapshot_id() &&
        !instance->source_instance_id().empty() && !instance->source_snapshot_id().empty()) {
        Versionstamp snapshot_versionstamp;
        if (!SnapshotManager::parse_snapshot_versionstamp(instance->source_snapshot_id(),
                                                          &snapshot_versionstamp)) {
            std::string msg = "failed to parse snapshot_id to versionstamp, snapshot_id=" +
                              instance->source_snapshot_id();
            LOG(WARNING) << msg;
            return {MetaServiceCode::INVALID_ARGUMENT, std::move(msg)};
        }
        std::string snapshot_ref_key = versioned::snapshot_reference_key(
                {instance->source_instance_id(), snapshot_versionstamp, instance_id});
        txn->remove(snapshot_ref_key);
    }
    return {MetaServiceCode::OK, std::move(serialized)};
}

// Handles the instance-chain drop: all instances from the original up to and including the tail
// are marked DELETED atomically within the same transaction.
static std::pair<MetaServiceCode, std::string> drop_instance_chain(
        const std::string& tail_instance_id, Transaction* txn, InstanceInfoPB* tail_instance) {
    std::vector<InstanceInfoPB> predecessors;
    if (auto [code, err] = get_predecessor_instances(txn, *tail_instance, &predecessors);
        code != MetaServiceCode::OK) {
        LOG(WARNING) << "drop instance chain: " << err;
        return {code, std::move(err)};
    }

    std::unordered_set<std::string> exclude_snapshot_set;
    if (auto [code, err] = ensure_all_snapshot_recycled(txn, tail_instance_id, std::nullopt);
        code != MetaServiceCode::OK) {
        return {code, std::move(err)};
    }
    exclude_snapshot_set.insert(tail_instance->source_snapshot_id());

    auto remove_snapshot_reference_key = [&](const InstanceInfoPB& instance) {
        Versionstamp vs;
        if (SnapshotManager::parse_snapshot_versionstamp(instance.source_snapshot_id(), &vs)) {
            txn->remove(versioned::snapshot_reference_key(
                    {instance.source_instance_id(), vs, instance.instance_id()}));
        }
    };
    remove_snapshot_reference_key(*tail_instance);
    for (auto& instance : predecessors) {
        if (instance.has_source_snapshot_id() && !instance.source_snapshot_id().empty()) {
            exclude_snapshot_set.insert(instance.source_snapshot_id());
            remove_snapshot_reference_key(instance);
        }
    }

    for (auto& instance : predecessors) {
        if (auto [code, err] =
                    ensure_all_snapshot_recycled(txn, instance.instance_id(), exclude_snapshot_set);
            code != MetaServiceCode::OK) {
            return {code, std::move(err)};
        }
    }

    int64_t now = duration_cast<seconds>(system_clock::now().time_since_epoch()).count();

    for (auto& instance : predecessors) {
        instance.set_status(InstanceInfoPB::DELETED);
        instance.set_mtime(now);
        if (!instance.has_recycle_state()) {
            instance.set_recycle_state(INSTANCE_RECYCLE_STATE_DATA_CLEANUP_PENDING);
            instance.set_recycle_state_update_time_ms(
                    duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
        }
        std::string serialized;
        if (!instance.SerializeToString(&serialized)) {
            std::string msg =
                    fmt::format("failed to serialize instance_id={}", instance.instance_id());
            LOG(ERROR) << msg;
            return {MetaServiceCode::PROTOBUF_SERIALIZE_ERR, std::move(msg)};
        }
        txn->put(instance_key({instance.instance_id()}), serialized);
        LOG(INFO) << "marking chain predecessor as DELETED, instance_id=" << instance.instance_id();
    }

    tail_instance->set_status(InstanceInfoPB::DELETED);
    tail_instance->set_mtime(now);
    if (!tail_instance->has_recycle_state()) {
        tail_instance->set_recycle_state(INSTANCE_RECYCLE_STATE_DATA_CLEANUP_PENDING);
        tail_instance->set_recycle_state_update_time_ms(
                duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
    }
    std::string serialized = tail_instance->SerializeAsString();
    if (serialized.empty()) {
        std::string msg = "failed to serialize";
        LOG(ERROR) << msg;
        return {MetaServiceCode::PROTOBUF_SERIALIZE_ERR, std::move(msg)};
    }
    LOG(INFO) << "drop instance_id=" << tail_instance_id << " and " << predecessors.size()
              << " predecessor instances";
    return {MetaServiceCode::OK, std::move(serialized)};
}

std::pair<MetaServiceCode, std::string> MetaServiceImpl::check_instance_recycle_completed(
        const std::string& instance_id, bool& finished, std::string& reason) {
    reason.clear();
    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        std::string msg = fmt::format("failed to create txn, err={}", err);
        LOG(WARNING) << msg << " instance_id=" << instance_id;
        return {MetaServiceCode::KV_TXN_CREATE_ERR, std::move(msg)};
    }

    std::string key = instance_key({instance_id});
    std::string value;
    err = txn->get(key, &value);
    if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
        // The recycler only removes keys after cleanup is complete, so do not treat this as an
        // incomplete or unknown state.
        finished = true;
        reason = fmt::format(
                "instance recycling is considered completed because the instance key does not "
                "exist, instance_id={}",
                instance_id);
        return {MetaServiceCode::OK, "OK"};
    }
    if (err != TxnErrorCode::TXN_OK) {
        std::string msg =
                fmt::format("failed to get instance, instance_id={}, err={}", instance_id, err);
        LOG(WARNING) << msg;
        return {MetaServiceCode::KV_TXN_GET_ERR, std::move(msg)};
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(value)) {
        std::string msg = fmt::format("malformed instance info, key={}", hex(key));
        LOG(WARNING) << msg;
        return {MetaServiceCode::PROTOBUF_PARSE_ERR, std::move(msg)};
    }

    finished = instance.recycle_state() ==
               InstanceRecycleState::INSTANCE_RECYCLE_STATE_CLEANUP_COMPLETED;
    if (!finished) {
        reason = fmt::format(
                "instance has not completed recycling, instance_id={}, recycle_state={}",
                instance_id, InstanceRecycleState_Name(instance.recycle_state()));
        return {MetaServiceCode::OK, "OK"};
    }
    return {MetaServiceCode::OK, "OK"};
}

void MetaServiceImpl::alter_instance(google::protobuf::RpcController* controller,
                                     const AlterInstanceRequest* request,
                                     AlterInstanceResponse* response,
                                     ::google::protobuf::Closure* done) {
    StopWatch sw;
    auto ctrl = static_cast<brpc::Controller*>(controller);
    LOG(INFO) << __PRETTY_FUNCTION__ << " rpc from " << ctrl->remote_side()
              << " instance_id=" << request->instance_id()
              << " op=" << AlterInstanceRequest_Operation_Name(request->op());
    brpc::ClosureGuard closure_guard(done);
    MetaServiceCode code = MetaServiceCode::OK;
    std::string msg = "OK";
    [[maybe_unused]] std::stringstream ss;
    std::string instance_id = request->has_instance_id() ? request->instance_id() : "";
    DORIS_CLOUD_DEFER {
        response->mutable_status()->set_code(code);
        response->mutable_status()->set_msg(msg);
        LOG(INFO) << (code == MetaServiceCode::OK ? "succ to " : "failed to ")
                  << __PRETTY_FUNCTION__ << " " << ctrl->remote_side() << " " << msg;
        closure_guard.reset(nullptr);
        if (config::use_detailed_metrics && !instance_id.empty()) {
            g_bvar_ms_alter_instance.put(instance_id, sw.elapsed_us());
        }
    };

    std::pair<MetaServiceCode, std::string> ret;
    switch (request->op()) {
    case AlterInstanceRequest::DROP: {
        ret = alter_instance(request, [&instance_id](Transaction* txn, InstanceInfoPB* instance) {
            if (instance->status() == InstanceInfoPB::DELETED) {
                std::string msg = "instance has already been recycled";
                LOG(WARNING) << msg << " instance_id=" << instance_id;
                return std::make_pair(MetaServiceCode::OK, instance->SerializeAsString());
            }

            // check instance doesn't have any cluster.
            if (instance->clusters_size() != 0) {
                std::string msg = "failed to drop instance, instance has clusters";
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }

            if (instance->has_successor_instance_id() &&
                !instance->successor_instance_id().empty()) {
                std::string msg = fmt::format(
                        "failed to drop instance, instance has a successor; please drop "
                        "the chain tail instead, successor_instance_id={}",
                        instance->successor_instance_id());
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, std::move(msg));
            }

            bool is_chain = instance->has_original_instance_id() &&
                            !instance->original_instance_id().empty();
            return is_chain ? drop_instance_chain(instance_id, txn, instance)
                            : drop_single_instance(instance_id, txn, instance);
        });
    } break;
    case AlterInstanceRequest::RENAME: {
        ret = alter_instance(request, [&request](Transaction* txn, InstanceInfoPB* instance) {
            std::string msg;
            std::string name = request->has_name() ? request->name() : "";
            if (name.empty()) {
                msg = "rename instance name, but not set";
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }
            instance->set_name(name);

            std::string ret = instance->SerializeAsString();
            if (ret.empty()) {
                msg = "failed to serialize";
                LOG(ERROR) << msg;
                return std::make_pair(MetaServiceCode::PROTOBUF_SERIALIZE_ERR, msg);
            }
            LOG(INFO) << "rename instance_id=" << request->instance_id() << " name=" << name;
            return std::make_pair(MetaServiceCode::OK, ret);
        });
    } break;
    case AlterInstanceRequest::ENABLE_SSE: {
        ret = alter_instance(request, [&request](Transaction* txn, InstanceInfoPB* instance) {
            std::string msg;
            if (instance->sse_enabled()) {
                msg = "failed to enable sse, instance has enabled sse";
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }
            instance->set_sse_enabled(true);
            instance->set_mtime(
                    duration_cast<seconds>(system_clock::now().time_since_epoch()).count());

            for (auto& obj_info : *(instance->mutable_obj_info())) {
                obj_info.set_sse_enabled(true);
            }
            std::string ret = instance->SerializeAsString();
            if (ret.empty()) {
                msg = "failed to serialize";
                LOG(ERROR) << msg;
                return std::make_pair(MetaServiceCode::PROTOBUF_SERIALIZE_ERR, msg);
            }
            LOG(INFO) << "enable sse for instance_id=" << request->instance_id();
            return std::make_pair(MetaServiceCode::OK, ret);
        });
    } break;
    case AlterInstanceRequest::DISABLE_SSE: {
        ret = alter_instance(request, [&request](Transaction* txn, InstanceInfoPB* instance) {
            std::string msg;
            if (!instance->sse_enabled()) {
                msg = "failed to disable sse, instance has disabled sse";
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }
            instance->set_sse_enabled(false);
            instance->set_mtime(
                    duration_cast<seconds>(system_clock::now().time_since_epoch()).count());

            for (auto& obj_info : *(instance->mutable_obj_info())) {
                obj_info.set_sse_enabled(false);
            }
            std::string ret = instance->SerializeAsString();
            if (ret.empty()) {
                msg = "failed to serialize";
                LOG(ERROR) << msg;
                return std::make_pair(MetaServiceCode::PROTOBUF_SERIALIZE_ERR, msg);
            }
            LOG(INFO) << "disable sse for instance_id=" << request->instance_id();
            return std::make_pair(MetaServiceCode::OK, ret);
        });
    } break;
    case AlterInstanceRequest::REFRESH: {
        ret = resource_mgr_->refresh_instance(request->instance_id());
    } break;
    case AlterInstanceRequest::SET_OVERDUE: {
        ret = alter_instance(request, [&request](Transaction* txn, InstanceInfoPB* instance) {
            std::string msg;

            if (instance->status() == InstanceInfoPB::DELETED) {
                msg = "can't set deleted instance to overdue, instance_id = " +
                      request->instance_id();
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }
            if (instance->status() == InstanceInfoPB::OVERDUE) {
                msg = "the instance has already set  instance to overdue, instance_id = " +
                      request->instance_id();
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }
            instance->set_status(InstanceInfoPB::OVERDUE);
            instance->set_mtime(
                    duration_cast<seconds>(system_clock::now().time_since_epoch()).count());

            std::string ret = instance->SerializeAsString();
            if (ret.empty()) {
                msg = "failed to serialize";
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::PROTOBUF_SERIALIZE_ERR, msg);
            }
            LOG(INFO) << "set overdue for instance_id=" << request->instance_id();
            return std::make_pair(MetaServiceCode::OK, ret);
        });
    } break;
    case AlterInstanceRequest::SET_NORMAL: {
        ret = alter_instance(request, [&request](Transaction* txn, InstanceInfoPB* instance) {
            std::string msg;

            if (instance->status() == InstanceInfoPB::DELETED) {
                msg = "can't set deleted instance to normal, instance_id = " +
                      request->instance_id();
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }
            if (instance->status() == InstanceInfoPB::NORMAL) {
                msg = "the instance is already normal, instance_id = " + request->instance_id();
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }
            instance->set_status(InstanceInfoPB::NORMAL);
            instance->set_mtime(
                    duration_cast<seconds>(system_clock::now().time_since_epoch()).count());

            std::string ret = instance->SerializeAsString();
            if (ret.empty()) {
                msg = "failed to serialize";
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::PROTOBUF_SERIALIZE_ERR, msg);
            }
            LOG(INFO) << "set normal for instance_id=" << request->instance_id();
            return std::make_pair(MetaServiceCode::OK, ret);
        });
    } break;
    /**
     * Handle SET_SNAPSHOT_PROPERTY operation - configures snapshot-related properties for an instance.
     *
     * Supported property keys and their expected values:
     * - "ENABLE_SNAPSHOT": "true" | "false"
     *   Controls whether snapshot functionality is enabled for the instance
     *
     * - "MAX_RESERVED_SNAPSHOTS": numeric string (0-config::snapshot_max_reserved_num)
     *   Sets the maximum number of snapshots to retain for the instance
     *
     * - "SNAPSHOT_INTERVAL_SECONDS": numeric string (config::snapshot_min_interval_seconds-max)
     *   Sets the snapshot creation interval in seconds (minimum controlled by config)
     *
     * Each property is validated by its respective handler function which ensures
     * the provided values conform to the expected format and constraints.
     */
    case AlterInstanceRequest::SET_SNAPSHOT_PROPERTY: {
        ret = alter_instance(request, [&request, &instance_id](Transaction* txn,
                                                               InstanceInfoPB* instance) {
            std::string msg;
            auto properties = request->properties();
            if (properties.empty()) {
                msg = "snapshot properties is empty, instance_id = " + request->instance_id();
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
            }
            for (const auto& property : properties) {
                std::string key = property.first;
                std::string value = property.second;
                AlterInstanceRequest::SnapshotProperty snapshot_property =
                        AlterInstanceRequest::UNKNOWN_PROPERTY;
                if (!AlterInstanceRequest_SnapshotProperty_Parse(key, &snapshot_property) ||
                    snapshot_property == AlterInstanceRequest::UNKNOWN_PROPERTY) {
                    msg = "unknown snapshot property: " + key;
                    LOG(WARNING) << "alter instance failed: " << msg
                                 << ", instance_id = " << instance_id;
                    return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
                }

                std::pair<MetaServiceCode, std::string> result;

                if (snapshot_property == AlterInstanceRequest::ENABLE_SNAPSHOT) {
                    result = handle_snapshot_switch(request->instance_id(), value, instance);
                } else if (snapshot_property == AlterInstanceRequest::MAX_RESERVED_SNAPSHOTS) {
                    result = handle_max_reserved_snapshots(request->instance_id(), value, instance);
                } else if (snapshot_property == AlterInstanceRequest::SNAPSHOT_INTERVAL_SECONDS) {
                    result = handle_snapshot_intervals(request->instance_id(), value, instance);
                } else {
                    msg = "unsupported property: " + key;
                    LOG(WARNING) << "alter instance failed: " << msg
                                 << ", instance_id = " << instance_id;
                    return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
                }

                if (result.first != MetaServiceCode::OK) {
                    return result;
                }
            }

            std::string ret = instance->SerializeAsString();
            if (ret.empty()) {
                msg = "failed to serialize";
                LOG(WARNING) << msg;
                return std::make_pair(MetaServiceCode::PROTOBUF_SERIALIZE_ERR, msg);
            }
            LOG(INFO) << "put instance_id=" << request->instance_id()
                      << " snapshot_switch_status=" << instance->snapshot_switch_status()
                      << " max_reserved_snapshot=" << instance->max_reserved_snapshot()
                      << " snapshot_interval_seconds=" << instance->snapshot_interval_seconds();
            return std::make_pair(MetaServiceCode::OK, ret);
        });
    } break;
    default: {
        ss << "invalid request op, op=" << request->op();
        ret = std::make_pair(MetaServiceCode::INVALID_ARGUMENT, ss.str());
    }
    }
    code = ret.first;
    msg = ret.second;

    if (request->op() == AlterInstanceRequest::REFRESH) return;

    async_notify_refresh_instance(txn_kv_, request->instance_id(), /*include_self=*/false);
}

void MetaServiceImpl::get_instance(google::protobuf::RpcController* controller,
                                   const GetInstanceRequest* request, GetInstanceResponse* response,
                                   ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(get_instance, get);
    TEST_SYNC_POINT_CALLBACK("get_instance_sk_response", &response);
    TEST_SYNC_POINT_RETURN_WITH_VOID("get_instance_sk_response_return");
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud_unique_id must be given";
        return;
    }
    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(get_instance);
    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    response->mutable_instance()->CopyFrom(instance);
    for (auto& cluster : *response->mutable_instance()->mutable_clusters()) {
        clear_rotation_history(cluster);
    }
}

std::pair<MetaServiceCode, std::string> MetaServiceImpl::alter_instance(
        const cloud::AlterInstanceRequest* request,
        std::function<std::pair<MetaServiceCode, std::string>(Transaction*, InstanceInfoPB*)>
                action) {
    MetaServiceCode code = MetaServiceCode::OK;
    std::string msg = "OK";
    std::string instance_id = request->has_instance_id() ? request->instance_id() : "";
    if (instance_id.empty()) {
        msg = "instance id not set";
        LOG(WARNING) << msg;
        return std::make_pair(MetaServiceCode::INVALID_ARGUMENT, msg);
    }

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);
    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return std::make_pair(cast_as<ErrCategory::CREATE>(err), msg);
    }

    // Check existence before proceeding
    err = txn->get(key, &val);
    if (err != TxnErrorCode::TXN_OK) {
        std::stringstream ss;
        ss << (err == TxnErrorCode::TXN_KEY_NOT_FOUND ? "instance not existed"
                                                      : "internal error failed to check instance")
           << ", instance_id=" << request->instance_id() << ", err=" << err;
        // TODO(dx): fix CLUSTER_NOT_FOUND，VERSION_NOT_FOUND，TXN_LABEL_NOT_FOUND，etc to NOT_FOUND
        code = err == TxnErrorCode::TXN_KEY_NOT_FOUND ? MetaServiceCode::CLUSTER_NOT_FOUND
                                                      : cast_as<ErrCategory::READ>(err);
        msg = ss.str();
        LOG(WARNING) << msg << " err=" << err;
        return std::make_pair(code, msg);
    }
    LOG(INFO) << "alter instance key=" << hex(key) << " instance_id=" << instance_id;
    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        msg = "failed to parse InstanceInfoPB";
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        LOG(WARNING) << msg;
        return std::make_pair(code, msg);
    }
    auto r = action(txn.get(), &instance);
    if (r.first != MetaServiceCode::OK) {
        return r;
    }
    val = r.second;
    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
        return std::make_pair(code, msg);
    }
    return std::make_pair(code, msg);
}

void handle_add_cluster(const std::string& instance_id, const ClusterInfo& cluster,
                        std::shared_ptr<ResourceManager> resource_mgr, std::string& msg,
                        MetaServiceCode& code) {
    auto r = resource_mgr->add_cluster(instance_id, cluster);
    code = r.first;
    msg = r.second;
}

void handle_drop_cluster(const std::string& instance_id, const ClusterInfo& cluster,
                         std::shared_ptr<ResourceManager> resource_mgr, std::string& msg,
                         MetaServiceCode& code) {
    auto r = resource_mgr->drop_cluster(instance_id, cluster);
    code = r.first;
    msg = r.second;
}

void handle_update_cluster_mySQL_username(const std::string& instance_id,
                                          const ClusterInfo& cluster,
                                          std::shared_ptr<ResourceManager> resource_mgr,
                                          std::string& msg, MetaServiceCode& code) {
    msg = resource_mgr->update_cluster(
            instance_id, cluster,
            [&](const ClusterPB& i) { return i.cluster_id() == cluster.cluster.cluster_id(); },
            [&](ClusterPB& c, std::vector<ClusterPB>&) {
                auto& mysql_user_names = cluster.cluster.mysql_user_name();
                c.mutable_mysql_user_name()->CopyFrom(mysql_user_names);
                return "";
            });
}

void handle_add_node(const std::string& instance_id, const AlterClusterRequest* request,
                     std::shared_ptr<ResourceManager> resource_mgr, std::string& msg,
                     MetaServiceCode& code) {
    resource_mgr->check_cluster_params_valid(request->cluster(), &msg, false, false);
    if (!msg.empty()) {
        LOG(WARNING) << msg;
        return;
    }
    std::vector<NodeInfo> to_add;
    std::vector<NodeInfo> to_del;
    for (auto& n : request->cluster().nodes()) {
        NodeInfo node;
        node.instance_id = request->instance_id();
        node.node_info = n;
        node.cluster_id = request->cluster().cluster_id();
        node.cluster_name = request->cluster().cluster_name();
        node.role = (request->cluster().type() == ClusterPB::SQL
                             ? Role::SQL_SERVER
                             : (request->cluster().type() == ClusterPB::COMPUTE ? Role::COMPUTE_NODE
                                                                                : Role::UNDEFINED));
        node.node_info.set_status(NodeStatusPB::NODE_STATUS_RUNNING);
        to_add.emplace_back(std::move(node));
    }
    msg = resource_mgr->modify_nodes(instance_id, to_add, to_del);
}

void handle_drop_node(const std::string& instance_id, const AlterClusterRequest* request,
                      std::shared_ptr<ResourceManager> resource_mgr, std::string& msg,
                      MetaServiceCode& code) {
    resource_mgr->check_cluster_params_valid(request->cluster(), &msg, false, false);
    if (!msg.empty()) {
        LOG(WARNING) << msg;
        return;
    }
    std::vector<NodeInfo> to_add;
    std::vector<NodeInfo> to_del;
    for (auto& n : request->cluster().nodes()) {
        NodeInfo node;
        node.instance_id = request->instance_id();
        node.node_info = n;
        node.cluster_id = request->cluster().cluster_id();
        node.cluster_name = request->cluster().cluster_name();
        node.role = (request->cluster().type() == ClusterPB::SQL
                             ? Role::SQL_SERVER
                             : (request->cluster().type() == ClusterPB::COMPUTE ? Role::COMPUTE_NODE
                                                                                : Role::UNDEFINED));
        to_del.emplace_back(std::move(node));
    }
    msg = resource_mgr->modify_nodes(instance_id, to_add, to_del);
}

static bool matches_node(const NodeInfoPB& node, const NodeInfoPB& requested) {
    if (!ResourceManager::matches_cloud_unique_id(node, requested.cloud_unique_id()) ||
        node.heartbeat_port() != requested.heartbeat_port()) {
        return false;
    }
    if (node.has_ip() && requested.has_ip()) {
        return node.ip() == requested.ip();
    }
    return node.has_host() && requested.has_host() && node.host() == requested.host();
}

static std::string resolve_cluster_from_node(ResourceManager& resource_mgr,
                                             const NodeInfoPB& requested, ClusterPB& cluster) {
    std::vector<NodeInfo> nodes;
    auto msg = resource_mgr.get_node(requested.cloud_unique_id(), &nodes);
    if (!msg.empty()) {
        return msg;
    }
    for (const auto& node : nodes) {
        if (matches_node(node.node_info, requested)) {
            cluster.set_cluster_id(node.cluster_id);
            cluster.set_cluster_name(node.cluster_name);
            return "";
        }
    }
    return "failed to find node to update: " + requested.ShortDebugString();
}

static std::string update_cluster_node_statuses(ClusterPB& cluster,
                                                const ClusterPB& requested_cluster,
                                                NodeStatusPB status) {
    const auto mtime = duration_cast<seconds>(system_clock::now().time_since_epoch()).count();
    auto* nodes = cluster.mutable_nodes();
    for (const auto& requested : requested_cluster.nodes()) {
        NodeInfoPB* matched = nullptr;
        for (auto& node : *nodes) {
            if (matches_node(node, requested)) {
                matched = &node;
                break;
            }
        }
        if (matched == nullptr) {
            return "failed to find node to update: " + requested.ShortDebugString();
        }
        matched->set_status(status);
        matched->set_mtime(mtime);
    }
    return "";
}

void handle_update_node_status(const std::string& instance_id, const AlterClusterRequest* request,
                               std::shared_ptr<ResourceManager> resource_mgr, NodeStatusPB status,
                               std::string& msg) {
    const auto& requested_cluster = request->cluster();
    resource_mgr->check_cluster_params_valid(requested_cluster, &msg, false, false);
    if (!msg.empty()) {
        LOG(WARNING) << msg;
        return;
    }
    if (requested_cluster.nodes().empty()) {
        msg = "no nodes to update";
        return;
    }

    ClusterInfo cluster;
    cluster.cluster.CopyFrom(requested_cluster);
    if (cluster.cluster.cluster_id().empty()) {
        // Older HTTP callers can identify the cluster through the node alone.
        msg = resolve_cluster_from_node(*resource_mgr, requested_cluster.nodes(0), cluster.cluster);
        if (!msg.empty()) {
            return;
        }
    }

    const auto& cluster_id = cluster.cluster.cluster_id();
    const auto& cluster_name = cluster.cluster.cluster_name();
    // HTTP-created clusters without a stored ID are distinguished by name.
    auto match_cluster = [&cluster_id, &cluster_name](const ClusterPB& candidate) {
        return candidate.cluster_id() == cluster_id &&
               (!cluster_id.empty() || candidate.cluster_name() == cluster_name);
    };
    auto update_nodes = [&requested_cluster, status](ClusterPB& current, std::vector<ClusterPB>&) {
        return update_cluster_node_statuses(current, requested_cluster, status);
    };

    // Publish only the final state: removing and re-adding nodes breaks instance lookup.
    msg = resource_mgr->update_cluster(instance_id, cluster, match_cluster, update_nodes,
                                       /*replace_if_existing_empty_target_cluster=*/false,
                                       /*allow_cluster_name_fallback=*/true);
}

void handle_rename_cluster(const std::string& instance_id, const ClusterInfo& cluster,
                           std::shared_ptr<ResourceManager> resource_mgr, bool replace,
                           std::string& msg, MetaServiceCode& code) {
    msg = resource_mgr->update_cluster(
            instance_id, cluster,
            [&](const ClusterPB& i) { return i.cluster_id() == cluster.cluster.cluster_id(); },
            [&](ClusterPB& c, std::vector<ClusterPB>& clusters_in_instance) {
                std::string msg;
                std::stringstream ss;
                std::set<std::string> cluster_names;
                for (auto cluster_in_instance : clusters_in_instance) {
                    cluster_names.emplace(cluster_in_instance.cluster_name());
                }
                auto it = cluster_names.find(cluster.cluster.cluster_name());
                LOG(INFO) << "cluster.cluster.cluster_name(): " << cluster.cluster.cluster_name();
                for (auto itt : cluster_names) {
                    LOG(INFO) << "instance's cluster name : " << itt;
                }
                if (it != cluster_names.end()) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    ss << "failed to rename cluster, a cluster with the same name already exists "
                          "in this instance, instance_id="
                       << instance_id << ", cluster_name=" << cluster.cluster.cluster_name();
                    msg = ss.str();
                    return msg;
                }
                if (c.cluster_name() == cluster.cluster.cluster_name()) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    ss << "failed to rename cluster, name equals original name, instance_id="
                       << instance_id << ", cluster_id=" << c.cluster_id()
                       << ", cluster_name=" << c.cluster_name();
                    msg = ss.str();
                    return msg;
                }
                c.set_cluster_name(cluster.cluster.cluster_name());
                return msg;
            },
            replace);
}

void handle_update_cluster_endpoint(const std::string& instance_id, const ClusterInfo& cluster,
                                    std::shared_ptr<ResourceManager> resource_mgr, std::string& msg,
                                    MetaServiceCode& code) {
    msg = resource_mgr->update_cluster(
            instance_id, cluster,
            [&](const ClusterPB& i) { return i.cluster_id() == cluster.cluster.cluster_id(); },
            [&](ClusterPB& c, std::vector<ClusterPB>&) {
                std::string msg;
                std::stringstream ss;
                if (!cluster.cluster.has_private_endpoint() ||
                    cluster.cluster.private_endpoint().empty()) {
                    code = MetaServiceCode::CLUSTER_ENDPOINT_MISSING;
                    ss << "missing private endpoint";
                    msg = ss.str();
                    return msg;
                }
                c.set_public_endpoint(cluster.cluster.public_endpoint());
                c.set_private_endpoint(cluster.cluster.private_endpoint());
                return msg;
            });
}

void handle_set_cluster_status(const std::string& instance_id, const ClusterInfo& cluster,
                               std::shared_ptr<ResourceManager> resource_mgr, std::string& msg,
                               MetaServiceCode& code) {
    msg = resource_mgr->update_cluster(
            instance_id, cluster,
            [&](const ClusterPB& i) { return i.cluster_id() == cluster.cluster.cluster_id(); },
            [&](ClusterPB& c, std::vector<ClusterPB>&) {
                std::string msg;
                std::stringstream ss;
                if (ClusterPB::COMPUTE != c.type()) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    ss << "just support set COMPUTE cluster status";
                    msg = ss.str();
                    return msg;
                }
                if (c.cluster_status() == cluster.cluster.cluster_status()) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    ss << "failed to set cluster status, status eq original status, original "
                          "cluster is "
                       << print_cluster_status(c.cluster_status());
                    msg = ss.str();
                    return msg;
                }
                // status from -> to
                std::set<std::pair<cloud::ClusterStatus, cloud::ClusterStatus>>
                        can_work_directed_edges {
                                {ClusterStatus::UNKNOWN, ClusterStatus::NORMAL},
                                {ClusterStatus::NORMAL, ClusterStatus::SUSPENDED},
                                {ClusterStatus::SUSPENDED, ClusterStatus::TO_RESUME},
                                {ClusterStatus::TO_RESUME, ClusterStatus::NORMAL},
                                {ClusterStatus::SUSPENDED, ClusterStatus::NORMAL},
                                {ClusterStatus::NORMAL, ClusterStatus::MANUAL_SHUTDOWN},
                                {ClusterStatus::MANUAL_SHUTDOWN, ClusterStatus::NORMAL},
                        };
                auto from = c.cluster_status();
                auto to = cluster.cluster.cluster_status();
                if (can_work_directed_edges.count({from, to}) == 0) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    ss << "failed to set cluster status, original cluster is "
                       << print_cluster_status(from) << " and want set "
                       << print_cluster_status(to);
                    msg = ss.str();
                    return msg;
                }
                c.set_cluster_status(cluster.cluster.cluster_status());
                return msg;
            });
}

void handle_alter_vcluster_info(const std::string& instance_id, const ClusterInfo& cluster,
                                std::shared_ptr<ResourceManager> resource_mgr, std::string& msg,
                                MetaServiceCode& code) {
    msg = resource_mgr->update_cluster(
            instance_id, cluster,
            [&](const ClusterPB& i) { return i.cluster_id() == cluster.cluster.cluster_id(); },
            [&](ClusterPB& c, std::vector<ClusterPB>& clusters_in_instance) {
                std::string msg;
                // Clear existing cluster names and set new ones if provided
                for (auto it = clusters_in_instance.begin(); it != clusters_in_instance.end();) {
                    if (c.cluster_name() == it->cluster_name()) {
                        it = clusters_in_instance.erase(it);
                    } else {
                        ++it;
                    }
                }
                if (cluster.cluster.cluster_names_size() > 0) {
                    c.clear_cluster_names(); // Clear existing cluster names
                    for (const auto& name : cluster.cluster.cluster_names()) {
                        auto [ret_code, msg] =
                                resource_mgr->validate_sub_clusters({name}, clusters_in_instance);
                        if (ret_code != MetaServiceCode::OK) {
                            LOG(WARNING) << msg;
                            return msg;
                        }
                        c.add_cluster_names(name); // Add each new name
                    }
                }

                // Check and set cluster policy if provided
                if (cluster.cluster.has_cluster_policy()) {
                    const auto& policy = cluster.cluster.cluster_policy();
                    if (policy.has_active_cluster_name()) {
                        auto [ret_code, msg] = resource_mgr->validate_sub_clusters(
                                {policy.active_cluster_name()}, clusters_in_instance);
                        if (ret_code != MetaServiceCode::OK) {
                            LOG(WARNING) << msg;
                            return msg;
                        }
                        c.mutable_cluster_policy()->set_active_cluster_name(
                                policy.active_cluster_name());
                    }

                    for (const auto& standby_name : policy.standby_cluster_names()) {
                        auto [ret_code, msg] = resource_mgr->validate_sub_clusters(
                                {standby_name}, clusters_in_instance);
                        if (ret_code != MetaServiceCode::OK) {
                            LOG(WARNING) << msg;
                            return msg;
                        }
                        c.mutable_cluster_policy()->clear_standby_cluster_names();
                        c.mutable_cluster_policy()->add_standby_cluster_names(standby_name);
                        // current just support one stadby;
                        break;
                    }

                    if (policy.has_type()) {
                        c.mutable_cluster_policy()->set_type(policy.type());
                    }

                    if (policy.has_failover_failure_threshold()) {
                        c.mutable_cluster_policy()->set_failover_failure_threshold(
                                policy.failover_failure_threshold());
                    }

                    if (policy.has_unhealthy_node_threshold_percent()) {
                        c.mutable_cluster_policy()->set_unhealthy_node_threshold_percent(
                                policy.unhealthy_node_threshold_percent());
                    }

                    if (!policy.cache_warmup_jobids().empty()) {
                        c.mutable_cluster_policy()->clear_cache_warmup_jobids();
                    }

                    for (const auto& warmup_jobid : policy.cache_warmup_jobids()) {
                        c.mutable_cluster_policy()->add_cache_warmup_jobids(warmup_jobid);
                    }
                }

                // Validate the virtual cluster after alterations
                if (!resource_mgr->validate_virtual_cluster(c, &msg)) {
                    return msg; // Return validation error
                }
                return msg; // Return success or empty message
            });
}

void handle_alter_properties(const std::string& instance_id, const ClusterInfo& cluster,
                             std::shared_ptr<ResourceManager> resource_mgr, std::string& msg,
                             MetaServiceCode& code) {
    msg = resource_mgr->update_cluster(
            instance_id, cluster,
            [&](const ClusterPB& i) { return i.cluster_id() == cluster.cluster.cluster_id(); },
            [&](ClusterPB& c, std::vector<ClusterPB>&) {
                std::string msg;
                std::stringstream ss;
                if (ClusterPB::COMPUTE != c.type()) {
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    ss << "just support set COMPUTE cluster status";
                    msg = ss.str();
                    return msg;
                }
                *c.mutable_properties() = cluster.cluster.properties();
                return msg;
            });
}

void MetaServiceImpl::alter_cluster(google::protobuf::RpcController* controller,
                                    const AlterClusterRequest* request,
                                    AlterClusterResponse* response,
                                    ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(alter_cluster, get);
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    instance_id = request->has_instance_id() ? request->instance_id() : "";

    if (!cloud_unique_id.empty() && instance_id.empty()) {
        auto [is_degraded_format, id] =
                ResourceManager::get_instance_id_by_cloud_unique_id(cloud_unique_id);
        if (config::enable_check_instance_id && is_degraded_format) {
            InstanceInfoPB instance;
            auto [code1, get_msg] = resource_mgr_->get_instance(nullptr, id, &instance);
            { TEST_SYNC_POINT_CALLBACK("is_instance_id_registered", &code1); }
            if (code1 == TxnErrorCode::TXN_KEY_NOT_FOUND) {
                msg = "use degraded format cloud_unique_id, but instance is not registered, "
                      "instance_id=" +
                      id;
                LOG(WARNING) << msg;
                code = MetaServiceCode::INVALID_ARGUMENT;
                return;
            }
            if (instance.has_status() && instance.status() == InstanceInfoPB::DELETED) {
                msg = "instance status has been set delete, plz check it, recycle_state=" +
                      InstanceRecycleState_Name(instance.recycle_state());
                LOG(WARNING) << "use degraded format cloud_unique_id, but check instance failed, "
                                "instance_id="
                             << id << " code=" << code1 << " info=" << get_msg
                             << " status=" << instance.status() << " recycle_state="
                             << InstanceRecycleState_Name(instance.recycle_state());
                LOG(WARNING) << msg;
                code = MetaServiceCode::INVALID_ARGUMENT;
                return;
            }
        }
        instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
        if (instance_id.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "empty instance_id";
            LOG(INFO) << msg;
            return;
        }
    }

    if (instance_id.empty() || !request->has_cluster()) {
        msg = "invalid request instance_id or cluster not given";
        code = MetaServiceCode::INVALID_ARGUMENT;
        return;
    }

    if (!request->has_op()) {
        msg = "op not given";
        code = MetaServiceCode::INVALID_ARGUMENT;
        return;
    }

    LOG(INFO) << "alter cluster instance_id=" << instance_id << " op=" << request->op();
    ClusterInfo cluster;
    cluster.cluster.CopyFrom(request->cluster());

    switch (request->op()) {
    case AlterClusterRequest::ADD_CLUSTER:
        handle_add_cluster(instance_id, cluster, resource_mgr(), msg, code);
        break;
    case AlterClusterRequest::DROP_CLUSTER:
        handle_drop_cluster(instance_id, cluster, resource_mgr(), msg, code);
        break;
    case AlterClusterRequest::UPDATE_CLUSTER_MYSQL_USER_NAME:
        handle_update_cluster_mySQL_username(instance_id, cluster, resource_mgr(), msg, code);
        break;
    case AlterClusterRequest::ADD_NODE:
        handle_add_node(instance_id, request, resource_mgr(), msg, code);
        break;
    case AlterClusterRequest::DROP_NODE:
        handle_drop_node(instance_id, request, resource_mgr(), msg, code);
        break;
    case AlterClusterRequest::DECOMMISSION_NODE:
        handle_update_node_status(instance_id, request, resource_mgr(),
                                  NodeStatusPB::NODE_STATUS_DECOMMISSIONING, msg);
        break;
    case AlterClusterRequest::NOTIFY_DECOMMISSIONED:
        handle_update_node_status(instance_id, request, resource_mgr(),
                                  NodeStatusPB::NODE_STATUS_DECOMMISSIONED, msg);
        break;
    case AlterClusterRequest::RENAME_CLUSTER: {
        // SQL mode, cluster cluster name eq empty cluster name, need drop empty cluster first.
        // but in http api, cloud control will drop empty cluster
        bool replace_if_existing_empty_target_cluster =
                request->has_replace_if_existing_empty_target_cluster()
                        ? request->replace_if_existing_empty_target_cluster()
                        : false;
        handle_rename_cluster(instance_id, cluster, resource_mgr(),
                              replace_if_existing_empty_target_cluster, msg, code);
        break;
    }
    case AlterClusterRequest::UPDATE_CLUSTER_ENDPOINT:
        handle_update_cluster_endpoint(instance_id, cluster, resource_mgr(), msg, code);
        break;
    case AlterClusterRequest::SET_CLUSTER_STATUS:
        handle_set_cluster_status(instance_id, cluster, resource_mgr(), msg, code);
        break;
    case AlterClusterRequest::ALTER_VCLUSTER_INFO:
        handle_alter_vcluster_info(instance_id, cluster, resource_mgr(), msg, code);
        break;
    case AlterClusterRequest::ALTER_PROPERTIES:
        handle_alter_properties(instance_id, cluster, resource_mgr(), msg, code);
        break;
    default:
        code = MetaServiceCode::INVALID_ARGUMENT;
        ss << "invalid request op, op=" << request->op();
        msg = ss.str();
        return;
    }

    if (!msg.empty() && code == MetaServiceCode::OK) {
        code = MetaServiceCode::INVALID_ARGUMENT;
    }

    // ugly but easy to repair
    // not change cloud.proto add err_code
    if (request->op() == AlterClusterRequest::DROP_NODE &&
        msg.find("not found") != std::string::npos) {
        // see convert_ms_code_to_http_code, reuse CLUSTER_NOT_FOUND, return http status code 404
        code = MetaServiceCode::CLUSTER_NOT_FOUND;
    }

    if (code != MetaServiceCode::OK) return;

    async_notify_refresh_instance(
            txn_kv_, request->instance_id(), /*include_self=*/false,
            [instance_id = request->instance_id()](const KVStats& stats) {
                if (config::use_detailed_metrics && !instance_id.empty()) {
                    g_bvar_rpc_kv_alter_cluster_get_bytes.put({instance_id}, stats.get_bytes);
                    g_bvar_rpc_kv_alter_cluster_get_counter.put({instance_id}, stats.get_counter);
                }
            });
}

void MetaServiceImpl::get_cluster(google::protobuf::RpcController* controller,
                                  const GetClusterRequest* request, GetClusterResponse* response,
                                  ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(get_cluster, get, put);
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    std::string cluster_id = request->has_cluster_id() ? request->cluster_id() : "";
    std::string cluster_name = request->has_cluster_name() ? request->cluster_name() : "";
    std::string mysql_user_name = request->has_mysql_user_name() ? request->mysql_user_name() : "";

    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud_unique_id must be given";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    const bool use_instance_fallback = instance_id.empty();
    if (use_instance_fallback) {
        if (request->has_instance_id()) {
            instance_id = request->instance_id();
            // FIXME(gavin): this mechanism benifits debugging and
            //               administration, is it dangerous?
            LOG(WARNING)
                    << "failed to resolve instance from cloud_unique_id, using given instance_id="
                    << instance_id;
        } else {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "empty instance_id";
            LOG(INFO) << msg;
            return;
        }
    }
    RPC_RATE_LIMIT(get_cluster)
    // ATTN: if the case that multiple conditions are satisfied, just use by this order:
    // cluster_id -> cluster_name -> mysql_user_name
    if (!cluster_id.empty()) {
        cluster_name = "";
        mysql_user_name = "";
    } else if (!cluster_name.empty()) {
        mysql_user_name = "";
    }

    bool get_all_cluster_info = false;
    // if cluster_id、cluster_name、mysql_user_name all empty, get this instance's all cluster info.
    if (cluster_id.empty() && cluster_name.empty() && mysql_user_name.empty()) {
        get_all_cluster_info = true;
    }

    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "failed to get instance_id from cloud_unique_id";
        return;
    }

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    if (use_instance_fallback &&
        !ResourceManager::accepts_cloud_unique_id(instance, cloud_unique_id, false)) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "unregistered or expired cloud_unique_id";
        return;
    }

    response->set_enable_storage_vault(instance.enable_storage_vault());
    if (instance.enable_storage_vault() &&
        std::find_if(instance.storage_vault_names().begin(), instance.storage_vault_names().end(),
                     [](const std::string& name) { return name == BUILT_IN_STORAGE_VAULT_NAME; }) ==
                instance.storage_vault_names().end()) {
        LOG_EVERY_N(INFO, 100) << "There is no builtin vault in instance "
                               << instance.instance_id();
    }

    auto get_cluster_mysql_user = [](const ClusterPB& c, std::set<std::string>* mysql_users) {
        for (int i = 0; i < c.mysql_user_name_size(); i++) {
            mysql_users->emplace(c.mysql_user_name(i));
        }
    };

    if (get_all_cluster_info) {
        response->mutable_cluster()->CopyFrom(instance.clusters());
        LOG_EVERY_N(INFO, 100) << "get all cluster info, " << msg;
    } else {
        bool is_instance_changed = false;
        for (int i = 0; i < instance.clusters_size(); ++i) {
            auto& c = instance.clusters(i);
            std::set<std::string> mysql_users;
            get_cluster_mysql_user(c, &mysql_users);
            // The last wins if add_cluster() does not ensure uniqueness of
            // cluster_id and cluster_name respectively
            if ((c.has_cluster_name() && c.cluster_name() == cluster_name) ||
                (c.has_cluster_id() && c.cluster_id() == cluster_id) ||
                mysql_users.count(mysql_user_name)) {
                // just one cluster
                response->add_cluster()->CopyFrom(c);
                LOG_EVERY_N(INFO, 100) << "found a cluster, instance_id=" << instance.instance_id()
                                       << " cluster=" << msg;
            }
        }
        if (is_instance_changed) {
            val = instance.SerializeAsString();
            if (val.empty()) {
                msg = "failed to serialize";
                code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
                return;
            }

            txn->put(key, val);
            LOG(INFO) << "put instance_id=" << instance_id << " instance_key=" << hex(key);
            err = txn->commit();
            if (err != TxnErrorCode::TXN_OK) {
                code = cast_as<ErrCategory::COMMIT>(err);
                msg = fmt::format("failed to commit kv txn, err={}", err);
                LOG(WARNING) << msg;
            }
        }
    }

    if (response->cluster().empty()) {
        msg = fmt::format("cluster not found in instance {}", instance_id);
        code = MetaServiceCode::CLUSTER_NOT_FOUND;
    }
    for (auto& cluster : *response->mutable_cluster()) {
        clear_rotation_history(cluster);
    }
} // get_cluster

void MetaServiceImpl::create_stage(::google::protobuf::RpcController* controller,
                                   const CreateStageRequest* request, CreateStageResponse* response,
                                   ::google::protobuf::Closure* done) {
    TEST_SYNC_POINT_CALLBACK("create_stage_sk_request", const_cast<CreateStageRequest**>(&request));
    RPC_PREPROCESS(create_stage, get, put);
    TEST_SYNC_POINT_RETURN_WITH_VOID("create_stage_sk_request_return");
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(create_stage)

    if (!request->has_stage()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "stage not set";
        return;
    }
    auto stage = request->stage();

    if (!stage.has_type()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "stage type not set";
        return;
    }

    if (stage.name().empty() && stage.type() == StagePB::EXTERNAL) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "stage name not set";
        return;
    }
    if (stage.stage_id().empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "stage id not set";
        return;
    }

    if (stage.type() == StagePB::INTERNAL) {
        if (stage.mysql_user_name().empty() || stage.mysql_user_id().empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            ss << "internal stage must have a mysql user name and id must be given, name size="
               << stage.mysql_user_name_size() << " id size=" << stage.mysql_user_id_size();
            msg = ss.str();
            LOG(WARNING) << msg;
            return;
        }
    }

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    VLOG_DEBUG << "config stages num=" << config::max_num_stages;
    if (instance.stages_size() >= config::max_num_stages) {
        code = MetaServiceCode::UNDEFINED_ERR;
        msg = "this instance has greater than config num stages";
        LOG(WARNING) << "can't create more than config num stages, and instance has "
                     << std::to_string(instance.stages_size());
        return;
    }

    // check if the stage exists
    for (int i = 0; i < instance.stages_size(); ++i) {
        auto& s = instance.stages(i);
        if (stage.type() == StagePB::INTERNAL) {
            // check all internal stage format is right
            if (s.type() == StagePB::INTERNAL && s.mysql_user_id_size() == 0) {
                LOG(WARNING) << "internal stage is missing a MySQL user ID, instance_id="
                             << instance_id << ", stage_id=" << s.stage_id();
            }

            if (s.type() == StagePB::INTERNAL &&
                (s.mysql_user_id(0) == stage.mysql_user_id(0) ||
                 s.mysql_user_name(0) == stage.mysql_user_name(0))) {
                code = MetaServiceCode::ALREADY_EXISTED;
                msg = "stage already exist";
                ss << "stage already exist, req user_name=" << stage.mysql_user_name(0)
                   << " existed user_name=" << s.mysql_user_name(0)
                   << "req user_id=" << stage.mysql_user_id(0)
                   << " existed user_id=" << s.mysql_user_id(0);
                return;
            }
        }

        if (stage.type() == StagePB::EXTERNAL) {
            if (s.name() == stage.name()) {
                code = MetaServiceCode::ALREADY_EXISTED;
                msg = "stage already exist";
                return;
            }
        }

        if (s.stage_id() == stage.stage_id()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "stage id is duplicated";
            return;
        }
    }

    if (stage.type() == StagePB::INTERNAL) {
        if (instance.obj_info_size() == 0) {
            LOG(WARNING) << "impossible, instance must have at least one obj_info.";
            code = MetaServiceCode::UNDEFINED_ERR;
            msg = "impossible, instance must have at least one obj_info.";
            return;
        }
        auto& lastest_obj = instance.obj_info()[instance.obj_info_size() - 1];
        // ${obj_prefix}/stage/{username}/{user_id}
        std::string mysql_user_name = stage.mysql_user_name(0);
        std::string prefix = fmt::format("{}/stage/{}/{}", lastest_obj.prefix(), mysql_user_name,
                                         stage.mysql_user_id(0));
        auto as = instance.add_stages();
        as->mutable_obj_info()->set_prefix(prefix);
        as->mutable_obj_info()->set_id(lastest_obj.id());
        as->add_mysql_user_name(mysql_user_name);
        as->add_mysql_user_id(stage.mysql_user_id(0));
        as->set_stage_id(stage.stage_id());
    } else if (stage.type() == StagePB::EXTERNAL) {
        if (!stage.has_obj_info()) {
            instance.add_stages()->CopyFrom(stage);
        } else {
            StagePB tmp_stage;
            tmp_stage.CopyFrom(stage);
            auto obj_info = tmp_stage.mutable_obj_info();
            EncryptionInfoPB encryption_info;
            AkSkPair cipher_ak_sk_pair;
            if (encrypt_ak_sk_helper(obj_info->ak(), obj_info->sk(), &encryption_info,
                                     &cipher_ak_sk_pair, code, msg) != 0) {
                return;
            }
            obj_info->set_ak(std::move(cipher_ak_sk_pair.first));
            obj_info->set_sk(std::move(cipher_ak_sk_pair.second));
            obj_info->mutable_encryption_info()->CopyFrom(encryption_info);
            instance.add_stages()->CopyFrom(tmp_stage);
        }
    }
    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return;
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_id=" << instance_id << " instance_key=" << hex(key)
              << " stage_id=" << stage.stage_id();
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
    }
}

void MetaServiceImpl::get_stage(google::protobuf::RpcController* controller,
                                const GetStageRequest* request, GetStageResponse* response,
                                ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(get_stage, get);
    TEST_SYNC_POINT_CALLBACK("stage_sk_response", &response);
    TEST_SYNC_POINT_RETURN_WITH_VOID("stage_sk_response_return");
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(get_stage)
    if (!request->has_type()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "stage type not set";
        return;
    }
    auto type = request->type();

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    if (type == StagePB::INTERNAL) {
        auto mysql_user_name = request->has_mysql_user_name() ? request->mysql_user_name() : "";
        if (mysql_user_name.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "mysql user name not set";
            return;
        }
        auto mysql_user_id = request->has_mysql_user_id() ? request->mysql_user_id() : "";
        if (mysql_user_id.empty()) {
            code = MetaServiceCode::INVALID_ARGUMENT;
            msg = "mysql user id not set";
            return;
        }

        // check mysql user_name has been created internal stage
        auto& stage = instance.stages();
        bool found = false;
        if (instance.obj_info_size() == 0) {
            LOG(WARNING) << "impossible, instance must have at least one obj_info.";
            code = MetaServiceCode::UNDEFINED_ERR;
            msg = "impossible, instance must have at least one obj_info.";
            return;
        }

        for (auto s : stage) {
            if (s.type() != StagePB::INTERNAL) {
                continue;
            }
            if (s.mysql_user_name().size() == 0 || s.mysql_user_id().size() == 0) {
                LOG(WARNING) << "impossible here, internal stage must have at least one user, "
                                "invalid stage="
                             << proto_to_json(s);
                continue;
            }
            if (s.mysql_user_name(0) == mysql_user_name) {
                StagePB stage_pb;
                // internal stage id is user_id, if user_id not eq internal stage's user_id, del it.
                // let fe create a new internal stage
                if (s.mysql_user_id(0) != mysql_user_id) {
                    LOG(INFO) << "ABA user=" << mysql_user_name
                              << " internal stage original user_id=" << s.mysql_user_id()[0]
                              << " rpc user_id=" << mysql_user_id
                              << " stage info=" << proto_to_json(s);
                    code = MetaServiceCode::STATE_ALREADY_EXISTED_FOR_USER;
                    msg = "aba user, drop stage and create a new one";
                    // response return to be dropped stage id.
                    stage_pb.CopyFrom(s);
                    response->add_stage()->CopyFrom(stage_pb);
                    return;
                }
                // find, use it stage prefix and id
                found = true;
                // get from internal stage
                int idx = stoi(s.obj_info().id());
                if (idx > instance.obj_info().size() || idx < 1) {
                    LOG(WARNING) << "invalid idx: " << idx;
                    code = MetaServiceCode::UNDEFINED_ERR;
                    msg = "impossible, id invalid";
                    return;
                }
                auto& old_obj = instance.obj_info()[idx - 1];

                stage_pb.mutable_obj_info()->set_ak(old_obj.ak());
                stage_pb.mutable_obj_info()->set_sk(old_obj.sk());
                if (old_obj.has_encryption_info()) {
                    AkSkPair plain_ak_sk_pair;
                    int ret = decrypt_ak_sk_helper(old_obj.ak(), old_obj.sk(),
                                                   old_obj.encryption_info(), &plain_ak_sk_pair,
                                                   code, msg);
                    if (ret != 0) return;
                    stage_pb.mutable_obj_info()->set_ak(std::move(plain_ak_sk_pair.first));
                    stage_pb.mutable_obj_info()->set_sk(std::move(plain_ak_sk_pair.second));
                }
                stage_pb.mutable_obj_info()->set_bucket(old_obj.bucket());
                stage_pb.mutable_obj_info()->set_endpoint(old_obj.endpoint());
                stage_pb.mutable_obj_info()->set_external_endpoint(old_obj.external_endpoint());
                stage_pb.mutable_obj_info()->set_region(old_obj.region());
                stage_pb.mutable_obj_info()->set_provider(old_obj.provider());
                stage_pb.mutable_obj_info()->set_prefix(s.obj_info().prefix());
                stage_pb.set_stage_id(s.stage_id());
                stage_pb.set_type(s.type());
                response->add_stage()->CopyFrom(stage_pb);
                return;
            }
        }
        if (!found) {
            LOG(INFO) << "user=" << mysql_user_name
                      << " not have a valid stage, rpc user_id=" << mysql_user_id;
            code = MetaServiceCode::STAGE_NOT_FOUND;
            msg = "stage not found, create a new one";
            return;
        }
    }

    // get all external stages for display, but don't show ak/sk, so there is no need to decrypt ak/sk.
    if (type == StagePB::EXTERNAL && !request->has_stage_name()) {
        for (int i = 0; i < instance.stages_size(); ++i) {
            auto& s = instance.stages(i);
            if (s.type() != StagePB::EXTERNAL) {
                continue;
            }
            response->add_stage()->CopyFrom(s);
        }
        return;
    }

    // get external stage with the specified stage name
    for (int i = 0; i < instance.stages_size(); ++i) {
        auto& s = instance.stages(i);
        if (s.type() == type && s.name() == request->stage_name()) {
            StagePB stage;
            stage.CopyFrom(s);
            if (!stage.has_access_type() || stage.access_type() == StagePB::AKSK) {
                stage.set_access_type(StagePB::AKSK);
                auto obj_info = stage.mutable_obj_info();
                if (obj_info->has_encryption_info()) {
                    AkSkPair plain_ak_sk_pair;
                    int ret = decrypt_ak_sk_helper(obj_info->ak(), obj_info->sk(),
                                                   obj_info->encryption_info(), &plain_ak_sk_pair,
                                                   code, msg);
                    if (ret != 0) return;
                    obj_info->set_ak(std::move(plain_ak_sk_pair.first));
                    obj_info->set_sk(std::move(plain_ak_sk_pair.second));
                }
            } else if (stage.access_type() == StagePB::BUCKET_ACL) {
                if (!instance.has_ram_user()) {
                    ss << "instance does not have ram user";
                    msg = ss.str();
                    code = MetaServiceCode::INVALID_ARGUMENT;
                    return;
                }
                if (instance.ram_user().has_encryption_info()) {
                    AkSkPair plain_ak_sk_pair;
                    int ret = decrypt_ak_sk_helper(
                            instance.ram_user().ak(), instance.ram_user().sk(),
                            instance.ram_user().encryption_info(), &plain_ak_sk_pair, code, msg);
                    if (ret != 0) return;
                    stage.mutable_obj_info()->set_ak(std::move(plain_ak_sk_pair.first));
                    stage.mutable_obj_info()->set_sk(std::move(plain_ak_sk_pair.second));
                } else {
                    stage.mutable_obj_info()->set_ak(instance.ram_user().ak());
                    stage.mutable_obj_info()->set_sk(instance.ram_user().sk());
                }
            } else if (stage.access_type() == StagePB::IAM) {
                std::string val;
                TxnErrorCode err = txn->get(system_meta_service_arn_info_key(), &val);
                if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
                    // For compatibility, use arn_info of config
                    stage.mutable_obj_info()->set_ak(config::arn_ak);
                    stage.mutable_obj_info()->set_sk(config::arn_sk);
                    stage.set_external_id(instance_id);
                } else if (err == TxnErrorCode::TXN_OK) {
                    RamUserPB iam_user;
                    if (!iam_user.ParseFromString(val)) {
                        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
                        msg = "failed to parse RamUserPB";
                        return;
                    }
                    AkSkPair plain_ak_sk_pair;
                    int ret = decrypt_ak_sk_helper(iam_user.ak(), iam_user.sk(),
                                                   iam_user.encryption_info(), &plain_ak_sk_pair,
                                                   code, msg);
                    if (ret != 0) return;
                    stage.mutable_obj_info()->set_ak(std::move(plain_ak_sk_pair.first));
                    stage.mutable_obj_info()->set_sk(std::move(plain_ak_sk_pair.second));
                    stage.set_external_id(instance_id);
                } else {
                    code = cast_as<ErrCategory::READ>(err);
                    ss << "failed to get arn_info_key, err=" << err;
                    msg = ss.str();
                    return;
                }
            }
            response->add_stage()->CopyFrom(stage);
            return;
        }
    }

    msg = "stage not found";
    code = MetaServiceCode::STAGE_NOT_FOUND;
}

void MetaServiceImpl::drop_stage(google::protobuf::RpcController* controller,
                                 const DropStageRequest* request, DropStageResponse* response,
                                 ::google::protobuf::Closure* done) {
    StopWatch sw;
    auto ctrl = static_cast<brpc::Controller*>(controller);
    LOG(INFO) << "begin drop_stage remote_caller=" << ctrl->remote_side()
              << " stage_name=" << request->stage_name();
    brpc::ClosureGuard closure_guard(done);
    int ret = 0;
    MetaServiceCode code = MetaServiceCode::OK;
    std::string msg = "OK";
    std::string instance_id;
    bool drop_request = false;
    DORIS_CLOUD_DEFER {
        response->mutable_status()->set_code(code);
        response->mutable_status()->set_msg(msg);
        LOG(INFO) << (ret == 0 ? "succ to " : "failed to ") << __PRETTY_FUNCTION__ << " "
                  << ctrl->remote_side() << " " << msg;
        closure_guard.reset(nullptr);
        if (config::use_detailed_metrics && !instance_id.empty() && !drop_request) {
            g_bvar_ms_drop_stage.put(instance_id, sw.elapsed_us());
        }
    };

    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(drop_stage)

    if (!request->has_type()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "stage type not set";
        return;
    }
    auto type = request->type();

    if (type == StagePB::EXTERNAL && request->stage_name().empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "external stage but not set stage name";
        return;
    }

    if (type == StagePB::INTERNAL && request->mysql_user_id().empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "internal stage but not set user id";
        return;
    }

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }

    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);
    std::stringstream ss;
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    StagePB stage;
    int idx = -1;
    for (int i = 0; i < instance.stages_size(); ++i) {
        auto& s = instance.stages(i);
        if ((type == StagePB::INTERNAL && s.type() == StagePB::INTERNAL &&
             s.mysql_user_id(0) == request->mysql_user_id()) ||
            (type == StagePB::EXTERNAL && s.type() == StagePB::EXTERNAL &&
             s.name() == request->stage_name())) {
            idx = i;
            stage = s;
            break;
        }
    }
    if (idx == -1) {
        msg = "stage not found";
        code = MetaServiceCode::STAGE_NOT_FOUND;
        return;
    }

    auto& stages = const_cast<std::decay_t<decltype(instance.stages())>&>(instance.stages());
    stages.DeleteSubrange(idx, 1); // Remove it
    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return;
    }
    txn->put(key, val);
    LOG(INFO) << "put instance_id=" << instance_id << " instance_key=" << hex(key)
              << " stage_id=" << stage.stage_id();

    std::string key1;
    std::string val1;
    if (type == StagePB::INTERNAL) {
        RecycleStageKeyInfo recycle_stage_key_info {instance_id, stage.stage_id()};
        recycle_stage_key(recycle_stage_key_info, &key1);
        RecycleStagePB recycle_stage;
        recycle_stage.set_instance_id(instance_id);
        recycle_stage.set_reason(request->reason());
        recycle_stage.mutable_stage()->CopyFrom(stage);
        val1 = recycle_stage.SerializeAsString();
        if (val1.empty()) {
            msg = "failed to serialize";
            code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
            return;
        }
        txn->put(key1, val1);
    }

    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
    }
}

void MetaServiceImpl::get_iam(google::protobuf::RpcController* controller,
                              const GetIamRequest* request, GetIamResponse* response,
                              ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(get_iam, get);
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(get_iam)

    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);

    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }

    val.clear();
    err = txn->get(system_meta_service_arn_info_key(), &val);
    if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
        // For compatibility, use arn_info of config
        RamUserPB iam_user;
        iam_user.set_user_id(config::arn_id);
        iam_user.set_external_id(instance_id);
        iam_user.set_ak(config::arn_ak);
        iam_user.set_sk(config::arn_sk);
        response->mutable_iam_user()->CopyFrom(iam_user);
    } else if (err == TxnErrorCode::TXN_OK) {
        RamUserPB iam_user;
        if (!iam_user.ParseFromString(val)) {
            code = MetaServiceCode::PROTOBUF_PARSE_ERR;
            msg = "failed to parse RamUserPB";
            return;
        }
        AkSkPair plain_ak_sk_pair;
        int ret = decrypt_ak_sk_helper(iam_user.ak(), iam_user.sk(), iam_user.encryption_info(),
                                       &plain_ak_sk_pair, code, msg);
        if (ret != 0) return;
        iam_user.set_external_id(instance_id);
        iam_user.set_ak(std::move(plain_ak_sk_pair.first));
        iam_user.set_sk(std::move(plain_ak_sk_pair.second));
        response->mutable_iam_user()->CopyFrom(iam_user);
    } else {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get arn_info_key, err=" << err;
        msg = ss.str();
        return;
    }

    if (instance.has_ram_user()) {
        RamUserPB ram_user;
        ram_user.CopyFrom(instance.ram_user());
        if (ram_user.has_encryption_info()) {
            AkSkPair plain_ak_sk_pair;
            int ret = decrypt_ak_sk_helper(ram_user.ak(), ram_user.sk(), ram_user.encryption_info(),
                                           &plain_ak_sk_pair, code, msg);
            if (ret != 0) return;
            ram_user.set_ak(std::move(plain_ak_sk_pair.first));
            ram_user.set_sk(std::move(plain_ak_sk_pair.second));
        }
        response->mutable_ram_user()->CopyFrom(ram_user);
    }
}

void MetaServiceImpl::alter_ram_user(google::protobuf::RpcController* controller,
                                     const AlterRamUserRequest* request,
                                     AlterRamUserResponse* response,
                                     ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(alter_ram_user, get, put);
    instance_id = request->has_instance_id() ? request->instance_id() : "";
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        return;
    }
    if (!request->has_ram_user()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "ram_user is required";
        return;
    }
    if (auto fields = empty_ram_user_fields(request->ram_user()); !fields.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "ram_user fields must not be empty: " + fields;
        return;
    }
    auto& ram_user = request->ram_user();
    RPC_RATE_LIMIT(alter_ram_user)
    InstanceKeyInfo key_info {instance_id};
    std::string key;
    std::string val;
    instance_key(key_info, &key);

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    err = txn->get(key, &val);
    LOG(INFO) << "get instance_key=" << hex(key);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get instance, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }
    InstanceInfoPB instance;
    if (!instance.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse InstanceInfoPB";
        return;
    }
    if (instance.status() == InstanceInfoPB::DELETED) {
        code = MetaServiceCode::CLUSTER_NOT_FOUND;
        msg = "instance status has been set delete, plz check it";
        return;
    }
    if (instance.has_ram_user()) {
        LOG(WARNING) << "instance has ram user. instance_id=" << instance_id
                     << ", ram_user_id=" << ram_user.user_id();
    }
    EncryptionInfoPB encryption_info;
    AkSkPair cipher_ak_sk_pair;
    if (encrypt_ak_sk_helper(ram_user.ak(), ram_user.sk(), &encryption_info, &cipher_ak_sk_pair,
                             code, msg) != 0) {
        return;
    }
    RamUserPB new_ram_user;
    new_ram_user.CopyFrom(ram_user);
    new_ram_user.set_user_id(ram_user.user_id());
    new_ram_user.set_ak(std::move(cipher_ak_sk_pair.first));
    new_ram_user.set_sk(std::move(cipher_ak_sk_pair.second));
    new_ram_user.mutable_encryption_info()->CopyFrom(encryption_info);
    instance.mutable_ram_user()->CopyFrom(new_ram_user);
    val = instance.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return;
    }
    txn->atomic_add(system_meta_service_instance_update_key(), 1);
    txn->put(key, val);
    LOG(INFO) << "put instance_id=" << instance_id << " instance_key=" << hex(key);
    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
    }
}

void MetaServiceImpl::begin_copy(google::protobuf::RpcController* controller,
                                 const BeginCopyRequest* request, BeginCopyResponse* response,
                                 ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(begin_copy, get, put);
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(begin_copy)
    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }

    // copy job key
    CopyJobKeyInfo key_info {instance_id, request->stage_id(), request->table_id(),
                             request->copy_id(), request->group_id()};
    std::string key;
    std::string val;
    copy_job_key(key_info, &key);
    // copy job value
    CopyJobPB copy_job;
    copy_job.set_stage_type(request->stage_type());
    copy_job.set_job_status(CopyJobPB::LOADING);
    copy_job.set_start_time_ms(request->start_time_ms());
    copy_job.set_timeout_time_ms(request->timeout_time_ms());

    std::vector<std::pair<std::string, std::string>> copy_files;
    auto& object_files = request->object_files();
    int file_num = 0;
    size_t file_size = 0;
    size_t file_meta_size = 0;
    for (auto i = 0; i < object_files.size(); ++i) {
        auto& file = object_files.at(i);
        // 1. get copy file kv to check if file is loading or loaded
        CopyFileKeyInfo file_key_info {instance_id, request->stage_id(), request->table_id(),
                                       file.relative_path(), file.etag()};
        std::string file_key;
        copy_file_key(file_key_info, &file_key);
        std::string file_val;
        TxnErrorCode err = txn->get(file_key, &file_val);
        if (err == TxnErrorCode::TXN_OK) { // found key
            continue;
        } else if (err != TxnErrorCode::TXN_KEY_NOT_FOUND) { // error
            code = cast_as<ErrCategory::READ>(err);
            msg = fmt::format("failed to get copy file, err={}", err);
            LOG(WARNING) << msg;
            return;
        }
        // 2. check if reach any limit
        ++file_num;
        file_size += file.size();
        file_meta_size += file.ByteSizeLong();
        if (file_num > 1 &&
            ((request->file_num_limit() > 0 && file_num > request->file_num_limit()) ||
             (request->file_size_limit() > 0 && file_size > request->file_size_limit()) ||
             (request->file_meta_size_limit() > 0 &&
              file_meta_size > request->file_meta_size_limit()))) {
            break;
        }
        // 3. put copy file kv
        CopyFilePB copy_file;
        copy_file.set_copy_id(request->copy_id());
        copy_file.set_group_id(request->group_id());
        std::string copy_file_val = copy_file.SerializeAsString();
        if (copy_file_val.empty()) {
            msg = "failed to serialize";
            code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
            return;
        }
        copy_files.emplace_back(std::move(file_key), std::move(copy_file_val));
        // 3. add file to copy job value
        copy_job.add_object_files()->CopyFrom(file);
        response->add_filtered_object_files()->CopyFrom(file);
    }

    if (file_num == 0) {
        return;
    }

    val = copy_job.SerializeAsString();
    if (val.empty()) {
        msg = "failed to serialize";
        code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
        return;
    }
    // put copy job
    txn->put(key, val);
    LOG(INFO) << "put copy_job_key=" << hex(key);
    // put copy file
    for (const auto& [k, v] : copy_files) {
        txn->put(k, v);
        LOG(INFO) << "put copy_file_key=" << hex(k);
    }

    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
    }
}

void MetaServiceImpl::finish_copy(google::protobuf::RpcController* controller,
                                  const FinishCopyRequest* request, FinishCopyResponse* response,
                                  ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(finish_copy, get, put, del);
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(finish_copy)

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }

    // copy job key
    CopyJobKeyInfo key_info {instance_id, request->stage_id(), request->table_id(),
                             request->copy_id(), request->group_id()};
    std::string key;
    std::string val;
    copy_job_key(key_info, &key);
    err = txn->get(key, &val);
    LOG(INFO) << "get copy_job_key=" << hex(key);

    if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) { // not found
        code = MetaServiceCode::COPY_JOB_NOT_FOUND;
        ss << "copy job does not found";
        msg = ss.str();
        return;
    } else if (err != TxnErrorCode::TXN_OK) { // error
        code = cast_as<ErrCategory::READ>(err);
        ss << "failed to get copy_job, instance_id=" << instance_id << " err=" << err;
        msg = ss.str();
        return;
    }

    CopyJobPB copy_job;
    if (!copy_job.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse CopyJobPB";
        return;
    }

    std::vector<std::string> copy_files;
    if (request->action() == FinishCopyRequest::COMMIT) {
        // 1. update copy job status from Loading to Finish
        copy_job.set_job_status(CopyJobPB::FINISH);
        if (request->has_finish_time_ms()) {
            copy_job.set_finish_time_ms(request->finish_time_ms());
        }
        val = copy_job.SerializeAsString();
        if (val.empty()) {
            msg = "failed to serialize";
            code = MetaServiceCode::PROTOBUF_SERIALIZE_ERR;
            return;
        }
        txn->put(key, val);
        LOG(INFO) << "put copy_job_key=" << hex(key);
    } else if (request->action() == FinishCopyRequest::ABORT ||
               request->action() == FinishCopyRequest::REMOVE) {
        // 1. remove copy job kv
        // 2. remove copy file kvs
        txn->remove(key);
        LOG(INFO) << (request->action() == FinishCopyRequest::ABORT ? "abort" : "remove")
                  << " copy_job_key=" << hex(key);
        for (const auto& file : copy_job.object_files()) {
            // copy file key
            CopyFileKeyInfo file_key_info {instance_id, request->stage_id(), request->table_id(),
                                           file.relative_path(), file.etag()};
            std::string file_key;
            copy_file_key(file_key_info, &file_key);
            copy_files.emplace_back(std::move(file_key));
        }
        for (const auto& k : copy_files) {
            txn->remove(k);
            LOG(INFO) << "remove copy_file_key=" << hex(k);
        }
    } else {
        msg = "Unhandled action";
        code = MetaServiceCode::UNDEFINED_ERR;
        return;
    }

    err = txn->commit();
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::COMMIT>(err);
        msg = fmt::format("failed to commit kv txn, err={}", err);
        LOG(WARNING) << msg;
    }
}

void MetaServiceImpl::get_copy_job(google::protobuf::RpcController* controller,
                                   const GetCopyJobRequest* request, GetCopyJobResponse* response,
                                   ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(get_copy_job, get);
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }

    CopyJobKeyInfo key_info {instance_id, request->stage_id(), request->table_id(),
                             request->copy_id(), request->group_id()};
    std::string key;
    copy_job_key(key_info, &key);
    std::string val;
    err = txn->get(key, &val);
    if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) { // not found key
        return;
    } else if (err != TxnErrorCode::TXN_OK) { // error
        code = cast_as<ErrCategory::READ>(err);
        msg = fmt::format("failed to get copy job, err={}", err);
        LOG(WARNING) << msg << " err=" << err;
        return;
    }
    CopyJobPB copy_job;
    if (!copy_job.ParseFromString(val)) {
        code = MetaServiceCode::PROTOBUF_PARSE_ERR;
        msg = "failed to parse CopyJobPB";
        return;
    }
    response->mutable_copy_job()->CopyFrom(copy_job);
}

void MetaServiceImpl::get_copy_files(google::protobuf::RpcController* controller,
                                     const GetCopyFilesRequest* request,
                                     GetCopyFilesResponse* response,
                                     ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(get_copy_files, get);
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(get_copy_files)

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }

    CopyJobKeyInfo key_info0 {instance_id, request->stage_id(), request->table_id(), "", 0};
    CopyJobKeyInfo key_info1 {instance_id, request->stage_id(), request->table_id() + 1, "", 0};
    std::string key0;
    std::string key1;
    copy_job_key(key_info0, &key0);
    copy_job_key(key_info1, &key1);
    std::unique_ptr<RangeGetIterator> it;
    while (it == nullptr /* may be not init */ || it->more()) {
        TxnErrorCode err = txn->get(key0, key1, &it);
        if (err != TxnErrorCode::TXN_OK) {
            code = cast_as<ErrCategory::READ>(err);
            msg = fmt::format("failed to get copy jobs, err={}", err);
            LOG(WARNING) << msg << " err=" << err;
            return;
        }

        while (it->has_next()) {
            auto [k, v] = it->next();
            if (!it->has_next()) key0 = k;
            CopyJobPB copy_job;
            if (!copy_job.ParseFromArray(v.data(), v.size())) {
                code = MetaServiceCode::PROTOBUF_PARSE_ERR;
                msg = "failed to parse CopyJobPB";
                return;
            }
            // TODO check if job is timeout
            for (const auto& file : copy_job.object_files()) {
                response->add_object_files()->CopyFrom(file);
            }
        }
        key0.push_back('\x00');
    }
}

void MetaServiceImpl::filter_copy_files(google::protobuf::RpcController* controller,
                                        const FilterCopyFilesRequest* request,
                                        FilterCopyFilesResponse* response,
                                        ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(filter_copy_files, get);
    std::string cloud_unique_id = request->has_cloud_unique_id() ? request->cloud_unique_id() : "";
    if (cloud_unique_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud unique id not set";
        return;
    }

    instance_id = get_instance_id(resource_mgr_, cloud_unique_id);
    if (instance_id.empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "empty instance_id";
        LOG(INFO) << msg;
        return;
    }
    RPC_RATE_LIMIT(filter_copy_files)

    TxnErrorCode err = txn_kv_->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        code = cast_as<ErrCategory::CREATE>(err);
        msg = "failed to create txn";
        LOG(WARNING) << msg << " err=" << err;
        return;
    }

    std::vector<ObjectFilePB> filter_files;
    for (auto i = 0; i < request->object_files().size(); ++i) {
        auto& file = request->object_files().at(i);
        // 1. get copy file kv to check if file is loading or loaded
        CopyFileKeyInfo file_key_info {instance_id, request->stage_id(), request->table_id(),
                                       file.relative_path(), file.etag()};
        std::string file_key;
        copy_file_key(file_key_info, &file_key);
        std::string file_val;
        TxnErrorCode err = txn->get(file_key, &file_val);
        if (err == TxnErrorCode::TXN_OK) { // found key
            continue;
        } else if (err != TxnErrorCode::TXN_KEY_NOT_FOUND) { // error
            msg = fmt::format("failed to get copy file, err={}", err);
            LOG(WARNING) << msg << " err=" << err;
            return;
        } else {
            response->add_object_files()->CopyFrom(file);
        }
    }
}

void MetaServiceImpl::get_cluster_status(google::protobuf::RpcController* controller,
                                         const GetClusterStatusRequest* request,
                                         GetClusterStatusResponse* response,
                                         ::google::protobuf::Closure* done) {
    RPC_PREPROCESS(get_cluster_status, get);
    if (request->instance_ids().empty() && request->cloud_unique_ids().empty()) {
        code = MetaServiceCode::INVALID_ARGUMENT;
        msg = "cloud_unique_ids or instance_ids must be given, instance_ids.size: " +
              std::to_string(request->instance_ids().size()) +
              " cloud_unique_ids.size: " + std::to_string(request->cloud_unique_ids().size());
        return;
    }

    std::vector<std::string> instance_ids;
    instance_ids.reserve(
            std::max(request->instance_ids().size(), request->cloud_unique_ids().size()));

    // priority use instance_ids
    if (!request->instance_ids().empty()) {
        std::for_each(request->instance_ids().begin(), request->instance_ids().end(),
                      [&](const auto& it) { instance_ids.emplace_back(it); });
    } else if (!request->cloud_unique_ids().empty()) {
        std::for_each(request->cloud_unique_ids().begin(), request->cloud_unique_ids().end(),
                      [&](const auto& it) {
                          std::string instance_id = get_instance_id(resource_mgr_, it);
                          if (instance_id.empty()) {
                              LOG(INFO) << "failed to get instance_id from cloud_unique_id";
                              return;
                          }
                          instance_ids.emplace_back(instance_id);
                      });
    }

    if (instance_ids.empty()) {
        LOG(INFO) << "can't get valid instanceids";
        return;
    }
    bool has_filter = request->has_status();

    RPC_RATE_LIMIT(get_cluster_status)

    auto get_clusters_info = [this, &request, &response,
                              &has_filter](const std::string& instance_id) {
        InstanceKeyInfo key_info {instance_id};
        std::string key;
        std::string val;
        instance_key(key_info, &key);

        std::unique_ptr<Transaction> txn;
        TxnErrorCode err = txn_kv_->create_txn(&txn);
        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "failed to create txn err=" << err;
            return;
        }
        DORIS_CLOUD_DEFER {
            if (config::use_detailed_metrics && txn != nullptr) {
                g_bvar_rpc_kv_get_cluster_status_get_bytes.put({instance_id}, txn->get_bytes());
                g_bvar_rpc_kv_get_cluster_status_get_counter.put({instance_id},
                                                                 txn->num_get_keys());
            }
        };
        err = txn->get(key, &val);
        LOG(INFO) << "get instance_key=" << hex(key);

        if (err != TxnErrorCode::TXN_OK) {
            LOG(WARNING) << "failed to get instance, instance_id=" << instance_id << " err=" << err;
            return;
        }
        InstanceInfoPB instance;
        if (!instance.ParseFromString(val)) {
            LOG(WARNING) << "failed to parse InstanceInfoPB";
            return;
        }
        GetClusterStatusResponse::GetClusterStatusResponseDetail detail;
        detail.set_instance_id(instance_id);
        for (auto& cluster : instance.clusters()) {
            if (cluster.type() != ClusterPB::COMPUTE) {
                continue;
            }
            ClusterPB pb;
            pb.set_cluster_name(cluster.cluster_name());
            pb.set_cluster_id(cluster.cluster_id());
            if (has_filter && request->status() != cluster.cluster_status()) {
                continue;
            }
            // for compatible
            if (cluster.has_cluster_status()) {
                pb.set_cluster_status(cluster.cluster_status());
            } else {
                pb.set_cluster_status(ClusterStatus::NORMAL);
            }
            if (cluster.has_mtime()) {
                pb.set_mtime(cluster.mtime());
            }
            detail.add_clusters()->CopyFrom(pb);
        }
        if (detail.clusters().size() == 0) {
            return;
        }
        response->add_details()->CopyFrom(detail);
    };

    std::for_each(instance_ids.begin(), instance_ids.end(), get_clusters_info);

    // Resolve the requesting node's cluster_id from cloud_unique_id
    if (!request->cloud_unique_ids().empty()) {
        const auto& cloud_unique_id = request->cloud_unique_ids(0);
        std::vector<NodeInfo> nodes;
        std::string node_err = resource_mgr_->get_node(cloud_unique_id, &nodes);
        if (node_err.empty() && !nodes.empty()) {
            response->set_requester_cluster_id(nodes[0].cluster_id);
        }
    }

    msg = proto_to_json(*response);
}

void notify_refresh_instance(std::shared_ptr<TxnKv> txn_kv, const std::string& instance_id,
                             KVStats* stats, bool include_self) {
    if (!config::enable_notify_instance_update) {
        LOG(INFO) << "notify_refresh_instance is disabled";
        return;
    }

    LOG(INFO) << "begin notify_refresh_instance, include_self=" << include_self;
    TEST_SYNC_POINT_RETURN_WITH_VOID("notify_refresh_instance_return");
    std::unique_ptr<Transaction> txn;
    TxnErrorCode err = txn_kv->create_txn(&txn);
    if (err != TxnErrorCode::TXN_OK) {
        LOG(WARNING) << "failed to create txn err=" << err;
        return;
    }
    std::string key = system_meta_service_registry_key();
    std::string val;
    err = txn->get(key, &val);
    if (stats) {
        stats->get_counter++;
    }
    if (err != TxnErrorCode::TXN_OK) {
        LOG(WARNING) << "failed to get server registry"
                     << " err=" << err;
        return;
    }
    if (stats) {
        stats->get_bytes += val.size() + key.size();
    }
    std::string self_endpoint =
            config::hostname.empty() ? get_local_ip(config::priority_networks) : config::hostname;
    self_endpoint = fmt::format("{}:{}", self_endpoint, config::brpc_listen_port);
    ServiceRegistryPB reg;
    reg.ParseFromString(val);

    brpc::ChannelOptions options;
    options.connection_type = brpc::ConnectionType::CONNECTION_TYPE_SHORT;
    if (!client::configure_meta_service_channel_options(&options)) {
        LOG(WARNING) << "failed to configure internal meta-service channel";
        return;
    }

    static std::unordered_map<std::string, std::shared_ptr<MetaService_Stub>> stubs;
    static std::mutex mtx;

    std::vector<bthread_t> btids;
    btids.reserve(reg.items_size());
    for (int i = 0; i < reg.items_size(); ++i) {
        int ret = 0;
        auto& e = reg.items(i);
        std::string endpoint;
        if (e.has_host()) {
            endpoint = fmt::format("{}:{}", e.host(), e.port());
        } else {
            endpoint = fmt::format("{}:{}", e.ip(), e.port());
        }
        if (endpoint == self_endpoint && !include_self) continue;

        // Prepare stub
        std::shared_ptr<MetaService_Stub> stub;
        do {
            std::lock_guard l(mtx);
            if (auto it = stubs.find(endpoint); it != stubs.end()) {
                stub = it->second;
                break;
            }
            auto channel = std::make_unique<brpc::Channel>();
            ret = channel->Init(endpoint.c_str(), &options);
            if (ret != 0) {
                LOG(WARNING) << "fail to init brpc channel, endpoint=" << endpoint;
                break;
            }
            stub = std::make_shared<MetaService_Stub>(channel.release(),
                                                      google::protobuf::Service::STUB_OWNS_CHANNEL);
        } while (false);
        if (ret != 0) continue;

        // Issue RPC
        auto f = new std::function<void()>([instance_id, stub, endpoint] {
            int num_try = 0;
            bool succ = false;
            while (num_try++ < 3) {
                brpc::Controller cntl;
                cntl.set_timeout_ms(3000);
                AlterInstanceRequest req;
                AlterInstanceResponse res;
                req.set_instance_id(instance_id);
                req.set_op(AlterInstanceRequest::REFRESH);
                stub->alter_instance(&cntl, &req, &res, nullptr);
                if (cntl.Failed()) {
                    LOG_WARNING("issue refresh instance rpc")
                            .tag("endpoint", endpoint)
                            .tag("num_try", num_try)
                            .tag("code", cntl.ErrorCode())
                            .tag("msg", cntl.ErrorText());
                } else {
                    succ = res.status().code() == MetaServiceCode::OK;
                    LOG(INFO) << (succ ? "succ" : "failed")
                              << " to issue refresh_instance rpc, num_try=" << num_try
                              << " endpoint=" << endpoint << " response=" << proto_to_json(res);
                    if (succ) return;
                }
                bthread_usleep(300000);
            }
            if (succ) return;
            LOG(WARNING) << "failed to refresh finally, it may left the system inconsistent,"
                         << " tired=" << num_try;
        });
        bthread_t bid;
        ret = bthread_start_background(&bid, nullptr, run_bthread_work, f);
        if (ret != 0) continue;
        btids.emplace_back(bid);
    } // for
    for (auto& i : btids) bthread_join(i, nullptr);
    LOG(INFO) << "finish notify_refresh_instance, num_items=" << reg.items_size();
}

std::pair<MetaServiceCode, std::string> MetaServiceImpl::rotate_cloud_unique_id(
        const std::vector<RotateCloudUniqueIdNodeReq>& req_nodes, int64_t grace_period_seconds,
        std::vector<RotateCloudUniqueIdNodeResult>* result) {
    std::vector<std::string> instances_to_notify;
    auto status = resource_mgr_->rotate_cloud_unique_id(req_nodes, grace_period_seconds, result,
                                                        &instances_to_notify);
    for (const auto& inst_id : instances_to_notify) {
        async_notify_refresh_instance(txn_kv_, inst_id, /*include_self=*/false);
    }
    return status;
}

} // namespace doris::cloud
