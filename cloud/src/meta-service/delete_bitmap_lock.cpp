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

#include "meta-service/delete_bitmap_lock.h"

#include <fmt/core.h>

#include <algorithm>
#include <chrono>
#include <random>
#include <shared_mutex>
#include <string_view>

#include "common/config.h"
#include "cpp/sync_point.h"
#include "meta-service/meta_service.h"
#include "meta-store/keys.h"
#include "meta-store/txn_kv.h"
#include "meta-store/txn_kv_error.h"

namespace doris::cloud {

const char* delete_bitmap_lock_protocol_name(DeleteBitmapLockProtocol protocol) {
    return protocol == DeleteBitmapUpdateLockPB::V2 ? "v2" : "v1";
}

static DeleteBitmapLockProtocol legacy_protocol(const std::string& instance_id) {
    std::shared_lock guard(*config::get_mutable_string_config_lock());
    std::string_view white_list = config::delete_bitmap_lock_v2_white_list;
    if (white_list == "*") {
        return DeleteBitmapUpdateLockPB::V2;
    }
    // Keep the existing allowlist trimming rules.
    constexpr std::string_view trim_chars = "/ \t";
    while (!white_list.empty()) {
        const auto separator = white_list.find(';');
        const auto entry = white_list.substr(0, separator);
        const auto first = entry.find_first_not_of(trim_chars);
        if (first != std::string_view::npos &&
            entry.substr(first, entry.find_last_not_of(trim_chars) - first + 1) == instance_id) {
            return DeleteBitmapUpdateLockPB::V2;
        }
        if (separator == std::string_view::npos) {
            break;
        }
        white_list.remove_prefix(separator + 1);
    }
    return DeleteBitmapUpdateLockPB::V1;
}

DeleteBitmapLockProtocol get_delete_bitmap_lock_target_protocol(const std::string& instance_id) {
    if (config::use_delete_bitmap_lock_random_version) {
        static thread_local std::mt19937 random(std::random_device {}());
        return std::bernoulli_distribution(0.5)(random) ? DeleteBitmapUpdateLockPB::V2
                                                        : DeleteBitmapUpdateLockPB::V1;
    }
    // Keep selecting the old protocol until every MS and Recycler can interpret
    // both persisted protocols. A subsequent release can select V2 here.
    return legacy_protocol(instance_id);
}

static bool is_v2_job_lock(const DeleteBitmapUpdateLockPB& lock) {
    return lock.protocol_version() == DeleteBitmapUpdateLockPB::V2 &&
           is_job_delete_bitmap_lock_id(lock.lock_id());
}

static MetaServiceCode read_table_lock(Transaction& txn, const std::string& instance_id,
                                       const std::string& key, DeleteBitmapUpdateLockPB& lock,
                                       std::string& msg, bool check_holder = false) {
    std::string value;
    auto err = txn.get(key, &value);
    if (check_holder) {
        TEST_SYNC_POINT_CALLBACK("check_delete_bitmap_lock.inject_get_lock_key_err", &err);
    }
    if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
        msg = "delete bitmap table lock not found";
        return MetaServiceCode::LOCK_EXPIRED;
    }
    if (err != TxnErrorCode::TXN_OK) {
        msg = fmt::format("failed to read delete bitmap table lock, err={}", err);
        return cast_as<ErrCategory::READ>(err);
    }
    if (!lock.ParseFromString(value)) {
        msg = "failed to parse DeleteBitmapUpdateLockPB";
        return MetaServiceCode::PROTOBUF_PARSE_ERR;
    }
    if (!lock.has_protocol_version()) {
        // Proto2 stores unknown enum values as unknown fields. Only an absent
        // protocol can use the pre-upgrade allowlist.
        const auto& unknown_fields = lock.unknown_fields();
        for (int i = 0; i < unknown_fields.field_count(); ++i) {
            if (unknown_fields.field(i).number() ==
                DeleteBitmapUpdateLockPB::kProtocolVersionFieldNumber) {
                msg = "unknown delete bitmap lock protocol";
                return MetaServiceCode::PROTOBUF_PARSE_ERR;
            }
        }
        lock.set_protocol_version(legacy_protocol(instance_id));
    }
    if (is_v2_job_lock(lock) && !lock.initiators().empty()) {
        msg = "V2 delete bitmap job lock contains table-level initiators";
        return MetaServiceCode::PROTOBUF_PARSE_ERR;
    }
    return MetaServiceCode::OK;
}

static bool expired(int64_t expiration, int64_t now) {
    return expiration > 0 && expiration < now;
}

static MetaServiceCode check_v2_job_group_drained(Transaction& txn,
                                                  const std::pair<std::string, std::string>& range,
                                                  int64_t now, bool& drained, std::string& msg) {
    auto begin = range.first;
    RangeGetOptions options {.batch_limit = 1};
    for (;;) {
        std::unique_ptr<RangeGetIterator> iter;
        // A normal range read protects even an empty prefix against an insertion.
        auto err = txn.get(begin, range.second, &iter, options);
        if (err != TxnErrorCode::TXN_OK) {
            msg = fmt::format("failed to read delete bitmap job locks, err={}", err);
            return cast_as<ErrCategory::READ>(err);
        }
        while (iter->has_next()) {
            auto [key, value] = iter->next();
            MowTabletJobPB job;
            if (!job.ParseFromArray(value.data(), value.size())) {
                msg = "failed to parse MowTabletJobPB";
                return MetaServiceCode::PROTOBUF_PARSE_ERR;
            }
            if (!expired(job.expiration(), now)) {
                drained = false;
                return MetaServiceCode::OK;
            }
        }
        if (!iter->more()) {
            drained = true;
            return MetaServiceCode::OK;
        }
        if (iter->size() == 0) {
            msg = "incomplete delete bitmap job lock range";
            return MetaServiceCode::KV_TXN_GET_ERR;
        }
        begin = iter->next_begin_key();
        options.batch_limit = RangeGetOptions {}.batch_limit;
    }
}

MetaServiceCode acquire_delete_bitmap_lock(Transaction& txn, const std::string& instance_id,
                                           const GetDeleteBitmapUpdateLockRequest& request,
                                           DeleteBitmapLockProtocol target_protocol,
                                           DeleteBitmapLockProtocol& granted_protocol,
                                           bool& new_v2_job_group, std::string& msg) {
    const auto table_id = request.table_id();
    const auto lock_id = request.lock_id();
    const auto initiator = request.initiator();
    const auto key = meta_delete_bitmap_update_lock_key({instance_id, table_id, -1});
    DeleteBitmapUpdateLockPB lock;
    auto code = read_table_lock(txn, instance_id, key, lock, msg);
    if (code != MetaServiceCode::OK && code != MetaServiceCode::LOCK_EXPIRED) {
        return code;
    }
    msg.clear();
    const auto now = std::chrono::duration_cast<std::chrono::seconds>(
                             std::chrono::system_clock::now().time_since_epoch())
                             .count();
    const auto put_job_lock = [&] {
        MowTabletJobPB job;
        job.set_expiration(now + request.expiration());
        txn.put(mow_tablet_job_key({instance_id, table_id, initiator}), job.SerializeAsString());
    };

    auto protocol = target_protocol;
    if (code == MetaServiceCode::OK) {
        const auto current_protocol = lock.protocol_version();
        const bool same_lock_id = lock.lock_id() == lock_id;
        const bool can_preempt =
                request.urgent() && lock.lock_id() != SCHEMA_CHANGE_DELETE_BITMAP_LOCK_ID;
        bool drained = false;
        if (is_v2_job_lock(lock)) {
            // A steady-state V2 join only writes the per-initiator key.
            if (same_lock_id && current_protocol == target_protocol) {
                put_job_lock();
                granted_protocol = current_protocol;
                new_v2_job_group = false;
                return MetaServiceCode::OK;
            }

            // Switching protocols requires a drain check even during urgent takeover.
            if (current_protocol != target_protocol || !can_preempt) {
                code = check_v2_job_group_drained(
                        txn, mow_tablet_job_key_range(instance_id, table_id), now, drained, msg);
                if (code != MetaServiceCode::OK) {
                    return code;
                }
            }
            if (!drained && same_lock_id) {
                put_job_lock();
                granted_protocol = current_protocol;
                new_v2_job_group = false;
                return MetaServiceCode::OK;
            }
        } else {
            drained = expired(lock.expiration(), now) || lock.initiators().empty();
        }

        if (drained) {
            lock.clear_initiators();
        } else {
            // An active lock keeps its protocol, including during urgent takeover.
            protocol = current_protocol;
            if (can_preempt) {
                lock.clear_initiators();
            } else if (!same_lock_id) {
                granted_protocol = current_protocol;
                msg = fmt::format(
                        "already locked by lock_id={}, request lock_id={}, table_id={}, "
                        "initiator={}, use_version={}",
                        lock.lock_id(), lock_id, table_id, initiator,
                        delete_bitmap_lock_protocol_name(current_protocol));
                return MetaServiceCode::LOCK_CONFLICT;
            }
        }
    }

    // Joins to an existing V2 job group return above after writing their job key.
    // The remaining grants write the table key to create or replace a lock,
    // or to update an existing V1 or load lock.
    granted_protocol = protocol;
    new_v2_job_group =
            protocol == DeleteBitmapUpdateLockPB::V2 && is_job_delete_bitmap_lock_id(lock_id);
    if (is_v2_job_lock(lock) || new_v2_job_group) {
        // Revoke old or orphaned job keys before publishing this grant.
        const auto [begin, end] = mow_tablet_job_key_range(instance_id, table_id);
        txn.remove(begin, end);
    }
    if (new_v2_job_group) {
        put_job_lock();
    } else if (std::ranges::find(lock.initiators(), initiator) == lock.initiators().end()) {
        lock.add_initiators(initiator);
    }

    lock.set_lock_id(lock_id);
    lock.set_expiration(now + request.expiration());
    lock.set_protocol_version(granted_protocol);
    txn.put(key, lock.SerializeAsString());
    return MetaServiceCode::OK;
}

static MetaServiceCode validate_holder(Transaction& txn, const std::string& instance_id,
                                       int64_t table_id, int64_t lock_id, int64_t initiator,
                                       std::string& msg,
                                       std::optional<DeleteBitmapLockProtocol>* protocol,
                                       bool release) {
    const auto key = meta_delete_bitmap_update_lock_key({instance_id, table_id, -1});
    DeleteBitmapUpdateLockPB lock;
    const auto code = read_table_lock(txn, instance_id, key, lock, msg, true);
    if (code != MetaServiceCode::OK) {
        return code;
    }
    TEST_SYNC_POINT_CALLBACK("check_delete_bitmap_lock.set_lock_info", &lock);
    // Different V2 job types can reuse the same per-initiator key. The
    // table's lock ID identifies the current type.
    if (lock.lock_id() != lock_id) {
        msg = fmt::format("delete bitmap lock id not match, locked by lock_id={}", lock.lock_id());
        return MetaServiceCode::LOCK_EXPIRED;
    }
    if (protocol && protocol->has_value() && **protocol != lock.protocol_version()) {
        msg = "delete bitmap lock protocol changed";
        return MetaServiceCode::LOCK_EXPIRED;
    }
    if (is_v2_job_lock(lock)) {
        const auto job_key = mow_tablet_job_key({instance_id, table_id, initiator});
        std::string value;
        const auto err = txn.get(job_key, &value);
        if (err == TxnErrorCode::TXN_KEY_NOT_FOUND) {
            msg = fmt::format("lock initiator {} not exist", initiator);
            return MetaServiceCode::LOCK_EXPIRED;
        }
        if (err != TxnErrorCode::TXN_OK) {
            msg = fmt::format("failed to read delete bitmap job lock, err={}", err);
            return cast_as<ErrCategory::READ>(err);
        }
        if (release) {
            txn.remove(job_key);
        }
    } else {
        auto* holders = lock.mutable_initiators();
        const auto holder = std::ranges::find(*holders, initiator);
        if (holder == holders->end()) {
            msg = fmt::format("lock initiator {} not exist", initiator);
            return MetaServiceCode::LOCK_EXPIRED;
        }
        if (release) {
            holders->erase(holder);
            if (holders->empty()) {
                txn.remove(key);
            } else {
                txn.put(key, lock.SerializeAsString());
            }
        }
    }
    if (protocol) {
        *protocol = lock.protocol_version();
    }
    return MetaServiceCode::OK;
}

MetaServiceCode check_delete_bitmap_lock(Transaction& txn, const std::string& instance_id,
                                         int64_t table_id, int64_t lock_id, int64_t initiator,
                                         std::string& msg,
                                         std::optional<DeleteBitmapLockProtocol>* protocol) {
    return validate_holder(txn, instance_id, table_id, lock_id, initiator, msg, protocol, false);
}

MetaServiceCode release_delete_bitmap_lock(Transaction& txn, const std::string& instance_id,
                                           int64_t table_id, int64_t lock_id, int64_t initiator,
                                           std::string& msg) {
    return validate_holder(txn, instance_id, table_id, lock_id, initiator, msg, nullptr, true);
}

} // namespace doris::cloud
