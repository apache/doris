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
#include <vector>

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

static DeleteBitmapLockProtocol protocol_from_allowlist(const std::string& instance_id) {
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
    // The allowlist suggests the next protocol. An active lock keeps its recorded
    // protocol until all holders release it or expire.
    return protocol_from_allowlist(instance_id);
}

// Mixed-version deployments keep the same allowlist until all MS and Recycler
// processes honor the marker. Only older records can have holders in both places.
static bool may_have_job_keys(const DeleteBitmapUpdateLockPB& lock) {
    return is_job_delete_bitmap_lock_id(lock.lock_id()) &&
           (!lock.has_protocol_version() ||
            lock.protocol_version() == DeleteBitmapUpdateLockPB::V2);
}

static MetaServiceCode read_table_lock(Transaction& txn, const std::string& key,
                                       DeleteBitmapUpdateLockPB& lock, std::string& msg,
                                       bool check_holder = false) {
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
    if (lock.has_protocol_version() && may_have_job_keys(lock) && !lock.initiators().empty()) {
        msg = "V2 delete bitmap job lock contains table-level initiators";
        return MetaServiceCode::PROTOBUF_PARSE_ERR;
    }
    return MetaServiceCode::OK;
}

static bool expired(int64_t expiration, int64_t now) {
    return expiration > 0 && expiration < now;
}

static MetaServiceCode check_and_clean_v2_job_group(Transaction& txn,
                                                    const std::string& instance_id,
                                                    int64_t table_id, int64_t now, bool& drained,
                                                    std::string& msg) {
    auto [begin, end] = mow_tablet_job_key_range(instance_id, table_id);
    RangeGetOptions options {.batch_limit = 1};
    std::vector<std::string> expired_keys;
    for (;;) {
        std::unique_ptr<RangeGetIterator> iter;
        // A normal range read protects even an empty prefix against an insertion.
        auto err = txn.get(begin, end, &iter, options);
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
            // A later page may still have a live holder. A join must only write its own key.
            expired_keys.emplace_back(key);
        }
        if (!iter->more()) {
            for (const auto& key : expired_keys) {
                txn.remove(key);
            }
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
    auto code = read_table_lock(txn, key, lock, msg);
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

    const bool same_lock = lock.lock_id() == lock_id;
    const bool can_preempt =
            request.urgent() && lock.lock_id() != SCHEMA_CHANGE_DELETE_BITMAP_LOCK_ID;
    const bool inline_active = !lock.initiators().empty() && !expired(lock.expiration(), now);
    const auto conflict = [&] {
        msg = fmt::format(
                "already locked by lock_id={}, request lock_id={}, table_id={}, initiator={}",
                lock.lock_id(), lock_id, table_id, initiator);
        return MetaServiceCode::LOCK_CONFLICT;
    };
    if (inline_active && !same_lock && !can_preempt) {
        return conflict();
    }

    // Urgent Load revokes all legacy holders. Only a recorded protocol must
    // be retained on takeover until its last holder has gone.
    const auto current =
            can_preempt && !lock.has_protocol_version() ? target_protocol : lock.protocol_version();
    granted_protocol = inline_active ? current : target_protocol;
    new_v2_job_group = false;
    bool jobs_drained = false;
    if (may_have_job_keys(lock)) {
        const auto join = [&] {
            put_job_lock();
            granted_protocol = DeleteBitmapUpdateLockPB::V2;
            return MetaServiceCode::OK;
        };
        // The common V2 join reads only the table header and writes one job key.
        if (same_lock && lock.initiators().empty() &&
            target_protocol == DeleteBitmapUpdateLockPB::V2) {
            return join();
        }
        if (!can_preempt || current != target_protocol) {
            code = check_and_clean_v2_job_group(txn, instance_id, table_id, now, jobs_drained, msg);
            if (code != MetaServiceCode::OK) {
                return code;
            }
        }
        if (!jobs_drained) {
            if (can_preempt) {
                granted_protocol = current;
            } else if (!same_lock || inline_active) {
                return conflict();
            } else {
                // A legacy header may still contain expired V1 holders.
                if (!lock.initiators().empty()) {
                    lock.clear_initiators();
                    txn.put(key, lock.SerializeAsString());
                }
                return join();
            }
        }
    }

    // Write the header for a new lock, takeover or inline renewal.
    if (!inline_active || can_preempt) {
        lock.clear_initiators();
    }
    new_v2_job_group = granted_protocol == DeleteBitmapUpdateLockPB::V2 &&
                       is_job_delete_bitmap_lock_id(lock_id);
    if (!jobs_drained && (may_have_job_keys(lock) || new_v2_job_group)) {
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
    // An old MS can still join an unmarked lock using the rollout configuration.
    if (granted_protocol == target_protocol) {
        lock.set_protocol_version(granted_protocol);
    }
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
    const auto code = read_table_lock(txn, key, lock, msg, true);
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
    auto* holders = lock.mutable_initiators();
    const auto holder = std::ranges::find(*holders, initiator);
    const bool inline_holder = holder != holders->end();
    bool remove_table_lock = release && inline_holder && holders->size() == 1;
    if (remove_table_lock && may_have_job_keys(lock)) {
        // A pre-upgrade V2 join may have left a live job alongside the last
        // inline holder. Protect the header against concurrent joins as well.
        const auto [begin, end] = mow_tablet_job_key_range(instance_id, table_id);
        std::unique_ptr<RangeGetIterator> iter;
        auto err = txn.get(begin, end, &iter, RangeGetOptions {.batch_limit = 1});
        if (err != TxnErrorCode::TXN_OK) {
            msg = fmt::format("failed to check remaining job locks, err={}", err);
            return cast_as<ErrCategory::READ>(err);
        }
        remove_table_lock = !iter->has_next() && !iter->more();
    }

    // A legacy retry could have registered this initiator in both locations.
    // Checking either copy is sufficient, but release must remove both.
    bool job_holder = false;
    if (may_have_job_keys(lock) && (!inline_holder || (release && !remove_table_lock))) {
        const auto job_key = mow_tablet_job_key({instance_id, table_id, initiator});
        std::string value;
        const auto err = txn.get(job_key, &value);
        if (err != TxnErrorCode::TXN_OK && err != TxnErrorCode::TXN_KEY_NOT_FOUND) {
            msg = fmt::format("failed to read delete bitmap job lock, err={}", err);
            return cast_as<ErrCategory::READ>(err);
        }
        job_holder = err == TxnErrorCode::TXN_OK;
        if (release && job_holder) {
            txn.remove(job_key);
        }
    }
    if (!inline_holder && !job_holder) {
        msg = fmt::format("lock initiator {} not exist", initiator);
        return MetaServiceCode::LOCK_EXPIRED;
    }
    if (protocol) {
        // For unmarked inline holders protocol_version() defaults to V1.
        const auto actual = inline_holder ? lock.protocol_version() : DeleteBitmapUpdateLockPB::V2;
        if (protocol->has_value() && **protocol != actual) {
            msg = "delete bitmap lock protocol changed";
            return MetaServiceCode::LOCK_EXPIRED;
        }
        *protocol = actual;
    }
    if (remove_table_lock) {
        txn.remove(key);
    } else if (release && inline_holder) {
        holders->erase(holder);
        txn.put(key, lock.SerializeAsString());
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
