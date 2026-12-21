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

static bool is_v2_job_lock(const DeleteBitmapUpdateLockPB& lock) {
    return lock.protocol_version() == DeleteBitmapUpdateLockPB::V2 &&
           is_job_delete_bitmap_lock_id(lock.lock_id());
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
    if (lock.has_protocol_version() && is_v2_job_lock(lock) && !lock.initiators().empty()) {
        msg = "V2 delete bitmap job lock contains table-level initiators";
        return MetaServiceCode::PROTOBUF_PARSE_ERR;
    }
    return MetaServiceCode::OK;
}

static bool expired(int64_t expiration, int64_t now) {
    return expiration > 0 && expiration < now;
}

enum class V2JobGroupState { UNCHECKED, DRAINED, ACTIVE };

// A completed drain check already removed expired keys individually. A range
// clear is only needed to revoke preempted or potentially orphaned jobs.
static bool should_clear_job_keys(V2JobGroupState state, const DeleteBitmapUpdateLockPB& previous,
                                  bool new_v2_job_group) {
    return state != V2JobGroupState::DRAINED && (is_v2_job_lock(previous) || new_v2_job_group);
}

static MetaServiceCode check_and_clean_v2_job_group(Transaction& txn,
                                                    const std::string& instance_id,
                                                    int64_t table_id, int64_t now,
                                                    V2JobGroupState& state, std::string& msg) {
    // A legacy holder lookup may have already checked the range in this transaction.
    if (state != V2JobGroupState::UNCHECKED) {
        return MetaServiceCode::OK;
    }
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
                state = V2JobGroupState::ACTIVE;
                return MetaServiceCode::OK;
            }
            // A later page may still have a live holder. A join must only write its own key.
            expired_keys.emplace_back(key);
        }
        if (!iter->more()) {
            for (const auto& key : expired_keys) {
                txn.remove(key);
            }
            state = V2JobGroupState::DRAINED;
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

// An old V2 join could add a job key to a V1 header without changing the
// inline holders. Never stamp a single protocol over two live groups.
static MetaServiceCode resolve_unmarked_lock(Transaction& txn, const std::string& instance_id,
                                             int64_t table_id, DeleteBitmapUpdateLockPB& lock,
                                             int64_t now, bool can_preempt, V2JobGroupState& jobs,
                                             std::string& msg) {
    // Both legacy Load protocols store the holder inline.
    if (!is_job_delete_bitmap_lock_id(lock.lock_id())) {
        lock.set_protocol_version(DeleteBitmapUpdateLockPB::V1);
        return MetaServiceCode::OK;
    }
    if (lock.initiators().empty()) {
        lock.set_protocol_version(DeleteBitmapUpdateLockPB::V2);
        return MetaServiceCode::OK;
    }
    auto code = check_and_clean_v2_job_group(txn, instance_id, table_id, now, jobs, msg);
    if (code != MetaServiceCode::OK) {
        return code;
    }
    if (jobs != V2JobGroupState::ACTIVE) {
        lock.set_protocol_version(DeleteBitmapUpdateLockPB::V1);
        return MetaServiceCode::OK;
    }
    if (!expired(lock.expiration(), now) && !can_preempt) {
        msg = "legacy delete bitmap lock has both inline and per-job holders";
        return MetaServiceCode::LOCK_CONFLICT;
    }
    lock.set_protocol_version(DeleteBitmapUpdateLockPB::V2);
    return MetaServiceCode::OK;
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

    auto protocol = target_protocol;
    auto v2_jobs = V2JobGroupState::UNCHECKED;
    const bool unmarked = code == MetaServiceCode::OK && !lock.has_protocol_version();
    if (code == MetaServiceCode::OK) {
        const bool same_lock_id = lock.lock_id() == lock_id;
        const bool can_preempt =
                request.urgent() && lock.lock_id() != SCHEMA_CHANGE_DELETE_BITMAP_LOCK_ID;
        if (unmarked) {
            code = resolve_unmarked_lock(txn, instance_id, table_id, lock, now, can_preempt,
                                         v2_jobs, msg);
            if (code != MetaServiceCode::OK) {
                return code;
            }
        }
        const auto current_protocol = lock.protocol_version();
        bool drained = false;
        if (is_v2_job_lock(lock)) {
            // A matching target needs no probe for a join or urgent takeover.
            if (current_protocol != target_protocol || (!same_lock_id && !can_preempt)) {
                code = check_and_clean_v2_job_group(txn, instance_id, table_id, now, v2_jobs, msg);
                if (code != MetaServiceCode::OK) {
                    return code;
                }
            }
            drained = v2_jobs == V2JobGroupState::DRAINED;
            if (!drained && same_lock_id) {
                // Only a mixed legacy header can still have expired inline holders.
                if (!lock.initiators().empty()) {
                    lock.clear_initiators();
                    lock.clear_protocol_version();
                    txn.put(key, lock.SerializeAsString());
                }
                put_job_lock();
                granted_protocol = current_protocol;
                new_v2_job_group = false;
                return MetaServiceCode::OK;
            }
        } else {
            drained = expired(lock.expiration(), now) || lock.initiators().empty();
        }

        // Urgent takeover revokes every legacy holder, so a previously
        // unmarked header can also start with the configured protocol.
        if (drained || (unmarked && can_preempt)) {
            lock.clear_initiators();
        } else {
            // An active marked lock keeps its protocol, including during urgent takeover.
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

    // This path writes the table key to create a lock, replace a drained or
    // preempted lock, or update an existing V1 or load lock.
    granted_protocol = protocol;
    new_v2_job_group =
            protocol == DeleteBitmapUpdateLockPB::V2 && is_job_delete_bitmap_lock_id(lock_id);
    if (should_clear_job_keys(v2_jobs, lock, new_v2_job_group)) {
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
    // Old MS processes can still join using the configured layout. Do not
    // stamp an incompatible version on a live legacy group during rollout.
    if (unmarked && granted_protocol != target_protocol) {
        lock.clear_protocol_version();
    } else {
        lock.set_protocol_version(granted_protocol);
    }
    txn.put(key, lock.SerializeAsString());
    return MetaServiceCode::OK;
}

// Removing the last inline holder must not orphan jobs registered by an old V2 MS.
// Only unmarked headers can contain both layouts.
static MetaServiceCode release_unmarked_inline_holder(
        Transaction& txn, const std::string& instance_id, int64_t table_id, int64_t initiator,
        const std::string& key, DeleteBitmapUpdateLockPB& lock, std::string& msg) {
    // A retry under another configuration may have registered the same holder twice.
    const auto job_key = mow_tablet_job_key({instance_id, table_id, initiator});
    std::string value;
    auto err = txn.get(job_key, &value);
    if (err == TxnErrorCode::TXN_OK) {
        txn.remove(job_key);
    } else if (err != TxnErrorCode::TXN_KEY_NOT_FOUND) {
        msg = fmt::format("failed to read legacy job lock, err={}", err);
        return cast_as<ErrCategory::READ>(err);
    }
    if (lock.initiators().empty()) {
        const auto [begin, end] = mow_tablet_job_key_range(instance_id, table_id);
        std::unique_ptr<RangeGetIterator> iter;
        err = txn.get(begin, end, &iter, RangeGetOptions {.batch_limit = 1});
        if (err != TxnErrorCode::TXN_OK) {
            msg = fmt::format("failed to check remaining job locks, err={}", err);
            return cast_as<ErrCategory::READ>(err);
        }
        if (!iter->has_next() && !iter->more()) {
            txn.remove(key);
            return MetaServiceCode::OK;
        }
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
    // An unmarked job can have holders in either layout. Resolve this initiator
    // independently so both groups can finish while new grants wait.
    auto* holders = lock.mutable_initiators();
    const auto holder = std::ranges::find(*holders, initiator);
    const bool is_job = is_job_delete_bitmap_lock_id(lock_id);
    auto holder_protocol = lock.protocol_version();
    if (!lock.has_protocol_version()) {
        holder_protocol = is_job && holder == holders->end() ? DeleteBitmapUpdateLockPB::V2
                                                             : DeleteBitmapUpdateLockPB::V1;
    }
    if (protocol && protocol->has_value() && **protocol != holder_protocol) {
        msg = "delete bitmap lock protocol changed";
        return MetaServiceCode::LOCK_EXPIRED;
    }
    if (is_job && holder_protocol == DeleteBitmapUpdateLockPB::V2) {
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
        if (holder == holders->end()) {
            msg = fmt::format("lock initiator {} not exist", initiator);
            return MetaServiceCode::LOCK_EXPIRED;
        }
        if (release) {
            holders->erase(holder);
            if (is_job && !lock.has_protocol_version()) {
                return release_unmarked_inline_holder(txn, instance_id, table_id, initiator, key,
                                                      lock, msg);
            }
            if (holders->empty()) {
                txn.remove(key);
            } else {
                txn.put(key, lock.SerializeAsString());
            }
        }
    }
    if (protocol) {
        *protocol = holder_protocol;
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
