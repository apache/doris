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

#include "cloud/cloud_tablet_mgr.h"

#include <bthread/countdown_event.h>

#include <algorithm>
#include <chrono>
#include <set>
#include <shared_mutex>
#include <unordered_map>
#include <utility>

#include "cloud/cloud_cluster_info.h"
#include "cloud/cloud_meta_mgr.h"
#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_tablet.h"
#include "cloud/config.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "io/cache/tablet_cache_policy_registry.h"
#include "runtime/memory/cache_policy.h"
#include "storage/active_tablet_stats.h"
#include "storage/compaction/cumulative_compaction_time_series_policy.h"
#include "util/debug_points.h"
#include "util/lru_cache.h"
#include "util/stack_util.h"

namespace doris {
uint64_t g_tablet_report_inactive_duration_ms = 0;
bvar::Adder<uint64_t> g_base_compaction_not_frozen_tablet_num(
        "base_compaction_not_frozen_tablet_num");
bvar::Adder<uint64_t> g_cumu_compaction_not_frozen_tablet_num(
        "cumu_compaction_not_frozen_tablet_num");
bvar::Adder<uint64_t> g_sync_tablets_meta_num("sync_tablets_meta_num");
bvar::Adder<uint64_t> g_sync_tablets_rowsets_num("sync_tablets_rowsets_num");
namespace {

// port from
// https://github.com/golang/groupcache/blob/master/singleflight/singleflight.go
template <typename Key, typename Val>
class SingleFlight {
public:
    SingleFlight() = default;

    SingleFlight(const SingleFlight&) = delete;
    void operator=(const SingleFlight&) = delete;

    using Loader = std::function<Val(const Key&)>;

    // Do executes and returns the results of the given function, making
    // sure that only one execution is in-flight for a given key at a
    // time. If a duplicate comes in, the duplicate caller waits for the
    // original to complete and receives the same results.
    Val load(const Key& key, Loader loader) {
        std::unique_lock lock(_call_map_mtx);

        auto it = _call_map.find(key);
        if (it != _call_map.end()) {
            auto call = it->second;
            lock.unlock();
            if (int ec = call->event.wait(); ec != 0) {
                throw std::system_error(std::error_code(ec, std::system_category()),
                                        "CountdownEvent wait failed");
            }
            return call->val;
        }
        auto call = std::make_shared<Call>();
        _call_map.emplace(key, call);
        lock.unlock();

        call->val = loader(key);
        call->event.signal();

        lock.lock();
        _call_map.erase(key);
        lock.unlock();

        return call->val;
    }

private:
    // `Call` is an in-flight or completed `load` call
    struct Call {
        bthread::CountdownEvent event;
        Val val;
    };

    std::mutex _call_map_mtx;
    std::unordered_map<Key, std::shared_ptr<Call>> _call_map;
};

// tablet_id -> load tablet function
SingleFlight<int64_t, Result<std::shared_ptr<CloudTablet>>> s_singleflight_load_tablet;

} // namespace

// tablet_id -> cached tablet
// This map owns all cached tablets. The lifetime of tablet can be longer than the LRU handle.
// It's also used for scenarios where users want to access the tablet by `tablet_id` without changing the LRU order.
// TODO(plat1ko): multi shard to increase concurrency
class CloudTabletMgr::TabletMap {
public:
    void put(std::shared_ptr<CloudTablet> tablet) {
        std::lock_guard lock(_mtx);
        _map[tablet->tablet_id()] = std::move(tablet);
    }

    void erase(CloudTablet* tablet) {
        std::lock_guard lock(_mtx);
        auto it = _map.find(tablet->tablet_id());
        // According to the implementation of `LRUCache`, `deleter` may be called after a tablet
        // with same tablet id insert into cache and `TabletMap`. So we MUST check if the tablet
        // instance to be erased is the same one in the map.
        if (it != _map.end() && it->second.get() == tablet) {
            _map.erase(it);
        }
    }

    std::shared_ptr<CloudTablet> get(int64_t tablet_id) {
        std::lock_guard lock(_mtx);
        if (auto it = _map.find(tablet_id); it != _map.end()) {
            return it->second;
        }
        return nullptr;
    }

    size_t size() { return _map.size(); }

    void traverse(std::function<void(const std::shared_ptr<CloudTablet>&)> visitor) {
        std::lock_guard lock(_mtx);
        for (auto& [_, tablet] : _map) {
            visitor(tablet);
        }
    }

private:
    std::mutex _mtx;
    std::unordered_map<int64_t, std::shared_ptr<CloudTablet>> _map;
};

// TODO(plat1ko): Prune cache
CloudTabletMgr::CloudTabletMgr(CloudStorageEngine& engine)
        : _engine(engine),
          _tablet_map(std::make_unique<TabletMap>()),
          _cache(std::make_unique<LRUCachePolicy>(
                  CachePolicy::CacheType::CLOUD_TABLET_CACHE, config::tablet_cache_capacity,
                  LRUCacheType::NUMBER, /*sweep time*/ 0, config::tablet_cache_shards,
                  /*element_count_capacity*/ 0, /*enable_prune*/ false,
                  /*is_lru_k*/ false)) {}

CloudTabletMgr::~CloudTabletMgr() = default;

void set_tablet_access_time_ms(CloudTablet* tablet) {
    using namespace std::chrono;
    int64_t now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    tablet->last_access_time_ms = now;
}

Result<std::shared_ptr<CloudTablet>> CloudTabletMgr::get_tablet(int64_t tablet_id, bool warmup_data,
                                                                bool sync_delete_bitmap,
                                                                SyncRowsetStats* sync_stats,
                                                                bool force_use_only_cached,
                                                                bool cache_on_miss) {
    DBUG_EXECUTE_IF("CloudTabletMgr::get_tablet.block", DBUG_BLOCK);
    // LRU value type. `Value`'s lifetime MUST NOT be longer than `CloudTabletMgr`
    class Value : public LRUCacheValueBase {
    public:
        Value(const std::shared_ptr<CloudTablet>& tablet, TabletMap& tablet_map)
                : tablet(tablet), tablet_map(tablet_map) {}
        ~Value() override { tablet_map.erase(tablet.get()); }

        // FIXME(plat1ko): The ownership of tablet seems to belong to 'TabletMap', while `Value`
        // only requires a reference.
        std::shared_ptr<CloudTablet> tablet;
        TabletMap& tablet_map;
    };

    VLOG_DEBUG << "get_tablet tablet_id=" << tablet_id << " stack: " << get_stack_trace();

    auto tablet_id_str = std::to_string(tablet_id);
    CacheKey key(tablet_id_str);
    auto* handle = _cache->lookup(key);

    if (handle == nullptr) {
#ifdef BE_TEST
        if (auto tablet = _tablet_map->get(tablet_id); tablet != nullptr) {
            set_tablet_access_time_ms(tablet.get());
            return tablet;
        }
#endif
        if (force_use_only_cached) {
            LOG(INFO) << "tablet=" << tablet_id
                      << "does not exists in local tablet cache, because param "
                         "force_use_only_cached=true, "
                         "treat it as an error";
            return ResultError(Status::InternalError(
                    "tablet={} does not exists in local tablet cache, because param "
                    "force_use_only_cached=true, "
                    "treat it as an error",
                    tablet_id));
        }
        TEST_SYNC_POINT("CloudTabletMgr::get_tablet.not_found_in_cache");
        if (sync_stats) {
            ++sync_stats->tablet_meta_cache_miss;
        }
        // Insert into cache and tablet_map inside SingleFlight lambda to ensure
        // only the leader caller does this. Moving these outside the lambda causes
        // a race condition: when multiple concurrent callers share the same CloudTablet*
        // from SingleFlight, each creates a competing LRU cache entry. Delayed Value
        // destructors then erase the tablet_map entry (the raw pointer safety check
        // passes since all callers share the same pointer), and the tablet permanently
        // disappears from tablet_map. Subsequent get_tablet() calls hit the LRU cache
        // directly (cache hit path) which never re-inserts into tablet_map, making the
        // tablet invisible to the compaction scheduler.
        auto load_tablet = [this, &key, warmup_data, sync_delete_bitmap, sync_stats, cache_on_miss](
                                   int64_t tablet_id) -> Result<std::shared_ptr<CloudTablet>> {
            TabletMetaSharedPtr tablet_meta;
            auto start = std::chrono::steady_clock::now();
            auto st = _engine.meta_mgr().get_tablet_meta(tablet_id, &tablet_meta);
            auto end = std::chrono::steady_clock::now();
            if (sync_stats) {
                sync_stats->get_remote_tablet_meta_rpc_ns +=
                        std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
            }
            if (!st.ok()) {
                LOG(WARNING) << "failed to tablet " << tablet_id << ": " << st;
                return ResultError(st);
            }
            io::TabletCachePolicyRegistry::instance()->upsert(
                    tablet_id, {tablet_meta->ttl_seconds(), tablet_meta->creation_time()});

            auto tablet = std::make_shared<CloudTablet>(_engine, std::move(tablet_meta));
            // MUST sync stats to let compaction scheduler work correctly
            SyncOptions options;
            options.warmup_delta_data = warmup_data;
            options.sync_delete_bitmap = sync_delete_bitmap;
            st = _engine.meta_mgr().sync_tablet_rowsets(tablet.get(), options, sync_stats);
            if (!st.ok()) {
                LOG(WARNING) << "failed to sync tablet " << tablet_id << ": " << st;
                return ResultError(st);
            }

            if (!cache_on_miss) {
                set_tablet_access_time_ms(tablet.get());
                return tablet;
            }

            auto value = std::make_unique<Value>(tablet, *_tablet_map);
            auto* insert_handle = _cache->insert(key, value.release(), 1, sizeof(CloudTablet),
                                                 CachePriority::NORMAL);
            auto ret = std::shared_ptr<CloudTablet>(tablet.get(),
                                                    [this, insert_handle](CloudTablet* tablet_ptr) {
                                                        set_tablet_access_time_ms(tablet_ptr);
                                                        _cache->release(insert_handle);
                                                    });
            _engine.register_changelog_tablet(tablet);
            _tablet_map->put(std::move(tablet));
            return ret;
        };

        auto load_result = s_singleflight_load_tablet.load(tablet_id, std::move(load_tablet));
        if (!load_result.has_value()) {
            return ResultError(Status::InternalError("failed to get tablet {}, msg={}", tablet_id,
                                                     load_result.error()));
        }
        auto tablet = load_result.value();
        set_tablet_access_time_ms(tablet.get());
        return tablet;
    }
    if (sync_stats) {
        ++sync_stats->tablet_meta_cache_hit;
    }
    CloudTablet* tablet_raw_ptr = reinterpret_cast<Value*>(_cache->value(handle))->tablet.get();
    set_tablet_access_time_ms(tablet_raw_ptr);
    auto tablet = std::shared_ptr<CloudTablet>(tablet_raw_ptr, [this, handle](CloudTablet* tablet) {
        set_tablet_access_time_ms(tablet);
        _cache->release(handle);
    });
    return tablet;
}

bool CloudTabletMgr::peek_tablet_meta(int64_t tablet_id, TabletMetaSharedPtr* tablet_meta) {
    if (tablet_meta == nullptr) {
        return false;
    }
    auto tablet = _tablet_map->get(tablet_id);
    if (!tablet) {
        return false;
    }
    *tablet_meta = tablet->tablet_meta();
    return true;
}

std::shared_ptr<CloudTablet> CloudTabletMgr::get_tablet_if_cached(int64_t tablet_id) {
    return _tablet_map->get(tablet_id);
}

void CloudTabletMgr::erase_tablet(int64_t tablet_id) {
    auto tablet_id_str = std::to_string(tablet_id);
    CacheKey key(tablet_id_str.data(), tablet_id_str.size());
    _cache->erase(key);
}

void CloudTabletMgr::recycle_cached_data_on_drop(const std::vector<RowsetSharedPtr>& rowsets) {
    std::vector<RowsetSharedPtr> deferred;
    CloudTablet::recycle_cached_data(rowsets, &deferred);
    // Most drops have no active readers and need no work from vacuum.
    if (!deferred.empty()) {
        LOG_INFO("defer cache cleanup for dropped tablet")
                .tag("tablet_id", deferred.front()->rowset_meta()->tablet_id())
                .tag("num_rowsets", deferred.size());
        std::lock_guard lock(_dropped_rowsets_lock);
        _dropped_rowsets.insert(deferred.begin(), deferred.end());
    }
}

void CloudTabletMgr::vacuum_dropped_rowsets(const CountDownLatch& stop_latch) {
    std::unordered_map<int64_t, std::vector<RowsetSharedPtr>> ready;
    {
        std::lock_guard lock(_dropped_rowsets_lock);
        std::erase_if(_dropped_rowsets, [&](const auto& rs) {
            // The old tablet, query or compaction can outlive the DROP callback.
            if (rs.use_count() != 1) {
                return false;
            }
            ready[rs->rowset_meta()->tablet_id()].push_back(rs);
            return true;
        });
    }

    for (auto& [tablet_id, rowsets] : ready) {
        // Stop between tablets if shutdown starts during a large cleanup.
        if (stop_latch.count() <= 0) {
            break;
        }
        // A reload can create another Rowset for the same cache keys. Leave those
        // keys to the new tablet. Never take a tablet lock under the queue lock.
        if (auto tablet = get_tablet_if_cached(tablet_id)) {
            std::shared_lock lock(tablet->get_header_lock());
            std::erase_if(rowsets, [&](const auto& rs) {
                auto current = tablet->get_rowset_by_version(rs->version(), true);
                return current && current->rowset_id() == rs->rowset_id();
            });
        }

        auto recycled = CloudTablet::recycle_cached_data(rowsets);
        // A reload may have claimed every rowset in this batch.
        if (!recycled.empty()) {
            LOG_INFO("finished deferred cache cleanup for dropped tablet")
                    .tag("tablet_id", tablet_id)
                    .tag("num_rowsets", recycled.size());
        }
    }
}

void CloudTabletMgr::vacuum_stale_rowsets(const CountDownLatch& stop_latch) {
    LOG_INFO("begin to vacuum stale rowsets");
    std::vector<std::shared_ptr<CloudTablet>> tablets_to_vacuum;
    tablets_to_vacuum.reserve(_tablet_map->size());
    _tablet_map->traverse([&tablets_to_vacuum](auto&& t) {
        if (t->has_stale_rowsets()) {
            tablets_to_vacuum.push_back(t);
        }
    });
    int num_vacuumed = 0;
    for (auto& t : tablets_to_vacuum) {
        if (stop_latch.count() <= 0) {
            break;
        }

        num_vacuumed += t->delete_expired_stale_rowsets();
    }
    LOG_INFO("finish vacuum stale rowsets")
            .tag("num_vacuumed", num_vacuumed)
            .tag("num_tablets", tablets_to_vacuum.size());

    {
        LOG_INFO("begin to remove unused rowsets and orphaned warmup states");
        std::vector<std::shared_ptr<CloudTablet>> tablets_to_remove_unused_rowsets;
        tablets_to_remove_unused_rowsets.reserve(_tablet_map->size());
        // A tablet can have orphaned warmup states without any stale/unused Rowset.
        _tablet_map->traverse([&tablets_to_remove_unused_rowsets](auto&& t) {
            tablets_to_remove_unused_rowsets.push_back(t);
        });
        size_t removed_warmup_states = 0;
        for (auto& t : tablets_to_remove_unused_rowsets) {
            // Stop can arrive during a long sweep over tablets with large state maps.
            if (stop_latch.count() <= 0) {
                break;
            }
            if (t->need_remove_unused_rowsets()) {
                t->remove_unused_rowsets();
            }
            removed_warmup_states += t->gc_rowset_warmup_states(
                    std::chrono::seconds(config::warm_up_rowset_state_gc_grace_period_seconds));
        }
        LOG_INFO("finish remove unused rowsets and orphaned warmup states")
                .tag("num_tablets", tablets_to_remove_unused_rowsets.size())
                .tag("removed_warmup_states", removed_warmup_states);
        if (config::enable_check_agg_and_remove_pre_rowsets_delete_bitmap) {
            int64_t max_useless_rowset_count = 0;
            int64_t tablet_id_with_max_useless_rowset_count = 0;
            int64_t max_useless_rowset_version_count = 0;
            int64_t tablet_id_with_max_useless_rowset_version_count = 0;
            OlapStopWatch watch;
            // Reuse the snapshot outside TabletMap's mutex: a check waiting on one tablet's
            // header lock must not block loading or enumerating unrelated tablets.
            for (const auto& tablet : tablets_to_remove_unused_rowsets) {
                int64_t useless_rowset_count = 0;
                int64_t useless_rowset_version_count = 0;
                tablet->check_agg_delete_bitmap_for_stale_rowsets(useless_rowset_count,
                                                                  useless_rowset_version_count);
                if (useless_rowset_count > max_useless_rowset_count) {
                    max_useless_rowset_count = useless_rowset_count;
                    tablet_id_with_max_useless_rowset_count = tablet->tablet_id();
                }
                if (useless_rowset_version_count > max_useless_rowset_version_count) {
                    max_useless_rowset_version_count = useless_rowset_version_count;
                    tablet_id_with_max_useless_rowset_version_count = tablet->tablet_id();
                }
            }
            g_max_rowsets_with_useless_delete_bitmap.set_value(max_useless_rowset_count);
            g_max_rowsets_with_useless_delete_bitmap_version.set_value(
                    max_useless_rowset_version_count);
            LOG(INFO) << "finish check_agg_delete_bitmap_for_stale_rowsets, cost(us)="
                      << watch.get_elapse_time_us()
                      << ". max useless rowset count=" << max_useless_rowset_count
                      << ", tablet_id=" << tablet_id_with_max_useless_rowset_count
                      << ", max useless rowset version count=" << max_useless_rowset_version_count
                      << ", tablet_id=" << tablet_id_with_max_useless_rowset_version_count;
        }
    }
    {
        _tablet_map->traverse(
                [](auto&& tablet) { tablet->clear_unused_visible_pending_rowsets(); });
    }
}

std::vector<std::weak_ptr<CloudTablet>> CloudTabletMgr::get_weak_tablets() {
    std::vector<std::weak_ptr<CloudTablet>> weak_tablets;
    weak_tablets.reserve(_tablet_map->size());
    _tablet_map->traverse([&weak_tablets](auto& t) { weak_tablets.push_back(t); });
    return weak_tablets;
}

void CloudTabletMgr::sync_tablets(const CountDownLatch& stop_latch) {
    LOG_INFO("begin to sync tablets");

    // A tablet carries two staleness clocks and each one gates a different RPC:
    //
    //   last_sync_rowsets_time_s
    //       how long since we pulled this tablet's ROWSETS from MS. Only sync_rowsets()
    //       advances it, and only when it actually issues the RPC -- a query whose requested
    //       version we already hold returns early and leaves the clock untouched.
    //
    //   last_sync_tablet_meta_time_s
    //       how long since we pulled this tablet's META from MS, which is what carries
    //       properties such as the file cache TTL. Only sync_meta() advances it.
    //
    // They have to be read separately. A tablet under continuous ingest keeps the rowsets
    // clock permanently fresh, so selecting meta work by it -- as this used to -- means such a
    // tablet never has its meta refreshed at all, and it keeps serving whatever TTL it was
    // built with.
    const int64_t stale_before = ::time(nullptr) - config::tablet_sync_interval_s;

    struct Work {
        std::weak_ptr<CloudTablet> tablet;
        bool needs_meta = false;
        bool needs_rowsets = false;
    };

    // Ordered by the older of the two clocks, so that if we are told to stop half way, the
    // tablets that have been waiting longest have already been served.
    static auto cmp = [](const auto& a, const auto& b) { return a.first < b.first; };
    std::multiset<std::pair<int64_t, Work>, decltype(cmp)> due(cmp);

    for (auto& weak_tablet : get_weak_tablets()) {
        auto tablet = weak_tablet.lock();
        if (!tablet) {
            continue;
        }
        const bool needs_rowsets = tablet->last_sync_rowsets_time_s <= stale_before;
        Work work {
                .tablet = weak_tablet,
                // Pulling rowsets implies pulling the tablet meta: the rowsets we are about
                // to take are only as trustworthy as the meta they belong to, and this is
                // the relationship the previous single pass had.
                .needs_meta = needs_rowsets || tablet->last_sync_tablet_meta_time_s <= stale_before,
                .needs_rowsets = needs_rowsets};
        if (!work.needs_meta && !work.needs_rowsets) {
            continue;
        }
        due.emplace(
                std::min(tablet->last_sync_tablet_meta_time_s, tablet->last_sync_rowsets_time_s),
                std::move(work));
    }

    int num_sync = 0;
    int num_sync_meta = 0;
    for (auto&& [_, work] : due) {
        if (stop_latch.count() <= 0) {
            break;
        }
        auto tablet = work.tablet.lock();
        if (!tablet) {
            continue;
        }

        if (work.needs_meta) {
            ++num_sync_meta;
            g_sync_tablets_meta_num << 1;
            auto st = tablet->sync_meta();
            if (!st) {
                LOG_WARNING("failed to sync tablet meta {}", tablet->tablet_id()).error(st);
                if (st.is<ErrorCode::NOT_FOUND>()) {
                    // the tablet is gone from MS, there is nothing left to sync
                    continue;
                }
            }
        }

        if (work.needs_rowsets) {
            ++num_sync;
            g_sync_tablets_rowsets_num << 1;
            SyncOptions options;
            options.query_version = -1;
            options.merge_schema = true;
            auto st = tablet->sync_rowsets(options);
            if (!st) {
                LOG_WARNING("failed to sync tablet rowsets {}", tablet->tablet_id()).error(st);
            }
        }
    }
    LOG_INFO("finish sync tablets").tag("num_sync", num_sync).tag("num_sync_meta", num_sync_meta);
}

Status CloudTabletMgr::get_topn_tablets_to_compact(
        int n, CompactionType compaction_type, const std::function<bool(CloudTablet*)>& filter_out,
        std::vector<std::shared_ptr<CloudTablet>>* tablets, CompactionScoreStats* score_stats) {
    DCHECK(compaction_type == CompactionType::BASE_COMPACTION ||
           compaction_type == CompactionType::CUMULATIVE_COMPACTION ||
           compaction_type == CompactionType::CHANGELOG_COMPACTION);
    *score_stats = {};
    score_stats->scanned = true;
    int64_t max_score_tablet_id = 0;
    // clang-format off
    auto score = [compaction_type](CloudTablet* t) {
        if (compaction_type == CompactionType::CHANGELOG_COMPACTION && !t->is_changelog_tablet()) {
            return int64_t {0};
        }
        if (compaction_type != CompactionType::CHANGELOG_COMPACTION && t->is_changelog_tablet()) {
            return int64_t {0};
        }
        return compaction_type == CompactionType::BASE_COMPACTION ? t->get_cloud_base_compaction_score()
               : (compaction_type == CompactionType::CUMULATIVE_COMPACTION ||
                  compaction_type == CompactionType::CHANGELOG_COMPACTION) ? t->get_cloud_cumu_compaction_score()
               : 0;
    };

    using namespace std::chrono;
    auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    auto skip = [now, compaction_type](CloudTablet* t) {
        auto* cloud_cluster_info = static_cast<CloudClusterInfo*>(ExecEnv::GetInstance()->cluster_info());

        if (config::enable_standby_passive_compaction && cloud_cluster_info->is_in_standby()) {
            if (t->fetch_add_approximate_num_rowsets(0) < config::max_tablet_version_num * config::standby_compaction_version_ratio) {
                return true;
            }
        }

        // Compaction read-write separation: skip tablets that should be compacted by other clusters.
        // Placed after standby check so standby invariants (version count threshold) are preserved.
        if (cloud_cluster_info->should_skip_compaction(t)) {
            return true;
        }

        int32_t max_version_config = t->max_version_config();
        if (compaction_type == CompactionType::BASE_COMPACTION) {
            bool is_recent_failure = now - t->last_base_compaction_failure_time() < config::min_compaction_failure_interval_ms;
            bool is_frozen = (now - t->last_load_time_ms > config::compaction_load_max_freeze_interval_s * 1000
                   && now - t->last_base_compaction_success_time_ms < config::base_compaction_freeze_interval_s * 1000
                   && t->fetch_add_approximate_num_rowsets(0) < max_version_config / 2);
            g_base_compaction_not_frozen_tablet_num << !is_frozen;
            return is_recent_failure || is_frozen;
        }

        // If tablet has too many rowsets but not be compacted for a long time, compaction should be performed
        // regardless of whether there is a load job recently.
        bool is_recent_failure = now - t->last_cumu_compaction_failure_time() < config::min_compaction_failure_interval_ms;
        bool is_recent_no_suitable_version = now - t->last_cumu_no_suitable_version_ms < config::min_compaction_failure_interval_ms;
        bool is_frozen = (now - t->last_load_time_ms > config::compaction_load_max_freeze_interval_s * 1000
               && now - t->last_cumu_compaction_success_time_ms < config::cumu_compaction_interval_s * 1000
               && t->fetch_add_approximate_num_rowsets(0) < max_version_config / 2);
        g_cumu_compaction_not_frozen_tablet_num << !is_frozen;
        return is_recent_failure || is_recent_no_suitable_version || is_frozen;
    };
    // We don't schedule tablets that are disabled for compaction
    auto disable = [](CloudTablet* t) { return t->tablet_meta()->disable_auto_compaction(); };

    auto [num_filtered, num_disabled, num_skipped] = std::make_tuple(0, 0, 0);
    int num_zombie = 0;

    auto weak_tablets = get_weak_tablets();
    std::vector<std::pair<std::shared_ptr<CloudTablet>, int64_t>> buf;
    buf.reserve(n + 1);
    for (auto& weak_tablet : weak_tablets) {
        auto t = weak_tablet.lock();
        if (t == nullptr) { continue; }

        // Abandoned shadow tablets of cancelled schema change jobs will never be
        // converted or compacted, exclude them from both the max score metrics and
        // compaction candidates so that they don't masquerade as real backlog.
        if (t->is_zombie_tablet()) { ++num_zombie; continue; }

        int64_t s = score(t.get());
        if (s <= 0) { continue; }
        if (s > score_stats->max_score) {
            max_score_tablet_id = t->tablet_id();
            score_stats->max_score = s;
        }
        if (compaction_type == CompactionType::CUMULATIVE_COMPACTION) {
            int64_t* policy_max_score =
                    t->tablet_meta()->compaction_policy() == CUMULATIVE_TIME_SERIES_POLICY
                            ? &score_stats->time_series_max_score
                            : &score_stats->size_based_max_score;
            if (s > *policy_max_score) {
                *policy_max_score = s;
            }
        }

        if (filter_out(t.get())) { ++num_filtered; continue; }
        if (disable(t.get())) { ++num_disabled; continue; }
        if (skip(t.get())) { ++num_skipped; continue; }

        buf.emplace_back(std::move(t), s);
        std::sort(buf.begin(), buf.end(), [](auto& a, auto& b) { return a.second > b.second; });
        if (buf.size() > n) { buf.pop_back(); }
    }

    LOG_EVERY_N(INFO, 1000) << "get_topn_compaction_score, n=" << n << " type=" << compaction_type
               << " num_tablets=" << weak_tablets.size() << " num_skipped=" << num_skipped
               << " num_disabled=" << num_disabled << " num_filtered=" << num_filtered
               << " num_zombie=" << num_zombie
               << " max_score=" << score_stats->max_score << " max_score_tablet=" << max_score_tablet_id
               << " tablets=[" << [&buf] { std::stringstream ss; for (auto& i : buf) ss << i.first->tablet_id() << ":" << i.second << ","; return ss.str(); }() << "]"
               ;
    // clang-format on

    tablets->clear();
    tablets->reserve(n + 1);
    for (auto& [t, _] : buf) {
        tablets->emplace_back(std::move(t));
    }

    return Status::OK();
}

void CloudTabletMgr::build_all_report_tablets_info(std::map<TTabletId, TTablet>* tablets_info,
                                                   uint64_t* tablet_num,
                                                   ActiveTabletCollector* active) {
    DCHECK(tablets_info != nullptr);
    if (active) {
        active->start();
    }
    VLOG_NOTICE << "begin to build all report cloud tablets info";

    HistogramStat tablet_version_num_hist;

    auto handler = [&](const std::weak_ptr<CloudTablet>& tablet_wk) {
        auto tablet = tablet_wk.lock();
        if (!tablet) return;
        (*tablet_num)++;
        if (active) {
            // Known limitation: the counters live on the cached CloudTablet, so a tablet
            // evicted from the cache before its first report takes its activity with it and
            // FE sees it as cold. Not fixed - keeping a sample independent of the metadata
            // cache is a lifetime redesign, and this is a scheduling hint, not accounting.
            active->collect(tablet);
        }
        TTabletInfo tablet_info;
        tablet->build_tablet_report_info(&tablet_info);
        using namespace std::chrono;
        int64_t now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
        if (now - g_tablet_report_inactive_duration_ms < tablet->last_access_time_ms) {
            // the tablet is still being accessed and used in recently, so not report it
            return;
        }
        auto& t_tablet = (*tablets_info)[tablet->tablet_id()];
        // On the cloud, a specific BE has only one tablet replica;
        // there are no multiple replicas for a specific BE.
        // This is only to reuse the non-cloud report protocol.
        tablet_version_num_hist.add(tablet_info.total_version_count);
        t_tablet.tablet_infos.emplace_back(std::move(tablet_info));
    };

    auto weak_tablets = get_weak_tablets();
    std::for_each(weak_tablets.begin(), weak_tablets.end(), handler);

    DorisMetrics::instance()->tablet_version_num_distribution->set_histogram(
            tablet_version_num_hist);
    LOG(INFO) << "success to build all cloud report tablets info. all_tablet_count=" << *tablet_num
              << " exceed drop time limit count=" << tablets_info->size();
}

void CloudTabletMgr::get_tablet_info(int64_t num_tablets, std::vector<TabletInfo>* tablets_info) {
    auto weak_tablets = get_weak_tablets();
    for (auto& weak_tablet : weak_tablets) {
        auto tablet = weak_tablet.lock();
        if (tablet == nullptr) {
            continue;
        }
        if (tablets_info->size() >= num_tablets) {
            return;
        }
        tablets_info->push_back(tablet->get_tablet_info());
    }
}

void CloudTabletMgr::get_topn_tablet_delete_bitmap_score(
        uint64_t* max_delete_bitmap_score, uint64_t* max_base_rowset_delete_bitmap_score) {
    int64_t max_delete_bitmap_score_tablet_id = 0;
    OlapStopWatch watch;
    uint64_t total_delete_map_count = 0;
    int64_t max_base_rowset_delete_bitmap_score_tablet_id = 0;
    int n = config::check_tablet_delete_bitmap_score_top_n;
    std::vector<std::pair<std::shared_ptr<CloudTablet>, int64_t>> buf;
    buf.reserve(n + 1);
    auto handler = [&](const std::weak_ptr<CloudTablet>& tablet_wk) {
        auto t = tablet_wk.lock();
        if (!t || !t->enable_unique_key_merge_on_write()) return;
        uint64_t delete_bitmap_count =
                t.get()->tablet_meta()->delete_bitmap().get_delete_bitmap_count();
        total_delete_map_count += delete_bitmap_count;
        if (delete_bitmap_count > *max_delete_bitmap_score) {
            max_delete_bitmap_score_tablet_id = t->tablet_id();
            *max_delete_bitmap_score = delete_bitmap_count;
        }
        buf.emplace_back(std::move(t), delete_bitmap_count);
        std::sort(buf.begin(), buf.end(), [](auto& a, auto& b) { return a.second > b.second; });
        if (buf.size() > n) {
            buf.pop_back();
        }
    };
    auto weak_tablets = get_weak_tablets();
    std::for_each(weak_tablets.begin(), weak_tablets.end(), handler);
    for (auto& [t, _] : buf) {
        t->get_base_rowset_delete_bitmap_count(max_base_rowset_delete_bitmap_score,
                                               &max_base_rowset_delete_bitmap_score_tablet_id);
    }
    std::stringstream ss;
    for (auto& i : buf) {
        ss << i.first->tablet_id() << ": " << i.second << ", ";
    }
    LOG(INFO) << "get_topn_tablet_delete_bitmap_score, n=" << n
              << ", tablet size=" << weak_tablets.size()
              << ", total_delete_map_count=" << total_delete_map_count
              << ", cost(us)=" << watch.get_elapse_time_us()
              << ", max_delete_bitmap_score=" << *max_delete_bitmap_score
              << ", max_delete_bitmap_score_tablet_id=" << max_delete_bitmap_score_tablet_id
              << ", max_base_rowset_delete_bitmap_score=" << *max_base_rowset_delete_bitmap_score
              << ", max_base_rowset_delete_bitmap_score_tablet_id="
              << max_base_rowset_delete_bitmap_score_tablet_id << ", tablets=[" << ss.str() << "]";
}

std::vector<std::shared_ptr<CloudTablet>> CloudTabletMgr::get_all_tablet() {
    std::vector<std::shared_ptr<CloudTablet>> tablets;
    tablets.reserve(_tablet_map->size());
    _tablet_map->traverse([&tablets](auto& t) { tablets.push_back(t); });
    return tablets;
}

void CloudTabletMgr::put_tablet_for_UT(std::shared_ptr<CloudTablet> tablet) {
    _tablet_map->put(tablet);
}

} // namespace doris
