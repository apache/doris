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

#include "service/point_query_executor.h"

#include <fmt/format.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/internal_service.pb.h>
#include <glog/logging.h>
#include <google/protobuf/extension_set.h>
#include <stdlib.h>

#include <algorithm>
#include <climits>
#include <memory>
#include <sstream>
#include <unordered_map>
#include <vector>

#include "cloud/cloud_tablet.h"
#include "cloud/config.h"
#include "common/cast_set.h"
#include "common/consts.h"
#include "common/status.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type_serde/data_type_serde.h"
#include "exec/common/variant_util.h"
#include "exec/sink/writer/vmysql_result_writer.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vexpr_fwd.h"
#include "exprs/vslot_ref.h"
#include "io/cache/remote_scan_cache_write_limiter.h"
#include "io/fs/read_ahead_metrics.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/result_block_buffer.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_fwd.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/rowid_read_ahead.h"
#include "storage/segment/segment_read_ahead.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/utils.h"
#include "util/jsonb/serialize.h"
#include "util/lru_cache.h"
#include "util/simd/bits.h"
#include "util/thrift_util.h"
#include "util/time.h"
#include "util/timezone_utils.h"

namespace doris {

#include "common/compile_check_begin.h"

class PointQueryResultBlockBuffer final : public MySQLResultBlockBuffer {
public:
    PointQueryResultBlockBuffer(RuntimeState* state) : MySQLResultBlockBuffer(state) {}
    ~PointQueryResultBlockBuffer() override = default;
    std::shared_ptr<TFetchDataResult> get_block() {
        std::lock_guard<std::mutex> l(_lock);
        DCHECK_EQ(_result_batch_queue.size(), 1);
        auto result = std::move(_result_batch_queue.front());
        _result_batch_queue.pop_front();
        return result;
    }
};

Reusable::~Reusable() = default;

// get missing and include column ids
// input include_cids : the output expr slots columns unique ids
// missing_cids : the output expr columns that not in row columns cids
static void get_missing_and_include_cids(const TabletSchema& schema,
                                         const std::vector<SlotDescriptor*>& slots,
                                         int target_rs_column_id,
                                         std::unordered_set<int>& missing_cids,
                                         std::unordered_set<int>& include_cids) {
    missing_cids.clear();
    include_cids.clear();
    for (auto* slot : slots) {
        missing_cids.insert(slot->col_unique_id());
    }
    // insert delete sign column id
    missing_cids.insert(schema.columns()[schema.delete_sign_idx()]->unique_id());
    if (target_rs_column_id == -1) {
        // no row store columns
        return;
    }
    const TabletColumn& target_rs_column = schema.column_by_uid(target_rs_column_id);
    DCHECK(target_rs_column.is_row_store_column());
    // The full column group is considered a full match, thus no missing cids
    if (schema.row_columns_uids().empty()) {
        missing_cids.clear();
        return;
    }
    for (int cid : schema.row_columns_uids()) {
        missing_cids.erase(cid);
        include_cids.insert(cid);
    }
}

static void extract_slot_ref(const VExprSPtr& expr, TupleDescriptor* tuple_desc,
                             std::vector<SlotDescriptor*>& slots) {
    const auto& children = expr->children();
    for (const auto& i : children) {
        extract_slot_ref(i, tuple_desc, slots);
    }

    auto node_type = expr->node_type();
    if (node_type == TExprNodeType::SLOT_REF) {
        int column_id = static_cast<const VSlotRef*>(expr.get())->column_id();
        auto* slot_desc = tuple_desc->slots()[column_id];
        slots.push_back(slot_desc);
    }
}

Status Reusable::init(const TDescriptorTable& t_desc_tbl, const std::vector<TExpr>& output_exprs,
                      const TQueryOptions& query_options, const std::string& timezone,
                      const std::string& lc_time_names, const TabletSchema& schema,
                      size_t block_size) {
    _runtime_state = RuntimeState::create_unique();
    _runtime_state->set_query_options(query_options);
    // Expressions capture timezone and locale during open.
    _runtime_state->set_timezone(timezone);
    _runtime_state->set_lc_time_names(lc_time_names);
    RETURN_IF_ERROR(DescriptorTbl::create(_runtime_state->obj_pool(), t_desc_tbl, &_desc_tbl));
    _runtime_state->set_desc_tbl(_desc_tbl);
    // Point queries decode full row-store values and do not interpret access paths.
    // Keep old FE descriptors with access paths away from the row-store decoder.
    for (const auto* slot : tuple_desc()->slots()) {
        if (!slot->all_access_paths().empty() || !slot->predicate_access_paths().empty()) {
            return Status::InternalError(
                    "Short-circuit point query does not support column access paths, "
                    "slot: {}. Please upgrade FE to use normal planning for these queries.",
                    slot->col_name());
        }
    }
    _block_pool.resize(block_size);
    for (auto& i : _block_pool) {
        i = Block::create_unique(tuple_desc()->slots(), 2);
        // Name is useless but cost space
        i->clear_names();
    }

    RETURN_IF_ERROR(VExpr::create_expr_trees(output_exprs, _output_exprs_ctxs));
    RowDescriptor row_desc(tuple_desc(), false);
    // Prepare the exprs to run.
    RETURN_IF_ERROR(VExpr::prepare(_output_exprs_ctxs, _runtime_state.get(), row_desc));
    RETURN_IF_ERROR(VExpr::open(_output_exprs_ctxs, _runtime_state.get()));
    _create_timestamp = butil::gettimeofday_ms();
    _data_type_serdes = create_data_type_serdes(tuple_desc()->slots());
    _col_default_values.resize(tuple_desc()->slots().size());
    bool has_delete_sign = false;
    for (int i = 0; i < tuple_desc()->slots().size(); ++i) {
        auto* slot = tuple_desc()->slots()[i];
        if (slot->col_name() == DELETE_SIGN) {
            has_delete_sign = true;
        }
        _col_uid_to_idx[slot->col_unique_id()] = i;
        _col_default_values[i] = slot->col_default_value();
    }

    // Get the output slot descriptors
    std::vector<SlotDescriptor*> output_slot_descs;
    for (const auto& expr : _output_exprs_ctxs) {
        extract_slot_ref(expr->root(), tuple_desc(), output_slot_descs);
    }

    // get the delete sign idx in block
    if (has_delete_sign) {
        _delete_sign_idx = _col_uid_to_idx[schema.columns()[schema.delete_sign_idx()]->unique_id()];
    }

    if (schema.have_column(BeConsts::ROW_STORE_COL)) {
        const auto& column = *DORIS_TRY(schema.column(BeConsts::ROW_STORE_COL));
        _row_store_column_ids = column.unique_id();
    }
    get_missing_and_include_cids(schema, output_slot_descs, _row_store_column_ids,
                                 _missing_col_uids, _include_col_uids);
    // An empty include set means JSONB decodes every slot only for full-row storage.
    // Otherwise, e.g. tuple [k, v, delete_sign] with row-store columns [v, z, w], k is
    // read by neither storage path even though the two collections have the same size.
    if (!has_full_row_store()) {
        for (size_t i = 0; i < tuple_desc()->slots().size(); ++i) {
            int uid = tuple_desc()->slots()[i]->col_unique_id();
            if (!_include_col_uids.contains(uid) && !_missing_col_uids.contains(uid)) {
                _unmaterialized_slot_indices.push_back(i);
            }
        }
    }

    return Status::OK();
}

std::unique_ptr<Block> Reusable::get_block() {
    std::lock_guard lock(_block_mutex);
    if (_block_pool.empty()) {
        auto block = Block::create_unique(tuple_desc()->slots(), 2);
        // Name is useless but cost space
        block->clear_names();
        return block;
    }
    auto block = std::move(_block_pool.back());
    CHECK(block != nullptr);
    _block_pool.pop_back();
    return block;
}

void Reusable::return_block(std::unique_ptr<Block>& block) {
    std::lock_guard lock(_block_mutex);
    if (block == nullptr) {
        return;
    }
    block->clear_column_data();
    _block_pool.push_back(std::move(block));
    const auto block_pool_size = config::get_lookup_connection_cache_block_pool_size();
    if (_block_pool.size() > block_pool_size) {
        _block_pool.resize(block_pool_size);
    }
}

LookupConnectionCache* LookupConnectionCache::create_global_instance(size_t capacity) {
    DCHECK(ExecEnv::GetInstance()->get_lookup_connection_cache() == nullptr);
    auto* res = new LookupConnectionCache(capacity);
    return res;
}

RowCache::RowCache(int64_t capacity, int num_shards)
        : LRUCachePolicy(CachePolicy::CacheType::POINT_QUERY_ROW_CACHE, capacity,
                         LRUCacheType::SIZE, config::point_query_row_cache_stale_sweep_time_sec,
                         num_shards, /*element count capacity */ 0,
                         /*enable prune*/ true, /*is lru-k*/ true) {}

// Create global instance of this class
RowCache* RowCache::create_global_cache(int64_t capacity, uint32_t num_shards) {
    DCHECK(ExecEnv::GetInstance()->get_row_cache() == nullptr);
    auto* res = new RowCache(capacity, num_shards);
    return res;
}

RowCache* RowCache::instance() {
    return ExecEnv::GetInstance()->get_row_cache();
}

bool RowCache::lookup(const RowCacheKey& key, CacheHandle* handle) {
    const std::string& encoded_key = key.encode();
    auto* lru_handle = LRUCachePolicy::lookup(encoded_key);
    if (!lru_handle) {
        // cache miss
        return false;
    }
    *handle = CacheHandle(this, lru_handle);
    return true;
}

void RowCache::insert(const RowCacheKey& key, const Slice& value) {
    char* cache_value = static_cast<char*>(malloc(value.size));
    memcpy(cache_value, value.data, value.size);
    auto* row_cache_value = new RowCacheValue;
    row_cache_value->cache_value = cache_value;
    const std::string& encoded_key = key.encode();
    auto* handle = LRUCachePolicy::insert(encoded_key, row_cache_value, value.size, value.size,
                                          CachePriority::NORMAL);
    // handle will released
    auto tmp = CacheHandle {this, handle};
}

void RowCache::erase(const RowCacheKey& key) {
    const std::string& encoded_key = key.encode();
    LRUCachePolicy::erase(encoded_key);
}

LookupConnectionCache::CacheValue::~CacheValue() {
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
            ExecEnv::GetInstance()->point_query_executor_mem_tracker());
    item.reset();
}

PointQueryExecutor::~PointQueryExecutor() {
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
            ExecEnv::GetInstance()->point_query_executor_mem_tracker());
    _tablet.reset();
    _reusable.reset();
    _result_block.reset();
    _row_read_ctxs.clear();
}

void PointQueryExecutor::_init_remote_scan_cache_write_limiter() {
    const auto& query_options = _reusable->runtime_state()->query_options();
    const bool initialize_remote_scan_cache_write_limiter =
            config::is_cloud_mode() && config::enable_file_cache &&
            query_options.__isset.file_cache_query_limit_bytes &&
            query_options.file_cache_query_limit_bytes >= 0 &&
            query_options.query_type == TQueryType::SELECT;
    if (initialize_remote_scan_cache_write_limiter) {
        _remote_scan_cache_write_limiter = std::make_unique<io::RemoteScanCacheWriteLimiter>(
                _reusable->runtime_state()->query_id(), query_options.file_cache_query_limit_bytes);
    }
}

bool Reusable::matches_timezone_and_locale(const std::string& timezone,
                                           const std::string& lc_time_names) const {
    return _runtime_state->timezone() == timezone &&
           _runtime_state->lc_time_names() == lc_time_names;
}

Status PointQueryExecutor::init(const PTabletKeyLookupRequest* request,
                                PTabletKeyLookupResponse* response) {
    SCOPED_TIMER(&_profile_metrics.init_ns);
    _response = response;
    // using cache
    __int128_t uuid =
            static_cast<__int128_t>(request->uuid().uuid_high()) << 64 | request->uuid().uuid_low();
    SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->point_query_executor_mem_tracker());
    auto cache_handle = LookupConnectionCache::instance()->get(uuid);
    const auto& timezone = request->has_time_zone() && !request->time_zone().empty()
                                   ? request->time_zone()
                                   : TimezoneUtils::default_time_zone;
    const auto& lc_time_names = request->lc_time_names();
    _binary_row_format = request->is_binary_row();
    _tablet = DORIS_TRY(ExecEnv::get_tablet(request->tablet_id()));
    // SET time_zone or lc_time_names can reuse the same prepared UUID, but expressions
    // capture these settings at open (e.g. monthname changes from zh_CN to en_US).
    // Rebuild on changes; existing requests retain their original contexts.
    if (cache_handle != nullptr &&
        cache_handle->matches_timezone_and_locale(timezone, lc_time_names)) {
        _reusable = cache_handle;
        _profile_metrics.hit_lookup_cache = true;
    } else {
        // Lightweight request: FE may omit reusable query context and rely on uuid cache.
        // If cache miss and required parameters are absent, ask FE to resend a full request.
        if (uuid != 0 && (!request->has_desc_tbl() || request->desc_tbl().empty() ||
                          !request->has_output_expr() || request->output_expr().empty() ||
                          !request->has_query_options() || request->query_options().empty())) {
            if (VLOG_DEBUG_IS_ON) {
                VLOG_DEBUG << "lookup connection cache miss, ask FE to resend query context"
                           << ", tablet_id=" << request->tablet_id()
                           << ", uuid_high=" << request->uuid().uuid_high()
                           << ", uuid_low=" << request->uuid().uuid_low();
            }
            response->set_need_resend_query_context(true);
            return Status::OK();
        }
        if (uuid == 0 && (!request->has_desc_tbl() || request->desc_tbl().empty() ||
                          !request->has_output_expr() || request->output_expr().empty())) {
            return Status::InvalidArgument(
                    "tablet_fetch_data requires desc_tbl/output_expr when uuid is not set");
        }
        // init handle
        auto reusable_ptr = std::make_shared<Reusable>();
        TDescriptorTable t_desc_tbl;
        TExprList t_output_exprs;
        auto len = cast_set<uint32_t>(request->desc_tbl().size());
        RETURN_IF_ERROR(
                deserialize_thrift_msg(reinterpret_cast<const uint8_t*>(request->desc_tbl().data()),
                                       &len, false, &t_desc_tbl));
        len = cast_set<uint32_t>(request->output_expr().size());
        RETURN_IF_ERROR(deserialize_thrift_msg(
                reinterpret_cast<const uint8_t*>(request->output_expr().data()), &len, false,
                &t_output_exprs));
        _reusable = reusable_ptr;
        TQueryOptions t_query_options;
        len = cast_set<uint32_t>(request->query_options().size());
        if (request->has_query_options()) {
            RETURN_IF_ERROR(deserialize_thrift_msg(
                    reinterpret_cast<const uint8_t*>(request->query_options().data()), &len, false,
                    &t_query_options));
        }
        RETURN_IF_ERROR(reusable_ptr->init(t_desc_tbl, t_output_exprs.exprs, t_query_options,
                                           timezone, lc_time_names, *_tablet->tablet_schema(), 1));
        if (uuid != 0) {
            LookupConnectionCache::instance()->add(uuid, reusable_ptr);
        }
    }
    // Also validate cached query contexts against this tablet's persisted storage policy.
    for (const auto* slot : _reusable->tuple_desc()->slots()) {
        RETURN_IF_ERROR(variant_util::check_variant_execution(*_tablet->tablet_schema(),
                                                              slot->col_unique_id(), slot->type()));
    }
    _init_remote_scan_cache_write_limiter();
    if (request->has_version() && request->version() >= 0) {
        _version = request->version();
    }
    RETURN_IF_ERROR(_init_keys(request));
    _result_block = _reusable->get_block();
    CHECK(_result_block != nullptr);

    return Status::OK();
}

Status PointQueryExecutor::lookup_up() {
    SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->point_query_executor_mem_tracker());
    RETURN_IF_ERROR(_lookup_row_key());
    RETURN_IF_ERROR(_lookup_row_data());
    RETURN_IF_ERROR(_output_data());
    if (_tablet != nullptr) {
        // Timestamp before the counter -- see olap_scanner.cpp.
        _tablet->last_query_scan_time_ms.store(UnixMillis(), std::memory_order_relaxed);
        _tablet->query_scan_count->increment(1);
    }
    return Status::OK();
}

void PointQueryExecutor::print_profile() {
    auto init_us = _profile_metrics.init_ns.value() / 1000;
    auto init_key_us = _profile_metrics.init_key_ns.value() / 1000;
    auto lookup_key_us = _profile_metrics.lookup_key_ns.value() / 1000;
    auto lookup_data_us = _profile_metrics.lookup_data_ns.value() / 1000;
    auto output_data_us = _profile_metrics.output_data_ns.value() / 1000;
    auto load_segments_key_us = _profile_metrics.load_segment_key_stage_ns.value() / 1000;
    auto load_segments_data_us = _profile_metrics.load_segment_data_stage_ns.value() / 1000;
    auto total_us = init_us + lookup_key_us + lookup_data_us + output_data_us;
    auto read_stats = _profile_metrics.read_stats;
    const std::string stats_str = fmt::format(
            "[lookup profile:{}us] init:{}us, init_key:{}us,"
            " lookup_key:{}us, load_segments_key:{}us, lookup_data:{}us, load_segments_data:{}us,"
            " output_data:{}us, "
            "hit_lookup_cache:{}"
            ", is_binary_row:{}, output_columns:{}, total_keys:{}, row_cache_hits:{}"
            ", hit_cached_pages:{}, total_pages_read:{}, compressed_bytes_read:{}, "
            "io_latency:{}ns, "
            "uncompressed_bytes_read:{}, result_data_bytes:{}, row_hits:{}"
            ", rs_column_uid:{}, bytes_read_from_local:{}, bytes_read_from_remote:{}, "
            "local_io_timer:{}, remote_io_timer:{}, local_write_timer:{}",
            total_us, init_us, init_key_us, lookup_key_us, load_segments_key_us, lookup_data_us,
            load_segments_data_us, output_data_us, _profile_metrics.hit_lookup_cache,
            _binary_row_format, _reusable->output_exprs().size(), _row_read_ctxs.size(),
            _profile_metrics.row_cache_hits, read_stats.cached_pages_num,
            read_stats.total_pages_num, read_stats.compressed_bytes_read, read_stats.io_ns,
            read_stats.uncompressed_bytes_read, _profile_metrics.result_data_bytes, _row_hits,
            _reusable->rs_column_uid(),
            _profile_metrics.read_stats.file_cache_stats.bytes_read_from_local,
            _profile_metrics.read_stats.file_cache_stats.bytes_read_from_remote,
            _profile_metrics.read_stats.file_cache_stats.local_io_timer,
            _profile_metrics.read_stats.file_cache_stats.remote_io_timer,
            _profile_metrics.read_stats.file_cache_stats.write_cache_io_timer);

    const auto read_ahead_profile = [&]() {
        if (_profile_metrics.read_stats.read_ahead_stats == nullptr &&
            _read_stats.read_ahead_stats == nullptr) {
            return std::string {};
        }
        RuntimeProfile profile("PageReadAhead");
        for (auto* stats : {&_profile_metrics.read_stats, &_read_stats}) {
            if (stats->read_ahead_stats != nullptr) {
                stats->read_ahead_stats->update_profile(&profile);
            }
        }
        std::ostringstream output;
        profile.pretty_print(&output);
        return "\n" + output.str();
    };

    constexpr static int kSlowThreholdUs = 50 * 1000; // 50ms
    if (total_us > kSlowThreholdUs) {
        LOG(WARNING) << "slow query, " << stats_str << read_ahead_profile();
    } else if (VLOG_DEBUG_IS_ON) {
        VLOG_DEBUG << stats_str << read_ahead_profile();
    } else {
        LOG_EVERY_N(INFO, 1000) << stats_str << read_ahead_profile();
    }
}

Status PointQueryExecutor::_init_keys(const PTabletKeyLookupRequest* request) {
    SCOPED_TIMER(&_profile_metrics.init_key_ns);
    const auto& schema = _tablet->tablet_schema();
    // Point query is only supported on merge-on-write unique key tables.
    DCHECK(schema->keys_type() == UNIQUE_KEYS && _tablet->enable_unique_key_merge_on_write());
    if (schema->keys_type() != UNIQUE_KEYS || !_tablet->enable_unique_key_merge_on_write()) {
        return Status::InvalidArgument(
                "Point query is only supported on merge-on-write unique key tables, "
                "tablet_id={}",
                _tablet->tablet_id());
    }
    // 1. get primary key from conditions
    _row_read_ctxs.resize(request->key_tuples().size());
    // get row cursor and encode keys
    for (int i = 0; i < request->key_tuples().size(); ++i) {
        const KeyTuple& key_tuple = request->key_tuples(i);
        if (UNLIKELY(cast_set<size_t>(key_tuple.key_column_literals_size()) !=
                     schema->num_key_columns())) {
            return Status::InvalidArgument(
                    "Key column count mismatch. expected={}, actual={}, tablet_id={}",
                    schema->num_key_columns(), key_tuple.key_column_literals_size(),
                    _tablet->tablet_id());
        }
        RowCursor cursor;
        std::vector<Field> key_fields;
        key_fields.reserve(key_tuple.key_column_literals_size());
        for (int j = 0; j < key_tuple.key_column_literals_size(); ++j) {
            const auto& literal_bytes = key_tuple.key_column_literals(j);
            TExprNode expr_node;
            auto len = cast_set<uint32_t>(literal_bytes.size());
            RETURN_IF_ERROR(
                    deserialize_thrift_msg(reinterpret_cast<const uint8_t*>(literal_bytes.data()),
                                           &len, false, &expr_node));
            const auto& col = schema->column(j);
            auto data_type = DataTypeFactory::instance().create_data_type(
                    col.type(), col.precision(), col.frac(), col.length());
            key_fields.push_back(data_type->get_field(expr_node));
        }
        RETURN_IF_ERROR(cursor.init_scan_key(_tablet->tablet_schema(), std::move(key_fields)));
        cursor.encode_key_with_padding<true>(&_row_read_ctxs[i]._primary_key,
                                             _tablet->tablet_schema()->num_key_columns(), true);
    }
    return Status::OK();
}

Status PointQueryExecutor::_lookup_row_key() {
    SCOPED_TIMER(&_profile_metrics.lookup_key_ns);
    // 2. lookup row location
    Status st;
    if (_version >= 0) {
        CHECK(config::is_cloud_mode()) << "Only cloud mode support snapshot read at present";
        SyncOptions options;
        options.query_version = _version;
        RETURN_IF_ERROR(std::dynamic_pointer_cast<CloudTablet>(_tablet)->sync_rowsets(options));
    }
    std::vector<RowsetSharedPtr> specified_rowsets;
    {
        std::shared_lock rlock(_tablet->get_header_lock());
        specified_rowsets = _tablet->get_rowset_by_ids(nullptr);
    }
    io::IOContext io_ctx;
    io_ctx.reader_type = ReaderType::READER_QUERY;
    io_ctx.file_cache_stats = &_profile_metrics.read_stats.file_cache_stats;
    io_ctx.remote_scan_cache_write_limiter = _remote_scan_cache_write_limiter.get();
    std::vector<std::unique_ptr<SegmentCacheHandle>> segment_caches(specified_rowsets.size());
    // A cached partial row (e.g. only v) has no row location for reading k or the delete sign.
    const bool use_row_cache =
            !config::disable_storage_row_cache && _reusable->has_full_row_store();
    for (size_t i = 0; i < _row_read_ctxs.size(); ++i) {
        RowLocation location;
        if (use_row_cache) {
            RowCache::CacheHandle cache_handle;
            auto hit_cache = RowCache::instance()->lookup(
                    {_tablet->tablet_id(), _row_read_ctxs[i]._primary_key}, &cache_handle);
            if (hit_cache) {
                _row_read_ctxs[i]._cached_row_data = std::move(cache_handle);
                ++_profile_metrics.row_cache_hits;
                continue;
            }
        }
        // Get rowlocation and rowset, ctx._rowset_ptr will acquire wrap this ptr
        auto rowset_ptr = std::make_unique<RowsetSharedPtr>();
        st = (_tablet->lookup_row_key(_row_read_ctxs[i]._primary_key, nullptr, false,
                                      specified_rowsets, &location, INT32_MAX /*rethink?*/,
                                      segment_caches, rowset_ptr.get(), false, nullptr,
                                      &_profile_metrics.read_stats, nullptr, &io_ctx));
        if (st.is<ErrorCode::KEY_NOT_FOUND>()) {
            continue;
        }
        RETURN_IF_ERROR(st);
        _row_read_ctxs[i]._row_location = location;
        // acquire and wrap this rowset
        (*rowset_ptr)->acquire();
        VLOG_DEBUG << "aquire rowset " << (*rowset_ptr)->rowset_id();
        _row_read_ctxs[i]._rowset_ptr = std::unique_ptr<RowsetSharedPtr, decltype(&release_rowset)>(
                rowset_ptr.release(), &release_rowset);
        _row_hits++;
    }
    return Status::OK();
}

Status PointQueryExecutor::_lookup_row_data() {
    // 3. get values
    SCOPED_TIMER(&_profile_metrics.lookup_data_ns);
    std::shared_ptr<io::FileRangeReadContext> read_ahead_context;
    if (segment_v2::SegmentReadAhead::enabled()) {
        auto* scheduler = ExecEnv::GetInstance()->file_range_read_scheduler();
        DORIS_CHECK(scheduler != nullptr);
        read_ahead_context = scheduler->create_context();
    }
    {
        auto result_columns_guard = _result_block->mutate_columns_scoped();
        MutableColumns& result_columns = result_columns_guard.mutable_columns();
        for (size_t i = 0; i < _row_read_ctxs.size(); ++i) {
            if (_row_read_ctxs[i]._cached_row_data.valid()) {
                RETURN_IF_ERROR(JsonbSerializeUtil::jsonb_to_columns(
                        _reusable->get_data_type_serdes(),
                        _row_read_ctxs[i]._cached_row_data.data().data,
                        _row_read_ctxs[i]._cached_row_data.data().size,
                        _reusable->get_col_uid_to_idx(), result_columns,
                        _reusable->get_col_default_values(), _reusable->include_col_uids()));
                continue;
            }
            if (!_row_read_ctxs[i]._row_location.has_value()) {
                continue;
            }
            std::string value;
            // fill block by row store
            if (_reusable->rs_column_uid() != -1) {
                // Match the lookup guard: partial payloads cannot satisfy column-store reads.
                const bool use_row_cache =
                        !config::disable_storage_row_cache && _reusable->has_full_row_store();
                io::IOContext io_ctx;
                io_ctx.reader_type = ReaderType::READER_QUERY;
                io_ctx.file_cache_stats = &_profile_metrics.read_stats.file_cache_stats;
                io_ctx.remote_scan_cache_write_limiter = _remote_scan_cache_write_limiter.get();
                if (read_ahead_context != nullptr) {
                    const auto& row_loc = _row_read_ctxs[i]._row_location.value();
                    const auto rowset =
                            std::static_pointer_cast<BetaRowset>(*(_row_read_ctxs[i]._rowset_ptr));
                    SegmentCacheHandle segment_cache;
                    RETURN_IF_ERROR(SegmentLoader::instance()->load_segments(
                            rowset, &segment_cache, true, false, &_profile_metrics.read_stats,
                            &io_ctx));
                    const auto& segments = segment_cache.get_segments();
                    const auto it = std::find_if(segments.begin(), segments.end(),
                                                 [&](const auto& segment) {
                                                     return segment->id() == row_loc.segment_id;
                                                 });
                    if (it == segments.end()) {
                        return Status::NotFound("point-read segment not found: {}",
                                                row_loc.segment_id);
                    }
                    RETURN_IF_ERROR(_tablet->lookup_row_data_with_read_ahead(
                            _row_read_ctxs[i]._primary_key, row_loc, *it, rowset,
                            _profile_metrics.read_stats, value, use_row_cache, &io_ctx,
                            read_ahead_context));
                } else {
                    RETURN_IF_ERROR(_tablet->lookup_row_data(
                            _row_read_ctxs[i]._primary_key, _row_read_ctxs[i]._row_location.value(),
                            *(_row_read_ctxs[i]._rowset_ptr), _profile_metrics.read_stats, value,
                            use_row_cache, &io_ctx));
                }
                // serialize value to block, currently only jsonb row format
                RETURN_IF_ERROR(JsonbSerializeUtil::jsonb_to_columns(
                        _reusable->get_data_type_serdes(), value.data(), value.size(),
                        _reusable->get_col_uid_to_idx(), result_columns,
                        _reusable->get_col_default_values(), _reusable->include_col_uids()));
            }
            if (!_reusable->missing_col_uids().empty()) {
                if (!_reusable->runtime_state()->enable_short_circuit_query_access_column_store()) {
                    std::string missing_columns;
                    for (int cid : _reusable->missing_col_uids()) {
                        // Named from the query, not the tablet schema: a column a light schema
                        // change just added is not in the tablet schema yet, and column_by_uid
                        // throws on a uid it does not hold.
                        const int pos = _reusable->get_col_uid_to_idx().at(cid);
                        missing_columns += _reusable->tuple_desc()->slots()[pos]->col_name() + ",";
                    }
                    return Status::InternalError(
                            "Not support column store, set store_row_column=true or "
                            "row_store_columns in table properties, missing columns: " +
                            missing_columns + " should be added to row store");
                }
                // fill missing columns by column store
                RowLocation row_loc = _row_read_ctxs[i]._row_location.value();
                BetaRowsetSharedPtr rowset = std::static_pointer_cast<BetaRowset>(
                        _tablet->get_rowset(row_loc.rowset_id));
                SegmentCacheHandle segment_cache;
                io::IOContext io_ctx;
                io_ctx.reader_type = ReaderType::READER_QUERY;
                io_ctx.file_cache_stats = &_read_stats.file_cache_stats;
                io_ctx.remote_scan_cache_write_limiter = _remote_scan_cache_write_limiter.get();
                {
                    SCOPED_TIMER(&_profile_metrics.load_segment_data_stage_ns);
                    RETURN_IF_ERROR(SegmentLoader::instance()->load_segments(
                            rowset, &segment_cache, true, false, &_read_stats, &io_ctx));
                }
                // find segment
                auto it = std::find_if(segment_cache.get_segments().cbegin(),
                                       segment_cache.get_segments().cend(),
                                       [&](const segment_v2::SegmentSharedPtr& seg) {
                                           return seg->id() == row_loc.segment_id;
                                       });
                const auto& segment = *it;
                const auto tablet_schema = _tablet->tablet_schema();
                StorageReadOptions read_ahead_options;
                read_ahead_options.stats = &_read_stats;
                read_ahead_options.use_page_cache = !config::disable_storage_page_cache;
                read_ahead_options.io_ctx = io_ctx;
                read_ahead_options.version = rowset->version();
                std::unique_ptr<segment_v2::SegmentReadAhead> read_ahead;
                if (read_ahead_context != nullptr) {
                    const auto status = segment_v2::SegmentReadAhead::create_for_query(
                            segment->file_reader(), ExecEnv::GetInstance(), read_ahead_context,
                            read_ahead_options, &read_ahead);
                    if (!status.ok()) {
                        LOG_EVERY_N(WARNING, 100)
                                << "failed to initialize point-read column read-ahead; use the "
                                   "original read path: "
                                << status;
                    }
                }
                const auto missing_column_count = _reusable->missing_col_uids().size();
                std::vector<StorageReadOptions> read_options;
                std::vector<std::unique_ptr<ColumnIterator>> iterators;
                std::vector<segment_v2::RowIdColumnRead> column_reads;
                if (read_ahead != nullptr) {
                    read_options.assign(missing_column_count, read_ahead_options);
                    iterators.resize(missing_column_count);
                    column_reads.reserve(missing_column_count);
                }
                for (int cid : _reusable->missing_col_uids()) {
                    int pos = _reusable->get_col_uid_to_idx().at(cid);
                    std::vector<segment_v2::rowid_t> row_ids {
                            static_cast<segment_v2::rowid_t>(row_loc.row_id)};
                    auto& column = result_columns[pos];
                    std::unique_ptr<ColumnIterator> iter;
                    SlotDescriptor* slot = _reusable->tuple_desc()->slots()[pos];
                    int32_t index = slot->col_unique_id() >= 0
                                            ? tablet_schema->field_index(slot->col_unique_id())
                                            : tablet_schema->field_index(slot->col_name());
                    // A light schema change adds a column without writing anything, and
                    // BaseTablet::_max_version_schema only moves forward on write, so until the
                    // next load on this BE the tablet schema here does not have it. Describe it
                    // from the slot and let the segment answer: its value where a segment written
                    // elsewhere holds the column, its default where none does.
                    TabletSchemaSPtr read_schema = tablet_schema;
                    if (index < 0) {
                        read_schema = std::make_shared<TabletSchema>();
                        read_schema->append_column(Schema::tablet_column_from_slot(*slot));
                    }
                    if (read_ahead != nullptr) {
                        const auto read_index = column_reads.size();
                        column_reads.push_back({.slot = slot,
                                                .result = &column,
                                                .read_options = &read_options[read_index],
                                                .iterator = &iterators[read_index]});
                        continue;
                    }
                    StorageReadOptions storage_read_options;
                    storage_read_options.stats = &_read_stats;
                    storage_read_options.io_ctx = io_ctx;
                    RETURN_IF_ERROR(segment->seek_and_read_by_rowid(
                            *read_schema, slot, row_ids, column, storage_read_options, iter));
                }
                if (read_ahead != nullptr) {
                    const std::vector<segment_v2::rowid_t> row_ids {
                            static_cast<segment_v2::rowid_t>(row_loc.row_id)};
                    RETURN_IF_ERROR(segment_v2::read_columns_by_rowids_with_read_ahead(
                            *segment, *_tablet->tablet_schema(), row_ids, column_reads,
                            *read_ahead));
                }
            }
            // Keep every tuple slot aligned before the next key: JSONB decoding uses the
            // first column's size as the number of rows already materialized.
            for (size_t pos : _reusable->unmaterialized_slot_indices()) {
                result_columns[pos]->insert_default();
            }
        }
    }
    // filter rows by delete sign
    if (_row_hits > 0 && _reusable->delete_sign_idx() != -1) {
        size_t filtered = 0;
        size_t total = 0;
        {
            // clear_column_data will check reference of ColumnPtr, so we need to release
            // reference before clear_column_data
            ColumnPtr delete_filter_columns =
                    _result_block->get_columns()[_reusable->delete_sign_idx()];
            const auto& filter =
                    assert_cast<const ColumnInt8*>(delete_filter_columns.get())->get_data();
            filtered = filter.size() - simd::count_zero_num((int8_t*)filter.data(), filter.size());
            total = filter.size();
        }

        if (filtered == total) {
            _result_block->clear_column_data();
        } else if (filtered > 0) {
            return Status::NotSupported("Not implemented since only single row at present");
        }
    }
    return Status::OK();
}

Status serialize_block(std::shared_ptr<TFetchDataResult> res, PTabletKeyLookupResponse* response) {
    uint8_t* buf = nullptr;
    uint32_t len = 0;
    ThriftSerializer ser(false, 4096);
    RETURN_IF_ERROR(ser.serialize(&(res->result_batch), &len, &buf));
    response->set_row_batch(std::string((const char*)buf, len));
    return Status::OK();
}

Status PointQueryExecutor::_output_data() {
    // 4. exprs exec and serialize to mysql row batches
    SCOPED_TIMER(&_profile_metrics.output_data_ns);
    if (_result_block->rows()) {
        RuntimeState state;
        auto buffer = std::make_shared<PointQueryResultBlockBuffer>(&state);
        // TODO reuse mysql_writer
        VMysqlResultWriter mysql_writer(buffer, _reusable->output_exprs(), nullptr,
                                        _binary_row_format);
        RETURN_IF_ERROR(mysql_writer.init(_reusable->runtime_state()));
        _result_block->clear_names();
        RETURN_IF_ERROR(mysql_writer.write(_reusable->runtime_state(), *_result_block));
        RETURN_IF_ERROR(serialize_block(buffer->get_block(), _response));
        VLOG_DEBUG << "dump block " << _result_block->dump_data();
    } else {
        _response->set_empty_batch(true);
    }
    _profile_metrics.result_data_bytes = _result_block->bytes();
    _reusable->return_block(_result_block);
    return Status::OK();
}

#include "common/compile_check_end.h"

} // namespace doris
