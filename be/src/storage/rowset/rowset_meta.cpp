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

#include "storage/rowset/rowset_meta.h"

#include <gen_cpp/olap_file.pb.h>
#include <glog/logging.h>

#include <algorithm>
#include <iterator>
#include <memory>
#include <random>

#include "cloud/cloud_storage_engine.h"
#include "common/logging.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "exec/common/variant_util.h"
#include "google/protobuf/util/message_differencer.h"
#include "io/fs/encrypted_fs_factory.h"
#include "io/fs/file_system.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "io/fs/packed_file_manager.h"
#include "io/fs/packed_file_system.h"
#include "json2pb/json_to_pb.h"
#include "json2pb/pb_to_json.h"
#include "runtime/exec_env.h"
#include "storage/key/row_key_encoder.h"
#include "storage/olap_common.h"
#include "storage/storage_policy.h"
#include "storage/tablet/base_tablet.h"
#include "storage/tablet/tablet_fwd.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/tablet/tablet_schema_cache.h"
#include "util/lru_cache.h"
#include "util/slice.h"

namespace doris {

RowsetMeta::~RowsetMeta() {
    if (_handle) {
        TabletSchemaCache::instance()->release(_handle);
    }
}

bool RowsetMeta::init(std::string_view pb_rowset_meta) {
    bool ret = _deserialize_from_pb(pb_rowset_meta);
    if (!ret) {
        return false;
    }
    _init();
    return true;
}

bool RowsetMeta::init(const RowsetMeta* rowset_meta) {
    RowsetMetaPB rowset_meta_pb;
    rowset_meta->to_rowset_pb(&rowset_meta_pb);
    return init_from_pb(rowset_meta_pb);
}

bool RowsetMeta::init_from_pb(const RowsetMetaPB& rowset_meta_pb) {
    if (rowset_meta_pb.has_inverted_index_storage_format()) {
        _rowset_meta_pb.set_inverted_index_storage_format(
                rowset_meta_pb.inverted_index_storage_format());
    } else {
        _rowset_meta_pb.clear_inverted_index_storage_format();
    }
    if (rowset_meta_pb.has_tablet_schema()) {
        TabletSchemaPB schema_pb = rowset_meta_pb.tablet_schema();
        if (rowset_meta_pb.has_inverted_index_storage_format()) {
            schema_pb.set_inverted_index_storage_format(
                    rowset_meta_pb.inverted_index_storage_format());
        }
        set_tablet_schema(schema_pb);
    }
    // Release ownership of TabletSchemaPB from `rowset_meta_pb` and then set it back to `rowset_meta_pb`,
    // this won't break const semantics of `rowset_meta_pb`, because `rowset_meta_pb` is not changed
    // before and after call this method.
    auto& mut_rowset_meta_pb = const_cast<RowsetMetaPB&>(rowset_meta_pb);
    auto* schema = mut_rowset_meta_pb.release_tablet_schema();
    _rowset_meta_pb = mut_rowset_meta_pb;
    mut_rowset_meta_pb.set_allocated_tablet_schema(schema);
    _init();
    return true;
}

bool RowsetMeta::init_from_json(const std::string& json_rowset_meta) {
    bool ret = json2pb::JsonToProtoMessage(json_rowset_meta, &_rowset_meta_pb);
    if (!ret) {
        return false;
    }
    _init();
    return true;
}

bool RowsetMeta::json_rowset_meta(std::string* json_rowset_meta) {
    json2pb::Pb2JsonOptions json_options;
    json_options.pretty_json = true;
    bool ret = json2pb::ProtoMessageToJson(_rowset_meta_pb, json_rowset_meta, json_options);
    return ret;
}

io::FileSystemSPtr RowsetMeta::physical_fs() {
    if (is_local()) {
        return io::global_local_filesystem();
    }

    auto storage_resource = remote_storage_resource();
    if (storage_resource) {
        return storage_resource.value()->fs;
    } else {
        LOG(WARNING) << storage_resource.error();
        return nullptr;
    }
}

io::FileSystemSPtr RowsetMeta::_wrap_packed_fs(io::FileSystemSPtr fs) {
    if (fs == nullptr || _rowset_meta_pb.packed_slice_locations_size() == 0) {
        return fs;
    }

    std::unordered_map<std::string, io::PackedSliceLocation> index_map;
    for (const auto& [path, index_pb] : _rowset_meta_pb.packed_slice_locations()) {
        io::PackedSliceLocation index;
        index.packed_file_path = index_pb.packed_file_path();
        index.offset = index_pb.offset();
        index.size = index_pb.size();
        index.packed_file_size = index_pb.has_packed_file_size() ? index_pb.packed_file_size() : -1;
        index.tablet_id = tablet_id();
        index.rowset_id = _rowset_id.to_string();
        index.resource_id = fs->id();
        index_map[path] = index;
    }
    if (index_map.empty()) {
        return fs;
    }

    io::PackedAppendContext append_info;
    append_info.tablet_id = tablet_id();
    append_info.rowset_id = _rowset_id.to_string();
    append_info.txn_id = txn_id();
    return std::make_shared<io::PackedFileSystem>(std::move(fs), std::move(index_map),
                                                  std::move(append_info));
}

io::FileSystemSPtr RowsetMeta::packed_physical_fs() {
    return _wrap_packed_fs(physical_fs());
}

io::FileSystemSPtr RowsetMeta::fs() {
    auto fs = physical_fs();

#ifndef BE_TEST
    auto algorithm = _determine_encryption_once.call([this]() -> Result<EncryptionAlgorithmPB> {
        auto maybe_tablet = ExecEnv::get_tablet(tablet_id());
        if (!maybe_tablet) {
            LOG(WARNING) << "get tablet failed: " << maybe_tablet.error();
            return ResultError(maybe_tablet.error());
        }
        auto tablet = maybe_tablet.value();
        return tablet->tablet_meta()->encryption_algorithm();
    });
    if (!algorithm.has_value()) {
        // TODO: return a Result<FileSystemSPtr> in this method?
        return nullptr;
    }

    // Apply packed file system first
    io::FileSystemSPtr wrapped = _wrap_packed_fs(std::move(fs));

    // Then apply encryption on top
    wrapped = io::make_file_system(wrapped, algorithm.value());
    return wrapped;
#else
    return fs;
#endif
}

Result<const StorageResource*> RowsetMeta::remote_storage_resource() {
    if (is_local()) {
        return ResultError(Status::InternalError<false>(
                "local rowset has no storage resource. tablet_id={} rowset_id={}", tablet_id(),
                _rowset_id.to_string()));
    }

    if (!_storage_resource.fs) {
        if (auto storage_resource = get_storage_resource(resource_id())) {
            _storage_resource = std::move(storage_resource->first);
        } else {
            if (config::is_cloud_mode()) {
                // When creating a new cluster or creating a storage resource, BE may not sync storage resource,
                // at the moment a query is coming, the BetaRowsetReader call loadSegment and use this method
                // to get the storage resource, so we need to sync storage resource here.
                ExecEnv::GetInstance()->storage_engine().to_cloud().sync_storage_vault();
                if (auto retry_resource = get_storage_resource(resource_id())) {
                    _storage_resource = std::move(retry_resource->first);
                    return &_storage_resource;
                }
            }
            return ResultError(Status::InternalError<false>(
                    "cannot find storage resource. resource_id={}", resource_id()));
        }
    }
    return &_storage_resource;
}

void RowsetMeta::set_remote_storage_resource(StorageResource resource) {
    _storage_resource = std::move(resource);
    _rowset_meta_pb.set_resource_id(_storage_resource.fs->id());
}

bool RowsetMeta::has_variant_type_in_schema() const {
    return _schema && _schema->num_variant_columns() > 0;
}

void RowsetMeta::to_rowset_pb(RowsetMetaPB* rs_meta_pb, bool skip_schema) const {
    *rs_meta_pb = _rowset_meta_pb;
    if (_schema) [[likely]] {
        rs_meta_pb->set_schema_version(_schema->schema_version());
        if (!skip_schema) {
            // For cloud, separate tablet schema from rowset meta to reduce persistent size.
            _schema->to_schema_pb(rs_meta_pb->mutable_tablet_schema());
            if (rs_meta_pb->has_inverted_index_storage_format()) {
                rs_meta_pb->mutable_tablet_schema()->set_inverted_index_storage_format(
                        rs_meta_pb->inverted_index_storage_format());
            }
        }
    }
    rs_meta_pb->set_has_variant_type_in_schema(has_variant_type_in_schema());
}

RowsetMetaPB RowsetMeta::get_rowset_pb(bool skip_schema) const {
    RowsetMetaPB rowset_meta_pb;
    to_rowset_pb(&rowset_meta_pb, skip_schema);
    return rowset_meta_pb;
}

void RowsetMeta::set_tablet_schema(const TabletSchemaSPtr& tablet_schema) {
    if (_rowset_meta_pb.has_inverted_index_storage_format()) {
        TabletSchemaPB schema_pb;
        tablet_schema->to_schema_pb(&schema_pb);
        set_tablet_schema(schema_pb);
        return;
    }
    auto old_schema = _schema;
    if (_handle) {
        TabletSchemaCache::instance()->release(_handle);
    }
    auto pair = TabletSchemaCache::instance()->insert(tablet_schema->to_key());
    _handle = pair.first;
    _schema = pair.second;
    const auto prefix = _rowset_meta_pb.segments_key_bounds_ordered_prefix_columns();
    if (prefix > 0 && old_schema != nullptr &&
        (prefix > RowKeyEncoder::ordered_prefix_columns(*_schema) ||
         RowKeyEncoder::matching_key_prefix(*old_schema, *_schema, prefix) != prefix)) {
        set_ordered_key_bounds_prefix(0);
    }
}

void RowsetMeta::set_tablet_schema(const TabletSchemaPB& tablet_schema) {
    TabletSchemaPB resolved_schema = tablet_schema;
    if (_rowset_meta_pb.has_inverted_index_storage_format()) {
        resolved_schema.set_inverted_index_storage_format(
                _rowset_meta_pb.inverted_index_storage_format());
    }
    auto old_schema = _schema;
    if (_handle) {
        TabletSchemaCache::instance()->release(_handle);
    }
    auto pair = TabletSchemaCache::instance()->insert(
            TabletSchema::deterministic_string_serialize(resolved_schema));
    _handle = pair.first;
    _schema = pair.second;
    const auto prefix = _rowset_meta_pb.segments_key_bounds_ordered_prefix_columns();
    if (prefix > 0 && old_schema != nullptr &&
        (prefix > RowKeyEncoder::ordered_prefix_columns(*_schema) ||
         RowKeyEncoder::matching_key_prefix(*old_schema, *_schema, prefix) != prefix)) {
        set_ordered_key_bounds_prefix(0);
    }
}

void RowsetMeta::set_inverted_index_storage_format(InvertedIndexStorageFormatPB format) {
    _rowset_meta_pb.set_inverted_index_storage_format(format);
    if (_schema && _schema->get_inverted_index_storage_format() != format) {
        TabletSchemaPB schema_pb;
        _schema->to_schema_pb(&schema_pb);
        schema_pb.set_inverted_index_storage_format(format);
        set_tablet_schema(schema_pb);
    }
}

bool RowsetMeta::_deserialize_from_pb(std::string_view value) {
    if (!_rowset_meta_pb.ParseFromArray(value.data(), cast_set<int32_t>(value.size()))) {
        _rowset_meta_pb.Clear();
        return false;
    }
    if (_rowset_meta_pb.has_tablet_schema()) {
        TabletSchemaPB schema_pb = _rowset_meta_pb.tablet_schema();
        if (_rowset_meta_pb.has_inverted_index_storage_format()) {
            schema_pb.set_inverted_index_storage_format(
                    _rowset_meta_pb.inverted_index_storage_format());
        }
        set_tablet_schema(schema_pb);
        _rowset_meta_pb.set_allocated_tablet_schema(nullptr);
    }
    return true;
}

bool RowsetMeta::_serialize_to_pb(std::string* value) {
    if (value == nullptr) {
        return false;
    }
    RowsetMetaPB rowset_meta_pb = _rowset_meta_pb;
    if (_schema) {
        _schema->to_schema_pb(rowset_meta_pb.mutable_tablet_schema());
        if (rowset_meta_pb.has_inverted_index_storage_format()) {
            rowset_meta_pb.mutable_tablet_schema()->set_inverted_index_storage_format(
                    rowset_meta_pb.inverted_index_storage_format());
        }
    }
    return rowset_meta_pb.SerializeToString(value);
}

void RowsetMeta::_init() {
    if (_rowset_meta_pb.rowset_id() > 0) {
        _rowset_id.init(_rowset_meta_pb.rowset_id());
    } else {
        _rowset_id.init(_rowset_meta_pb.rowset_id_v2());
    }
    _validate_segment_ids();
    update_metadata_size();
}

void RowsetMeta::_validate_segment_ids() const {
    if (!has_segment_ids()) {
        return;
    }
    DORIS_CHECK_EQ(_rowset_meta_pb.segment_ids_size(), _rowset_meta_pb.num_segments());
    int64_t prev_segment_id = -1;
    for (const auto segment_id : _rowset_meta_pb.segment_ids()) {
        DORIS_CHECK_GE(segment_id, 0);
        DORIS_CHECK_GT(segment_id, prev_segment_id);
        prev_segment_id = segment_id;
    }
}

void RowsetMeta::set_segment_ids(const std::vector<int64_t>& segment_ids) {
    _rowset_meta_pb.mutable_segment_ids()->Assign(segment_ids.begin(), segment_ids.end());
    set_num_segments(cast_set<int64_t>(segment_ids.size()));
    _validate_segment_ids();
}

Result<size_t> RowsetMeta::position_of(int64_t seg_id) const {
    DORIS_CHECK_GE(seg_id, 0);
    if (!has_segment_ids()) {
        if (seg_id >= num_segments()) {
            return ResultError(Status::Error<ErrorCode::NOT_FOUND>(
                    "segment {} not found in rowset {}, tablet {}", seg_id, rowset_id().to_string(),
                    tablet_id()));
        }
        return cast_set<size_t>(seg_id);
    }
    const auto& segment_ids = _rowset_meta_pb.segment_ids();
    auto it = std::lower_bound(segment_ids.begin(), segment_ids.end(), seg_id);
    if (it == segment_ids.end() || *it != seg_id) {
        return ResultError(
                Status::Error<ErrorCode::NOT_FOUND>("segment {} not found in rowset {}, tablet {}",
                                                    seg_id, rowset_id().to_string(), tablet_id()));
    }
    return cast_set<size_t>(std::distance(segment_ids.begin(), it));
}

void RowsetMeta::add_segments_file_size(const std::vector<size_t>& seg_file_size) {
    _rowset_meta_pb.set_enable_segments_file_size(true);
    for (auto fsize : seg_file_size) {
        _rowset_meta_pb.add_segments_file_size(fsize);
    }
}

int64_t RowsetMeta::segment_file_size_by_pos(size_t pos) const {
    DCHECK(_rowset_meta_pb.segments_file_size().empty() ||
           _rowset_meta_pb.segments_file_size_size() > cast_set<int>(pos))
            << _rowset_meta_pb.segments_file_size_size() << ' ' << pos;
    return _rowset_meta_pb.enable_segments_file_size()
                   ? (_rowset_meta_pb.segments_file_size_size() > cast_set<int>(pos)
                              ? _rowset_meta_pb.segments_file_size(cast_set<int>(pos))
                              : -1)
                   : -1;
}

uint32_t RowsetMeta::ordered_key_bounds_prefix(const TabletSchema& target) const {
    const uint32_t prefix = _rowset_meta_pb.segments_key_bounds_ordered_prefix_columns();
    if (prefix == 0 || _schema == nullptr || num_segments() == 0 ||
        _rowset_meta_pb.segments_key_bounds_size() !=
                (is_segments_key_bounds_aggregated() ? 1 : num_segments()) ||
        prefix > RowKeyEncoder::ordered_prefix_columns(*_schema)) {
        return 0;
    }
    return RowKeyEncoder::matching_key_prefix(
            *_schema, target, std::min(prefix, RowKeyEncoder::ordered_prefix_columns(target)));
}

void RowsetMeta::set_ordered_key_bounds_prefix(uint32_t columns) {
    if (columns == 0) {
        _rowset_meta_pb.clear_segments_key_bounds_ordered_prefix_columns();
    } else {
        _rowset_meta_pb.set_segments_key_bounds_ordered_prefix_columns(columns);
    }
}

bool RowsetMeta::project_key_bounds(KeyBoundsPB& bounds, const TabletSchema& schema,
                                    uint32_t prefix, bool truncated) {
    const auto min = RowKeyEncoder::project_key_prefix(bounds.min_key(), schema, prefix, truncated);
    const auto max = RowKeyEncoder::project_key_prefix(bounds.max_key(), schema, prefix, truncated);
    if (!min || !max) {
        return false;
    }
    bounds.mutable_min_key()->resize(min->size());
    bounds.mutable_max_key()->resize(max->size());
    return true;
}

bool RowsetMeta::has_ordered_segments(const TabletSchema& target) const {
    if (num_segments() <= 1) {
        return true;
    }
    const auto prefix = ordered_key_bounds_prefix(target);
    // A newly proven range by itself does not certify order. NONOVERLAPPING
    // must have been established separately by the writer for this prefix.
    return prefix > 0 && segments_overlap() == NONOVERLAPPING &&
           prefix == _rowset_meta_pb.segments_key_bounds_ordered_prefix_columns();
}

bool RowsetMeta::strictly_precedes(const RowsetMeta& next, const TabletSchema& target,
                                   uint32_t prefix_limit) const {
    const auto prefix = std::min({ordered_key_bounds_prefix(target),
                                  next.ordered_key_bounds_prefix(target), prefix_limit});
    if (prefix == 0) {
        return false;
    }
    const bool lhs_truncated = is_segments_key_bounds_truncated();
    const bool rhs_truncated = next.is_segments_key_bounds_truncated();
    const auto lhs = RowKeyEncoder::project_key_prefix(
            get_segments_key_bounds().rbegin()->max_key(), target, prefix, lhs_truncated);
    const auto rhs = RowKeyEncoder::project_key_prefix(
            next.get_segments_key_bounds().begin()->min_key(), target, prefix, rhs_truncated);
    return lhs && rhs &&
           Slice::lhs_is_strictly_less_than_rhs(Slice(lhs->data(), lhs->size()), lhs_truncated,
                                                Slice(rhs->data(), rhs->size()), rhs_truncated);
}

void RowsetMeta::copy_segments_key_bounds_from(const RowsetMeta& source) {
    const auto& pb = source._rowset_meta_pb;
    const auto prefix = _schema != nullptr ? source.ordered_key_bounds_prefix(*_schema) : 0;
    set_ordered_key_bounds_prefix(prefix == pb.segments_key_bounds_ordered_prefix_columns() ? prefix
                                                                                            : 0);
    _rowset_meta_pb.mutable_segments_key_bounds()->CopyFrom(pb.segments_key_bounds());
    // Older metadata may omit these flags; retain presence as well as their values.
    if (pb.has_segments_key_bounds_aggregated()) {
        _rowset_meta_pb.set_segments_key_bounds_aggregated(pb.segments_key_bounds_aggregated());
    } else {
        _rowset_meta_pb.clear_segments_key_bounds_aggregated();
    }
    if (pb.has_segments_key_bounds_truncated()) {
        _rowset_meta_pb.set_segments_key_bounds_truncated(pb.segments_key_bounds_truncated());
    } else {
        _rowset_meta_pb.clear_segments_key_bounds_truncated();
    }
}

void RowsetMeta::set_segments_key_bounds(const std::vector<KeyBoundsPB>& segments_key_bounds,
                                         bool aggregate_into_single) {
    _rowset_meta_pb.clear_segments_key_bounds_ordered_prefix_columns();
    _rowset_meta_pb.clear_segments_key_bounds();
    bool did_aggregate = aggregate_into_single && !segments_key_bounds.empty();
    if (did_aggregate) {
        const std::string* overall_min = &segments_key_bounds.front().min_key();
        const std::string* overall_max = &segments_key_bounds.front().max_key();
        for (const KeyBoundsPB& key_bounds : segments_key_bounds) {
            if (key_bounds.min_key() < *overall_min) {
                overall_min = &key_bounds.min_key();
            }
            const auto& candidate = key_bounds.max_key();
            bool larger = candidate > *overall_max;
            if (is_segments_key_bounds_truncated()) {
                // A shorter upper bound may cover all keys with that prefix.
                const auto common_size = std::min(candidate.size(), overall_max->size());
                const auto cmp = candidate.compare(0, common_size, *overall_max, 0, common_size);
                larger = cmp > 0 || (cmp == 0 && candidate.size() < overall_max->size());
            }
            if (larger) {
                overall_max = &candidate;
            }
        }
        KeyBoundsPB* aggregated = _rowset_meta_pb.add_segments_key_bounds();
        aggregated->set_min_key(*overall_min);
        aggregated->set_max_key(*overall_max);
    } else {
        for (const KeyBoundsPB& key_bounds : segments_key_bounds) {
            KeyBoundsPB* new_key_bounds = _rowset_meta_pb.add_segments_key_bounds();
            *new_key_bounds = key_bounds;
        }
    }
    set_segments_key_bounds_aggregated(did_aggregate);

    int32_t truncation_threshold = config::segments_key_bounds_truncation_threshold;
    if (config::random_segments_key_bounds_truncation) {
        std::mt19937 generator(std::random_device {}());
        std::uniform_int_distribution<int> distribution(-10, 40);
        truncation_threshold = distribution(generator);
    }
    bool really_do_truncation {false};
    if (truncation_threshold > 0) {
        for (auto& segment_key_bounds : *_rowset_meta_pb.mutable_segments_key_bounds()) {
            if (segment_key_bounds.min_key().size() > truncation_threshold) {
                really_do_truncation = true;
                segment_key_bounds.mutable_min_key()->resize(truncation_threshold);
            }
            if (segment_key_bounds.max_key().size() > truncation_threshold) {
                really_do_truncation = true;
                segment_key_bounds.mutable_max_key()->resize(truncation_threshold);
            }
        }
    }
    set_segments_key_bounds_truncated(really_do_truncation || is_segments_key_bounds_truncated());
}

void RowsetMeta::merge_rowset_meta(const RowsetMeta& other) {
    set_num_segments(num_segments() + other.num_segments());
    set_num_rows(num_rows() + other.num_rows());
    set_data_disk_size(data_disk_size() + other.data_disk_size());
    set_total_disk_size(total_disk_size() + other.total_disk_size());
    set_index_disk_size(index_disk_size() + other.index_disk_size());
    set_total_disk_size(data_disk_size() + index_disk_size());
    set_segments_key_bounds_truncated(is_segments_key_bounds_truncated() ||
                                      other.is_segments_key_bounds_truncated());
    // merge_rowset_meta is used in the MOW partial-update publish path, which relies
    // on per-segment bounds. Aggregation should never be enabled for MOW rowsets,
    // so we do not expect either side to be aggregated here.
    DCHECK(!is_segments_key_bounds_aggregated() && !other.is_segments_key_bounds_aggregated())
            << "merge_rowset_meta encountered aggregated key bounds";
    if (_rowset_meta_pb.num_segment_rows_size() > 0) {
        if (other.num_segments() > 0) {
            if (other._rowset_meta_pb.num_segment_rows_size() > 0) {
                for (auto row_count : other._rowset_meta_pb.num_segment_rows()) {
                    _rowset_meta_pb.add_num_segment_rows(row_count);
                }
            } else {
                // This may happen when a partial update load commits in high version doirs_be
                // and publishes with new segments in low version doris_be. In this case, just clear
                // all num_segment_rows.
                _rowset_meta_pb.clear_num_segment_rows();
            }
        }
    }
    for (auto&& key_bound : other.get_segments_key_bounds()) {
        add_segment_key_bounds(key_bound);
    }
    if (_rowset_meta_pb.enable_segments_file_size() &&
        other._rowset_meta_pb.enable_segments_file_size()) {
        for (auto fsize : other.segments_file_size()) {
            _rowset_meta_pb.add_segments_file_size(fsize);
        }
    }
    if (_rowset_meta_pb.enable_inverted_index_file_info() &&
        other._rowset_meta_pb.enable_inverted_index_file_info()) {
        for (auto finfo : other.inverted_index_file_info()) {
            InvertedIndexFileInfo* new_file_info = _rowset_meta_pb.add_inverted_index_file_info();
            *new_file_info = finfo;
        }
    }
    // In partial update the rowset schema maybe updated when table contains variant type, so we need the newest schema to be updated
    // Otherwise the schema is stale and lead to wrong data read
    TEST_SYNC_POINT_RETURN_WITH_VOID("RowsetMeta::merge_rowset_meta:skip_schema_merge");
    if (tablet_schema()->num_variant_columns() > 0) {
        // merge extracted columns
        TabletSchemaSPtr merged_schema;
        static_cast<void>(variant_util::get_least_common_schema(
                {tablet_schema(), other.tablet_schema()}, nullptr, merged_schema));
        if (*_schema != *merged_schema) {
            set_tablet_schema(merged_schema);
        }
    }
    if (rowset_state() == RowsetStatePB::BEGIN_PARTIAL_UPDATE) {
        set_rowset_state(RowsetStatePB::COMMITTED);
    }

    update_metadata_size();
}

int64_t RowsetMeta::get_metadata_size() const {
    return sizeof(RowsetMeta) + _rowset_meta_pb.ByteSizeLong();
}

InvertedIndexFileInfo RowsetMeta::inverted_index_file_info_by_pos(size_t pos) const {
    return _rowset_meta_pb.enable_inverted_index_file_info()
                   ? (_rowset_meta_pb.inverted_index_file_info_size() > cast_set<int>(pos)
                              ? _rowset_meta_pb.inverted_index_file_info(cast_set<int>(pos))
                              : InvertedIndexFileInfo())
                   : InvertedIndexFileInfo();
}

void RowsetMeta::add_inverted_index_files_info(
        const std::vector<const InvertedIndexFileInfo*>& idx_file_info) {
    _rowset_meta_pb.set_enable_inverted_index_file_info(true);
    for (auto finfo : idx_file_info) {
        auto* new_file_info = _rowset_meta_pb.add_inverted_index_file_info();
        *new_file_info = *finfo;
    }
}

bool operator==(const RowsetMeta& a, const RowsetMeta& b) {
    if (a._rowset_id != b._rowset_id) return false;
    if (a._is_removed_from_rowset_meta != b._is_removed_from_rowset_meta) return false;
    if (!google::protobuf::util::MessageDifferencer::Equals(a._rowset_meta_pb, b._rowset_meta_pb))
        return false;
    return true;
}

} // namespace doris
