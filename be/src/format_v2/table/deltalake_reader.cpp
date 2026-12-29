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

#include "format_v2/table/deltalake_reader.h"

#include <unicode/locid.h>
#include <unicode/unistr.h>

#include <algorithm>
#include <charconv>
#include <limits>

#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "exprs/expr_zonemap_filter.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr_context.h"
#include "format/table/deletion_vector_reader.h"
#include "format_v2/column_mapper.h"
#include "format_v2/parquet/parquet_reader.h"
#include "format_v2/schema_projection.h"
#include "format_v2/table/delta_sys_table_reader.h"
#include "format_v2/table/parquet_variant_schema.h"
#include "format_v2/table/schema_history_util.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/runtime_state.h"

namespace doris::format::deltalake {

namespace {

// Both the physical and logical value of a rebased DATE precede 1582-10-15.
// A direct equality or lower bound in the common calendar therefore cannot
// select either representation. Do not apply this proof to casts, OR or NOT.
bool excludes_pre_cutover_dates(const FileScanRequest& request) {
    if (request.conjuncts.size() != 1 || request.metadata_pruning_safe_conjunct_count == 0) {
        return false;
    }
    const auto& root = request.conjuncts.front()->root();
    const auto fn = std::dynamic_pointer_cast<VectorizedFnCall>(root);
    if (!fn) {
        return false;
    }
    const auto cmp = expr_zonemap::extract_slot_and_literal(root->children());
    if (!cmp || remove_nullable(cmp->slot_type)->get_primitive_type() != TYPE_DATEV2 ||
        cmp->literal.get_type() != TYPE_DATEV2) {
        return false;
    }
    const auto& date = cmp->literal.get<TYPE_DATEV2>();
    if (date.year() * 10000 + date.month() * 100 + date.day() < 15821015) {
        return false;
    }
    const auto& name = fn->function_name();
    return name == "eq" ||
           (cmp->literal_on_left ? name == "lt" || name == "le" : name == "gt" || name == "ge");
}

bool has_data_field_id(const ColumnDefinition& column) {
    return column.column_type == ColumnType::DATA_COLUMN &&
           (column.has_identifier_field_id() ||
            std::ranges::any_of(column.children, has_data_field_id));
}

// The FE folds logical struct fields with Locale.ROOT. BY_NAME only folds ASCII in the BE.
// Keep the physical spelling for the native reader and for CoW's full physical projection.
void add_delta_name_aliases(std::vector<ColumnDefinition>& fields) {
    for (auto& field : fields) {
        if (std::ranges::any_of(field.name, [](unsigned char c) { return c >= 0x80; })) {
            std::string folded;
            icu::UnicodeString::fromUTF8(field.name)
                    .toLower(icu::Locale::getRoot())
                    .toUTF8String(folded);
            if (folded != field.name) {
                field.name_mapping.push_back(std::move(folded));
            }
        }
        add_delta_name_aliases(field.children);
    }
}

void clear_parquet_field_ids(std::vector<ColumnDefinition>& columns) {
    for (auto& column : columns) {
        if (column.column_type == ColumnType::DATA_COLUMN) {
            column.identifier = Field {};
            clear_parquet_field_ids(column.children);
        }
    }
}

// NONE has no schema dictionary, and ID must trust the footer IDs even after a rename.
// A projected TIMESTAMPTZ (including a CoW rewrite column) identifies an instant even
// when Spark wrote INT96 without a UTC annotation. Never round-trip it through local time:
// the two occurrences of 01:30 during a DST rollback would become indistinguishable.
bool projects_delta_instant(const ColumnDefinition& column) {
    return remove_nullable(column.type)->get_primitive_type() == TYPE_TIMESTAMPTZ ||
           std::ranges::any_of(column.children, projects_delta_instant);
}

ColumnDefinition* delta_file_field(const ColumnDefinition& projected,
                                   std::vector<ColumnDefinition>& fields,
                                   TableColumnMappingMode mode) {
    const auto* match = mode == TableColumnMappingMode::BY_FIELD_ID
                                ? find_column_by_field_id(projected, fields, false)
                                : find_column_by_name(projected, fields);
    return match == nullptr ? nullptr : &fields[match - fields.data()];
}

void mark_delta_instants(const ColumnDefinition& projected, ColumnDefinition& file,
                         TableColumnMappingMode mode) {
    const auto type = remove_nullable(projected.type)->get_primitive_type();
    const auto file_type = remove_nullable(file.type)->get_primitive_type();
    if (type == TYPE_TIMESTAMPTZ && file_type == TYPE_DATETIMEV2) {
        file.timestamp_is_adjusted_to_utc = true;
    } else if (type == TYPE_STRUCT && file_type == TYPE_STRUCT) {
        for (const auto& child : projected.children) {
            if (auto* match = delta_file_field(child, file.children, mode)) {
                mark_delta_instants(child, *match, mode);
            }
        }
    } else if ((type == TYPE_ARRAY || type == TYPE_MAP) && file_type == type) {
        // Collection wrappers have structural positions, independent of names and field IDs.
        DORIS_CHECK_LE(projected.children.size(), file.children.size());
        for (size_t i = 0; i < projected.children.size(); ++i) {
            mark_delta_instants(projected.children[i], file.children[i], mode);
        }
    }
}

// A file rewritten by another writer can contain both materialized and default IDs.
// For example, an updated row keeps ID 7 even at position 0 of a file with base ID 100.
Status read_delta_lineage(const Block& file, const ColumnInt64& positions,
                          std::optional<size_t> index, int64_t base, bool row_id,
                          const std::string& name, ColumnInt64& values) {
    const auto& offsets = positions.get_data();
    const auto rows = offsets.size();
    const uint8_t* null_map = nullptr;
    const int64_t* stored = nullptr;
    if (index) {
        const IColumn& old = *file.get_by_position(*index).column;
        const IColumn& nested = peel_nullable(old, 0, &null_map);
        stored = assert_cast<const ColumnInt64&>(nested).get_data().data();
    }
    auto& output = values.get_data();
    output.resize(rows);
    for (size_t i = 0; i < rows; ++i) {
        int64_t value;
        if (stored != nullptr && (null_map == nullptr || !null_map[i])) {
            value = stored[i];
        } else if (row_id) {
            const int64_t pos = offsets[i];
            if (pos < 0 || pos > std::numeric_limits<int64_t>::max() - base) {
                return Status::DataQualityError("Invalid Delta row ID at position {}", pos);
            }
            value = base + pos;
        } else {
            value = base;
        }
        if (value < 0) {
            return Status::DataQualityError("Negative Delta tracking value for {}", name);
        }
        output[i] = value;
    }
    return Status::OK();
}

} // namespace

Status DeltaReader::prepare_split(const SplitReadOptions& options) {
    {
        SCOPED_TIMER(_profile.total_timer);
        SCOPED_TIMER(_profile.prepare_split_timer);
        _split_schema_id = -1;
        _is_rewrite = false;
        _rewrite_row_id_output.reset();
        _rewrite_row_version_output.reset();
        _rewrite_version_col_name.clear();
        _rewrite_default_commit_version = -1;
        _rewrite_tracking.reset();
        _append_rewrite_positions = false;
        const auto& params = options.current_range.table_format_params;
        if (params.__isset.deltalake_params && params.deltalake_params.__isset.schema_id) {
            _split_schema_id = params.deltalake_params.schema_id;
            // Older FEs can lose the current schema ID when generating CDF splits concurrently.
            // Reject an incomplete mapping: falling back to names can misread renamed columns.
            if (!can_map_by_history_schema(_scan_params, _split_schema_id)) {
                return Status::InvalidArgument(
                        "Cannot resolve Delta file schema {} in scan parameters for {} "
                        "(current schema ID set: {}, file schema found: {})",
                        _split_schema_id, params.table_format_type,
                        _scan_params != nullptr && _scan_params->__isset.current_schema_id,
                        find_history_schema(_scan_params, _split_schema_id) != nullptr);
            }
        }
    }
    RETURN_IF_ERROR(TableReader::prepare_split(options));
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.prepare_split_timer);
    if (current_split_pruned() ||
        options.current_range.table_format_params.deltalake_params.__isset.sys_table_batch) {
        return Status::OK();
    }
    const auto& delta = options.current_range.table_format_params.deltalake_params;
    if (delta.__isset.cdf) {
        const auto& cdf = delta.cdf;
        DORIS_CHECK(cdf.__isset.commit_version && cdf.__isset.commit_timestamp_millis);
        _partition_values.emplace("_commit_version",
                                  Field::create_field<TYPE_BIGINT>(cdf.commit_version));
        if (cdf.__isset.constant_change_type) {
            _partition_values.emplace("_change_type",
                                      Field::create_field<TYPE_STRING>(cdf.constant_change_type));
        }
        for (const auto& column : _projected_columns) {
            if (iequal(column.name, "_commit_timestamp")) {
                Field timestamp;
                RETURN_IF_ERROR(delta_timestamp_field(
                        cdf.commit_timestamp_millis, _runtime_state->timezone_obj(),
                        remove_nullable(column.type)->get_primitive_type() == TYPE_TIMESTAMPTZ,
                        &timestamp));
                _partition_values.emplace(column.name, std::move(timestamp));
            }
        }
    }
    if (delta.__isset.cdf &&
        delta.cdf.row_filter_mode == TDeltaLakeCdfRowFilterMode::KEEP_DELETION_VECTOR_DIFF) {
        DORIS_CHECK(_deletion_vector != nullptr);
        if (delta.cdf.__isset.base_deletion_vector) {
            DeleteFileDesc desc {.fs_name = options.current_range.fs_name};
            RETURN_IF_ERROR(describe_deletion_vector(delta.cdf.base_deletion_vector, &desc));
            std::shared_ptr<DeletionVector> base;
            RETURN_IF_ERROR(_load_deletion_vector(options, desc, &base));
            _deletion_vector = std::make_shared<DeletionVector>(*_deletion_vector - *base);
        }
        _deletion_vector_keep_only = true;
        if (_deletion_vector->isEmpty()) {
            _current_split_pruned = true;
            return Status::OK();
        }
    }
    // Delta commits replace data files instead of mutating them. A file may acquire a new DV,
    // but its Parquet bytes (and therefore its page-cache identity) remain unchanged.
    mark_current_data_file_immutable();
    return Status::OK();
}

Status DeltaReader::prepare_rewrite(const SplitReadOptions& options,
                                    std::shared_ptr<DeletionVector> positions, bool keep_only,
                                    std::optional<RowTracking> tracking, bool append_positions) {
    // The new split resets the previous predicate. get_block() opens the Parquet reader
    // lazily, so install this private union before it builds the position predicate.
    RETURN_IF_ERROR(prepare_split(options));
    _deletion_vector = std::move(positions);
    _deletion_vector_keep_only = keep_only;
    _is_rewrite = true;
    _rewrite_tracking = std::move(tracking);
    _append_rewrite_positions = append_positions;
    return Status::OK();
}

TableColumnMappingMode DeltaReader::mapping_mode() const {
    // Both mapped modes use table IDs internally. NAME obtains file-side IDs by physical name,
    // while ID uses the ones in the Parquet footer.
    if (_scan_params != nullptr && _scan_params->__isset.deltalake_column_mapping_mode) {
        return _scan_params->deltalake_column_mapping_mode == TDeltaLakeColumnMappingMode::NONE
                       ? TableColumnMappingMode::BY_NAME
                       : TableColumnMappingMode::BY_FIELD_ID;
    }
    return can_map_by_history_schema(_scan_params, _split_schema_id)
                   ? TableColumnMappingMode::BY_FIELD_ID
                   : TableColumnMappingMode::BY_NAME;
}

bool DeltaReader::_should_enable_condition_cache(const FileScanRequest& file_request) const {
    // System table splits have virtual paths and no persistent file row offsets.
    const auto& delta = _current_file_range_desc.table_format_params.deltalake_params;
    // A permissive SELECT may have cached a different result for e.g. date_col IS NULL.
    return !file_request.require_strict_conversion && !delta.__isset.sys_table_batch &&
           !delta.__isset.cdf && TableReader::_should_enable_condition_cache(file_request);
}

Status DeltaReader::create_file_reader(std::unique_ptr<FileReader>* reader) {
    DORIS_CHECK(reader != nullptr);
    DORIS_CHECK(_format == FileFormat::PARQUET);
    DORIS_CHECK(_runtime_state != nullptr);
    const auto& delta = _current_file_range_desc.table_format_params.deltalake_params;
    if (delta.__isset.sys_table_batch) {
        *reader = std::make_unique<DeltaSysTableReader>(
                _system_properties, _current_task->data_file, _io_ctx, _scanner_profile,
                delta.sys_table_batch, _projected_columns);
        return Status::OK();
    }
    const bool mapping_timestamp_tz = _scan_params != nullptr &&
                                      _scan_params->__isset.enable_mapping_timestamp_tz &&
                                      _scan_params->enable_mapping_timestamp_tz;
    const bool mapping_varbinary = _scan_params != nullptr &&
                                   _scan_params->__isset.enable_mapping_varbinary &&
                                   _scan_params->enable_mapping_varbinary;
    *reader = std::make_unique<parquet::ParquetReader>(
            _system_properties, _current_task->data_file, _io_ctx, _scanner_profile,
            _global_rowid_context, mapping_timestamp_tz, mapping_varbinary,
            _runtime_state->timezone(), false, _parquet_profile_cache, std::nullopt,
            _current_task->file_context, _current_task->format_split_id,
            _current_task->format_split_id_end);
    return Status::OK();
}

Status DeltaReader::annotate_file_schema(std::vector<ColumnDefinition>* file_schema) {
    DORIS_CHECK(file_schema != nullptr);
    _calendar_checks.clear();
    _variant_schema_overrides.clear();
    if (_current_file_range_desc.table_format_params.deltalake_params.__isset.sys_table_batch) {
        return Status::OK();
    }
    const auto mode = mapping_mode();
    const bool by_id =
            mode == TableColumnMappingMode::BY_FIELD_ID &&
            _scan_params->__isset.deltalake_column_mapping_mode &&
            _scan_params->deltalake_column_mapping_mode == TDeltaLakeColumnMappingMode::ID;
    if (mode == TableColumnMappingMode::BY_FIELD_ID) {
        if (by_id) {
            // A file containing ID 3 has no value for ID 7, even if both have the same name.
            // Spark rejects an entirely untagged footer when the scan requests a field by ID.
            if (!std::ranges::any_of(*file_schema, has_data_field_id) &&
                std::ranges::any_of(_projected_columns, [&](const auto& column) {
                    if (_current_file_range_desc.table_format_params.deltalake_params.__isset.cdf &&
                        (iequal(column.name, "_change_type") ||
                         iequal(column.name, "_commit_version") ||
                         iequal(column.name, "_commit_timestamp"))) {
                        return false;
                    }
                    return !column.is_partition_key && !column.is_synthesized &&
                           has_data_field_id(column);
                })) {
                return Status::DataQualityError("Delta id mapping requires Parquet field IDs in {}",
                                                _current_file_range_desc.path);
            }
        } else {
            if (_scan_params->__isset.deltalake_column_mapping_mode) {
                // NAME matches the physical dictionary. An old file's coincidental footer ID
                // must not match a dropped and re-added field.
                clear_parquet_field_ids(*file_schema);
            }
            RETURN_IF_ERROR(
                    annotate_file_schema_from_history(_scan_params, _split_schema_id, file_schema));
            for (auto& column : *file_schema) {
                if (has_timestamp_semantics(column)) {
                    RETURN_IF_ERROR(apply_file_timestamp_semantics(&column));
                }
            }
        }
    }
    if (mode == TableColumnMappingMode::BY_NAME) {
        add_delta_name_aliases(*file_schema);
    }
    if (by_id || mode == TableColumnMappingMode::BY_NAME) {
        for (const auto& column : _projected_columns) {
            if (column.is_partition_key || column.is_synthesized ||
                !projects_delta_instant(column)) {
                continue;
            }
            if (auto* file = delta_file_field(column, *file_schema, mode)) {
                mark_delta_instants(column, *file, mode);
                if (has_timestamp_semantics(*file)) {
                    RETURN_IF_ERROR(apply_file_timestamp_semantics(file));
                }
            }
        }
    }
    return annotate_parquet_variants(_projected_columns, file_schema, mode,
                                     &_variant_schema_overrides);
}

void DeltaReader::configure_mapper_options(TableColumnMapperOptions* options) const {
    options->delta_change_feed =
            _current_file_range_desc.table_format_params.deltalake_params.__isset.cdf;
}

// Capture a check for each projected legacy leaf, in the file block's local order.
// Reuse this layout on runtime filter refresh: a different layout cannot be queued.
Status DeltaReader::_prepare_calendar_checks(FileScanRequest* request) {
    if (!_file_scan_request) {
        const auto& reader = *_data_reader.reader;
        const auto version = reader.file_metadata_value("org.apache.spark.version");
        const bool dates =
                (version && *version < "3.0.0") ||
                reader.file_metadata_value("org.apache.spark.legacyDateTime").has_value();
        const bool int96 = (version && *version < "3.1.0") ||
                           reader.file_metadata_value("org.apache.spark.legacyINT96").has_value();
        if (!dates && !int96) {
            return Status::OK();
        }
        std::vector<int> path;
        CalendarCheck check;
        auto visit = [&](auto&& self, const ColumnDefinition& field) -> void {
            path.push_back(field.local_id);
            const auto type = remove_nullable(field.type)->get_primitive_type();
            bool affected = dates && type == TYPE_DATEV2;
            if (affected && path.size() == 1) {
                constexpr int32_t first_gregorian_day = -141427; // 1582-10-15
                const auto lower = reader.date_lower_bound_days(LocalColumnId(field.local_id));
                affected = !lower || *lower < first_gregorian_day;
            }
            if (type == TYPE_TIMESTAMPTZ || type == TYPE_DATETIMEV2) {
                // Unannotated timestamps use Spark's separate INT96 policy. A local
                // TIMESTAMP_NTZ is never rebased, even in a mixed file.
                const auto utc = reader.timestamp_utc_annotation(path);
                affected = utc.has_value() ? (*utc && dates) : int96;
            }
            if (affected) {
                check.type = type;
                _calendar_checks.push_back(check);
            }
            if (type == TYPE_STRUCT || type == TYPE_ARRAY || type == TYPE_MAP) {
                for (size_t i = 0; i < field.children.size(); ++i) {
                    check.steps.emplace_back(type, i);
                    self(self, field.children[i]);
                    check.steps.pop_back();
                }
            }
            path.pop_back();
        };
        for (const auto* columns : {&request->predicate_columns, &request->non_predicate_columns}) {
            const bool predicate = columns == &request->predicate_columns;
            for (const auto& column : *columns) {
                const auto id = column.column_id();
                if (column.local_id() < 0 ||
                    (!predicate && request->is_count_star_placeholder(id))) {
                    continue;
                }
                ColumnDefinition projected;
                RETURN_IF_ERROR(project_column_definition(
                        _data_reader.file_schema.at(column.local_id()), column, &projected));
                check.position = (predicate ? request->local_positions.at(id)
                                            : request->non_predicate_position(id))
                                         .value();
                visit(visit, projected);
            }
        }
    }
    if (!_calendar_checks.empty()) {
        // Raw statistics, dictionary filters and local predicates could hide the rows
        // needing validation. Scanner evaluates the original expressions afterwards.
        // Keep position deletes and CDF vector differences intact.
        if (!excludes_pre_cutover_dates(*request)) {
            request->metadata_pruning_safe_conjunct_count = 0;
            request->conjuncts.clear();
            request->predicate_only_columns.clear();
        }
        request->require_strict_conversion = true;
    }
    return Status::OK();
}

bool DeltaReader::_supports_aggregate_pushdown(TPushAggOp::type agg_type) const {
    return _calendar_checks.empty() && TableReader::_supports_aggregate_pushdown(agg_type);
}

Status DeltaReader::_check_calendar() const {
    for (const auto& check : _calendar_checks) {
        const auto& root = _data_reader.block_template.get_by_position(check.position);
        auto visit = [&](auto&& self, const IColumn& column, size_t depth, size_t begin,
                         size_t end) -> bool {
            const uint8_t* nulls = nullptr;
            const auto& data = peel_nullable(column, 0, &nulls);
            for (size_t i = begin; i < end; ++i) {
                if (nulls && nulls[i]) {
                    continue;
                }
                if (depth < check.steps.size()) {
                    const auto [kind, child] = check.steps[depth];
                    if (kind == TYPE_STRUCT) {
                        const auto& row = assert_cast<const ColumnStruct&>(data);
                        if (!self(self, row.get_column(child), depth + 1, i, i + 1)) {
                            return false;
                        }
                    } else if (kind == TYPE_ARRAY) {
                        const auto& array = assert_cast<const ColumnArray&>(data);
                        if (!self(self, array.get_data(), depth + 1, array.offset_at(i),
                                  array.get_offsets()[i])) {
                            return false;
                        }
                    } else {
                        const auto& map = assert_cast<const ColumnMap&>(data);
                        if (!self(self, child == 0 ? map.get_keys() : map.get_values(), depth + 1,
                                  map.offset_at(i), map.get_offsets()[i])) {
                            return false;
                        }
                    }
                } else if (check.type == TYPE_DATEV2) {
                    const auto& date = assert_cast<const ColumnDateV2&>(data).get_data()[i];
                    if (date.year() * 10000 + date.month() * 100 + date.day() < 15821015) {
                        return false;
                    }
                } else if (check.type == TYPE_TIMESTAMPTZ) {
                    if (assert_cast<const ColumnTimeStampTz&>(data).get_data()[i].year() < 1900) {
                        return false;
                    }
                } else {
                    // A session-local datetime can cross the UTC cutoff on January 1.
                    const auto& dt = assert_cast<const ColumnDateTimeV2&>(data).get_data()[i];
                    if (dt.year() * 10000 + dt.month() * 100 + dt.day() < 19000102) {
                        return false;
                    }
                }
            }
            return true;
        };
        if (!visit(visit, *root.column, 0, 0, root.column->size())) {
            return Status::DataQualityError(
                    "Delta column {} requires Spark LEGACY calendar rebasing", root.name);
        }
    }
    return Status::OK();
}

Status DeltaReader::_configure_distributed_rewrite_tracking(FileScanRequest* file_request,
                                                            bool* distributed_rewrite_tracking) {
    _rewrite_row_id_output.reset();
    _rewrite_row_version_output.reset();
    for (size_t i = 0; i < _projected_columns.size(); ++i) {
        if (!_projected_columns[i].is_synthesized) {
            continue;
        }
        if (_projected_columns[i].name == REWRITE_ROW_ID_COL) {
            _rewrite_row_id_output = i;
        } else if (_projected_columns[i].name == REWRITE_ROW_VERSION_COL) {
            _rewrite_row_version_output = i;
        }
    }
    *distributed_rewrite_tracking =
            _rewrite_row_id_output.has_value() || _rewrite_row_version_output.has_value();
    if (!*distributed_rewrite_tracking) {
        return Status::OK();
    }
    const auto& delta = _current_file_range_desc.table_format_params.deltalake_params;
    if (!_rewrite_row_id_output.has_value() || !_rewrite_row_version_output.has_value() ||
        _scan_params == nullptr || !_scan_params->__isset.properties) {
        return Status::InvalidArgument("Incomplete Delta OPTIMIZE row tracking projection for {}",
                                       _current_file_range_desc.path);
    }
    const auto version_col_it = _scan_params->properties.find(std::string(REWRITE_VERSION_COL_KEY));
    if (version_col_it == _scan_params->properties.end() || version_col_it->second.empty() ||
        !delta.__isset.original_file_path || delta.original_file_path.empty()) {
        return Status::InvalidArgument("Missing Delta OPTIMIZE row commit version metadata for {}",
                                       _current_file_range_desc.path);
    }
    _rewrite_version_col_name = version_col_it->second;
    const auto default_ver_key =
            std::string(REWRITE_DEFAULT_VERSION_PREFIX) + delta.original_file_path;
    const auto default_ver_it = _scan_params->properties.find(default_ver_key);
    if (default_ver_it == _scan_params->properties.end()) {
        return Status::InvalidArgument("Missing Delta OPTIMIZE default row commit version for {}",
                                       delta.original_file_path);
    }
    const auto& ver_text = default_ver_it->second;
    int64_t parsed_ver = -1;
    const auto [ptr, ec] =
            std::from_chars(ver_text.data(), ver_text.data() + ver_text.size(), parsed_ver);
    if (ec != std::errc() || ptr != ver_text.data() + ver_text.size() || parsed_ver < 0) {
        return Status::InvalidArgument(
                "Invalid Delta OPTIMIZE default row commit version '{}' for {}", ver_text,
                delta.original_file_path);
    }
    _rewrite_default_commit_version = parsed_ver;
    file_request->require_strict_conversion = true;
    return Status::OK();
}

Status DeltaReader::_bind_materialized_lineage(FileScanRequest* file_request, bool tracked,
                                               bool distributed_rewrite_tracking) {
    if (!_rewrite_tracking && !tracked && !distributed_rewrite_tracking) {
        return Status::OK();
    }
    const auto& delta = _current_file_range_desc.table_format_params.deltalake_params;
    // Materialized lineage has physical names from the log and no mapping IDs, even
    // on an ID-mapped table. Read the two leaves directly by file-local ordinal.
    auto bind = [&](const std::string& name, std::optional<size_t>* index) -> Status {
        index->reset();
        for (const auto& field : _data_reader.file_schema) {
            if (field.column_type != ColumnType::DATA_COLUMN || field.name != name) {
                continue;
            }
            if (index->has_value() ||
                remove_nullable(field.type)->get_primitive_type() != TYPE_BIGINT) {
                return Status::DataQualityError("Invalid Delta materialized tracking column {}",
                                                name);
            }
            const auto id = LocalColumnId(field.local_id);
            _append_file_scan_column(file_request, id, &file_request->non_predicate_columns);
            *index = file_request->local_positions.at(id).value();
        }
        return Status::OK();
    };
    RETURN_IF_ERROR(bind((tracked || distributed_rewrite_tracking)
                                 ? delta.materialized_row_id_column_name
                                 : _rewrite_tracking->id_name,
                         &_materialized_id));
    if (_rewrite_tracking) {
        return bind(_rewrite_tracking->version_name, &_materialized_version);
    }
    if (distributed_rewrite_tracking) {
        return bind(_rewrite_version_col_name, &_materialized_version);
    }
    return Status::OK();
}

Status DeltaReader::customize_file_scan_request(FileScanRequest* file_request) {
    RETURN_IF_ERROR(TableReader::customize_file_scan_request(file_request));
    const auto& delta = _current_file_range_desc.table_format_params.deltalake_params;
    // A USING or subquery source has no locator. A lossy conversion there can still select
    // the wrong target rows, for example when an out-of-range DATE becomes NULL.
    const bool strict_scan = _scan_params != nullptr && _scan_params->__isset.strict_mode &&
                             _scan_params->strict_mode;
    file_request->require_strict_conversion =
            strict_scan || _is_rewrite || delta.__isset.original_file_path;
    if (!delta.__isset.sys_table_batch) {
        RETURN_IF_ERROR(_prepare_calendar_checks(file_request));
    }
    file_request->variant_schema_overrides = _variant_schema_overrides;
    _row_id_output.reset();
    bool distributed_rewrite_tracking = false;
    RETURN_IF_ERROR(
            _configure_distributed_rewrite_tracking(file_request, &distributed_rewrite_tracking));
    const bool tracked = delta.__isset.base_row_id || delta.__isset.materialized_row_id_column_name;
    if ((tracked || distributed_rewrite_tracking) &&
        (!delta.__isset.base_row_id || delta.base_row_id < 0 ||
         !delta.__isset.materialized_row_id_column_name ||
         delta.materialized_row_id_column_name.empty() || !delta.__isset.original_file_path)) {
        return Status::InvalidArgument("Missing Delta row tracking parameters for {}",
                                       _current_file_range_desc.path);
    }
    RETURN_IF_ERROR(
            _bind_materialized_lineage(file_request, tracked, distributed_rewrite_tracking));
    if (_rewrite_tracking || _append_rewrite_positions || distributed_rewrite_tracking) {
        const auto position = LocalColumnId(ROW_POSITION_COLUMN_ID);
        _append_file_scan_column(file_request, position, &file_request->non_predicate_columns);
        _position_in_file_block = file_request->local_positions.at(position).value();
        return Status::OK();
    }
    // Only the target projects a synthesized locator. Ordinary scans use the same format.
    const auto& mappings = _data_reader.column_mapper->mappings();
    for (size_t i = 0; i < mappings.size(); ++i) {
        if (mappings[i].virtual_column_type == TableVirtualColumnType::ICEBERG_ROWID &&
            _projected_columns[i].is_synthesized) {
            _row_id_output = i;
            break;
        }
    }
    if (!delta.__isset.original_file_path) {
        if (_row_id_output) {
            return Status::InvalidArgument("Missing Delta DELETE log path for {}",
                                           _current_file_range_desc.path);
        }
        return Status::OK();
    }
    if (!_row_id_output || delta.original_file_path.empty()) {
        return Status::InvalidArgument("Invalid Delta DELETE row locator for {}",
                                       _current_file_range_desc.path);
    }
    // A DV predicate may already own this file-local column. Reuse its position so that
    // physical offsets survive row-group pruning, page skipping and the deletion filter.
    const auto position = LocalColumnId(ROW_POSITION_COLUMN_ID);
    _append_file_scan_column(file_request, position, &file_request->non_predicate_columns);
    _position_in_file_block = file_request->local_positions.at(position).value();
    return Status::OK();
}

Status DeltaReader::finalize_chunk(Block* block, size_t rows) {
    RETURN_IF_ERROR(_check_calendar());
    RETURN_IF_ERROR(TableReader::finalize_chunk(block, rows));
    if (_append_rewrite_positions) {
        // Keep the physical offsets with the batch even if get_block closes the reader.
        block->insert(_data_reader.block_template.get_by_position(_position_in_file_block));
    }
    if (!_rewrite_tracking) {
        return Status::OK();
    }
    const Block& file = _data_reader.block_template;
    const auto& positions =
            assert_cast<const ColumnInt64&>(*file.get_by_position(_position_in_file_block).column);
    const auto& tracking = *_rewrite_tracking;
    DORIS_CHECK(positions.size() == rows);
    auto append = [&](const std::string& name, std::optional<size_t> index, bool row_id) -> Status {
        auto values = ColumnInt64::create();
        RETURN_IF_ERROR(read_delta_lineage(file, positions, index,
                                           row_id ? tracking.base_id : tracking.default_version,
                                           row_id, name, *values));
        block->insert({std::move(values), std::make_shared<DataTypeInt64>(), name});
        return Status::OK();
    };
    RETURN_IF_ERROR(append(tracking.id_name, _materialized_id, true));
    return append(tracking.version_name, _materialized_version, false);
}

Status DeltaReader::materialize_virtual_columns(Block* block) {
    if (_rewrite_row_id_output.has_value()) {
        const auto& positions = assert_cast<const ColumnInt64&>(
                *_data_reader.block_template.get_by_position(_position_in_file_block).column);
        const size_t rows = block->rows();
        DORIS_CHECK(positions.size() == rows);
        const auto& delta = _current_file_range_desc.table_format_params.deltalake_params;
        auto fill_tracking = [&](size_t out_pos, std::optional<size_t> file_idx, int64_t base_val,
                                 bool is_row_id, const std::string& physical_name) -> Status {
            auto target_col = block->get_by_position(out_pos).type->create_column();
            auto* nullable = check_and_get_column<ColumnNullable>(target_col.get());
            auto& values = assert_cast<ColumnInt64&>(
                    nullable != nullptr ? nullable->get_nested_column() : *target_col);
            RETURN_IF_ERROR(read_delta_lineage(_data_reader.block_template, positions, file_idx,
                                               base_val, is_row_id, physical_name, values));
            if (nullable != nullptr) {
                nullable->get_null_map_data().resize_fill(rows, 0);
            }
            block->replace_by_position(out_pos, std::move(target_col));
            return Status::OK();
        };
        RETURN_IF_ERROR(fill_tracking(*_rewrite_row_id_output, _materialized_id, delta.base_row_id,
                                      true, delta.materialized_row_id_column_name));
        return fill_tracking(*_rewrite_row_version_output, _materialized_version,
                             _rewrite_default_commit_version, false, _rewrite_version_col_name);
    }
    if (!_row_id_output) {
        return Status::OK();
    }
    const auto& positions = assert_cast<const ColumnInt64&>(
            *_data_reader.block_template.get_by_position(_position_in_file_block).column);
    const size_t rows = block->rows();
    DORIS_CHECK(positions.size() == rows);
    auto column = block->get_by_position(*_row_id_output).type->create_column();
    auto* nullable = check_and_get_column<ColumnNullable>(column.get());
    auto& row_id = assert_cast<ColumnStruct&>(nullable != nullptr ? nullable->get_nested_column()
                                                                  : *column);
    const auto& format = _current_file_range_desc.table_format_params;
    const auto& delta = format.deltalake_params;
    const bool tracked = delta.__isset.base_row_id;
    if (row_id.tuple_size() != (tracked ? 3 : 2)) {
        return Status::InvalidArgument("Delta row locator does not match {}",
                                       format.table_format_type);
    }
    if (tracked) {
        auto& id = row_id.get_column(2);
        auto* optional = check_and_get_column<ColumnNullable>(&id);
        auto& values = assert_cast<ColumnInt64&>(optional ? optional->get_nested_column() : id);
        RETURN_IF_ERROR(read_delta_lineage(_data_reader.block_template, positions, _materialized_id,
                                           delta.base_row_id, true,
                                           delta.materialized_row_id_column_name, values));
        if (optional) {
            optional->get_null_map_data().resize_fill(rows, 0);
        }
    }
    const auto& path = delta.original_file_path;
    auto& files = row_id.get_column(0);
    auto& offsets = row_id.get_column(1);
    files.reserve(rows);
    offsets.reserve(rows);
    for (size_t i = 0; i < rows; ++i) {
        files.insert_data(path.data(), path.size());
        const int64_t offset = positions.get_element(i);
        offsets.insert_data(reinterpret_cast<const char*>(&offset), sizeof(offset));
    }
    if (nullable != nullptr) {
        nullable->get_null_map_data().resize_fill(rows, 0);
    }
    block->replace_by_position(*_row_id_output, std::move(column));
    return Status::OK();
}

Status DeltaReader::_parse_deletion_vector_file(const TTableFormatFileDesc& t_desc,
                                                DeleteFileDesc* desc, bool* has_delete_file) {
    DORIS_CHECK(desc != nullptr);
    DORIS_CHECK(has_delete_file != nullptr);
    *has_delete_file = false;
    const auto& params = t_desc.deltalake_params;
    if (!params.__isset.deletion_vector) {
        return Status::OK();
    }
    RETURN_IF_ERROR(describe_deletion_vector(params.deletion_vector, desc));
    *has_delete_file = true;
    return Status::OK();
}

Status DeltaReader::describe_deletion_vector(const TDeltaLakeDeletionVectorDesc& dv,
                                             DeleteFileDesc* desc) {
    if (!dv.__isset.size_in_bytes || !dv.__isset.cardinality ||
        dv.__isset.inline_data == dv.__isset.path || (dv.__isset.path && dv.path.empty())) {
        return Status::DataQualityError("Missing or conflicting Delta deletion vector fields");
    }
    if (dv.cardinality < 0) {
        return Status::DataQualityError("Delta deletion vector cardinality is negative: {}",
                                        dv.cardinality);
    }
    size_t bytes_read = 0;
    RETURN_IF_ERROR(validate_delta_deletion_vector_read_range(dv.__isset.offset ? dv.offset : 0,
                                                              dv.size_in_bytes, bytes_read));
    desc->format = DeleteFileDesc::Format::DELTA;
    desc->expected_cardinality = static_cast<uint64_t>(dv.cardinality);
    if (dv.__isset.inline_data) {
        if (dv.inline_data.size() != static_cast<size_t>(dv.size_in_bytes)) {
            return Status::DataQualityError(
                    "Inline Delta deletion vector size mismatch, expected: {}, actual: {}",
                    dv.size_in_bytes, dv.inline_data.size());
        }
        desc->inline_data = dv.inline_data;
        desc->size = dv.size_in_bytes;
        // The exact bytes avoid hash collisions and distinguish different inline DVs without
        // performing I/O. Binary strings, including embedded NULs, are valid KV-cache keys.
        desc->key = "deltalake_dv_inline_" + dv.inline_data;
    } else {
        desc->path = dv.path;
        desc->start_offset = dv.__isset.offset ? dv.offset : 0;
        desc->size = static_cast<int64_t>(bytes_read);
        desc->key =
                fmt::format("deltalake_dv_{}#{}#{}", desc->path, desc->start_offset, desc->size);
    }
    return Status::OK();
}

} // namespace doris::format::deltalake
