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

#include "storage/segment/variant_stats_calculator.h"

#include <gen_cpp/segment_v2.pb.h>

#include "common/cast_set.h"
#include "common/logging.h"
#include "core/column/column_nullable.h"
#include "exec/common/variant_util.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/segment/variant/variant_compaction_paths.h"
#include "storage/segment/variant/variant_writer_helpers.h"
#include "storage/types.h"
#include "util/simd/bits.h"

namespace doris::segment_v2 {

VariantStatsCaculator::VariantStatsCaculator(SegmentFooterPB* footer,
                                             TabletSchemaSPtr tablet_schema,
                                             const std::vector<uint32_t>& column_ids,
                                             int footer_column_offset)
        : _has_value(column_ids.size(), 0),
          _footer(footer),
          _tablet_schema(tablet_schema),
          _column_ids(column_ids) {
    // Only walk this init()'s slice of footer entries; earlier init() calls (vertical compaction's previous
    // column groups) are not addressable via `column_ids` and would only inflate this scan.
    for (int i = footer_column_offset; i < _footer->columns_size(); ++i) {
        const auto& column = _footer->columns(i);
        // path that need to record stats
        if (column.has_column_path_info() &&
            column.column_path_info().has_parrent_column_unique_id()) {
            _path_to_footer_index[column.column_path_info().parrent_column_unique_id()]
                                 [column.column_path_info().path()] = i;
        }
    }
}

Status VariantStatsCaculator::calculate_variant_stats(const Block* block, size_t row_pos,
                                                      size_t num_rows) {
    for (size_t i = 0; i < block->columns(); ++i) {
        const TabletColumn& tablet_column = _tablet_schema->column(_column_ids[i]);
        if (!_has_value[i] && tablet_column.is_extracted_column() && tablet_column.is_nullable() &&
            (is_scalar_type(tablet_column.type()) ||
             tablet_column.type() == FieldType::OLAP_FIELD_TYPE_ARRAY)) {
            const auto& column = *block->get_by_position(i).column;
            // Only the outer NULL map distinguishes a missing ARRAY from [].
            _has_value[i] =
                    !column.is_nullable() ||
                    simd::contain_zero(
                            assert_cast<const ColumnNullable&>(column).get_null_map_data().data() +
                                    row_pos,
                            num_rows);
        }
        // Only process sub columns and sparse columns during compaction
        if (tablet_column.has_path_info() && tablet_column.path_info_ptr()->need_record_stats() &&
            tablet_column.parent_unique_id() >= 0) {
            const std::string& column_path = tablet_column.path_info_ptr()->get_path();
            // Find the parent column in footer
            auto it = _path_to_footer_index.find(tablet_column.parent_unique_id());
            if (it == _path_to_footer_index.end()) {
                return Status::NotFound("Column path not found in footer: {}",
                                        tablet_column.path_info_ptr()->get_path());
            }
            int footer_index = it->second[column_path];
            ColumnMetaPB* column_meta = _footer->mutable_columns(footer_index);

            // Get the column from the block
            const auto& column = block->get_by_position(i).column;

            // Check if this is a sparse column or sub column
            // Treat both single sparse column and bucketized sparse columns (.b{i}) as sparse
            if (column_path.find("__DORIS_VARIANT_SPARSE__") != std::string::npos) {
                // This is a sparse column from variant column
                // get variant_max_sparse_column_statistics_size from tablet_schema
                size_t variant_max_sparse_column_statistics_size =
                        _tablet_schema->column_by_uid(tablet_column.parent_unique_id())
                                .variant_max_sparse_column_statistics_size();
                _calculate_sparse_column_stats(*column, column_meta,
                                               variant_max_sparse_column_statistics_size, row_pos,
                                               num_rows);
            } else {
                // This is a sub column from variant column
                _calculate_sub_column_stats(*column, column_meta, row_pos, num_rows);
            }
        }
    }
    return Status::OK();
}

void VariantStatsCaculator::prune_empty_subcolumns(
        const RowsetWriterContext* ctx, std::vector<std::unique_ptr<ColumnWriter>>& writers) {
    // At the end of append each group has one meta per slot. Compact this slice before
    // finish() can append more metas, and before the segment DESC fingerprint is computed.
    auto* columns = _footer->mutable_columns();
    int next = columns->size() - cast_set<int>(writers.size());
    int kept = next;
    for (size_t i = 0; i < writers.size(); ++i) {
        auto& writer = writers[i];
        const auto& column = _tablet_schema->column(_column_ids[i]);
        const int index = next++;
        auto* variant = dynamic_cast<VariantSubcolumnWriter*>(writer.get());
        const bool empty =
                !_has_value[i] &&
                (is_scalar_type(column.type()) ||
                 column.type() == FieldType::OLAP_FIELD_TYPE_ARRAY) &&
                variant_writer_helpers::can_prune_empty_subcolumn(ctx, column) &&
                _tablet_schema->inverted_indexs(column).empty() &&
                variant_subcolumn_indexes(ctx->variant_compaction_paths.get(), column).empty();
        if (empty || (variant && variant->can_prune_empty_path())) {
            writer.reset();
            continue;
        }
        if (index != kept) {
            columns->SwapElements(kept, index);
        }
        ++kept;
    }
    if (kept != columns->size()) {
        columns->DeleteSubrange(kept, columns->size() - kept);
        std::erase(writers, nullptr);
    }
}

void VariantStatsCaculator::_calculate_sparse_column_stats(const IColumn& column,
                                                           ColumnMetaPB* column_meta,
                                                           size_t max_sparse_column_statistics_size,
                                                           size_t row_pos, size_t num_rows) {
    // Get or create variant statistics
    VariantStatisticsPB* stats = column_meta->mutable_variant_statistics();

    // Use the same logic as the original calculate_variant_stats function
    variant_util::VariantCompactionUtil::calculate_variant_stats(
            column, stats, max_sparse_column_statistics_size, row_pos, num_rows);

    VLOG_DEBUG << "Sparse column stats updated, non-null size count: "
               << stats->sparse_column_non_null_size_size();
}

void VariantStatsCaculator::_calculate_sub_column_stats(const IColumn& column,
                                                        ColumnMetaPB* column_meta, size_t row_pos,
                                                        size_t num_rows) {
    // For sub columns, we need to calculate the non-null count
    const auto& nullable_column = assert_cast<const ColumnNullable&>(column);
    const auto& null_data = nullable_column.get_null_map_data();
    const int8_t* start = reinterpret_cast<const int8_t*>(null_data.data()) + row_pos;

    // Count non-null values in the current block
    size_t current_non_null_count = simd::count_zero_num(start, num_rows);

    // Add to existing non-null count
    column_meta->set_none_null_size(current_non_null_count + column_meta->none_null_size());

    VLOG_DEBUG << "Sub column non-null count updated: " << column_meta->none_null_size()
               << " (added " << current_non_null_count << " from current block)";
}

} // namespace doris::segment_v2
