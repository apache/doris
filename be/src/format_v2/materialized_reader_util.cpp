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

#include "format_v2/materialized_reader_util.h"

#include <utility>

#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/types.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "format_v2/expr/equality_delete_predicate.h"
#include "format_v2/file_reader.h"
#include "io/io_common.h"

namespace doris::format {
namespace {

void update_counter(RuntimeProfile::Counter* counter, int64_t value) {
    if (counter != nullptr) {
        COUNTER_UPDATE(counter, value);
    }
}

ColumnDefinition materialized_child_definition(const std::string& name, DataTypePtr type,
                                               int32_t local_id) {
    ColumnDefinition child;
    child.identifier = Field::create_field<TYPE_STRING>(name);
    child.local_id = local_id;
    child.name = name;
    child.type = std::move(type);
    child.children = materialized_schema_children(child.type);
    return child;
}

} // namespace

std::vector<ColumnDefinition> materialized_schema_children(const DataTypePtr& type) {
    std::vector<ColumnDefinition> children;
    DORIS_CHECK(type != nullptr);
    const auto nested_type = remove_nullable(type);
    switch (nested_type->get_primitive_type()) {
    case TYPE_ARRAY: {
        const auto* array_type = assert_cast<const DataTypeArray*>(nested_type.get());
        children.push_back(
                materialized_child_definition("element", array_type->get_nested_type(), 0));
        break;
    }
    case TYPE_MAP: {
        const auto* map_type = assert_cast<const DataTypeMap*>(nested_type.get());
        children.push_back(materialized_child_definition("key", map_type->get_key_type(), 0));
        children.push_back(materialized_child_definition("value", map_type->get_value_type(), 1));
        break;
    }
    case TYPE_STRUCT: {
        const auto* struct_type = assert_cast<const DataTypeStruct*>(nested_type.get());
        children.reserve(struct_type->get_elements().size());
        for (size_t idx = 0; idx < struct_type->get_elements().size(); ++idx) {
            children.push_back(materialized_child_definition(struct_type->get_element_name(idx),
                                                             struct_type->get_element(idx),
                                                             cast_set<int32_t>(idx)));
        }
        break;
    }
    default:
        break;
    }
    return children;
}

ColumnPtr make_column_nullable_if_needed(ColumnPtr column, const DataTypePtr& target_type) {
    if (target_type != nullptr && target_type->is_nullable() && column.get() != nullptr &&
        !column->is_nullable()) {
        return make_nullable(std::move(column));
    }
    return column;
}

Status detail::validate_ephemeral_expr_result_column(size_t original_columns, int result_column_id,
                                                     size_t current_columns) {
    // Delete predicates may erase only a temporary expression result. A bare SlotRef returns an
    // input column id, which must remain in the block for later predicates and materialization.
    if (UNLIKELY(result_column_id < 0 || static_cast<size_t>(result_column_id) < original_columns ||
                 static_cast<size_t>(result_column_id) >= current_columns)) {
        return Status::InternalError(
                "Delete conjunct result column {} is not ephemeral (original={}, current={})",
                result_column_id, original_columns, current_columns);
    }
    return Status::OK();
}

Status apply_delete_conjuncts(const VExprContextSPtrs& delete_conjuncts, Block* file_block,
                              IColumn::Filter& keep_filter) {
    std::vector<const Status*> precision_errors;
    for (const auto& conjunct : delete_conjuncts) {
        DORIS_CHECK(conjunct != nullptr);
        ColumnPtr deleted;
        const auto* equality = dynamic_cast<const EqualityDeletePredicate*>(conjunct->root().get());
        if (equality != nullptr && equality->has_precision_guards()) {
            // Allocate per-row error slots only for scans with a potentially lossy comparison.
            precision_errors.resize(keep_filter.size());
            RETURN_IF_ERROR(equality->evaluate_guarded_matches(
                    conjunct.get(), file_block, keep_filter, precision_errors, deleted));
        } else {
            const size_t original_columns = file_block->columns();
            int result_column_id = -1;
            RETURN_IF_ERROR(
                    conjunct->root()->execute(conjunct.get(), file_block, &result_column_id));
            RETURN_IF_ERROR(detail::validate_ephemeral_expr_result_column(
                    original_columns, result_column_id, file_block->columns()));
            deleted = file_block->get_by_position(result_column_id).column;
            file_block->erase(result_column_id);
        }
        const auto& delete_filter = assert_cast<const ColumnUInt8&>(*deleted).get_data();
        DORIS_CHECK(delete_filter.size() == keep_filter.size());
        bool has_survivor = false;
        for (size_t row = 0; row < keep_filter.size(); ++row) {
            keep_filter[row] &= !delete_filter[row];
            has_survivor |= keep_filter[row] != 0;
        }
        // Rows removed by any exact delete need no further key comparison.
        if (!has_survivor) {
            return Status::OK();
        }
    }

    for (size_t row = 0; row < precision_errors.size(); ++row) {
        if (keep_filter[row] && precision_errors[row] != nullptr) {
            return *precision_errors[row];
        }
    }
    return Status::OK();
}

Status apply_materialized_reader_filters(const FileScanRequest* request, io::IOContext* io_ctx,
                                         Block* file_block, size_t* rows,
                                         const MaterializedReaderFilterProfile* profile) {
    DORIS_CHECK(file_block != nullptr);
    DORIS_CHECK(rows != nullptr);
    const size_t rows_before_filter = *rows;
    size_t rows_after_delete_filter = rows_before_filter;
    if (request != nullptr && rows_before_filter > 0 && !request->delete_conjuncts.empty()) {
        {
            SCOPED_TIMER(profile == nullptr ? nullptr : profile->delete_conjunct_filter_time);
            // Delete conjuncts use the opposite polarity from ordinary predicates: TRUE marks a
            // row for deletion. Multiple delete files are combined as a union, so a row remains
            // visible only when every delete conjunct returns FALSE.
            IColumn::Filter keep_filter(rows_before_filter, 1);
            RETURN_IF_ERROR(
                    apply_delete_conjuncts(request->delete_conjuncts, file_block, keep_filter));
            RETURN_IF_CATCH_EXCEPTION(Block::filter_block_internal(file_block, keep_filter));
        }
        rows_after_delete_filter =
                file_block->columns() == 0 ? rows_before_filter : file_block->rows();
        if (profile != nullptr) {
            update_counter(profile->rows_filtered_by_delete_conjunct,
                           rows_before_filter - rows_after_delete_filter);
        }
    }

    size_t rows_after_filter = rows_after_delete_filter;
    if (request != nullptr && rows_after_delete_filter > 0 && !request->conjuncts.empty()) {
        {
            SCOPED_TIMER(profile == nullptr ? nullptr : profile->conjunct_filter_time);
            RETURN_IF_ERROR(VExprContext::filter_block(request->conjuncts, file_block,
                                                       file_block->columns()));
        }
        rows_after_filter =
                file_block->columns() == 0 ? rows_after_delete_filter : file_block->rows();
        const auto rows_filtered_by_conjunct = rows_after_delete_filter - rows_after_filter;
        if (profile != nullptr) {
            update_counter(profile->rows_filtered_by_conjunct, rows_filtered_by_conjunct);
        }
        if (io_ctx != nullptr) {
            io_ctx->predicate_filtered_rows += rows_filtered_by_conjunct;
        }
    }
    *rows = rows_after_filter;
    return Status::OK();
}

} // namespace doris::format
