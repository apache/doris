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
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/types.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "format_v2/schema_projection.h"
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
            for (const auto& delete_conjunct : request->delete_conjuncts) {
                DORIS_CHECK(delete_conjunct != nullptr);
                int result_column_id = -1;
                RETURN_IF_ERROR(delete_conjunct->root()->execute(delete_conjunct.get(), file_block,
                                                                 &result_column_id));
                DORIS_CHECK(result_column_id >= 0 &&
                            result_column_id < static_cast<int>(file_block->columns()));
                const auto& delete_filter =
                        assert_cast<const ColumnUInt8&>(
                                *file_block->get_by_position(result_column_id).column)
                                .get_data();
                DORIS_CHECK(delete_filter.size() == rows_before_filter);
                for (size_t row = 0; row < rows_before_filter; ++row) {
                    keep_filter[row] &= !delete_filter[row];
                }
                file_block->erase(result_column_id);
            }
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

// Keep the selected buffers in file order. Collection offsets and null maps belong to the
// original parent and remain valid when its children are narrowed.
static ColumnPtr project_materialized_column(const ColumnPtr& column, const ColumnDefinition& field,
                                             const LocalColumnIndex& projection) {
    if (projects_whole_field(projection)) {
        return column;
    }
    if (is_column_const(*column)) {
        return project_materialized_column(column->convert_to_full_column_if_const(), field,
                                           projection);
    }
    if (column->is_nullable()) {
        const auto& nullable = assert_cast<const ColumnNullable&>(*column);
        return ColumnNullable::create(
                project_materialized_column(nullable.get_nested_column_ptr(), field, projection),
                nullable.get_null_map_column_ptr());
    }
    if (projection.is_null_only()) {
        return ColumnUInt8::create(column->size(), 0);
    }
    auto child = [&](size_t index) {
        return find_child_projection(&projection, field.children[index].file_local_id());
    };
    switch (field.type->get_primitive_type()) {
    case TYPE_STRUCT: {
        const auto& tuple = assert_cast<const ColumnStruct&>(*column);
        Columns selected;
        for (size_t i = 0; i < field.children.size(); ++i) {
            if (const auto* path = child(i)) {
                selected.push_back(project_materialized_column(tuple.get_column_ptr(i),
                                                               field.children[i], *path));
            }
        }
        return ColumnStruct::create(selected);
    }
    case TYPE_ARRAY: {
        const auto& array = assert_cast<const ColumnArray&>(*column);
        DORIS_CHECK(child(0) != nullptr);
        return ColumnArray::create(
                project_materialized_column(array.get_data_ptr(), field.children[0], *child(0)),
                array.get_offsets_ptr());
    }
    case TYPE_MAP: {
        const auto& map = assert_cast<const ColumnMap&>(*column);
        DORIS_CHECK(child(1) != nullptr);
        return ColumnMap::create(
                map.get_keys_ptr(),
                project_materialized_column(map.get_values_ptr(), field.children[1], *child(1)),
                map.get_offsets_ptr());
    }
    default:
        return column;
    }
}

Status FileBlockProjector::build_plan(const FileReader& reader, const FileScanRequest& request,
                                      Plan* plan) {
    *plan = {};
    std::vector<ColumnDefinition> schema;
    auto add = [&](const LocalColumnIndex& projection, bool predicate) -> Status {
        if (projects_whole_field(projection)) {
            return Status::OK();
        }
        if (schema.empty()) {
            RETURN_IF_ERROR(reader.get_schema(&schema));
        }
        auto field = std::ranges::find_if(schema, [&](const ColumnDefinition& candidate) {
            return candidate.file_local_id() == projection.local_id();
        });
        if (field == schema.end()) {
            return Status::InvalidArgument("Unknown projected file column {}",
                                           projection.local_id());
        }
        ColumnDefinition projected;
        RETURN_IF_ERROR(project_column_definition(*field, projection, &projected));
        const auto id = projection.column_id();
        const auto position =
                predicate ? request.local_positions.at(id) : request.non_predicate_position(id);
        plan->columns.push_back({position.value(), *field, projection, projected.type});
        return Status::OK();
    };
    for (const auto& projection : request.predicate_columns) {
        RETURN_IF_ERROR(add(projection, true));
    }
    for (const auto& projection : request.non_predicate_columns) {
        RETURN_IF_ERROR(add(projection, false));
    }
    return Status::OK();
}

FileBlockProjector::FileBlockProjector(Plan& plan, Block* output) : _plan(plan), _output(output) {
    if (plan.columns.empty()) {
        return;
    }
    // Rotate the previous output back into the decoder. Full columns keep their
    // buffers while a failed decode can still discard the entire private block.
    if (plan.spare.columns() == 0) {
        _decoded.emplace(output->clone_empty());
    } else {
        _decoded.emplace();
        _decoded->swap(plan.spare);
        _decoded->clear_column_data();
    }
    for (const auto& item : plan.columns) {
        auto& slot = _decoded->get_by_position(item.position);
        slot = ColumnWithTypeAndName(item.field.type, slot.name);
    }
}

void FileBlockProjector::project(RuntimeProfile::Counter* materialize_time) {
    if (!_decoded) {
        return;
    }
    // Rebuilding the output columns is materialization work even when no filters run.
    SCOPED_TIMER(materialize_time);
    for (const auto& item : _plan.columns) {
        auto& slot = _decoded->get_by_position(item.position);
        slot.column = project_materialized_column(slot.column, item.field, item.projection);
        slot.type = item.output_type;
    }
    _output->swap(*_decoded);
    _plan.spare.swap(*_decoded);
    // Narrowed slots cannot be reused for whole-field decoding.
    for (const auto& item : _plan.columns) {
        _plan.spare.get_by_position(item.position).column = nullptr;
    }
}

} // namespace doris::format
