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

#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "format_v2/file_reader_factory.h"
#include "format_v2/schema_projection.h"

namespace doris::format {
namespace {

// ORC distinguishes TIMESTAMP from TIMESTAMP_INSTANT itself. Only a wall clock
// missing a precision annotation can take its nanosecond type from the table.
PrimitiveType resolve_orc_timestamp(const ColumnDefinition& column) {
    const auto type = column.type->get_primitive_type();
    if (type == TYPE_DATETIMEV2 && column.timestamp_ns &&
        column.timestamp_is_adjusted_to_utc == false) {
        return TYPE_TIMESTAMP_NS;
    }
    return type;
}

// INT96 does not encode the distinction between an instant and a wall clock.
// Iceberg also requires table semantics for Avro data and equality-delete keys.
PrimitiveType resolve_table_timestamp(const ColumnDefinition& column) {
    if (*column.timestamp_is_adjusted_to_utc) {
        return TYPE_TIMESTAMPTZ;
    }
    return column.timestamp_ns ? TYPE_TIMESTAMP_NS : TYPE_DATETIMEV2;
}

using TimestampResolver = PrimitiveType (*)(const ColumnDefinition&);

Status bind_timestamp_tree(ColumnDefinition& column, TimestampResolver resolve) {
    DORIS_CHECK(column.type != nullptr);
    const auto type = column.type->get_primitive_type();
    if (type == TYPE_DATETIMEV2 || type == TYPE_TIMESTAMPTZ) {
        if (column.timestamp_is_adjusted_to_utc.has_value()) {
            const auto target = resolve(column);
            if (target != type) {
                column.type = DataTypeFactory::instance().create_data_type(
                        target, column.type->is_nullable(), 0, column.type->get_scale());
            }
        }
        return Status::OK();
    }
    if (type != TYPE_ARRAY && type != TYPE_MAP && type != TYPE_STRUCT) {
        return Status::OK();
    }
    // Validate before changing children. A malformed parent cannot mirror their types.
    if ((type == TYPE_ARRAY && column.children.size() != 1) ||
        (type == TYPE_MAP && column.children.size() != 2)) {
        return Status::InvalidArgument("Invalid {} column '{}': {} children",
                                       column.type->get_name(), column.name,
                                       column.children.size());
    }
    bool changed = false;
    for (auto& child : column.children) {
        const auto previous = child.type;
        RETURN_IF_ERROR(bind_timestamp_tree(child, resolve));
        changed |= previous != child.type;
    }
    if (!changed) {
        return Status::OK();
    }
    if (type == TYPE_MAP) {
        // A full binding can change either child, even for writer-specific key/value names.
        auto map = std::make_shared<DataTypeMap>(make_nullable(column.children[0].type),
                                                 make_nullable(column.children[1].type));
        column.type = column.type->is_nullable() ? make_nullable(map) : map;
        return Status::OK();
    }
    return rebuild_semantic_column_type(column.type, column.children, &column.type);
}
} // namespace

Status FileReadSemantics::bind_table_timestamps(ColumnDefinition& column) {
    return bind_timestamp_tree(column, resolve_table_timestamp);
}

Status FileReadSemantics::bind_history_timestamps(FileFormat format,
                                                  std::vector<ColumnDefinition>& columns) const {
    if (schema != SchemaInterpretation::PAIMON) {
        return Status::OK();
    }
    switch (format) {
    case FileFormat::PARQUET:
        for (auto& column : columns) {
            RETURN_IF_ERROR(bind_table_timestamps(column));
        }
        break;
    case FileFormat::ORC:
        for (auto& column : columns) {
            RETURN_IF_ERROR(bind_timestamp_tree(column, resolve_orc_timestamp));
        }
        break;
    default:
        break;
    }
    return Status::OK();
}

} // namespace doris::format
