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

#include "common/exception.h"
#include "storage/index/ann/ann_index_writer.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/inverted/clucene/inverted_index_writer.h"
#include "storage/index/inverted/snii/snii_bkd_index_writer.h"
#include "storage/index/inverted/snii/snii_index_writer.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/types.h"

namespace doris::segment_v2 {
#include "common/compile_check_begin.h"

bool IndexColumnWriter::check_support_inverted_index(const TabletColumn& column) {
    // bellow types are not supported in inverted index for extracted columns
    static std::set<FieldType> invalid_types = {FieldType::OLAP_FIELD_TYPE_JSONB};
    if (invalid_types.contains(column.type())) {
        return false;
    }
    if (column.is_variant_type()) {
        return false;
    }
    if (column.is_array_type()) {
        // only support one level array
        const auto& subcolumn = column.get_sub_column(0);
        return !subcolumn.is_array_type() && check_support_inverted_index(subcolumn);
    }
    return true;
}

bool IndexColumnWriter::check_support_ann_index(const TabletColumn& column) {
    // only array are supported in ann index
    return column.is_array_type();
}

// create index writer
Status IndexColumnWriter::create(const TabletColumn* column,
                                 std::unique_ptr<IndexColumnWriter>* res,
                                 IndexFileWriter* index_file_writer,
                                 const TabletIndex* index_meta) {
    FieldType type = column->type();
    std::string field_name;
    auto storage_format = index_file_writer->get_storage_format();
    if (storage_format == InvertedIndexStorageFormatPB::V1) {
        field_name = column->name();
    } else {
        if (column->is_extracted_column()) {
            // variant sub col
            // field_name format: parent_unique_id.sub_col_name
            field_name = std::to_string(column->parent_unique_id()) + "." + column->name();
        } else {
            field_name = std::to_string(column->unique_id());
        }
    }

    if (index_meta->is_inverted_index()) {
        bool single_field = true;
        if (type == FieldType::OLAP_FIELD_TYPE_ARRAY) {
            bool has_item_subcolumn = column->get_subtype_count() > 0;
            DBUG_EXECUTE_IF("InvertedIndexColumnWriter::create_array_typeinfo_is_nullptr",
                            { has_item_subcolumn = false; })
            if (has_item_subcolumn) {
                type = column->get_sub_column(0).type();
                single_field = false;
            } else {
                return Status::NotSupported("unsupported array type for inverted index: " +
                                            std::to_string(int(type)));
            }
        }

        if (storage_format == InvertedIndexStorageFormatPB::SNII) {
            // The two SNII column writers split the same way the two readers do:
            // text goes to the SPIMI term dictionary, numerics to the native BKD.
            // Anything else has no representation in either and is refused here
            // rather than producing an index no query path can serve.
            if (is_string_type(type)) {
                *res = std::make_unique<SniiIndexColumnWriter>(index_file_writer, index_meta, type);
            } else if (field_is_numeric_type(type)) {
                *res = std::make_unique<SniiBkdIndexColumnWriter>(index_file_writer, index_meta,
                                                                  type);
            } else {
                return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
                        "SNII inverted index storage format does not support index type {}", type);
            }
            auto st = (*res)->init();
            if (!st.ok()) {
                (*res)->close_on_error();
                return st;
            }
            return Status::OK();
        }

        DBUG_EXECUTE_IF("InvertedIndexColumnWriter::create_unsupported_type_for_inverted_index",
                        { type = FieldType::OLAP_FIELD_TYPE_JSONB; })
        switch (type) {
#define M(TYPE)                                                                                 \
    case TYPE:                                                                                  \
        *res = std::make_unique<InvertedIndexColumnWriter<TYPE>>(field_name, index_file_writer, \
                                                                 index_meta, single_field);     \
        break;
            M(FieldType::OLAP_FIELD_TYPE_TINYINT)
            M(FieldType::OLAP_FIELD_TYPE_SMALLINT)
            M(FieldType::OLAP_FIELD_TYPE_INT)
            M(FieldType::OLAP_FIELD_TYPE_UNSIGNED_INT)
            M(FieldType::OLAP_FIELD_TYPE_BIGINT)
            M(FieldType::OLAP_FIELD_TYPE_LARGEINT)
            M(FieldType::OLAP_FIELD_TYPE_CHAR)
            M(FieldType::OLAP_FIELD_TYPE_VARCHAR)
            M(FieldType::OLAP_FIELD_TYPE_STRING)
            M(FieldType::OLAP_FIELD_TYPE_DATE)
            M(FieldType::OLAP_FIELD_TYPE_DATETIME)
            M(FieldType::OLAP_FIELD_TYPE_DECIMAL)
            M(FieldType::OLAP_FIELD_TYPE_DATEV2)
            M(FieldType::OLAP_FIELD_TYPE_DATETIMEV2)
            M(FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS)
            M(FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ)
            M(FieldType::OLAP_FIELD_TYPE_DECIMAL32)
            M(FieldType::OLAP_FIELD_TYPE_DECIMAL64)
            M(FieldType::OLAP_FIELD_TYPE_DECIMAL128I)
            M(FieldType::OLAP_FIELD_TYPE_DECIMAL256)
            M(FieldType::OLAP_FIELD_TYPE_BOOL)
            M(FieldType::OLAP_FIELD_TYPE_IPV4)
            M(FieldType::OLAP_FIELD_TYPE_IPV6)
            M(FieldType::OLAP_FIELD_TYPE_UUID)
            M(FieldType::OLAP_FIELD_TYPE_FLOAT)
            M(FieldType::OLAP_FIELD_TYPE_DOUBLE)
#undef M
        default:
            return Status::NotSupported("unsupported type for inverted index: " +
                                        std::to_string(int(type)));
        }
        if (*res != nullptr) {
            auto st = (*res)->init();
            if (!st.ok()) {
                (*res)->close_on_error();
                return st;
            }
        }
    } else if (index_meta->is_ann_index()) {
        DCHECK(type == FieldType::OLAP_FIELD_TYPE_ARRAY);
        *res = std ::make_unique<AnnIndexColumnWriter>(index_file_writer, index_meta);
        if (*res != nullptr) {
            auto st = (*res)->init();
            if (!st.ok()) {
                (*res)->close_on_error();
                return st;
            }
        }
    }

    return Status::OK();
}

#include "common/compile_check_end.h"
} // namespace doris::segment_v2
