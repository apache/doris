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

#pragma once

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <typeinfo>

#include "core/column/column_fixed_length_object.h"
#include "core/data_type/data_type.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/data_type_serde/data_type_string_serde.h"
#include "core/field.h"
#include "core/types.h"
#include "storage/field_type.h"

namespace doris {

class IColumn;
struct FixedObjectLayout;
class DataTypeFixedLengthObject final : public IDataType {
public:
    using ColumnType = ColumnFixedLengthObject;
    static constexpr PrimitiveType PType = TYPE_FIXED_LENGTH_OBJECT;

    explicit DataTypeFixedLengthObject(const FixedObjectLayout* layout = nullptr)
            : _layout(layout) {}

    DataTypeFixedLengthObject(const DataTypeFixedLengthObject& other) : _layout(other._layout) {}

    const FixedObjectLayout* layout() const { return _layout; }

    const std::string get_family_name() const override { return "DataTypeFixedLengthObject"; }

    PrimitiveType get_primitive_type() const override { return PType; }

    doris::FieldType get_storage_field_type() const override {
        return doris::FieldType::OLAP_FIELD_TYPE_NONE;
    }

    [[noreturn]] Field get_field(const TExprNode& node) const override {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "Unimplemented get_field for DataTypeFixedLengthObject");
    }

    bool equals(const IDataType& rhs) const override { return typeid(rhs) == typeid(*this); }

    int64_t get_uncompressed_serialized_bytes(const IColumn& column,
                                              int be_exec_version) const override;

    char* serialize(const IColumn& column, char* buf, int be_exec_version) const override;
    const char* deserialize(const char* buf, MutableColumnPtr* column,
                            int be_exec_version) const override;
    MutableColumnPtr create_column() const override;
    Status check_column(const IColumn& column) const override;

    using SerDeType = DataTypeFixedLengthObjectSerDe;
    DataTypeSerDeSPtr get_serde(int nesting_level = 1) const override {
        return std::make_shared<SerDeType>(PType, nesting_level, -1, _layout);
    };

private:
    const FixedObjectLayout* const _layout;
};

} // namespace doris
