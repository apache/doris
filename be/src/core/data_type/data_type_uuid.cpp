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

#include "core/data_type/data_type_uuid.h"

#include <gen_cpp/Exprs_types.h>

#include <algorithm>

#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"

namespace doris {

bool contains_uuid_type(const DataTypePtr& type) {
    const auto nested = remove_nullable(type);
    if (nested->get_primitive_type() == TYPE_UUID) {
        return true;
    }
    if (const auto* array = typeid_cast<const DataTypeArray*>(nested.get())) {
        return contains_uuid_type(array->get_nested_type());
    }
    if (const auto* map = typeid_cast<const DataTypeMap*>(nested.get())) {
        return contains_uuid_type(map->get_key_type()) || contains_uuid_type(map->get_value_type());
    }
    if (const auto* structure = typeid_cast<const DataTypeStruct*>(nested.get())) {
        return std::ranges::any_of(structure->get_elements(), contains_uuid_type);
    }
    return false;
}

bool DataTypeUUID::equals(const IDataType& rhs) const {
    return typeid(rhs) == typeid(*this);
}

MutableColumnPtr DataTypeUUID::create_column() const {
    return ColumnUUID::create();
}

Field DataTypeUUID::get_field(const TExprNode& node) const {
    return Field::create_field<TYPE_UUID>(
            UUIDValue::from_parts(node.uuid_literal.hi, node.uuid_literal.lo));
}

} // namespace doris
