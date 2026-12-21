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

#include <gen_cpp/ExternalTableSchema_types.h>

#include <memory>
#include <string>
#include <vector>

namespace doris::deltalake::test {

inline schema::external::TFieldPtr field(const std::string& name, TPrimitiveType::type type,
                                         bool optional, int id = 0) {
    auto value = std::make_shared<schema::external::TField>();
    value->__set_name(name);
    value->__set_is_optional(optional);
    TColumnType column_type;
    column_type.__set_type(type);
    value->__set_type(column_type);
    if (id != 0) {
        value->__set_id(id);
    }
    schema::external::TFieldPtr ref;
    ref.__set_field_ptr(value);
    return ref;
}

inline schema::external::TSchema schema(const std::vector<schema::external::TFieldPtr>& fields) {
    schema::external::TStructField root;
    root.__set_fields(fields);
    schema::external::TSchema result;
    result.__set_root_field(root);
    return result;
}

inline schema::external::TFieldPtr array(schema::external::TFieldPtr parent,
                                         const schema::external::TFieldPtr& item) {
    schema::external::TArrayField body;
    body.__set_item_field(item);
    schema::external::TNestedField nested;
    nested.__set_array_field(body);
    parent.field_ptr->__set_nestedField(nested);
    return parent;
}

inline schema::external::TFieldPtr map(schema::external::TFieldPtr parent,
                                       const schema::external::TFieldPtr& key,
                                       const schema::external::TFieldPtr& value) {
    schema::external::TMapField body;
    body.__set_key_field(key);
    body.__set_value_field(value);
    schema::external::TNestedField nested;
    nested.__set_map_field(body);
    parent.field_ptr->__set_nestedField(nested);
    return parent;
}

inline schema::external::TFieldPtr structure(
        schema::external::TFieldPtr parent,
        const std::vector<schema::external::TFieldPtr>& children) {
    schema::external::TStructField body;
    body.__set_fields(children);
    schema::external::TNestedField nested;
    nested.__set_struct_field(body);
    parent.field_ptr->__set_nestedField(nested);
    return parent;
}

} // namespace doris::deltalake::test
