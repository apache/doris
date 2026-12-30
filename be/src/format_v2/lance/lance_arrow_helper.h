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

#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/data_type/data_type.h"

namespace arrow {
class DataType;
class Field;
class Schema;
} // namespace arrow

namespace doris::format::lance {

enum class LanceExtensionKind {
    NONE,
    JSON,
    BFLOAT16,
    UUID,
    BLOB,
};

// Extract and validate extension names from metadata and registered Arrow types.
Status resolve_arrow_extension(const std::shared_ptr<arrow::Field>& field,
                               LanceExtensionKind* extension_kind,
                               std::shared_ptr<arrow::DataType>* storage_type);

// Convert every top-level field without discarding unsupported columns. Malformed schemas still
// return an error and leave both output vectors unchanged. DataTypeNothing is the local sentinel
// for a valid Arrow field whose logical type Doris does not support.
Status convert_arrow_schema_to_doris(const std::shared_ptr<arrow::Schema>& arrow_schema,
                                     std::vector<std::string>* column_names,
                                     std::vector<DataTypePtr>* column_types);

} // namespace doris::format::lance
