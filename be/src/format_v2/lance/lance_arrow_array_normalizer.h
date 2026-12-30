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

#include <cstddef>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"

namespace arrow {
class Array;
class DataType;
class Field;
class MemoryPool;
} // namespace arrow

namespace doris::format::lance {

// Resolve extension metadata and nested conversions once per field, then reuse them for each batch.
class LanceArrowArrayNormalizer {
public:
    static Status create_from_field(const std::shared_ptr<arrow::Field>& field,
                                    LanceArrowArrayNormalizer* normalizer);

    // Return an Arrow array whose physical layout and type can be consumed by Doris SerDes. The
    // input is returned unchanged when no compaction or type adaptation is required.
    Status normalize_for_doris(const std::shared_ptr<arrow::Array>& array,
                               arrow::MemoryPool* memory_pool,
                               std::shared_ptr<arrow::Array>* normalized) const;

private:
    Status _get_storage_array(const std::shared_ptr<arrow::Array>& array,
                              std::shared_ptr<arrow::Array>* storage_array) const;
    Status _normalize_child_arrays(std::shared_ptr<arrow::Array>* storage_array,
                                   arrow::MemoryPool* memory_pool) const;
    Status _prepare_child_array(const arrow::Array& parent, size_t child_index,
                                arrow::MemoryPool* memory_pool,
                                std::shared_ptr<arrow::Array>* child) const;

    std::string _field_name;
    std::shared_ptr<arrow::DataType> _storage_type;
    // Set only for Decimal256 fields whose precision fits Decimal128.
    std::shared_ptr<arrow::DataType> _decimal128_type;
    std::vector<LanceArrowArrayNormalizer> _child_normalizers;
    bool _unwrap_registered_extension = false;
    bool _convert_bfloat16 = false;

    // Both flags include descendants. Only narrowing needs a visibility mask before a cast.
    bool _needs_decimal_narrowing = false;
    bool _needs_type_conversion = false;
};

#ifdef BE_TEST
// Expose Lance Arrow normalization for allocation-sensitive unit tests.
Status normalize_lance_arrow_array_for_test(const std::shared_ptr<arrow::Field>& field,
                                            const std::shared_ptr<arrow::Array>& array,
                                            std::shared_ptr<arrow::Array>* normalized,
                                            arrow::MemoryPool* memory_pool = nullptr);
#endif

} // namespace doris::format::lance
