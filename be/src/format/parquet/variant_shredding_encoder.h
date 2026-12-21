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
#include <span>
#include <string_view>

#include "common/status.h"

namespace arrow {
class DataType;
class StructBuilder;
} // namespace arrow

namespace doris {

class IColumn;

// Plans and encodes the physical Arrow struct used by a shredded Parquet Variant group.
class ParquetVariantShreddingEncoder {
public:
    // A nonempty JSON object such as {"id":"int64","address":{"zip":"string"}}, or an
    // equivalent struct<id:bigint,address:struct<zip:string>> layout.
    static Status parse_schema(std::string_view description, std::shared_ptr<arrow::DataType>* out);

    // Returns a null type when no compatible, sufficiently frequent path was found.
    static Status infer_schema(const IColumn& column, std::span<const unsigned char> sql_nulls,
                               std::shared_ptr<arrow::DataType>* out);

    static Status append(const IColumn& column, std::span<const unsigned char> sql_nulls,
                         size_t start, size_t end, arrow::StructBuilder& builder);
};

} // namespace doris
