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

#include "common/status.h"
#include "core/block/column_numbers.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/types.h"

namespace doris {
class Block;
#ifdef BE_TEST
size_t spatial_wkb_validation_count_for_test();
#endif
Status validate_spatial_wkb_inputs(const Block& block, const ColumnNumbers& arguments,
                                   bool reject_dimensions = false);
// Validate physical binary values using the spatial identity supplied by the table schema.
Status append_spatial_wkb(const ColumnPtr& source, IColumn& destination,
                          const DataTypePtr& spatial_type,
                          const NullMap::value_type* null_map = nullptr);
} // namespace doris
