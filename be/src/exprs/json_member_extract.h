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
#include "core/column/column.h"

namespace doris {
class VExpr;
class VExprContext;
class Block;

// For STRING, return the final column. For numeric and boolean targets, return the
// selected JSONB values as input to the existing outer cast.
// Leave result empty to execute the original expression tree for the entire batch.
Status try_extract_json_member(const VExpr& cast, VExprContext* context, const Block* block,
                               size_t count, ColumnPtr& result);
} // namespace doris
