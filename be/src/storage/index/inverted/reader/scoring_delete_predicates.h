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

#include <cstdint>
#include <memory>
#include <vector>

#include "common/status.h"
#include "core/custom_allocator.h"
#include "storage/delete/delete_handler.h"

namespace doris {
namespace segment_v2 {
class Segment;
}
class RuntimeState;
class StorageReadOptions;

// Finds the rows that a scan of a merge-on-write tablet filters out by their column values: rows
// written with the delete sign, and rows that a later light DELETE matches. Column identities,
// predicate semantics and version boundaries are those of the scan.
class ScoringDeletePredicates {
public:
    // `predicates` are the light DELETEs of the tablet, if any.
    Status init(const std::vector<RowsetMetaSharedPtr>& predicates, int64_t read_version,
                const TabletSchemaSPtr& tablet_schema);

    // Whether no column value can hide a row, so that segments need not be read.
    bool empty() const { return _delete_sign.column_predicate_vec.empty() && _handler.empty(); }

    // Adds these rows of a segment, whose rowset ends at `rowset_version`, to `hidden`. The list is
    // ascending, and the rows it already holds are not tested again.
    Status collect(const std::shared_ptr<segment_v2::Segment>& segment, int64_t rowset_version,
                   const StorageReadOptions& read_options, RuntimeState* state,
                   DorisVector<uint32_t>* hidden) const;

private:
    ReadSchemaSPtr _schema;
    // Matches the rows written with the delete sign. No conditions if the table has no such column.
    DeleteConditions _delete_sign;
    DeleteHandler _handler;
};
} // namespace doris
