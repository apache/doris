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

#include <gen_cpp/olap_file.pb.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>

#include "common/consts.h"
#include "common/status.h"
#include "core/column/column.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type.h"
#include "storage/segment/variant/v2/variant_path_builder.h"
#include "storage/segment/variant/variant_statistics.h"
#include "storage/tablet/tablet_schema.h"

namespace doris::segment_v2 {

enum class VariantShredderPhysicalLayout : uint8_t {
    ORDINARY,
    DOC,
};

struct VariantShredderOptions {
    const TabletSchema* tablet_schema = nullptr;
    int32_t parent_column_unique_id = -1;
    VariantShredderPhysicalLayout physical_layout = VariantShredderPhysicalLayout::ORDINARY;
    // Limit of extracted dynamic paths in both layouts.
    size_t max_subcolumns_count = 0;
    bool typed_paths_to_sparse = false;
    bool escape_dots_in_keys = false;
    // What max_subcolumns_count == 0 means: every dynamic path (V1) or none (V2).
    VariantSerializeTypePB serialize_type = VariantSerializeTypePB::VARIANT_SERIALIZE_V1;
    uint32_t sparse_bucket_count = 1;
    size_t max_sparse_column_statistics_size =
            BeConsts::DEFAULT_VARIANT_MAX_SPARSE_COLUMN_STATS_SIZE;
    uint32_t doc_bucket_count = 1;
    // A compaction writer receives just one input shard. Hash with the original
    // count but emit only that shard, at position zero in binary_buckets.
    std::optional<uint32_t> doc_compaction_bucket = std::nullopt;
    // variant_doc_materialization_min_rows: a segment with fewer rows extracts no dynamic path
    // (the doc layout no typed path either). Without doc mode a V1 column with a count of 0 keeps
    // it 0.
    size_t doc_materialization_min_rows = 0;
    // Doc layout in compaction: the dynamic paths compaction chose for all doc buckets. Unset
    // chooses by max_subcolumns_count.
    const PathSet* compaction_extracted_paths = nullptr;
};

struct VariantShreddedColumns {
    size_t num_rows = 0;
    ColumnPtr root_jsonb;
    DorisVector<VariantPathColumn> materialized;
    struct BinaryBucket {
        ColumnPtr column;
        VariantStatistics statistics;
    };
    DorisVector<BinaryBucket> binary_buckets;
    VariantStatistics statistics;
};

// Incremental native Variant V2 shredder. Input must be encoded E state. A failed append or finish
// is terminal: the first error is retained, all later calls return it, and finish never publishes a
// partial result.
class VariantShredder final {
public:
    explicit VariantShredder(VariantShredderOptions options);
    ~VariantShredder();

    VariantShredder(VariantShredder&&) noexcept;
    VariantShredder& operator=(VariantShredder&&) noexcept;
    VariantShredder(const VariantShredder&) = delete;
    VariantShredder& operator=(const VariantShredder&) = delete;

    Status append(const ColumnVariantV2::ReadView& view, size_t begin, size_t length,
                  std::span<const uint8_t> outer_nulls = {});
    Status finish(VariantShreddedColumns* output);
    size_t byte_size() const;

#ifdef BE_TEST
    struct TestAccess {
#if !defined(BE_BENCHMARK)
        static size_t binary_chunk_count(const VariantShredder& shredder);
        static void set_binary_cells_per_chunk(VariantShredder& shredder, size_t cells);
#endif
    };
#endif
private:
    struct Impl;
    std::unique_ptr<Impl> _impl;
};

} // namespace doris::segment_v2
