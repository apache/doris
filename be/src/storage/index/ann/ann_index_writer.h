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

#include <glog/logging.h>

#include <cstdint>
#include <memory>
#include <string>

#include "core/pod_array.h"
#include "storage/index/ann/ann_index.h"
#include "storage/index/index_writer.h"
#include "storage/tablet/tablet_schema.h"

namespace doris::segment_v2 {
#include "common/compile_check_begin.h"
class AnnIndexSink;
class IndexFileWriter;

class AnnIndexColumnWriter : public IndexColumnWriter {
public:
    static constexpr const char* INDEX_TYPE = "index_type";
    static constexpr const char* METRIC_TYPE = "metric_type";
    static constexpr const char* DIM = "dim";
    static constexpr const char* MAX_DEGREE = "max_degree";
    static constexpr const char* EF_CONSTRUCTION = "ef_construction";
    static constexpr const char* NLIST = "nlist";
    // IVF only, mutually exclusive with nlist (like Elasticsearch DiskBBQ's cluster_size): target
    // number of vectors per inverted list. Each segment derives nlist = round(rows / ivf_cluster_rows),
    // so lists keep the same size regardless of the segment size. FE writes the default into the
    // index properties; the BE default only covers metadata created without it.
    static constexpr const char* IVF_CLUSTER_ROWS = "ivf_cluster_rows";
    static constexpr int64_t DEFAULT_IVF_CLUSTER_ROWS = 384;
    // Cap on the derived nlist, from the index properties (FE persists it with ivf_cluster_rows).
    static constexpr const char* IVF_MAX_NLIST = "ivf_max_nlist";
    // Fallbacks for index metadata created without these keys; FE writes both defaults.
    static constexpr int64_t DEFAULT_IVF_MAX_NLIST = 65536;
    static constexpr const char* QUANTIZER = "quantizer";
    static constexpr const char* PQ_M = "pq_m";
    static constexpr const char* PQ_NBITS = "pq_nbits";

    explicit AnnIndexColumnWriter(IndexFileWriter* index_file_writer,
                                  const TabletIndex* index_meta);

    ~AnnIndexColumnWriter() override;

    Status init() override;
    void close_on_error() override;
    Status add_nulls(uint32_t count) override;
    Status add_array_nulls(const uint8_t* null_map, size_t num_rows) override;
    Status add_values(const std::string fn, const void* values, size_t count) override;
    Status add_array_values(size_t field_size, const void* value_ptr, const uint8_t* null_map,
                            const uint8_t* offsets_ptr, size_t count) override;
    int64_t size() const override;
    Status finish() override;

    // round(num_vectors / cluster_rows), clamped to [1, max_nlist].
    static int64_t adaptive_ivf_nlist(int64_t num_vectors, int64_t cluster_rows, int64_t max_nlist);

private:
    Status _build_and_save(Int64 min_train_rows, Int64 effective_min_rows);
    Status _apply_adaptive_nlist();
    void _release_build_resources();

#ifdef BE_TEST
    friend class TestAnnIndexColumnWriter;
#endif

    // The build index is owned by this writer and released when the segment is finished.
    std::shared_ptr<VectorIndex> _vector_index;
    PODArray<float> _buffered_vectors;
    // Data-file row IDs for non-empty vectors, populated when an empty array creates a gap.
    // For [vector, [], vector]: data rows = 3, index rows = 2, row IDs = [0, 2].
    PODArray<Int64> _data_row_ids_in_index;
    bool _has_empty_arrays = false;
    // Rows received for this segment's data file, including empty arrays.
    int64_t _num_rows_in_data_file = 0;
    // Non-empty vector rows to write to this segment's ANN index file.
    int64_t _num_rows_in_index_file = 0;
    // > 0 when the index sizes nlist per segment from ivf_cluster_rows (IVF without a fixed nlist).
    int64_t _ivf_cluster_rows = 0;
    int64_t _ivf_max_nlist = DEFAULT_IVF_MAX_NLIST;
    IndexFileWriter* _index_file_writer;
    const TabletIndex* _index_meta;
    std::shared_ptr<AnnIndexSink> _sink;
};
#include "common/compile_check_end.h"
} // namespace doris::segment_v2
