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

/**
 * @file ann_index.h
 * @brief Abstract interface for vector similarity search indexes in Doris.
 *
 * This file defines the abstract VectorIndex interface that provides a unified
 * API for different vector index implementations (FAISS, etc.). The interface
 * supports both approximate k-nearest neighbor search and range search operations.
 *
 * Key operations supported:
 * - Adding vectors to the index during build phase
 * - K-nearest neighbor search for Top-N queries
 * - Range search for finding vectors within a distance threshold
 * - Persistence to/from storage for index durability
 *
 * This abstraction allows Doris to support multiple vector index libraries
 * through a consistent interface.
 */

#pragma once

#include <optional>
#include <roaring/roaring.hh>

#include "common/status.h"
#include "core/types.h"

namespace doris::io {
struct IOContext;
} // namespace doris::io

namespace doris::segment_v2 {
class AnnIndexSink;
class AnnIndexSource;
struct IndexSearchParameters;
struct IndexSearchResult;

enum class AnnIndexMetric { L2, IP, UNKNOWN };

// Query-local distance state borrowing the loaded index and query vector.
// Rows omitted from the index (empty arrays) have a NULL distance.
class AnnRowScorer {
public:
    virtual ~AnnRowScorer() = default;
    virtual std::optional<float> score(uint32_t row_id) = 0;
};

std::string metric_to_string(AnnIndexMetric metric);

AnnIndexMetric string_to_metric(const std::string& metric);

enum class AnnIndexType { UNKNOWN, HNSW, IVF, IVF_ON_DISK };

std::string ann_index_type_to_string(AnnIndexType type);

AnnIndexType string_to_ann_index_type(const std::string& type);

/**
 * @brief Abstract base class for vector similarity search indexes.
 *
 * This class defines the interface that all vector index implementations
 * must follow. It provides the core operations needed for vector similarity
 * search in Doris, including index building, searching, and persistence.
 *
 * Implementations of this interface (like FaissVectorIndex) handle the
 * specifics of different vector index libraries while providing a consistent
 * API for the Doris query execution engine.
 */
class VectorIndex {
public:
    VectorIndex();
    virtual ~VectorIndex();

    virtual doris::Status train(Int64 n, const float* x) = 0;

    /** Add n vectors of dimension d vectors to the index.
     *
     * Vectors are implicitly assigned labels ntotal .. ntotal + n - 1
     * This function slices the input vectors in chunks smaller than
     * blocksize_add and calls add_core.
     * @param n      number of vectors
     * @param x      input matrix, size n * d
     */
    virtual doris::Status add(Int64 n, const float* x) = 0;

    // Build a segment with empty ARRAY rows omitted. FAISS stores the physical rowids.
    virtual doris::Status add_with_ids(Int64 n, const float* x, const Int64* rowids) = 0;

    virtual Int64 get_num_rows_in_index() const = 0;

    /**
     * @brief Returns the minimum number of rows required for training the index.
     *
     * Some index types (like IVF) require a minimum number of training points.
     * For example, IVF requires at least 'nlist' training points.
     * HNSW does not require any minimum and returns 0.
     *
     * @return Minimum number of rows required for training
     */
    virtual Int64 get_min_train_rows() const { return 0; }

    /** Return approximate nearest neighbors of a query vector.
     * The result is stored in the result object.
     * @param query_vec  input vector, size d
     * @param k          number of nearest neighbors to return
     * @param params     search parameters
     * @param result     output search result
     * @return          status of the operation
    */
    virtual doris::Status ann_topn_search(const float* query_vec, int k,
                                          const segment_v2::IndexSearchParameters& params,
                                          segment_v2::IndexSearchResult& result) = 0;
    /**
    * Search for the nearest neighbors of a query vector within a given radius.
    * @param query_vec  input vector, size d
    * @param radius  search radius
    * @param result  output search result
    * @return       status of the operation
    */
    virtual doris::Status range_search(const float* query_vec, const float& radius,
                                       const segment_v2::IndexSearchParameters& params,
                                       segment_v2::IndexSearchResult& result) = 0;

    virtual doris::Status save(AnnIndexSink* sink) = 0;

    // io_ctx is charged with every read the load makes. An index that keeps reading after the load
    // (IVF_ON_DISK) takes each search's context from that search instead, so this one is not kept.
    virtual doris::Status load(AnnIndexSource* source, const io::IOContext* io_ctx) = 0;

    size_t get_dimension() const { return _dimension; }

    void set_metric(AnnIndexMetric metric) { _metric = metric; }

    void set_type(AnnIndexType type) { _index_type = type; }

protected:
    // When adding vectors to the index, use this variable to check the dimension of the vectors.
    size_t _dimension = 0;
    AnnIndexMetric _metric = AnnIndexMetric::L2;   // Default metric is L2 distance
    AnnIndexType _index_type = AnnIndexType::HNSW; // Default index type is hnsw
};
} // namespace doris::segment_v2
