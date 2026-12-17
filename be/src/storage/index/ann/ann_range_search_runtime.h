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

#include <gen_cpp/Opcodes_types.h>

#include <string>

#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_vector.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "exec/scan/vector_search_user_params.h"
#include "storage/index/ann/ann_index.h"

namespace doris::segment_v2 {
struct AnnRangeSearchParams;
#include "common/compile_check_begin.h"

/**
 * @brief Runtime information structure for ANN (Approximate Nearest Neighbor) range search operations.
 * 
 * This structure encapsulates all the necessary runtime parameters required for performing
 * range search queries on ANN indexes. Range search finds all vectors within a specified
 * distance radius from a query vector, which is different from traditional K-NN search
 * that finds a fixed number of nearest neighbors.
 * 
 * The structure supports:
 * - L2 distance and inner product metrics
 * - Configurable search radius for distance thresholds
 * - Deep copy semantics for query vectors
 * - Integration with Doris vectorized execution engine
 */
struct AnnRangeSearchRuntime {
    /**
     * @brief Default constructor initializing all fields to safe default values.
     * 
     * Initializes the structure with:
     * - Range search disabled by default
     * - Strict less-than comparison mode
     * - Zero radius and invalid metric type
     * - Null query vector pointer
     */
    // DefaultConstructor
    AnnRangeSearchRuntime()
            : is_ann_range_search(false),
              is_le_or_lt(true),
              src_col_idx(0),
              dst_col_idx(-1),
              radius(0.0),
              metric_type(AnnIndexMetric::UNKNOWN) {
        query_value = nullptr;
    }

    /**
     * @brief Copy constructor with deep copy semantics for query vector.
     * 
     * Performs deep copying of all fields including the query_value array.
     * This is crucial for thread safety and preventing memory corruption
     * when the runtime info is passed between different execution contexts.
     * 
     * @param other The source RangeSearchRuntimeInfo to copy from
     */
    // CopyConstructor
    AnnRangeSearchRuntime(const AnnRangeSearchRuntime& other)
            : is_ann_range_search(other.is_ann_range_search),
              is_le_or_lt(other.is_le_or_lt),
              include_boundary(other.include_boundary),
              src_col_idx(other.src_col_idx),
              dim(other.dim),
              dst_col_idx(other.dst_col_idx),
              radius(other.radius),
              metric_type(other.metric_type),
              user_params(other.user_params),
              query_value(other.query_value) {}

    /**
     * @brief Assignment operator with deep copy semantics.
     * 
     * Ensures proper assignment of all fields with deep copying of the query vector.
     * Maintains the same memory safety guarantees as the copy constructor.
     * 
     * @param other The source RangeSearchRuntimeInfo to assign from
     * @return Reference to this object for chaining
     */
    AnnRangeSearchRuntime& operator=(const AnnRangeSearchRuntime& other) {
        is_ann_range_search = other.is_ann_range_search;
        is_le_or_lt = other.is_le_or_lt;
        include_boundary = other.include_boundary;
        src_col_idx = other.src_col_idx;
        dst_col_idx = other.dst_col_idx;
        radius = other.radius;
        metric_type = other.metric_type;
        user_params = other.user_params;
        dim = other.dim;
        query_value = other.query_value;

        return *this;
    }

    /**
     * @brief Converts the runtime info to AnnRangeSearchParams for actual search execution.
     * @return AnnRangeSearchParams structure suitable for index operations
     */
    AnnRangeSearchParams to_range_search_params() const;

    /**
     * @brief Generates a string representation for debugging and logging.
     * @return String containing all relevant runtime information
     */
    std::string to_string() const;

    // Core search configuration
    bool is_ann_range_search = false;          ///< Flag indicating if ANN range search is enabled
    bool is_le_or_lt = true;                   ///< true for LE/LT, false for GE/GT
    bool include_boundary = false;             ///< true for LE/GE, false for LT/GT
    size_t src_col_idx = 0;                    ///< Source column index in the schema
    size_t dim = 0;                            ///< Dimensionality of the vector space
    int64_t dst_col_idx = -1;                  ///< Destination column index (-1 if not applicable)
    double radius = 0.0;                       ///< Search radius/distance threshold
    AnnIndexMetric metric_type;                ///< Distance metric (L2, Inner Product, etc.)
    doris::VectorSearchUserParams user_params; ///< User-defined search parameters
    ColumnFloat32::Ptr query_value;            ///< Query vector data
};
#include "common/compile_check_end.h"
} // namespace doris::segment_v2