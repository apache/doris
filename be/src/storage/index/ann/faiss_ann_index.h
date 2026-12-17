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

// clang-format off
#include "common/compile_check_avoid_begin.h"
#include <faiss/Index.h>
#include "common/compile_check_avoid_end.h"
// clang-format on
#include <gen_cpp/olap_file.pb.h>

#include <mutex>
#include <string>

#include "common/status.h"
#include "core/types.h"
#include "storage/index/ann/ann_index.h"

namespace doris::segment_v2 {
class AnnIndexInput;
class IvfRowIdMap;
struct IndexSearchParameters;
struct IVFSearchParameters;
struct IndexSearchResult;
/**
 * @brief Build parameters for constructing FAISS-based vector indexes.
 *
 * This structure encapsulates all configuration parameters needed to build
 * various types of FAISS indexes. It supports different index types and
 * distance metrics commonly used in vector similarity search.
 */
struct FaissBuildParameter {
    /**
     * @brief Supported vector index types.
     */
    enum class IndexType {
        HNSW,       ///< Hierarchical Navigable Small World (HNSW) index for high performance
        IVF,        ///< Inverted File index (in-memory)
        IVF_ON_DISK ///< Inverted File index with on-disk inverted lists
    };

    /**
     * @brief Supported distance metrics for vector similarity.
     */
    enum class MetricType {
        L2, ///< Euclidean distance (L2 norm)
        IP, ///< Inner product (cosine similarity when vectors are normalized)
    };

    enum class Quantizer {
        FLAT, ///< Flat (exact) quantizer
        SQ4,  ///< Scalar quantization with 4 bits
        SQ8,  ///< Scalar quantization with 8 bits
        PQ,   ///< Product quantization
    };

    /**
     * @brief Converts string representation to IndexType enum.
     * @param type String representation of index type (e.g., "hnsw")
     * @return Corresponding IndexType enum value
     * @throws doris::Exception for unsupported index types
     */
    static IndexType string_to_index_type(const std::string& type) {
        if (type == "hnsw") {
            return IndexType::HNSW;
        } else if (type == "ivf") {
            return IndexType::IVF;
        } else if (type == "ivf_on_disk") {
            return IndexType::IVF_ON_DISK;
        } else {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT, "Unsupported index type: {}",
                                   type);
        }
    }

    /**
     * @brief Converts string representation to MetricType enum.
     * @param type String representation of metric type (e.g., "l2_distance", "inner_product")
     * @return Corresponding MetricType enum value
     * @throws doris::Exception for unsupported metric types
     */
    static MetricType string_to_metric_type(const std::string& type) {
        if (type == "l2_distance") {
            return MetricType::L2;
        } else if (type == "inner_product") {
            return MetricType::IP;
        } else {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT,
                                   "Unsupported metric type: {}", type);
        }
    }

    static Quantizer string_to_quantizer(const std::string& type) {
        if (type == "flat") {
            return Quantizer::FLAT;
        } else if (type == "sq4") {
            return Quantizer::SQ4;
        } else if (type == "sq8") {
            return Quantizer::SQ8;
        } else if (type == "pq") {
            return Quantizer::PQ;
        } else {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT,
                                   "Unsupported quantizer type: {}", type);
        }
    }

    // HNSW-specific parameters
    int dim = 0;        ///< Vector dimensionality (must match data vectors)
    int max_degree = 0; ///< Maximum number of connections per node in HNSW graph
    IndexType index_type = IndexType::HNSW;  ///< Type of index to build
    MetricType metric_type = MetricType::L2; ///< Distance metric to use
    int ef_construction = 40; ///< Size of dynamic list for nearest neighbors during construction
    Quantizer quantizer = Quantizer::FLAT; ///< Quantizer type
    /// PQ specific parameters
    int pq_m = 0;     ///< Number of sub-quantizers for PQ
    int pq_nbits = 8; ///< Number of bits per sub-quantizer for PQ
    /// IVF specific parameters
    int ivf_nlist = 1024; ///< Number of clusters for IVF
};

/**
 * @brief FAISS-based implementation of vector index for approximate nearest neighbor search.
 *
 * This class provides a concrete implementation of the VectorIndex interface using
 * the FAISS library. It supports various index types (currently HNSW) and distance
 * metrics (L2, Inner Product) for efficient vector similarity search.
 *
 * Key features:
 * - High-performance approximate nearest neighbor search
 * - Support for both exact and range search queries
 * - Integration with Doris storage and query execution
 * - Persistence to/from ANN index storage (ann_index_storage.h)
 * - Bitmap-based result filtering
 *
 * Thread safety: This class is NOT thread-safe. Concurrent access should be
 * synchronized externally.
 */
class FaissVectorIndex : public VectorIndex {
public:
    /**
     * @brief Converts a Roaring bitmap to a FAISS IDSelector for filtered search.
     *
     * This utility method creates a FAISS IDSelector that can be used to filter
     * search results to only include vectors whose IDs are present in the bitmap.
     * This is essential for supporting WHERE clause filtering in vector queries.
     *
     * @param bitmap Roaring bitmap containing valid vector IDs
     * @return Unique pointer to a FAISS IDSelector for the given bitmap
     */
    static std::unique_ptr<faiss::IDSelector> roaring_to_faiss_selector(
            const roaring::Roaring& bitmap);

    /**
     * @brief Updates a Roaring bitmap with the given labels/IDs.
     *
     * This method is used to update result bitmaps with the vector IDs
     * returned from FAISS search operations.
     *
     * @param labels Array of vector IDs returned from search
     * @param n Number of labels in the array
     * @param roaring Reference to the Roaring bitmap to update
     */
    static void update_roaring(const faiss::idx_t* labels, const size_t n,
                               roaring::Roaring& roaring);

    /**
     * @brief Default constructor.
     */
    FaissVectorIndex();

    ~FaissVectorIndex();

    /**
     * @brief Trains the index with the provided data.
     *
     * This method is used to train the FAISS index with a set of vectors.
     * Training is required for certain index types that need to learn
     * parameters from the data before adding vectors.
     *
     * @param n Number of training vectors
     * @param vec Pointer to training vector data (n * dim float values)
     * @return Status indicating success or failure
     */
    doris::Status train(Int64 n, const float* vec) override;

    /**
     * @brief Adds vectors to the index for future searches.
     *
     * This method is used during index building to add vectors to the FAISS index.
     * The vectors must have the same dimensionality as specified in build parameters.
     *
     * @param n Number of vectors to add
     * @param vec Pointer to vector data (n * dim float values)
     * @return Status indicating success or failure
     */
    doris::Status add(Int64 n, const float* vec) override;

    doris::Status add_with_ids(Int64 n, const float* vec, const Int64* rowids) override;

    Int64 get_num_rows_in_index() const override;

    /**
     * @brief Returns the minimum number of rows required for training the index.
     *
     * For IVF index types, this returns ivf_nlist (the number of clusters).
     * For HNSW, this returns 0 as it doesn't require minimum training data.
     *
     * @return Minimum number of rows required for training
     */
    Int64 get_min_train_rows() const override;

    /**
     * @brief Sets the build parameters for the index.
     *
     * This method must be called before adding vectors or performing searches.
     * It configures the underlying FAISS index with the specified parameters.
     *
     * @param params Build parameters including index type, metric, and dimensions
     */
    void build(const FaissBuildParameter& params);

    /**
     * @brief nprobe to use for this segment: ceil(nprobe_ratio * real nlist) when nprobe is -1,
     * otherwise the absolute nprobe; clamped to [1, nlist].
     */
    int effective_ivf_nprobe(const IVFSearchParameters& params) const;

    bool can_search_by_list(size_t candidates) const override;

    /// Real nlist of the built or loaded IVF index (0 if not IVF).
    int64_t ivf_nlist() const;

    /**
     * @brief Rebuild the (untrained, empty) IVF index with a different nlist, keeping every other
     * build parameter. Used to size nlist from the segment's row count once it is known.
     */
    void rebuild_ivf_with_nlist(int nlist);

    /**
     * @brief Performs approximate k-nearest neighbor search.
     *
     * Finds the k most similar vectors to the query vector using the configured
     * distance metric. Results are ordered by similarity (closest first for L2,
     * highest score first for inner product).
     *
     * @param query_vec Query vector (must be same dimensionality as index)
     * @param k Number of nearest neighbors to find
     * @param params Search parameters including any filtering criteria
     * @param result Output structure containing distances and vector IDs
     * @return Status indicating success or failure
     */
    doris::Status ann_topn_search(const float* query_vec, int k,
                                  const segment_v2::IndexSearchParameters& params,
                                  segment_v2::IndexSearchResult& result) override;

    /**
     * @brief Performs range search to find all vectors within a distance threshold.
     *
     * Finds all vectors within the specified radius from the query vector.
     * This is useful for similarity queries where you want all "similar enough"
     * vectors rather than a fixed number of nearest neighbors.
     *
     * @param query_vec Query vector (must be same dimensionality as index)
     * @param radius Maximum distance threshold for results
     * @param params Search parameters including any filtering criteria
     * @param result Output structure containing distances and vector IDs
     * @return Status indicating success or failure
     */
    doris::Status range_search(const float* query_vec, const float& radius,
                               const segment_v2::IndexSearchParameters& params,
                               segment_v2::IndexSearchResult& result) override;

    /**
     * @brief Saves the index to persistent storage.
     *
     * Serializes the complete FAISS index into the files of the provided sink
     * for later loading. This enables index persistence across restarts.
     *
     * @param sink Storage the index files are written to
     * @return Status indicating success or failure
     */
    doris::Status save(AnnIndexSink* sink) override;

    /**
     * @brief Loads the index from persistent storage.
     *
     * Deserializes a previously saved FAISS index from the files of the provided
     * source. The loaded index is ready for search operations.
     *
     * For IVF_ON_DISK the loaded index keeps reading ann.ivfdata from the source
     * while it searches, so the source must outlive this index.
     *
     * @param source Storage holding the saved index files
     * @param io_ctx IO context the reads of this load are charged to
     * @return Status indicating success or failure
     */
    doris::Status load(AnnIndexSource* source, const io::IOContext* io_ctx) override;

    /**
     * @brief Sets a prefix string used as the cache key for ivfdata blocks.
     *
     * This must be called before load() when the index type is IVF_ON_DISK.
     * The prefix should uniquely identify the index file (e.g. segment path).
     */
    void set_ivfdata_cache_key_prefix(std::string prefix) {
        _ivfdata_cache_key_prefix = std::move(prefix);
    }

private:
    void _reset_indexed_rows();
    Status _init_indexed_rows(size_t rows_of_segment, const io::IOContext* io_ctx);
    Status _search_by_list(const float* query, int k, const IndexSearchParameters& params,
                           float* distances, faiss::idx_t* labels);

    // First use publishes either a validated IVF map or a bitmap of indexed row IDs.
    // Keep the input until the map loads successfully so a failed read can be retried.
    mutable std::mutex _indexed_rows_mutex;
    std::unique_ptr<AnnIndexInput> _ivf_map_input;
    std::unique_ptr<const IvfRowIdMap> _ivf_map;
    std::unique_ptr<roaring::Roaring> _indexed_rows;
    std::unique_ptr<faiss::Index> _index = nullptr; ///< Underlying FAISS index instance
    std::unique_ptr<faiss::Index> _quantizer = nullptr;
    FaissBuildParameter _params;           ///< Build parameters for the index
    std::string _ivfdata_cache_key_prefix; ///< Cache key prefix for ivfdata blocks
};
} // namespace doris::segment_v2
