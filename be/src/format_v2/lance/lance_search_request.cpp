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

#include "format_v2/lance/lance_search_request.h"

// Arrow must define the stream ABI before lance.h, including in unity builds.
#include <arrow/c/abi.h>
#include <lance/lance.h>

#include <bit>
#include <cmath>
#include <limits>
#include <string_view>
#include <variant>

#include "common/logging.h"
#include "exec/common/endian.h"
#include "format_v2/lance/lance_reader_helper.h"
#include "gen_cpp/PlanNodes_types.h"

namespace doris::format::lance {

namespace {
Status to_lance_approx_mode(TVectorApproxMode::type mode, LanceApproxMode* native_mode) {
    switch (mode) {
    case TVectorApproxMode::FAST:
        *native_mode = LANCE_APPROX_MODE_FAST;
        break;
    case TVectorApproxMode::NORMAL:
        *native_mode = LANCE_APPROX_MODE_NORMAL;
        break;
    case TVectorApproxMode::ACCURATE:
        *native_mode = LANCE_APPROX_MODE_ACCURATE;
        break;
    default:
        return Status::InvalidArgument(
                "Lance approx_mode must be FAST, NORMAL, or ACCURATE, got {}",
                static_cast<int>(mode));
    }
    return Status::OK();
}

size_t lance_vector_element_width(TVectorElementType::type type) {
    switch (type) {
    case TVectorElementType::FLOAT16:
        return sizeof(uint16_t);
    case TVectorElementType::FLOAT32:
        return sizeof(float);
    case TVectorElementType::FLOAT64:
        return sizeof(double);
    case TVectorElementType::UINT8:
    case TVectorElementType::INT8:
        return sizeof(uint8_t);
    }
    return 0;
}

template <typename SearchParams>
Status validate_pagination(std::string_view name, const SearchParams& params) {
    const auto top_k = params.top_k;
    const auto offset = params.offset;
    constexpr int64_t MAX_K = std::numeric_limits<uint32_t>::max();
    if (!params.__isset.top_k || top_k <= 0) {
        return Status::InvalidArgument("Lance {} search top_k must be positive", name);
    }
    if (!params.__isset.offset || offset < 0) {
        return Status::InvalidArgument("Lance {} search offset must be non-negative", name);
    }
    if (offset > MAX_K || top_k > MAX_K - offset) {
        return Status::InvalidArgument("Lance {} search top_k + offset exceeds uint32 range", name);
    }
    return Status::OK();
}

Status validate_distance_bounds(const TVectorSearchParams& vector_search) {
    const bool has_distance_range = vector_search.__isset.distance_lower_bound ||
                                    vector_search.__isset.distance_upper_bound;
    if (has_distance_range && vector_search.query_vector.__isset.num_vectors) {
        return Status::NotSupported(
                "Distance bounds are not supported for Lance multi-vector search");
    }
    // Validate doubles before narrowing: non-finite or out-of-range values cannot reach the
    // C API.
    const auto valid_bound = [](double bound) {
        return std::isfinite(bound) && std::abs(bound) <= std::numeric_limits<float>::max();
    };
    if ((vector_search.__isset.distance_lower_bound &&
         !valid_bound(vector_search.distance_lower_bound)) ||
        (vector_search.__isset.distance_upper_bound &&
         !valid_bound(vector_search.distance_upper_bound))) {
        return Status::InvalidArgument("Lance distance bounds must be finite FLOAT values");
    }
    if (vector_search.__isset.distance_lower_bound && vector_search.__isset.distance_upper_bound &&
        static_cast<float>(vector_search.distance_lower_bound) >=
                static_cast<float>(vector_search.distance_upper_bound)) {
        return Status::InvalidArgument(
                "distance_lower_bound must be less than distance_upper_bound at FLOAT "
                "precision");
    }

    return Status::OK();
}

// Validate sizes, bounds and the total multi-vector candidate budget before reading any bytes.
Status validate_vector_search(const TExternalSearchRequest& request) {
    const auto& vector_search = request.search_query.vector_search;
    if (!vector_search.__isset.column || vector_search.column.empty() ||
        vector_search.column.find('\0') != std::string::npos) {
        return Status::InvalidArgument("Lance vector search requires a non-empty column");
    }
    if (!vector_search.__isset.query_vector) {
        return Status::InvalidArgument("Lance vector search requires a query vector");
    }
    const auto& query_vector = vector_search.query_vector;
    if (!query_vector.__isset.element_type || !query_vector.__isset.dimension ||
        !query_vector.__isset.values) {
        return Status::InvalidArgument(
                "Lance query vector requires element_type, dimension, and values");
    }
    if (query_vector.dimension <= 0) {
        return Status::InvalidArgument("Lance query vector dimension must be positive: {}",
                                       query_vector.dimension);
    }
    const auto element_width = lance_vector_element_width(query_vector.element_type);
    if (element_width == 0) {
        return Status::NotSupported("unsupported Lance query vector element type: {}",
                                    static_cast<int>(query_vector.element_type));
    }
    const bool multi_vector = query_vector.__isset.num_vectors;
    RETURN_IF_ERROR(validate_distance_bounds(vector_search));
    // The optional count distinguishes a query matrix, including a one-row matrix.
    if (multi_vector && query_vector.num_vectors <= 0) {
        return Status::InvalidArgument("Lance multi-vector queries require positive num_vectors");
    }
    if (multi_vector &&
        (query_vector.element_type == TVectorElementType::UINT8 ||
         query_vector.element_type == TVectorElementType::INT8 ||
         (vector_search.__isset.metric && vector_search.metric == TVectorMetric::HAMMING))) {
        return Status::NotSupported(
                "Lance multi-vector search requires floating-point vectors and l2, cosine, or "
                "dot");
    }
    const auto dimension = static_cast<size_t>(query_vector.dimension);
    const auto vector_count = multi_vector ? static_cast<size_t>(query_vector.num_vectors) : 1;
    if (dimension > std::numeric_limits<size_t>::max() / vector_count / element_width ||
        query_vector.values.size() != dimension * vector_count * element_width) {
        return Status::InvalidArgument(
                "Lance query vector byte size {} does not match {} vectors of dimension {} and "
                "element width {}",
                query_vector.values.size(), vector_count, dimension, element_width);
    }
    RETURN_IF_ERROR(validate_pagination("vector", vector_search));
    // Match FE/C API limits before constructing the per-subvector ANN plan branches.
    constexpr int MAX_QUERY_VECTORS = 128;
    constexpr int64_t MAX_QUERY_VECTOR_CANDIDATES = 100000;
    const auto refine_factor = request.__isset.vector_search_options &&
                                               request.vector_search_options.__isset.refine_factor
                                       ? request.vector_search_options.refine_factor
                                       : 1;
    if (multi_vector &&
        (query_vector.num_vectors > MAX_QUERY_VECTORS || refine_factor <= 0 ||
         vector_search.top_k + vector_search.offset > MAX_QUERY_VECTOR_CANDIDATES / refine_factor ||
         query_vector.num_vectors >
                 MAX_QUERY_VECTOR_CANDIDATES / (vector_search.top_k + vector_search.offset))) {
        return Status::InvalidArgument(
                "multi-vector query exceeds 128 subvectors or 100000 subvector-candidates");
    }
    return Status::OK();
}

Status validate_full_text_search(const TExternalSearchRequest& request) {
    const auto& full_text = request.search_query.full_text_search;
    if (!full_text.__isset.column || full_text.column.empty() ||
        full_text.column.find('\0') != std::string::npos) {
        return Status::InvalidArgument("Lance full-text search requires a non-empty column");
    }
    if (!full_text.__isset.query || full_text.query.empty() ||
        full_text.query.find('\0') != std::string::npos) {
        return Status::InvalidArgument("Lance full-text search requires a non-empty query");
    }
    RETURN_IF_ERROR(validate_pagination("full-text", full_text));
    if (!full_text.__isset.coverage_mode ||
        (full_text.coverage_mode != TFtsCoverageMode::STRICT &&
         full_text.coverage_mode != TFtsCoverageMode::INDEX_ONLY)) {
        return Status::InvalidArgument(
                "Lance full-text search requires STRICT or INDEX_ONLY coverage_mode");
    }
    if (full_text.__isset.global_statistics && full_text.global_statistics.empty()) {
        return Status::InvalidArgument(
                "Lance full-text search global_statistics must not be empty when set");
    }
    if (!full_text.__isset.query_type || (full_text.query_type != TFtsQueryType::MATCH &&
                                          full_text.query_type != TFtsQueryType::PHRASE)) {
        return Status::InvalidArgument(
                "Lance full-text search requires MATCH or PHRASE query_type");
    }
    if (full_text.query_type == TFtsQueryType::MATCH) {
        if (!full_text.__isset.match_operator ||
            (full_text.match_operator != TFtsMatchOperator::OR &&
             full_text.match_operator != TFtsMatchOperator::AND)) {
            return Status::InvalidArgument("Lance MATCH query requires OR or AND match_operator");
        }
        if (!full_text.__isset.max_fuzzy_distance || full_text.max_fuzzy_distance < 0) {
            return Status::InvalidArgument(
                    "Lance MATCH query max_fuzzy_distance must be non-negative");
        }
        if (full_text.max_fuzzy_distance != 0) {
            return Status::NotSupported(
                    "Lance prepared FTS does not yet support max_fuzzy_distance={}",
                    full_text.max_fuzzy_distance);
        }
        if (full_text.__isset.phrase_slop) {
            return Status::InvalidArgument("Lance MATCH query cannot set phrase_slop");
        }
    } else {
        if (!full_text.__isset.phrase_slop || full_text.phrase_slop < 0) {
            return Status::InvalidArgument("Lance PHRASE query phrase_slop must be non-negative");
        }
        if (full_text.__isset.match_operator || full_text.__isset.max_fuzzy_distance) {
            return Status::InvalidArgument("Lance PHRASE query cannot set MATCH-only parameters");
        }
    }
    if (request.__isset.vector_search_options) {
        return Status::InvalidArgument("Lance full-text search cannot set vector_search_options");
    }
    return Status::OK();
}
} // namespace

struct LanceSearchRequest::VectorQuery {
    LanceApproxMode approx_mode {};
    LanceMetricType metric {};
    LanceDataType element_type {};
    std::variant<DorisVector<uint16_t>, DorisVector<float>, DorisVector<double>, std::string_view>
            vector_storage;

    Status decode(const TVectorSearchParams& vector_search);
    Status configure(LanceScanner* scanner, const TExternalSearchRequest& request, bool use_index);
};

LanceSearchRequest::LanceSearchRequest() = default;
LanceSearchRequest::~LanceSearchRequest() = default;

Status LanceSearchRequest::init(const TFileScanRangeParams& params) {
    _search_kind = SearchKind::NORMAL;
    _external_search_request = nullptr;
    _vector_query.reset();
    if (!params.__isset.lance_scan_params) {
        return Status::OK();
    }
    const auto& lance_scan_params = params.lance_scan_params;
    if (!lance_scan_params.__isset.external_search_request) {
        return Status::OK();
    }
    const auto& request = lance_scan_params.external_search_request;
    if (!request.__isset.search_query) {
        return Status::InvalidArgument("external search request requires search_query");
    }
    const bool has_vector = request.search_query.__isset.vector_search;
    const bool has_full_text = request.search_query.__isset.full_text_search;
    if (has_vector == has_full_text) {
        return Status::InvalidArgument("external search query must set exactly one search kind");
    }
    if (lance_scan_params.__isset.lance_substrait_filter) {
        return Status::InvalidArgument(
                "Lance external search cannot combine external_search_request with "
                "lance_substrait_filter");
    }

    if (request.schema_version != 1) {
        return Status::NotSupported("unsupported external search schema version: {}",
                                    request.schema_version);
    }
    _external_search_request = &request;
    if (has_vector) {
        RETURN_IF_ERROR(validate_vector_search(request));
        _search_kind = SearchKind::VECTOR;
        _vector_query = std::make_unique<VectorQuery>();
    } else {
        RETURN_IF_ERROR(validate_full_text_search(request));
        _search_kind = SearchKind::FULL_TEXT;
    }
    if (request.__isset.search_filter) {
        const auto& filter = request.search_filter;
        if (!filter.__isset.format || !filter.__isset.payload || filter.payload.empty()) {
            return Status::InvalidArgument(
                    "external search filter requires format and non-empty payload");
        }
        if (filter.format != TSearchFilterFormat::SQL) {
            return Status::NotSupported("unsupported external search filter format: {}",
                                        static_cast<int>(filter.format));
        }
        if (filter.payload.find('\0') != std::string::npos) {
            return Status::InvalidArgument("Lance SQL search filter contains an embedded NUL byte");
        }
    }

    if (_search_kind == SearchKind::VECTOR && request.__isset.vector_search_options) {
        const auto& vector_options = request.vector_search_options;
        if (vector_options.__isset.approx_mode) {
            RETURN_IF_ERROR(
                    to_lance_approx_mode(vector_options.approx_mode, &_vector_query->approx_mode));
        }
        if (vector_options.__isset.query_parallelism && vector_options.query_parallelism < -1) {
            return Status::InvalidArgument("Lance query_parallelism must be -1, 0, or positive");
        }
        if (vector_options.__isset.nprobes && vector_options.nprobes <= 0) {
            return Status::InvalidArgument("Lance nprobes must be positive");
        }
        if (vector_options.__isset.refine_factor && vector_options.refine_factor <= 0) {
            return Status::InvalidArgument("Lance refine_factor must be positive");
        }
        if (vector_options.__isset.ef && vector_options.ef <= 0) {
            return Status::InvalidArgument("Lance ef must be positive");
        }
    }
    return Status::OK();
}

const char* LanceSearchRequest::sql_filter() const {
    return _external_search_request != nullptr && _external_search_request->__isset.search_filter
                   ? _external_search_request->search_filter.payload.c_str()
                   : nullptr;
}

Status LanceSearchRequest::VectorQuery::decode(const TVectorSearchParams& vector_search) {
    // FE plans an omitted metric as L2; never let indexed splits choose another default.
    const auto requested_metric =
            !vector_search.__isset.metric || vector_search.metric == TVectorMetric::DEFAULT
                    ? TVectorMetric::L2
                    : vector_search.metric;
    switch (requested_metric) {
    case TVectorMetric::L2:
        metric = LANCE_METRIC_L2;
        break;
    case TVectorMetric::COSINE:
        metric = LANCE_METRIC_COSINE;
        break;
    case TVectorMetric::DOT_PRODUCT:
        metric = LANCE_METRIC_DOT;
        break;
    case TVectorMetric::HAMMING:
        metric = LANCE_METRIC_HAMMING;
        break;
    default:
        return Status::NotSupported("unsupported Lance vector metric: {}",
                                    static_cast<int>(vector_search.metric));
    }
    const auto& query_vector = vector_search.query_vector;
    const auto dimension = static_cast<size_t>(query_vector.dimension);
    const auto vector_count =
            query_vector.__isset.num_vectors ? static_cast<size_t>(query_vector.num_vectors) : 1;
    const auto num_elements = dimension * vector_count;
    const auto* encoded_values = query_vector.values.data();
    switch (query_vector.element_type) {
    case TVectorElementType::FLOAT16: {
        auto& values = vector_storage.emplace<DorisVector<uint16_t>>(num_elements);
        for (size_t i = 0; i < num_elements; ++i) {
            values[i] = LittleEndian::Load16(encoded_values + i * sizeof(uint16_t));
        }
        element_type = LANCE_DTYPE_FLOAT16;
        break;
    }
    case TVectorElementType::FLOAT32: {
        auto& values = vector_storage.emplace<DorisVector<float>>(num_elements);
        for (size_t i = 0; i < num_elements; ++i) {
            const auto bits = LittleEndian::Load32(encoded_values + i * sizeof(uint32_t));
            values[i] = std::bit_cast<float>(bits);
        }
        element_type = LANCE_DTYPE_FLOAT32;
        break;
    }
    case TVectorElementType::FLOAT64: {
        auto& values = vector_storage.emplace<DorisVector<double>>(num_elements);
        for (size_t i = 0; i < num_elements; ++i) {
            const auto bits = LittleEndian::Load64(encoded_values + i * sizeof(uint64_t));
            values[i] = std::bit_cast<double>(bits);
        }
        element_type = LANCE_DTYPE_FLOAT64;
        break;
    }
    case TVectorElementType::UINT8:
    case TVectorElementType::INT8:
        // Single-byte elements are already in native layout and the request outlives the scanner.
        vector_storage.emplace<std::string_view>(query_vector.values);
        element_type = query_vector.element_type == TVectorElementType::UINT8 ? LANCE_DTYPE_UINT8
                                                                              : LANCE_DTYPE_INT8;
        break;
    default:
        return Status::NotSupported("unsupported Lance query vector element type: {}",
                                    static_cast<int>(query_vector.element_type));
    }

    return Status::OK();
}

Status LanceSearchRequest::VectorQuery::configure(LanceScanner* scanner,
                                                  const TExternalSearchRequest& request,
                                                  bool use_index) {
    const auto& vector_search = request.search_query.vector_search;
    if (std::visit([](const auto& storage) { return storage.empty(); }, vector_storage)) {
        RETURN_IF_ERROR(decode(vector_search));
    }
    const auto& query_vector = vector_search.query_vector;
    const auto dimension = static_cast<size_t>(query_vector.dimension);
    const auto vector_count =
            query_vector.__isset.num_vectors ? static_cast<size_t>(query_vector.num_vectors) : 1;
    const auto candidate_k = static_cast<uint32_t>(vector_search.top_k + vector_search.offset);

    const void* vector_data = std::visit(
            [](const auto& storage) -> const void* { return storage.data(); }, vector_storage);
    const int nearest_status =
            query_vector.__isset.num_vectors
                    ? lance_scanner_nearest_multivector(scanner, vector_search.column.c_str(),
                                                        vector_data, dimension, vector_count,
                                                        element_type, candidate_k)
                    : lance_scanner_nearest(scanner, vector_search.column.c_str(), vector_data,
                                            dimension, element_type, candidate_k);
    if (nearest_status != 0) {
        return lance_error("set Lance nearest query");
    }

    if (lance_scanner_set_metric(scanner, metric) != 0) {
        return lance_error("set Lance vector metric");
    }
    if (vector_search.__isset.distance_lower_bound || vector_search.__isset.distance_upper_bound) {
        const auto lower_bound = static_cast<float>(vector_search.distance_lower_bound);
        const auto upper_bound = static_cast<float>(vector_search.distance_upper_bound);
        // nearest() clears the range; install bounds only after setting the query vector.
        if (lance_scanner_set_distance_range(
                    scanner, vector_search.__isset.distance_lower_bound ? &lower_bound : nullptr,
                    vector_search.__isset.distance_upper_bound ? &upper_bound : nullptr) != 0) {
            return lance_error("set Lance vector distance range");
        }
    }

    // Refine indexed and flat multi-vector candidates with the same scoring before truncation.
    if (query_vector.__isset.num_vectors && lance_scanner_set_refine_factor(scanner, 1) != 0) {
        return lance_error("enable Lance multi-vector refinement");
    }
    if (request.__isset.vector_search_options) {
        const auto& vector_options = request.vector_search_options;
        if (vector_options.__isset.approx_mode &&
            lance_scanner_set_approx_mode(scanner, approx_mode) != 0) {
            return lance_error("set Lance vector approx_mode");
        }
        if (vector_options.__isset.query_parallelism &&
            lance_scanner_set_query_parallelism(scanner, vector_options.query_parallelism) != 0) {
            return lance_error("set Lance vector query parallelism");
        }
        if (vector_options.__isset.nprobes &&
            lance_scanner_set_nprobes(scanner, static_cast<uint32_t>(vector_options.nprobes)) !=
                    0) {
            return lance_error("set Lance vector nprobes");
        }
        if (vector_options.__isset.refine_factor &&
            lance_scanner_set_refine_factor(
                    scanner, static_cast<uint32_t>(vector_options.refine_factor)) != 0) {
            return lance_error("set Lance vector refine factor");
        }
        if (vector_options.__isset.ef &&
            lance_scanner_set_ef(scanner, static_cast<uint32_t>(vector_options.ef)) != 0) {
            return lance_error("set Lance vector ef");
        }
    }
    // Keep splits without FE-selected segments flat. Otherwise Lance may pick the first
    // index in manifest order and execute a different plan from the one shown by EXPLAIN.
    if (lance_scanner_set_use_index(scanner, use_index) != 0) {
        return lance_error("set Lance vector use_index");
    }
    if (lance_scanner_set_offset(scanner, vector_search.offset) != 0) {
        return lance_error("set Lance vector offset");
    }
    if (lance_scanner_set_limit(scanner, vector_search.top_k) != 0) {
        return lance_error("set Lance vector result limit");
    }
    return Status::OK();
}

Status LanceSearchRequest::configure_vector_search(LanceScanner* scanner, const LanceSplit& split) {
    DORIS_CHECK(_search_kind == SearchKind::VECTOR);
    const auto& request = *_external_search_request;
    const bool prefilter = request.__isset.prefilter && request.prefilter;
    const auto segment_count = split.index_segment_count();
    // FE plans index segments only when use_index allows them. A split carrying both contradicts
    // itself, and the BE would have to override either FE's plan or the request.
    if (segment_count > 0 && request.__isset.vector_search_options &&
        request.vector_search_options.__isset.use_index &&
        !request.vector_search_options.use_index) {
        return Status::InvalidArgument(
                "Lance vector search split carries {} index segments although use_index is false",
                segment_count);
    }
    if (segment_count > 0 &&
        lance_scanner_set_index_segments(scanner, split.index_segment_uuids.data(),
                                         segment_count) != 0) {
        return lance_error("set Lance vector scanner index segments");
    }
    // This setting controls only the external-search TVF's search_filter. Doris WHERE conjuncts
    // remain scanner residuals and are not included in external_search_request.
    if (lance_scanner_set_prefilter(scanner, prefilter) != 0) {
        return lance_error("set Lance vector search prefilter");
    }
    return _vector_query->configure(scanner, request, segment_count > 0);
}

Status LanceSearchRequest::configure_full_text_search(LanceScanner* scanner,
                                                      const LanceSplit& split,
                                                      LanceFtsQueryContext* context) const {
    DORIS_CHECK(_search_kind == SearchKind::FULL_TEXT);
    DORIS_CHECK(context != nullptr);
    const auto segment_count = split.index_segment_count();
    if (segment_count == 0) {
        return Status::InvalidArgument(
                "Lance full-text search split requires at least one FTS index segment UUID");
    }
    const auto& request = *_external_search_request;
    const auto& full_text = request.search_query.full_text_search;
    const bool prefilter = request.__isset.prefilter && request.prefilter;
    if (lance_scanner_set_prefilter(scanner, prefilter) != 0) {
        return lance_error("set Lance full-text search prefilter");
    }
    if (lance_scanner_set_fts_query_context(scanner, context) != 0) {
        return lance_error("attach Lance FTS query context");
    }
    if (lance_scanner_set_fts_index_segments(scanner, split.index_segment_uuids.data(),
                                             segment_count) != 0) {
        return lance_error("set Lance FTS scanner index segments");
    }
    if (lance_scanner_set_limit(scanner, full_text.top_k) != 0) {
        return lance_error("set Lance FTS scanner candidate limit");
    }
    return Status::OK();
}

} // namespace doris::format::lance
