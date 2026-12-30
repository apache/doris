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

#include "storage/index/ann/ann_index_reader.h"

#include <algorithm>
#include <cstddef>
#include <memory>
#include <utility>

#include "common/cast_set.h"
#include "common/config.h"
#include "common/exception.h"
#include "common/metrics/doris_metrics.h"
#include "io/io_common.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "storage/index/ann/ann_index.h"
#include "storage/index/ann/ann_index_iterator.h"
#include "storage/index/ann/ann_index_result_cache/ann_index_result_cache.h"
#include "storage/index/ann/ann_index_result_cache/ann_index_result_cache_handle.h"
#include "storage/index/ann/ann_index_storage.h"
#include "storage/index/ann/ann_index_writer.h"
#include "storage/index/ann/ann_search_params.h"
#include "storage/index/ann/faiss_ann_index.h"
#include "storage/index/index_file_reader.h"
#include "util/once.h"

namespace doris::segment_v2 {
static void check_topn_result(const IndexSearchResult& result) {
    DCHECK(result.roaring != nullptr);
    DCHECK(result.row_ids != nullptr);
    DCHECK(result.distances != nullptr);
    DCHECK(result.row_ids->size() == result.roaring->cardinality())
            << "Row ids size: " << result.row_ids->size()
            << ", roaring size: " << result.roaring->cardinality();
}

AnnIndexReader::AnnIndexReader(const TabletIndex* index_meta,
                               std::shared_ptr<IndexFileReader> index_file_reader,
                               std::string rowset_id, uint32_t segment_id, size_t rows_of_segment)
        : _index_meta(*index_meta),
          _index_file_reader(std::move(index_file_reader)),
          _rowset_id(std::move(rowset_id)),
          _segment_id(segment_id),
          _rows_of_segment(rows_of_segment) {
    const auto index_properties = _index_meta.properties();
    auto it = index_properties.find("index_type");
    DCHECK(it != index_properties.end());
    _index_type = string_to_ann_index_type(it->second);
    it = index_properties.find("metric_type");
    DCHECK(it != index_properties.end());
    _metric_type = string_to_metric(it->second);
    it = index_properties.find(AnnIndexColumnWriter::DIM);
    DCHECK(it != index_properties.end());
    _dim = std::stoi(it->second);
}

Status AnnIndexReader::new_iterator(std::unique_ptr<IndexIterator>* iterator) {
    *iterator = AnnIndexIterator::create_unique(shared_from_this());
    return Status::OK();
}

Status AnnIndexReader::load_index(io::IOContext* io_ctx) {
    return _load_with_health_check([&]() {
        return _load_index_once.call([&]() {
            DorisMetrics::instance()->ann_index_load_cnt->increment(1);

            RETURN_IF_ERROR(
                    _index_file_reader->init(config::inverted_index_read_buffer_size, io_ctx));
            auto source = _index_file_reader->open_ann_source(&_index_meta, io_ctx);
            if (!source.has_value()) {
                // SNII reports an absent logical index separately from an absent container.
                // Normalize only this lookup failure; missing files inside an ANN index are errors.
                if (source.error().is<ErrorCode::INVERTED_INDEX_SNII_NOT_FOUND>()) {
                    return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                            "ANN index {} is missing: {}", _index_meta.index_id(),
                            source.error().to_string());
                }
                return source.error();
            }
            _vector_index = std::make_unique<FaissVectorIndex>();
            _vector_index->set_metric(_metric_type);
            _vector_index->set_type(_index_type);
            // Provide a cache key prefix so IVF_ON_DISK can cache ivfdata
            // blocks in StoragePageCache. Use cache_key (which includes
            // index_id) rather than file_path, because the idx file is a
            // compound file shared by multiple indexes.
            static_cast<FaissVectorIndex*>(_vector_index.get())
                    ->set_ivfdata_cache_key_prefix(
                            _index_file_reader->get_index_file_cache_key(&_index_meta));
            RETURN_IF_ERROR(_vector_index->load(source->get(), io_ctx));
            // Keep the source alive. For IVF_ON_DISK the CachedRandomAccessReader
            // reads ann.ivfdata through an input opened from it on every search.
            // For other types this is harmless (just holds a file handle).
            _source = std::move(*source);
            return Status::OK();
        });
    });
}

Status AnnIndexReader::healthy_status() const {
    auto status = IndexReader::healthy_status();
    // Small segments can legitimately have no ANN data. Keep their cached reader
    // healthy so every query can fall back without rebuilding the ColumnReader.
    if (status.is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>()) {
        return Status::OK();
    }
    return status;
}

Status AnnIndexReader::query(io::IOContext* io_ctx, AnnTopNParam* param, AnnIndexStats* stats) {
    // Index should be loaded before calling query
    DCHECK(_vector_index != nullptr);

    {
        DorisMetrics::instance()->ann_index_search_cnt->increment(1);
        SCOPED_TIMER(&(stats->search_costs_ns));
        DCHECK(_vector_index != nullptr);
        const float* query_vec = param->query_value;
        // A segment cannot return more than its candidate rows. Clamp before narrowing:
        // LIMIT 4294967297 over three candidates must search for three, not wrap to one.
        // SegmentIterator normally falls back when k covers all candidates; keep this
        // boundary safe for callers that query the reader directly as well.
        const int limit =
                cast_set<int>(std::min<uint64_t>(param->limit, param->roaring->cardinality()));
        IndexSearchResult index_search_result;

        {
            AnnIndexResultCache* topn_result_cache =
                    param->enable_result_cache ? ExecEnv::GetInstance()->ann_index_result_cache()
                                               : nullptr;
            AnnIndexResultCacheHandle cache_handle;
            bool cache_hit = false;

            if (topn_result_cache &&
                topn_result_cache->lookup(_rowset_id, _segment_id, get_index_id(), *param,
                                          &cache_handle)) {
                index_search_result = cache_handle.to_index_search_result();
                if (index_search_result.roaring != nullptr &&
                    index_search_result.distances != nullptr &&
                    index_search_result.row_ids != nullptr) {
                    cache_hit = true;
                    stats->topn_cache_hits.update(1);
                } else {
                    LOG(WARNING) << fmt::format(
                            "Ignore malformed AnnIndexResultCache entry, rowset_id={}, "
                            "segment_id={} "
                            "(roaring={}, distances={}, row_ids={})",
                            _rowset_id, _segment_id, index_search_result.roaring != nullptr,
                            index_search_result.distances != nullptr,
                            index_search_result.row_ids != nullptr);
                }
            }

            if (!cache_hit) {
                if (_index_type == AnnIndexType::HNSW) {
                    HNSWSearchParameters hnsw_search_params;
                    hnsw_search_params.roaring = param->roaring;
                    hnsw_search_params.rows_of_segment = param->rows_of_segment;
                    hnsw_search_params.io_ctx = io_ctx;
                    hnsw_search_params.ef_search = param->_user_params.hnsw_ef_search;
                    hnsw_search_params.check_relative_distance =
                            param->_user_params.hnsw_check_relative_distance;
                    hnsw_search_params.bounded_queue = param->_user_params.hnsw_bounded_queue;
                    RETURN_IF_ERROR(_vector_index->ann_topn_search(
                            query_vec, limit, hnsw_search_params, index_search_result));
                    // Accumulate detailed engine timings
                    stats->engine_search_ns.update(index_search_result.engine_search_ns);
                    stats->engine_convert_ns.update(index_search_result.engine_convert_ns);
                    stats->engine_prepare_ns.update(index_search_result.engine_prepare_ns);
                } else if (_index_type == AnnIndexType::IVF ||
                           _index_type == AnnIndexType::IVF_ON_DISK) {
                    IVFSearchParameters ivf_search_params;
                    ivf_search_params.roaring = param->roaring;
                    ivf_search_params.rows_of_segment = param->rows_of_segment;
                    ivf_search_params.io_ctx = io_ctx;
                    ivf_search_params.nprobe = param->_user_params.ivf_nprobe;
                    ivf_search_params.nprobe_ratio = param->_user_params.ivf_nprobe_ratio;
                    RETURN_IF_ERROR(_vector_index->ann_topn_search(
                            query_vec, limit, ivf_search_params, index_search_result));
                    // Accumulate detailed engine timings
                    stats->engine_search_ns.update(index_search_result.engine_search_ns);
                    stats->engine_convert_ns.update(index_search_result.engine_convert_ns);
                    stats->engine_prepare_ns.update(index_search_result.engine_prepare_ns);
                    if (_index_type == AnnIndexType::IVF_ON_DISK) {
                        stats->ivf_on_disk_cache_hit_cnt.update(
                                index_search_result.ivf_on_disk_cache_hit_cnt);
                        stats->ivf_on_disk_cache_miss_cnt.update(
                                index_search_result.ivf_on_disk_cache_miss_cnt);
                        DorisMetrics::instance()->ann_ivf_on_disk_cache_hit_cnt->increment(
                                index_search_result.ivf_on_disk_cache_hit_cnt);
                        DorisMetrics::instance()->ann_ivf_on_disk_cache_miss_cnt->increment(
                                index_search_result.ivf_on_disk_cache_miss_cnt);
                    }
                } else {
                    throw Exception(Status::NotSupported("Unsupported index type: {}",
                                                         ann_index_type_to_string(_index_type)));
                }

                if (topn_result_cache) {
                    check_topn_result(index_search_result);
                    cache_handle = index_search_result.to_cache_handle();
                    if (topn_result_cache->insert(_rowset_id, _segment_id, get_index_id(), *param,
                                                  &cache_handle)) {
                        index_search_result = cache_handle.to_index_search_result();
                    }
                }
            }
        }

        check_topn_result(index_search_result);

        {
            SCOPED_TIMER(&(stats->result_process_costs_ns));
            param->distance = index_search_result.distances;
            *param->roaring = *index_search_result.roaring;
            param->row_ids = index_search_result.row_ids;
        }
    }

    double search_costs_ms = static_cast<double>(stats->search_costs_ns.value()) / 1000.0;
    DorisMetrics::instance()->ann_index_search_costs_ms->increment(
            static_cast<int64_t>(search_costs_ms));
    if (_index_type == AnnIndexType::IVF_ON_DISK) {
        stats->ivf_on_disk_search_costs_ns.update(stats->search_costs_ns.value());
        stats->ivf_on_disk_search_cnt.update(1);
        DorisMetrics::instance()->ann_ivf_on_disk_search_costs_ms->increment(
                static_cast<int64_t>(search_costs_ms));
        DorisMetrics::instance()->ann_ivf_on_disk_search_cnt->increment(1);
    }
    return Status::OK();
}

Status AnnIndexReader::range_search(const AnnRangeSearchParams& params,
                                    const VectorSearchUserParams& custom_params,
                                    segment_v2::AnnRangeSearchResult* result,
                                    segment_v2::AnnIndexStats* stats, io::IOContext* io_ctx) {
    // Index should be loaded before calling range_search
    DCHECK(_vector_index != nullptr);

    DCHECK(stats != nullptr);
    {
        DorisMetrics::instance()->ann_index_search_cnt->increment(1);
        SCOPED_TIMER(&(stats->search_costs_ns));
        DCHECK(_vector_index != nullptr);

        {
            AnnIndexResultCache* result_cache =
                    params.enable_result_cache ? ExecEnv::GetInstance()->ann_index_result_cache()
                                               : nullptr;
            AnnIndexResultCacheHandle cache_handle;
            bool cache_hit = false;

            if (result_cache &&
                result_cache->lookup(_rowset_id, _segment_id, get_index_id(), params, custom_params,
                                     _dim, _rows_of_segment, &cache_handle)) {
                auto cached_result = AnnRangeSearchResult::from_cache_handle(cache_handle);
                if (cached_result.roaring != nullptr) {
                    *result = std::move(cached_result);
                    cache_hit = true;
                    stats->range_cache_hits.update(1);
                }
            }

            if (!cache_hit) {
                segment_v2::IndexSearchResult search_result;
                std::unique_ptr<segment_v2::IndexSearchParameters> search_param = nullptr;

                if (_index_type == AnnIndexType::HNSW) {
                    auto hnsw_param = std::make_unique<segment_v2::HNSWSearchParameters>();
                    hnsw_param->ef_search = custom_params.hnsw_ef_search;
                    hnsw_param->check_relative_distance =
                            custom_params.hnsw_check_relative_distance;
                    hnsw_param->bounded_queue = custom_params.hnsw_bounded_queue;
                    search_param = std::move(hnsw_param);
                } else if (_index_type == AnnIndexType::IVF ||
                           _index_type == AnnIndexType::IVF_ON_DISK) {
                    auto ivf_param = std::make_unique<segment_v2::IVFSearchParameters>();
                    ivf_param->nprobe = custom_params.ivf_nprobe;
                    ivf_param->nprobe_ratio = custom_params.ivf_nprobe_ratio;
                    search_param = std::move(ivf_param);
                } else {
                    throw Exception(Status::NotSupported("Unsupported index type: {}",
                                                         ann_index_type_to_string(_index_type)));
                }

                search_param->is_le_or_lt = params.is_le_or_lt;
                search_param->include_boundary = params.include_boundary;
                search_param->roaring = params.roaring;
                search_param->rows_of_segment = _rows_of_segment;
                search_param->io_ctx = io_ctx;
                DCHECK(search_param->roaring != nullptr);

                RETURN_IF_ERROR(_vector_index->range_search(params.query_value, params.radius,
                                                            *search_param, search_result));
                stats->engine_prepare_ns.update(search_result.engine_prepare_ns);
                stats->engine_search_ns.update(search_result.engine_search_ns);
                stats->engine_convert_ns.update(search_result.engine_convert_ns);
                if (_index_type == AnnIndexType::IVF_ON_DISK) {
                    stats->ivf_on_disk_cache_hit_cnt.update(
                            search_result.ivf_on_disk_cache_hit_cnt);
                    stats->ivf_on_disk_cache_miss_cnt.update(
                            search_result.ivf_on_disk_cache_miss_cnt);
                    DorisMetrics::instance()->ann_ivf_on_disk_cache_hit_cnt->increment(
                            search_result.ivf_on_disk_cache_hit_cnt);
                    DorisMetrics::instance()->ann_ivf_on_disk_cache_miss_cnt->increment(
                            search_result.ivf_on_disk_cache_miss_cnt);
                }

                DCHECK(search_result.roaring != nullptr);
                result->roaring = search_result.roaring;

#ifndef NDEBUG
                if (params.is_le_or_lt == false && _metric_type == AnnIndexMetric::L2) {
                    DCHECK(search_result.distances == nullptr);
                    DCHECK(search_result.row_ids == nullptr);
                }
                if (params.is_le_or_lt == true && _metric_type == AnnIndexMetric::IP) {
                    DCHECK(search_result.distances == nullptr);
                    DCHECK(search_result.row_ids == nullptr);
                }
#endif

                {
                    SCOPED_TIMER(&(stats->result_process_costs_ns));
                    if (search_result.row_ids != nullptr) {
                        DCHECK(search_result.row_ids->size() ==
                               search_result.roaring->cardinality())
                                << "Row ids size: " << search_result.row_ids->size()
                                << ", roaring size: " << search_result.roaring->cardinality();
                        result->row_ids = std::move(search_result.row_ids);
                    } else {
                        result->row_ids = nullptr;
                    }

                    if (search_result.distances != nullptr) {
                        result->distance = std::move(search_result.distances);
                    } else {
                        result->distance = nullptr;
                    }
                }

                if (result_cache) {
                    cache_handle = result->to_cache_handle();
                    if (result_cache->insert(_rowset_id, _segment_id, get_index_id(), params,
                                             custom_params, _dim, _rows_of_segment,
                                             &cache_handle)) {
                        *result = AnnRangeSearchResult::from_cache_handle(cache_handle);
                    }
                }
            }
        }
    }

    double search_costs_ms = static_cast<double>(stats->search_costs_ns.value()) / 1000.0;
    DorisMetrics::instance()->ann_index_search_costs_ms->increment(
            static_cast<int64_t>(search_costs_ms));
    if (_index_type == AnnIndexType::IVF_ON_DISK) {
        stats->ivf_on_disk_search_costs_ns.update(stats->search_costs_ns.value());
        stats->ivf_on_disk_search_cnt.update(1);
        DorisMetrics::instance()->ann_ivf_on_disk_search_costs_ms->increment(
                static_cast<int64_t>(search_costs_ms));
        DorisMetrics::instance()->ann_ivf_on_disk_search_cnt->increment(1);
    }

    return Status::OK();
}

std::unique_ptr<AnnRowScorer> AnnIndexReader::try_create_row_scorer(const float* query) const {
    // has_called() publishes failures too. Only a successful load installs _source.
    // Do not start or wait for a load just to score the filtered rows.
    if (_index_type != AnnIndexType::HNSW || !_load_index_once.has_called() || !_source ||
        _vector_index->get_num_rows_in_index() == 0) {
        // TODO: On a cache miss, consider reading selected codes without loading the graph.
        return nullptr;
    }
    return static_cast<const FaissVectorIndex&>(*_vector_index).create_hnsw_row_scorer(query);
}

size_t AnnIndexReader::get_dimension() const {
    return _dim;
}

Int64 AnnIndexReader::get_num_rows_in_index() const {
    return _vector_index->get_num_rows_in_index();
}

} // namespace doris::segment_v2
