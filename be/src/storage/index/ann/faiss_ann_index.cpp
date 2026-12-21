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

#include "storage/index/ann/faiss_ann_index.h"

#include <faiss/index_io.h>
#include <faiss/invlists/OnDiskInvertedLists.h>
#include <faiss/invlists/PreadInvertedLists.h>
#include <gen_cpp/segment_v2.pb.h>
#include <omp.h>
#include <pthread.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

#include "common/config.h"
#include "common/exception.h"
#include "common/logging.h"
#include "common/metrics/doris_metrics.h"
#include "common/status.h"
#include "core/custom_allocator.h"
#include "core/types.h"
#include "faiss/Index.h"
#include "faiss/IndexFlat.h"
#include "faiss/IndexHNSW.h"
#include "faiss/IndexIDMap.h"
#include "faiss/IndexIVF.h"
#include "faiss/IndexIVFFlat.h"
#include "faiss/IndexIVFPQ.h"
#include "faiss/IndexScalarQuantizer.h"
#include "faiss/MetricType.h"
#include "faiss/impl/AuxIndexStructures.h"
#include "faiss/impl/DistanceComputer.h"
#include "faiss/impl/FaissException.h"
#include "faiss/impl/IDSelector.h"
#include "faiss/impl/io.h"
#include "faiss/utils/Heap.h"
#include "io/io_common.h"
#include "storage/cache/page_cache.h"
#include "storage/index/ann/ann_index.h"
#include "storage/index/ann/ann_index_files.h"
#include "storage/index/ann/ann_index_storage.h"
#include "storage/index/ann/ann_search_params.h"
#include "storage/index/ann/ivf_row_id_map.h"
#include "util/bitmap.h"
#include "util/thread.h"
#include "util/time.h"

namespace doris::segment_v2 {

namespace {

std::mutex g_omp_thread_mutex;
std::condition_variable g_omp_thread_cv;
int g_index_threads_in_use = 0;

struct IvfOnDiskCacheStats {
    int64_t hit_cnt = 0;
    int64_t miss_cnt = 0;
};

thread_local IvfOnDiskCacheStats g_ivf_on_disk_cache_stats;

// Per-thread IOContext pointer, set by ScopedIoCtxBinding around FAISS
// search calls so that CachedRandomAccessReader::_read_input() can
// forward the caller's IOContext to the AnnIndexInput.  This is
// the same thread_local trick used for g_ivf_on_disk_cache_stats:
// borrow() is a FAISS callback with a fixed signature, so there is no
// way to pass per-query context through the call chain.
thread_local const io::IOContext* g_current_io_ctx = nullptr;

// RAII guard that binds g_current_io_ctx for the lifetime of a search.
class ScopedIoCtxBinding {
public:
    explicit ScopedIoCtxBinding(const io::IOContext* ctx) { g_current_io_ctx = ctx; }
    ~ScopedIoCtxBinding() { g_current_io_ctx = nullptr; }
    ScopedIoCtxBinding(const ScopedIoCtxBinding&) = delete;
    ScopedIoCtxBinding& operator=(const ScopedIoCtxBinding&) = delete;
};

// Guard that keeps the total OpenMP thread reservations for concurrent index builds
// within omp_threads_limit. Each call reserves a fixed amount independent of other builds.
class ScopedOmpThreadBudget {
public:
    ScopedOmpThreadBudget() {
        std::unique_lock<std::mutex> lock(g_omp_thread_mutex);
        const int omp_threads_limit = get_omp_threads_limit();
        const int threads_per_task = config::ann_index_build_threads_per_task == -1
                                             ? (get_build_num_cores() < 32 ? 1 : 4)
                                             : config::ann_index_build_threads_per_task;
        // Cap a reservation by the total budget so it can always fit once other calls finish.
        _reserved_threads = std::min(threads_per_task, omp_threads_limit);
        // Wait for the whole reservation instead of shrinking it to the remaining budget.
        // For example, with a limit of 10 and 4 threads per call, a third call waits even
        // though 2 slots remain. Subtraction avoids overflow for large configured limits.
        g_omp_thread_cv.wait(lock, [&] {
            return g_index_threads_in_use <= omp_threads_limit - _reserved_threads;
        });
        g_index_threads_in_use += _reserved_threads;
        DorisMetrics::instance()->ann_index_build_index_threads->increment(_reserved_threads);
        omp_set_num_threads(_reserved_threads);
        VLOG_DEBUG << fmt::format(
                "ScopedOmpThreadBudget reserve threads reserved={}, in_use={}, limit={}",
                _reserved_threads, g_index_threads_in_use, get_omp_threads_limit());
    }

    ~ScopedOmpThreadBudget() {
        std::lock_guard<std::mutex> lock(g_omp_thread_mutex);
        g_index_threads_in_use -= _reserved_threads;
        DorisMetrics::instance()->ann_index_build_index_threads->increment(-_reserved_threads);
        if (g_index_threads_in_use < 0) {
            g_index_threads_in_use = 0;
        }
        // Wake waiting index builders so they can compete for the released OpenMP budget.
        g_omp_thread_cv.notify_all();
        VLOG_DEBUG << fmt::format(
                "ScopedOmpThreadBudget release threads reserved={}, remaining_in_use={}, limit={}",
                _reserved_threads, g_index_threads_in_use, get_omp_threads_limit());
    }

    static int get_omp_threads_limit() {
        if (config::omp_threads_limit > 0) {
            return config::omp_threads_limit;
        }
        const int core_cap = get_build_num_cores();
        // Use at most 80% of the available CPU cores.
        return std::max(1, core_cap * 4 / 5);
    }

private:
    static int get_build_num_cores() {
        // CpuInfo is initialized before any index build. Snapshot it on first use so
        // both auto defaults remain consistent even if CPU detection later becomes dynamic.
        // For example, a change from 32 cores to 1 must not reduce a later call's reservation.
        static const int num_cores = [] {
            const int cores = CpuInfo::num_cores();
            // An invalid CPU count must not abort an index build or produce a zero budget.
            if (cores <= 0) {
                LOG(WARNING) << "Invalid CPU core count " << cores
                             << "; using 16 cores for ANN index build thread budgets";
                return 16;
            }
            return cores;
        }();
        return num_cores;
    }

    int _reserved_threads = 1;
};

// Temporarily rename the current thread so FAISS build phases are easier to spot in debuggers.
class ScopedThreadName {
public:
    explicit ScopedThreadName(const std::string& new_name) {
        // POSIX limits thread names to 15 visible chars plus the null terminator.
        char current_name[16] = {0};
        int ret = pthread_getname_np(pthread_self(), current_name, sizeof(current_name));
        if (ret == 0) {
            _has_previous_name = true;
            _previous_name = current_name;
        }
        Thread::set_self_name(new_name);
    }

    ~ScopedThreadName() {
        if (_has_previous_name) {
            Thread::set_self_name(_previous_name);
        }
    }

private:
    bool _has_previous_name = false;
    std::string _previous_name;
};

class IDSelectorRoaring : public faiss::IDSelector {
public:
    explicit IDSelectorRoaring(const roaring::Roaring* roaring) : _roaring(roaring) {
        DCHECK(_roaring != nullptr);
    }

    bool is_member(faiss::idx_t id) const final {
        if (id < 0) {
            return false;
        }
        return _roaring->contains(cast_set<UInt32>(id));
    }

private:
    const roaring::Roaring* _roaring;
};

// TODO(dynamic nprobe): SPANN-style query-aware dynamic nprobe pruning.
// After coarse quantization, if the distance from the query vector to subsequent
// centroids is much larger than the distance to the closest centroid, those
// far-away clusters are unlikely to contain true nearest neighbors and can be
// skipped. This adaptively determines the actual nprobe per query based on a
// distance ratio threshold, avoiding unnecessary inverted list scans.
// Reference: Chen et al., "SPANN: Highly-efficient Billion-scale Approximate
// Nearest Neighbor Search", NeurIPS 2021.

} // namespace
std::unique_ptr<faiss::IDSelector> FaissVectorIndex::roaring_to_faiss_selector(
        const roaring::Roaring& roaring) {
    // Wrap the roaring bitmap directly to avoid copying ids into an intermediate buffer.
    return std::unique_ptr<faiss::IDSelector>(new IDSelectorRoaring(&roaring));
}

void FaissVectorIndex::update_roaring(const faiss::idx_t* labels, const size_t n,
                                      roaring::Roaring& roaring) {
    // make sure roaring is empty before adding new elements
    DCHECK(roaring.cardinality() == 0);
    for (size_t i = 0; i < n; ++i) {
        if (labels[i] >= 0) {
            roaring.add(cast_set<UInt32>(labels[i]));
        }
    }
}

FaissVectorIndex::FaissVectorIndex() : VectorIndex(), _index(nullptr) {}

FaissVectorIndex::~FaissVectorIndex() {
    if (_index != nullptr) {
        DorisMetrics::instance()->ann_index_in_memory_rows_cnt->increment(-_index->ntotal);
    }
}

namespace {

// Closes one file of the index, naming in the error which part of the index it holds:
// "Failed to close IVF data output: Failed to close ann.ivfdata: <cause>".
Status close_output(AnnIndexOutput* output, std::string_view description) {
    Status status = output->close();
    if (!status.ok()) {
        status.prepend(fmt::format("Failed to close {}: ", description));
    }
    return status;
}

} // namespace

// faiss serializes an index through this callback, whose return value can only count items. A
// failed append is therefore thrown, and the RETURN_IF_CATCH_EXCEPTION around faiss::write_index
// turns it back into a Status.
struct FaissIndexWriter : faiss::IOWriter {
public:
    explicit FaissIndexWriter(AnnIndexOutput* output) : _output(output) {}

    size_t operator()(const void* ptr, size_t size, size_t nitems) override {
        Status status = _output->append(ptr, size * nitems);
        if (!status.ok()) {
            throw doris::Exception(doris::ErrorCode::IO_ERROR, "Failed to write vector index: {}",
                                   status.msg());
        }
        return nitems;
    };

    AnnIndexOutput* _output = nullptr;
};

namespace {

// Writes ann.faiss: the whole index, or for IVF_ON_DISK only its metadata.
Status write_index_file(const faiss::Index* index, AnnIndexSink* sink) {
    auto output = DORIS_TRY(sink->create_output(faiss_index_fila_name));
    FaissIndexWriter writer(output.get());
    RETURN_IF_CATCH_EXCEPTION(faiss::write_index(index, &writer));
    return close_output(output.get(), "vector index output");
}

} // namespace

// faiss deserializes an index by reading it front to back through this callback, in many reads of
// a few bytes: the input coalesces them, this reader only keeps the position. Like the writer, it
// can only count items, so a failed read is thrown, and the RETURN_IF_CATCH_EXCEPTION around
// faiss::read_index turns it back into a Status: e.g. an index file cut short then fails the load,
// and the reader falls back to brute force instead of failing the query.
struct FaissIndexReader : faiss::IOReader {
public:
    FaissIndexReader(AnnIndexInput* input, const io::IOContext* io_ctx)
            : _input(input), _io_ctx(io_ctx) {}

    size_t operator()(void* ptr, size_t size, size_t nitems) override {
        const size_t bytes = size * nitems;
        // faiss reads an empty vector as zero items. Skipped, as it always was, so that it does
        // not even move the input's cursor.
        if (bytes > 0) {
            Status status = _input->read_at(_offset, ptr, bytes, _io_ctx);
            if (!status.ok()) {
                throw doris::Exception(doris::ErrorCode::IO_ERROR,
                                       "Failed to read vector index: {}", status.msg());
            }
            _offset += bytes;
        }
        return nitems;
    };

    AnnIndexInput* _input = nullptr;
    const io::IOContext* _io_ctx = nullptr;
    uint64_t _offset = 0;
};

/**
 * RandomAccessReader backed by an AnnIndexInput with per-range caching.
 *
 * Cache granularity matches the IVF access pattern exactly: one entry per
 * list's codes region and one per list's ids region, keyed by
 * (file_prefix, file_size, byte_offset).  Every repeated borrow() on the
 * same list can reuse a pinned data page without copying. IVF lists share
 * the data-page capacity, memory accounting and LRU-K policy with column data.
 *
 * Thread-safety: cache lookups / inserts use the page cache's internal shard locks.
 * Disk reads are serialised by _io_mutex because
 * the input is stateful (a cursor and a read buffer).
 *
 * Stampede protection: when multiple threads concurrently miss the cache
 * for the same key, borrow() acquires _io_mutex and re-checks the cache
 * (double-check pattern).  The first thread reads from disk and inserts
 * into the cache; subsequent threads find the entry on re-check and skip
 * the redundant disk I/O.
 */
struct CachedRandomAccessReader : faiss::RandomAccessReader {
    CachedRandomAccessReader(std::unique_ptr<AnnIndexInput> input, std::string cache_key_prefix,
                             size_t file_size)
            : _input(std::move(input)),
              _cache_key_prefix(std::move(cache_key_prefix) + "/ann.ivfdata"),
              _file_size(file_size) {}

    // ---- faiss::RandomAccessReader interface ----

    void read_at(size_t offset, void* ptr, size_t nbytes) const override {
        if (nbytes == 0) {
            return;
        }
        auto ref = borrow(offset, nbytes);
        DCHECK(ref != nullptr);
        ::memcpy(ptr, ref->data(), nbytes);
    }

    std::unique_ptr<faiss::ReadRef> borrow(size_t offset, size_t nbytes) const override {
        if (nbytes == 0) {
            return nullptr;
        }

        auto* cache = StoragePageCache::instance();
        if (!cache || config::disable_storage_page_cache) {
            // Read it ourselves. NOT RandomAccessReader::borrow(): faiss documents
            // its default as "allocates a buffer and calls read_at()", and read_at()
            // below is implemented by calling borrow() -- so delegating to the base
            // is unbounded mutual recursion, never a fallback. No cache means no
            // cache accounting either, hence a plain owning buffer rather than a
            // DataPage; it lives only until the caller drops the ref.
            std::vector<uint8_t> bytes(nbytes);
            {
                std::lock_guard<std::mutex> lock(_io_mutex);
                _read_input(offset, reinterpret_cast<char*>(bytes.data()), nbytes);
            }
            return std::make_unique<OwnedReadRef>(std::move(bytes));
        }

        // The ivfdata suffix keeps list offsets separate from other page-cache users.
        StoragePageCache::CacheKey key(_cache_key_prefix, _file_size, static_cast<int64_t>(offset));

        // Fast path: cache hit — zero-copy, without taking the I/O lock.
        PageCacheHandle handle;
        if (cache->lookup(key, &handle, segment_v2::DATA_PAGE)) {
            ++g_ivf_on_disk_cache_stats.hit_cnt;
            return _make_pinned_ref(std::move(handle), nbytes);
        }

        // Slow path: cache miss — acquire I/O lock, then double-check cache.
        //
        // Multiple threads may concurrently miss the fast-path lookup for the
        // same key.  Since _io_mutex already serialises all reads of the
        // input for this reader (the input is stateful), we simply re-check the cache
        // after acquiring the lock.  If a preceding thread loaded this key
        // while we were waiting, we get a cache hit and skip the redundant
        // disk I/O entirely (stampede protection).
        std::lock_guard<std::mutex> lock(_io_mutex);

        // Double-check: a preceding thread may have loaded this key while
        // we waited on _io_mutex.
        if (cache->lookup(key, &handle, segment_v2::DATA_PAGE)) {
            ++g_ivf_on_disk_cache_stats.hit_cnt;
            return _make_pinned_ref(std::move(handle), nbytes);
        }

        // Still a miss — we are the first thread to reach here; read from disk.
        auto page = _fetch_from_disk_locked(offset, nbytes);
        cache->insert(key, page.get(), &handle, segment_v2::DATA_PAGE);
        page.release(); // ownership transferred to cache
        return _make_pinned_ref(std::move(handle), nbytes);
    }

private:
    // ---- ReadRef that pins a cache entry ----

    // Owns the bytes it serves. Used when the page cache is unavailable or disabled.
    struct OwnedReadRef : faiss::ReadRef {
        explicit OwnedReadRef(std::vector<uint8_t> bytes) : _bytes(std::move(bytes)) {
            data_ = _bytes.data();
            size_ = _bytes.size();
        }

    private:
        std::vector<uint8_t> _bytes;
    };

    struct PinnedReadRef : faiss::ReadRef {
        explicit PinnedReadRef(PageCacheHandle handle, const uint8_t* ptr, size_t len)
                : _handle(std::move(handle)) {
            data_ = ptr;
            size_ = len;
        }

    private:
        PageCacheHandle _handle;
    };

    static std::unique_ptr<faiss::ReadRef> _make_pinned_ref(PageCacheHandle handle, size_t nbytes) {
        Slice data = handle.data();
        return std::make_unique<PinnedReadRef>(std::move(handle),
                                               reinterpret_cast<const uint8_t*>(data.data), nbytes);
    }

    // ---- Disk I/O + metrics ----

    /// Read a region from the input, wrapped in a DataPage, and record fetch metrics.
    /// Caller must already hold _io_mutex.
    std::unique_ptr<DataPage> _fetch_from_disk_locked(size_t offset, size_t nbytes) const {
        auto page = std::make_unique<DataPage>(nbytes, true, segment_v2::DATA_PAGE);

        const int64_t start_ns = MonotonicNanos();
        _read_input(offset, page->data(), nbytes);
        const int64_t cost_ns = MonotonicNanos() - start_ns;

        ++g_ivf_on_disk_cache_stats.miss_cnt;
        DorisMetrics::instance()->ann_ivf_on_disk_fetch_page_cnt->increment(1);
        DorisMetrics::instance()->ann_ivf_on_disk_fetch_page_costs_ms->increment(
                static_cast<int64_t>(static_cast<double>(cost_ns) / 1000.0));

        return page;
    }

    /// Low-level read of the input.  Must be called under _io_mutex.
    void _read_input(size_t offset, char* buf, size_t nbytes) const {
        // The caller's IOContext, so that file-cache statistics are attributed
        // to the current query rather than to the one that loaded the index.
        Status status = _input->read_at(offset, buf, nbytes, g_current_io_ctx);
        if (!status.ok()) {
            throw doris::Exception(doris::ErrorCode::IO_ERROR,
                                   "CachedRandomAccessReader: read failed at offset {}: {}", offset,
                                   status.msg());
        }
    }

    // ---- Members ----

    mutable std::mutex _io_mutex;
    // Every read moves the input's cursor and may refill its buffer, which is
    // why each one holds _io_mutex. The input also reads through the
    // AnnIndexSource it was opened from, so that source must outlive this
    // reader (AnnIndexReader declares _source before _vector_index).
    std::unique_ptr<AnnIndexInput> _input;
    std::string _cache_key_prefix;
    size_t _file_size;
};

doris::Status FaissVectorIndex::train(Int64 n, const float* vec) {
    DCHECK(vec != nullptr);
    DCHECK(_index != nullptr);

    ScopedThreadName scoped_name("faiss_train_idx");
    // Reserve OpenMP threads globally so concurrent builds stay under omp_threads_limit.
    ScopedOmpThreadBudget thread_budget;

    try {
        _index->train(n, vec);
    } catch (faiss::FaissException& e) {
        return doris::Status::RuntimeError("exception occurred during training: {}", e.what());
    }

    return doris::Status::OK();
}

/** Add n vectors of dimension d to the index.
*
* Vectors are implicitly assigned labels ntotal .. ntotal + n - 1
* This function slices the input vectors in chunks smaller than
* blocksize_add and calls add_core.
* @param n      number of vectors
* @param x      input matrix, size n * d
*/
doris::Status FaissVectorIndex::add(Int64 n, const float* vec) {
    DCHECK(vec != nullptr);
    DCHECK(_index != nullptr);

    _reset_row_metadata();
    ScopedThreadName scoped_name("faiss_build_idx");
    // Apply the same thread budget when adding vectors to limit concurrency.
    ScopedOmpThreadBudget thread_budget;

    try {
        DorisMetrics::instance()->ann_index_construction->increment(1);
        _index->add(n, vec);
        DorisMetrics::instance()->ann_index_in_memory_rows_cnt->increment(n);
        DorisMetrics::instance()->ann_index_construction->increment(-1);
    } catch (faiss::FaissException& e) {
        return doris::Status::RuntimeError("exception occurred during adding: {}", e.what());
    }

    return doris::Status::OK();
}

doris::Status FaissVectorIndex::add_with_ids(Int64 n, const float* vec, const Int64* rowids) {
    // The writer buffers a whole segment. Wrapping a populated HNSW would lose the
    // external labels of its existing nodes, so sparse builds must start empty.
    DORIS_CHECK(_index->ntotal == 0);
    _reset_row_metadata();
    // Direct builders may lack the writer's trailing-empty count. Physical IDs
    // can still exceed ntotal, e.g. labels [0, 2] for two indexed rows.
    if (_segment_rows == 0 && n > 0 && _index_type != AnnIndexType::HNSW) {
        _segment_rows = cast_set<size_t>(*std::max_element(rowids, rowids + n)) + 1;
    }
    ScopedThreadName scoped_name("faiss_build_idx");
    ScopedOmpThreadBudget thread_budget;
    try {
        // IVF stores external labels natively. HNSW needs an IDMap because its graph
        // nodes remain dense: nodes [0, 1] can represent segment rows [0, 2].
        if (_index_type == AnnIndexType::HNSW) {
            auto mapped = std::make_unique<faiss::IndexIDMap>(_index.get());
            mapped->own_fields = true;
            (void)_index.release();
            _index = std::move(mapped);
        }
        // All-empty segments need metadata but no FAISS add/train call (IVF is untrained).
        if (n != 0) {
            _index->add_with_ids(n, vec, rowids);
            DorisMetrics::instance()->ann_index_in_memory_rows_cnt->increment(n);
        }
    } catch (const faiss::FaissException& e) {
        return Status::RuntimeError("exception occurred during adding ANN rowids: {}", e.what());
    }
    return Status::OK();
}

Int64 FaissVectorIndex::get_num_rows_in_index() const {
    return _index->ntotal;
}

Int64 FaissVectorIndex::get_min_train_rows() const {
    // For IVF indexes, the minimum number of training points should be at least
    // equal to the number of clusters (nlist). FAISS requires this for k-means clustering.
    Int64 ivf_min = 0;
    if (_params.index_type == FaissBuildParameter::IndexType::IVF ||
        _params.index_type == FaissBuildParameter::IndexType::IVF_ON_DISK) {
        ivf_min = _params.ivf_nlist;
    }

    // Calculate minimum training rows required by the quantizer
    Int64 quantizer_min = 0;
    if (_params.quantizer == FaissBuildParameter::Quantizer::PQ) {
        // For PQ, FAISS uses ksub = 2^pq_nbits and recommends ksub * 100 training vectors.
        // This threshold depends on pq_nbits only (independent of pq_m).
        // See code from contrib/faiss/faiss/impl/ProductQuantizer.cpp::65
        quantizer_min = (1LL << _params.pq_nbits) * 100;
    } else if (_params.quantizer == FaissBuildParameter::Quantizer::SQ4 ||
               _params.quantizer == FaissBuildParameter::Quantizer::SQ8) {
        // For SQ, minimal training requirement as scalar quantization is simpler
        quantizer_min = 1;
    }
    // For FLAT, no minimum training data required

    // Return the maximum of IVF and quantizer requirements
    return std::max(ivf_min, quantizer_min);
}

void FaissVectorIndex::build(const FaissBuildParameter& params) {
    _reset_row_metadata();
    _segment_rows = 0;
    _params = params;
    _dimension = params.dim;
    switch (params.metric_type) {
    case FaissBuildParameter::MetricType::L2:
        _metric = AnnIndexMetric::L2;
        break;
    case FaissBuildParameter::MetricType::IP:
        _metric = AnnIndexMetric::IP;
        break;
    default:
        throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT, "Unsupported metric type: {}",
                               static_cast<int>(params.metric_type));
        break;
    }

    if (params.index_type == FaissBuildParameter::IndexType::HNSW) {
        set_type(AnnIndexType::HNSW);
        std::unique_ptr<faiss::IndexHNSW> hnsw_index;
        if (params.quantizer == FaissBuildParameter::Quantizer::SQ4) {
            if (params.metric_type == FaissBuildParameter::MetricType::L2) {
                hnsw_index = std::make_unique<faiss::IndexHNSWSQ>(
                        params.dim, faiss::ScalarQuantizer::QT_4bit, params.max_degree,
                        faiss::METRIC_L2);
            } else {
                hnsw_index = std::make_unique<faiss::IndexHNSWSQ>(
                        params.dim, faiss::ScalarQuantizer::QT_4bit, params.max_degree,
                        faiss::METRIC_INNER_PRODUCT);
            }
        }
        if (params.quantizer == FaissBuildParameter::Quantizer::SQ8) {
            if (params.metric_type == FaissBuildParameter::MetricType::L2) {
                hnsw_index = std::make_unique<faiss::IndexHNSWSQ>(
                        params.dim, faiss::ScalarQuantizer::QT_8bit, params.max_degree,
                        faiss::METRIC_L2);
            } else {
                hnsw_index = std::make_unique<faiss::IndexHNSWSQ>(
                        params.dim, faiss::ScalarQuantizer::QT_8bit, params.max_degree,
                        faiss::METRIC_INNER_PRODUCT);
            }
        }
        if (params.quantizer == FaissBuildParameter::Quantizer::PQ) {
            if (params.metric_type == FaissBuildParameter::MetricType::L2) {
                hnsw_index = std::make_unique<faiss::IndexHNSWPQ>(
                        params.dim, params.pq_m, params.max_degree, params.pq_nbits,
                        faiss::METRIC_L2);
            } else {
                hnsw_index = std::make_unique<faiss::IndexHNSWPQ>(
                        params.dim, params.pq_m, params.max_degree, params.pq_nbits,
                        faiss::METRIC_INNER_PRODUCT);
            }
        }
        if (params.quantizer == FaissBuildParameter::Quantizer::FLAT) {
            if (params.metric_type == FaissBuildParameter::MetricType::L2) {
                hnsw_index = std::make_unique<faiss::IndexHNSWFlat>(params.dim, params.max_degree,
                                                                    faiss::METRIC_L2);
            } else {
                hnsw_index = std::make_unique<faiss::IndexHNSWFlat>(params.dim, params.max_degree,
                                                                    faiss::METRIC_INNER_PRODUCT);
            }
        }
        hnsw_index->hnsw.efConstruction = params.ef_construction;

        _index = std::move(hnsw_index);
    } else if (params.index_type == FaissBuildParameter::IndexType::IVF ||
               params.index_type == FaissBuildParameter::IndexType::IVF_ON_DISK) {
        if (params.index_type == FaissBuildParameter::IndexType::IVF) {
            set_type(AnnIndexType::IVF);
        } else {
            set_type(AnnIndexType::IVF_ON_DISK);
        }
        std::unique_ptr<faiss::Index> ivf_index;
        if (params.metric_type == FaissBuildParameter::MetricType::L2) {
            _quantizer = std::make_unique<faiss::IndexFlat>(params.dim, faiss::METRIC_L2);
        } else {
            _quantizer =
                    std::make_unique<faiss::IndexFlat>(params.dim, faiss::METRIC_INNER_PRODUCT);
        }

        if (params.quantizer == FaissBuildParameter::Quantizer::FLAT) {
            if (params.metric_type == FaissBuildParameter::MetricType::L2) {
                ivf_index = std::make_unique<faiss::IndexIVFFlat>(
                        _quantizer.get(), params.dim, params.ivf_nlist, faiss::METRIC_L2);
            } else {
                ivf_index = std::make_unique<faiss::IndexIVFFlat>(_quantizer.get(), params.dim,
                                                                  params.ivf_nlist,
                                                                  faiss::METRIC_INNER_PRODUCT);
            }
        } else if (params.quantizer == FaissBuildParameter::Quantizer::SQ4) {
            if (params.metric_type == FaissBuildParameter::MetricType::L2) {
                ivf_index = std::make_unique<faiss::IndexIVFScalarQuantizer>(
                        _quantizer.get(), params.dim, params.ivf_nlist,
                        faiss::ScalarQuantizer::QT_4bit, faiss::METRIC_L2);
            } else {
                ivf_index = std::make_unique<faiss::IndexIVFScalarQuantizer>(
                        _quantizer.get(), params.dim, params.ivf_nlist,
                        faiss::ScalarQuantizer::QT_4bit, faiss::METRIC_INNER_PRODUCT);
            }
        } else if (params.quantizer == FaissBuildParameter::Quantizer::SQ8) {
            if (params.metric_type == FaissBuildParameter::MetricType::L2) {
                ivf_index = std::make_unique<faiss::IndexIVFScalarQuantizer>(
                        _quantizer.get(), params.dim, params.ivf_nlist,
                        faiss::ScalarQuantizer::QT_8bit, faiss::METRIC_L2);
            } else {
                ivf_index = std::make_unique<faiss::IndexIVFScalarQuantizer>(
                        _quantizer.get(), params.dim, params.ivf_nlist,
                        faiss::ScalarQuantizer::QT_8bit, faiss::METRIC_INNER_PRODUCT);
            }
        } else if (params.quantizer == FaissBuildParameter::Quantizer::PQ) {
            if (params.metric_type == FaissBuildParameter::MetricType::L2) {
                ivf_index = std::make_unique<faiss::IndexIVFPQ>(_quantizer.get(), params.dim,
                                                                params.ivf_nlist, params.pq_m,
                                                                params.pq_nbits, faiss::METRIC_L2);
            } else {
                ivf_index = std::make_unique<faiss::IndexIVFPQ>(
                        _quantizer.get(), params.dim, params.ivf_nlist, params.pq_m,
                        params.pq_nbits, faiss::METRIC_INNER_PRODUCT);
            }
        } else {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT,
                                   "Unsupported quantizer for IVF: {}",
                                   static_cast<int>(params.quantizer));
        }

        _index = std::move(ivf_index);
    } else {
        throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT, "Unsupported index type: {}",
                               static_cast<int>(params.index_type));
    }
}

int64_t FaissVectorIndex::ivf_nlist() const {
    const auto* ivf = dynamic_cast<const faiss::IndexIVF*>(_index.get());
    return ivf != nullptr ? static_cast<int64_t>(ivf->nlist) : 0;
}

int FaissVectorIndex::effective_ivf_nprobe(const IVFSearchParameters& params) const {
    // Use the loaded index's real nlist: _params.ivf_nlist is unreliable for loaded indexes
    // (load() leaves it at the default, see AnnIndexReader::load_index), and segments built
    // with ivf_cluster_rows each have their own nlist.
    const int64_t nlist = ivf_nlist();
    int64_t nprobe = params.nprobe;
    // A positive nprobe explicitly overrides the ratio retained in the session, e.g. 3 over 0.05.
    if (params.nprobe == -1 && nlist > 0) {
        nprobe = static_cast<int64_t>(std::ceil(params.nprobe_ratio * static_cast<double>(nlist)));
    }
    // FAISS asserts nprobe > 0; it caps the upper bound at nlist itself, but clamp anyway when known.
    nprobe = std::max<int64_t>(nprobe, 1);
    if (nlist > 0) {
        nprobe = std::min(nprobe, nlist);
    }
    return static_cast<int>(nprobe);
}

void FaissVectorIndex::rebuild_ivf_with_nlist(int nlist) {
    DCHECK(_params.index_type == FaissBuildParameter::IndexType::IVF ||
           _params.index_type == FaissBuildParameter::IndexType::IVF_ON_DISK);
    DCHECK(_index == nullptr || _index->ntotal == 0)
            << "nlist can only be changed before vectors are added";
    FaissBuildParameter params = _params;
    params.ivf_nlist = nlist;
    // The IVF index holds a raw pointer to the coarse quantizer: drop it first.
    _index.reset();
    _quantizer.reset();
    build(params);
}

bool FaissVectorIndex::can_search_by_list(size_t candidates) const {
    // Legacy in-memory lists can supply the map on demand. Disk TopN must respect nprobe.
    return _index_type == AnnIndexType::IVF && candidates > 0 &&
           candidates * 4 < cast_set<size_t>(ivf_nlist()) * 5 && _index->ntotal > 0;
}

Status FaissVectorIndex::_search_by_list(const float* query, int k,
                                         const IndexSearchParameters& params, float* distances,
                                         faiss::idx_t* labels) {
    const auto* ivf = static_cast<const faiss::IndexIVF*>(_index.get());
    RETURN_IF_ERROR(_init_row_metadata(params.rows_of_segment, params.io_ctx));
    DCHECK(_ivf_map != nullptr);
    // Faiss checks every posting in the selected lists. Build a dense filter in the
    // same pass to avoid a Roaring lookup per posting. Labels are physical row IDs.
    // After eight empty arrays, the first indexed vector needs bit 8 even if ntotal is 1.
    DorisVector<uint8_t> bitmap(BitmapSize(params.rows_of_segment), 0);
    roaring::Roaring selected;
    for (uint32_t row : *params.roaring) {
        uint32_t entry = _ivf_map->entry(row);
        if (entry != 0) {
            selected.add(entry - 1);
            BitmapSet(bitmap.data(), row);
        }
    }
    if (selected.isEmpty()) {
        // ann_topn_search initialized all labels to -1.
        return Status::OK();
    }

    if (selected.maximum() >= ivf->nlist) {
        return Status::Corruption("Invalid list ID {} in ann.ivfmap", selected.maximum());
    }

    // Visit each represented list once, even when the query's normal nprobe is smaller.
    std::vector<faiss::idx_t> lists;
    lists.reserve(selected.cardinality());
    for (uint32_t list : selected) {
        lists.push_back(list);
    }

    // IVF load skips PQ precomputed tables. Only residual SQ/IP needs
    // the caller to supply q dot centroid for each selected list.
    const bool ip = ivf->metric_type == faiss::METRIC_INNER_PRODUCT;
    std::vector<float> coarse(lists.size(), 0.0f);
    if (ip && ivf->by_residual &&
        dynamic_cast<const faiss::IndexIVFScalarQuantizer*>(ivf) != nullptr) {
        std::unique_ptr<faiss::DistanceComputer> dc(ivf->quantizer->get_distance_computer());
        dc->set_query(query);
        for (size_t i = 0; i < lists.size(); ++i) {
            coarse[i] = (*dc)(lists[i]);
        }
    }

    faiss::IDSelectorBitmap selector(bitmap.size(), bitmap.data());
    faiss::SearchParametersIVF search;
    search.nprobe = lists.size();
    search.sel = &selector;
    faiss::IndexIVFStats stats {};
    ivf->search_preassigned(1, query, k, lists.data(), coarse.data(), distances, labels, false,
                            &search, &stats);
    return Status::OK();
}

template <typename ScanList>
static void scan_filtered_ivf_on_disk(const faiss::IndexIVF& ivf, const float* query,
                                      const faiss::SearchParametersIVF& params,
                                      ScanList scan_list) {
    DorisVector<faiss::idx_t> lists(params.nprobe);
    DorisVector<float> coarse(params.nprobe);
    ivf.quantizer->search(1, query, cast_set<faiss::idx_t>(params.nprobe), coarse.data(),
                          lists.data());

    // Both iterate_codes() and iterate_codes_range() check the base selector.
    // The pinned IVFPQScanner initializes only its own shadowing sel.
    std::unique_ptr<faiss::InvertedListScanner> scanner(
            ivf.get_InvertedListScanner(false, params.sel, &params));
    scanner->sel = params.sel;
    scanner->set_query(query);
    for (size_t i = 0; i < lists.size(); ++i) {
        // Faiss pads missing neighbors with -1.
        if (lists[i] < 0 || ivf.invlists->is_empty(lists[i], nullptr)) {
            continue;
        }
        scanner->set_list(lists[i], coarse[i]);
        std::unique_ptr<faiss::InvertedListsIterator> it(
                ivf.invlists->get_iterator(lists[i], nullptr));
        size_t scanned = 0;
        scan_list(*scanner, it.get(), scanned);
    }
}

static void search_filtered_ivf_on_disk(const faiss::IndexIVF& ivf, const float* query, int k,
                                        const faiss::SearchParametersIVF& params, float* distances,
                                        faiss::idx_t* labels) {
    auto scan = [&]<typename Heap>() {
        faiss::heap_heapify<Heap>(k, distances, labels);
        scan_filtered_ivf_on_disk(ivf, query, params,
                                  [&](auto& scanner, auto* it, size_t& scanned) {
                                      scanner.iterate_codes(it, distances, labels, k, scanned);
                                  });
        faiss::heap_reorder<Heap>(k, distances, labels);
    };
    if (ivf.metric_type == faiss::METRIC_INNER_PRODUCT) {
        scan.operator()<faiss::CMin<float, faiss::idx_t>>();
    } else {
        scan.operator()<faiss::CMax<float, faiss::idx_t>>();
    }
}

// TODO: Support batch search
doris::Status FaissVectorIndex::ann_topn_search(const float* query_vec, int k,
                                                const segment_v2::IndexSearchParameters& params,
                                                segment_v2::IndexSearchResult& result) {
    // All-empty segments have no FAISS training data. They still represent a complete
    // empty result, rather than a missing index that should evaluate distance on [].
    if (_index->ntotal == 0) {
        result.roaring = std::make_shared<roaring::Roaring>();
        result.row_ids = std::make_shared<std::vector<uint64_t>>();
        result.distances = std::shared_ptr<float[]>(new float[0]);
        return Status::OK();
    }
    // Filtered disk IVF bypasses Faiss's k > 0 check. Its scanner reads the heap root
    // on the first matching row, so reject an empty heap before allocating the buffers.
    if (k <= 0) {
        return Status::InvalidArgument("ANN TopN requires a positive k, got {}", k);
    }
    const int64_t cache_hit_cnt_before = g_ivf_on_disk_cache_stats.hit_cnt;
    const int64_t cache_miss_cnt_before = g_ivf_on_disk_cache_stats.miss_cnt;
    std::unique_ptr<float[]> distances_ptr;
    std::unique_ptr<std::vector<faiss::idx_t>> labels_ptr;
    {
        SCOPED_RAW_TIMER(&result.engine_prepare_ns);
        distances_ptr = std::make_unique<float[]>(k);
        // Initialize labels with -1
        // Even if there are N vectors in the index, limit N search in faiss could return less than N(eg, HNSW)
        // so we need to initialize labels with -1 to tell the end of the result ids.
        labels_ptr = std::make_unique<std::vector<faiss::idx_t>>(k, -1);
    }
    float* distances = distances_ptr.get();
    faiss::idx_t* labels = (*labels_ptr).data();
    DCHECK(params.roaring != nullptr)
            << "Roaring should not be null for topN search, please set roaring in params";

    // IDSelectorBitmap borrows the bytes until the synchronous search returns.
    namespace cr = roaring::api;
    std::unique_ptr<cr::bitset_t, decltype(&cr::bitset_free)> filter_bitmap(nullptr,
                                                                            cr::bitset_free);
    std::unique_ptr<faiss::SearchParameters> search_param;
    std::unique_ptr<faiss::IDSelector> id_sel = nullptr;
    const faiss::IndexIVF* disk_ivf = nullptr;
    const size_t candidates = params.roaring->cardinality();
    const bool filtered = candidates != params.rows_of_segment;
    const bool by_list = filtered && can_search_by_list(candidates);
    if (filtered && !by_list) {
        SCOPED_RAW_TIMER(&result.engine_prepare_ns);
        // Faiss interprets the native bitset words as low-bit-first bytes.
        if (_index_type == AnnIndexType::IVF && candidates != 0 &&
            std::endian::native == std::endian::little) {
            const size_t last = params.roaring->maximum();
            // CRoaring 2.1.2 sizes the conversion for ceil(last / 64) words.
            // Reserve the final word up front and restore its bit for IDs 0, 64, ...
            filter_bitmap.reset(cr::bitset_create_with_capacity(last + 1));
            if (!filter_bitmap ||
                !cr::roaring_bitmap_to_bitset(&params.roaring->roaring, filter_bitmap.get())) {
                return Status::MemoryAllocFailed("Failed to allocate IVF filter for row {}", last);
            }
            cr::bitset_set(filter_bitmap.get(), last);
            id_sel = std::make_unique<faiss::IDSelectorBitmap>(
                    cr::bitset_size_in_bytes(filter_bitmap.get()),
                    reinterpret_cast<const uint8_t*>(filter_bitmap->array));
        } else {
            id_sel = roaring_to_faiss_selector(*params.roaring);
        }
    }

    if (_index_type == AnnIndexType::HNSW) {
        const HNSWSearchParameters* hnsw_params =
                dynamic_cast<const HNSWSearchParameters*>(&params);
        if (hnsw_params == nullptr) {
            return doris::Status::InvalidArgument(
                    "HNSW search parameters should not be null for HNSW index");
        }
        faiss::SearchParametersHNSW* param = new faiss::SearchParametersHNSW();
        // efSearch must be >= k to guarantee k results are returned
        param->efSearch = std::max(hnsw_params->ef_search, k);
        param->check_relative_distance = hnsw_params->check_relative_distance;
        param->bounded_queue = hnsw_params->bounded_queue;
        param->sel = id_sel.get();
        search_param.reset(param);
    } else if (_index_type == AnnIndexType::IVF || _index_type == AnnIndexType::IVF_ON_DISK) {
        const IVFSearchParameters* ivf_params = dynamic_cast<const IVFSearchParameters*>(&params);
        if (ivf_params == nullptr) {
            return doris::Status::InvalidArgument(
                    "IVF search parameters should not be null for IVF index");
        }
        if (!by_list) {
            faiss::SearchParametersIVF* param = new faiss::SearchParametersIVF();
            param->nprobe = effective_ivf_nprobe(*ivf_params);
            param->sel = id_sel.get();
            search_param.reset(param);
            if (filtered && _index_type == AnnIndexType::IVF_ON_DISK) {
                disk_ivf = static_cast<const faiss::IndexIVF*>(_index.get());
            }
        }
    } else {
        return doris::Status::InvalidArgument("Unsupported index type for search");
    }

    {
        SCOPED_RAW_TIMER(&result.engine_search_ns);
        ScopedIoCtxBinding io_ctx_binding(params.io_ctx);
        try {
            if (by_list) {
                RETURN_IF_ERROR(_search_by_list(query_vec, k, params, distances, labels));
            } else if (disk_ivf && disk_ivf->invlists->use_iterator) {
                search_filtered_ivf_on_disk(
                        *disk_ivf, query_vec, k,
                        static_cast<const faiss::SearchParametersIVF&>(*search_param), distances,
                        labels);
            } else {
                _index->search(1, query_vec, k, distances, labels, search_param.get());
            }
        } catch (faiss::FaissException& e) {
            return doris::Status::RuntimeError("exception occurred during ann topn search: {}",
                                               e.what());
        }
    }
    {
        SCOPED_RAW_TIMER(&result.engine_convert_ns);
        result.roaring = std::make_shared<roaring::Roaring>();
        update_roaring(labels, k, *result.roaring);
        size_t roaring_cardinality = result.roaring->cardinality();
        result.distances = std::shared_ptr<float[]>(new float[roaring_cardinality]);
        result.row_ids = std::make_shared<std::vector<uint64_t>>();
        result.row_ids->resize(roaring_cardinality);

        if (_metric == AnnIndexMetric::L2) {
            // For l2_distance, we need to convert the distance to the actual distance.
            // The distance returned by Faiss is actually the squared distance.
            // So we need to take the square root of the squared distance.
            for (size_t i = 0; i < roaring_cardinality; ++i) {
                (*result.row_ids)[i] = labels[i];
                result.distances[i] = std::sqrt(distances[i]);
            }
        } else if (_metric == AnnIndexMetric::IP) {
            // For inner product, we can use the distance directly.
            for (size_t i = 0; i < roaring_cardinality; ++i) {
                (*result.row_ids)[i] = labels[i];
                result.distances[i] = distances[i];
            }
        } else {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT,
                                   "Unsupported metric type: {}", static_cast<int>(_metric));
        }

        DCHECK(result.row_ids->size() == result.roaring->cardinality())
                << "Row ids size: " << result.row_ids->size()
                << ", roaring size: " << result.roaring->cardinality();
    }
    if (_index_type == AnnIndexType::IVF_ON_DISK) {
        result.ivf_on_disk_cache_hit_cnt = g_ivf_on_disk_cache_stats.hit_cnt - cache_hit_cnt_before;
        result.ivf_on_disk_cache_miss_cnt =
                g_ivf_on_disk_cache_stats.miss_cnt - cache_miss_cnt_before;
    }
    // distance/row_ids conversion above already timed via SCOPED_RAW_TIMER
    return doris::Status::OK();
}

void FaissVectorIndex::_reset_row_metadata() {
    _indexed_rows.reset();
    _ivf_map.reset();
    _ivf_map_input.reset();
}

Status FaissVectorIndex::_init_row_metadata(size_t rows_of_segment, const io::IOContext* io_ctx) {
    std::lock_guard lock(_row_metadata_mutex);
    if (_ivf_map || _indexed_rows) {
        return Status::OK();
    }

    std::unique_ptr<IvfRowIdMap> map;
    std::unique_ptr<roaring::Roaring> rows;
    try {
        RETURN_IF_CATCH_EXCEPTION({
            if (const auto* ivf = dynamic_cast<const faiss::IndexIVF*>(_index.get())) {
                map = std::make_unique<IvfRowIdMap>();
                if (_ivf_map_input) {
                    RETURN_IF_ERROR(
                            map->load(*_ivf_map_input, rows_of_segment, ivf->nlist, io_ctx));
                } else {
                    RETURN_IF_ERROR(map->build(*ivf, rows_of_segment));
                }
            }

            if (cast_set<size_t>(_index->ntotal) != rows_of_segment) {
                rows = std::make_unique<roaring::Roaring>();
                if (map) {
                    // Both persisted and rebuilt maps use zero for unindexed rows.
                    for (size_t row = 0; row < rows_of_segment; ++row) {
                        const auto id = cast_set<uint32_t>(row);
                        if (map->entry(id) != 0) {
                            rows->add(id);
                        }
                    }
                } else if (const auto* mapped =
                                   dynamic_cast<const faiss::IndexIDMap*>(_index.get())) {
                    for (auto id : mapped->id_map) {
                        rows->add(cast_set<uint32_t>(id));
                    }
                } else {
                    // Original HNSW files have implicit, contiguous labels.
                    DORIS_CHECK(dynamic_cast<const faiss::IndexHNSW*>(_index.get()) != nullptr);
                    rows->addRange(0, cast_set<uint64_t>(_index->ntotal));
                }
                rows->runOptimize();
            }
        });
    } catch (const faiss::FaissException& e) {
        return Status::RuntimeError("Failed to initialize ANN row metadata: {}", e.what());
    }
    _indexed_rows = std::move(rows);
    // Only in-memory IVF uses the map to select lists for TopN. Disk IVF respects nprobe
    // and only needs the indexed-row bitmap for subsequent range complements.
    if (_index_type == AnnIndexType::IVF) {
        _ivf_map = std::move(map);
    }
    _ivf_map_input.reset();
    return Status::OK();
}

// Doris accepts an L2 distance (squared below for FAISS) or an inner-product threshold.
// FAISS uses strict bounds; translate SQL inclusiveness before searching.
doris::Status FaissVectorIndex::range_search(const float* query_vec, const float& radius,
                                             const segment_v2::IndexSearchParameters& params,
                                             segment_v2::IndexSearchResult& result) {
    const bool needs_complement = (_metric == AnnIndexMetric::L2 && !params.is_le_or_lt) ||
                                  (_metric == AnnIndexMetric::IP && params.is_le_or_lt);
    // All-empty segments have no FAISS training data. They still represent a complete
    // empty result, rather than a missing index that should evaluate distance on [].
    if (_index->ntotal == 0) {
        result.roaring = std::make_shared<roaring::Roaring>();
        // Complement results never carry distances, even when the result is empty.
        // AnnIndexReader and the expression evaluator rely on this contract.
        result.row_ids = needs_complement ? nullptr : std::make_shared<std::vector<uint64_t>>();
        result.distances = needs_complement ? nullptr : std::shared_ptr<float[]>(new float[0]);
        return Status::OK();
    }
    const int64_t cache_hit_cnt_before = g_ivf_on_disk_cache_stats.hit_cnt;
    const int64_t cache_miss_cnt_before = g_ivf_on_disk_cache_stats.miss_cnt;
    DCHECK(_index != nullptr);
    DCHECK(query_vec != nullptr);
    DCHECK(params.roaring != nullptr)
            << "Roaring should not be null for range search, please set roaring in params";
    std::unique_ptr<faiss::SearchParameters> search_param;
    const HNSWSearchParameters* hnsw_params = dynamic_cast<const HNSWSearchParameters*>(&params);
    const IVFSearchParameters* ivf_params = dynamic_cast<const IVFSearchParameters*>(&params);
    if (hnsw_params != nullptr) {
        faiss::SearchParametersHNSW* param = new faiss::SearchParametersHNSW();
        {
            // Engine prepare: set search parameters and bind selector
            SCOPED_RAW_TIMER(&result.engine_prepare_ns);
            param->efSearch = hnsw_params->ef_search;
            param->check_relative_distance = hnsw_params->check_relative_distance;
            param->bounded_queue = hnsw_params->bounded_queue;
        }
        search_param.reset(param);
    } else if (ivf_params != nullptr) {
        faiss::SearchParametersIVF* param = new faiss::SearchParametersIVF();
        {
            // Engine prepare: set search parameters and bind selector
            SCOPED_RAW_TIMER(&result.engine_prepare_ns);
            param->nprobe = effective_ivf_nprobe(*ivf_params);
        }
        search_param.reset(param);
    } else {
        return doris::Status::InvalidArgument("Unsupported index type for range search");
    }
    std::unique_ptr<faiss::IDSelector> sel;
    {
        // Engine prepare: convert roaring bitmap to FAISS selector
        SCOPED_RAW_TIMER(&result.engine_prepare_ns);
        if (params.roaring->cardinality() != params.rows_of_segment) {
            sel = roaring_to_faiss_selector(*params.roaring);
            search_param->sel = sel.get();
        } else {
            search_param->sel = nullptr;
        }
    }

    // The pinned FAISS IDMap::range_search slices SearchParametersHNSW to its base
    // type. Translate the selector here and call the child with the original params,
    // preserving efSearch/bounded_queue even when filtering out segment rowids.
    auto* mapped = dynamic_cast<faiss::IndexIDMap*>(_index.get());
    faiss::Index* search_index = mapped != nullptr ? mapped->index : _index.get();
    std::unique_ptr<faiss::IDSelectorTranslated> translated_selector;
    if (mapped != nullptr && search_param->sel != nullptr) {
        translated_selector =
                std::make_unique<faiss::IDSelectorTranslated>(mapped->id_map, search_param->sel);
        search_param->sel = translated_selector.get();
    }
    // Empty arrays must not reappear when an L2 > radius / IP < radius predicate
    // complements the hits. E.g. [] is absent from both sides of a distance comparison.
    roaring::Roaring sparse_candidates;
    const roaring::Roaring* range_domain = params.roaring;
    // Dense files already cover every data row. Avoid collecting all IVF list IDs
    // (and reading every on-disk list) just to reconstruct the same candidate domain.
    if (needs_complement && cast_set<size_t>(_index->ntotal) != params.rows_of_segment) {
        SCOPED_RAW_TIMER(&result.engine_prepare_ns);
        ScopedIoCtxBinding io_ctx_binding(params.io_ctx);
        RETURN_IF_ERROR(_init_row_metadata(params.rows_of_segment, params.io_ctx));
        DCHECK(_indexed_rows != nullptr);
        sparse_candidates = *params.roaring & *_indexed_rows;
        range_domain = &sparse_candidates;
    }

    faiss::RangeSearchResult native_search_result(1, true);
    {
        // Engine search: FAISS range_search
        SCOPED_RAW_TIMER(&result.engine_search_ns);
        ScopedIoCtxBinding io_ctx_binding(params.io_ctx);
        try {
            // FAISS uses strict comparisons: squared L2 < radius and IP > radius.
            // Include equality by moving the bound one float toward the outside.
            // Complementing flips inclusiveness: L2 > 3 must exclude L2 <= 3.
            const bool include_boundary = params.include_boundary != needs_complement;
            float search_radius = radius;
            if (_metric == AnnIndexMetric::L2) {
                search_radius = radius > 0 ? radius * radius : 0.0F;
                // Negative L2 bounds have no matching distances, including at zero.
                if (include_boundary && radius >= 0) {
                    search_radius =
                            std::nextafter(search_radius, std::numeric_limits<float>::infinity());
                }
            } else if (_metric == AnnIndexMetric::IP && include_boundary) {
                search_radius = std::nextafter(radius, -std::numeric_limits<float>::infinity());
            }
            const auto* disk_ivf = _index_type == AnnIndexType::IVF_ON_DISK && ivf_params && sel
                                           ? static_cast<const faiss::IndexIVF*>(search_index)
                                           : nullptr;
            if (disk_ivf && disk_ivf->invlists->use_iterator) {
                faiss::RangeSearchPartialResult partial(&native_search_result);
                auto& hits = partial.new_result(0);
                scan_filtered_ivf_on_disk(
                        *disk_ivf, query_vec,
                        static_cast<const faiss::SearchParametersIVF&>(*search_param),
                        [&](auto& scanner, auto* it, size_t& scanned) {
                            scanner.iterate_codes_range(it, search_radius, hits, scanned);
                        });
                partial.finalize();
            } else {
                search_index->range_search(1, query_vec, search_radius, &native_search_result,
                                           search_param.get());
            }
        } catch (faiss::FaissException& e) {
            return doris::Status::RuntimeError("exception occurred during ann range search: {}",
                                               e.what());
        }
    }

    // Downstream bitmaps, distances and result-cache entries all use segment rowids.
    if (mapped != nullptr) {
        for (size_t i = 0; i < native_search_result.lims[1]; ++i) {
            auto& label = native_search_result.labels[i];
            label = mapped->id_map[label];
        }
    }
    size_t begin = native_search_result.lims[0];
    size_t end = native_search_result.lims[1];
    auto row_ids = std::make_shared<std::vector<uint64_t>>();
    row_ids->resize(end - begin);
    if (params.is_le_or_lt) {
        if (_metric == AnnIndexMetric::L2) {
            std::shared_ptr<float[]> distances_ptr;
            float* distances = nullptr;
            auto roaring = std::make_shared<roaring::Roaring>();
            {
                // Engine convert: build roaring, row_ids, distances from FAISS result
                SCOPED_RAW_TIMER(&result.engine_convert_ns);
                distances_ptr = std::shared_ptr<float[]>(new float[end - begin]);
                distances = distances_ptr.get();
                // The distance returned by Faiss is actually the squared distance.
                // So we need to take the square root of the squared distance.
                for (size_t i = begin; i < end; ++i) {
                    (*row_ids)[i] = native_search_result.labels[i];
                    roaring->add(cast_set<UInt32>(native_search_result.labels[i]));
                    distances[i - begin] = sqrt(native_search_result.distances[i]);
                }
            }
            result.distances = distances_ptr;
            result.row_ids = row_ids;
            result.roaring = roaring;

            DCHECK(result.row_ids->size() == result.roaring->cardinality())
                    << "row_ids size: " << result.row_ids->size()
                    << ", roaring size: " << result.roaring->cardinality();
        } else if (_metric == AnnIndexMetric::IP) {
            // For IP, we can not use the distance directly.
            // The adjusted search bound preserves the requested boundary semantics.
            // so we need to do a convertion.
            const roaring::Roaring& origin_row_ids = *range_domain;
            std::shared_ptr<roaring::Roaring> roaring = std::make_shared<roaring::Roaring>();
            {
                // Engine convert: compute roaring difference
                SCOPED_RAW_TIMER(&result.engine_convert_ns);
                for (size_t i = begin; i < end; ++i) {
                    roaring->add(cast_set<UInt32>(native_search_result.labels[i]));
                }
                result.roaring = std::make_shared<roaring::Roaring>();
                // remove all rows that should not be included.
                *(result.roaring) = origin_row_ids - *roaring;
                // Just update the roaring. distance can not be used.
                result.distances = nullptr;
                result.row_ids = nullptr;
            }
        } else {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT,
                                   "Unsupported metric type: {}", static_cast<int>(_metric));
        }
    } else {
        if (_metric == AnnIndexMetric::L2) {
            // Faiss can only return labels in the range of radius.
            // If the precidate is not less than, we need to to a convertion.
            const roaring::Roaring& origin_row_ids = *range_domain;
            std::shared_ptr<roaring::Roaring> roaring = std::make_shared<roaring::Roaring>();
            {
                // Engine convert: compute roaring difference
                SCOPED_RAW_TIMER(&result.engine_convert_ns);
                for (size_t i = begin; i < end; ++i) {
                    roaring->add(cast_set<UInt32>(native_search_result.labels[i]));
                }
                result.roaring = std::make_shared<roaring::Roaring>();
                *(result.roaring) = origin_row_ids - *roaring;
                result.distances = nullptr;
                result.row_ids = nullptr;
            }
        } else if (_metric == AnnIndexMetric::IP) {
            // For inner product, we can use the distance directly.
            // The adjusted search bound preserves the requested boundary semantics.
            // when query condition is not le_or_lt, we can use the roaring and distance directly.
            std::shared_ptr<float[]> distances_ptr(new float[end - begin]);
            float* distances = distances_ptr.get();
            auto roaring = std::make_shared<roaring::Roaring>();
            // The distance returned by Faiss is actually the squared distance.
            // So we need to take the square root of the squared distance.
            for (size_t i = begin; i < end; ++i) {
                (*row_ids)[i] = native_search_result.labels[i];
                roaring->add(cast_set<UInt32>(native_search_result.labels[i]));
                distances[i - begin] = native_search_result.distances[i];
            }
            result.distances = distances_ptr;
            result.row_ids = row_ids;
            result.roaring = roaring;

            DCHECK(result.row_ids->size() == result.roaring->cardinality())
                    << "row_ids size: " << result.row_ids->size()
                    << ", roaring size: " << result.roaring->cardinality();

        } else {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT,
                                   "Unsupported metric type: {}", static_cast<int>(_metric));
        }
    }

    if (_index_type == AnnIndexType::IVF_ON_DISK) {
        result.ivf_on_disk_cache_hit_cnt = g_ivf_on_disk_cache_stats.hit_cnt - cache_hit_cnt_before;
        result.ivf_on_disk_cache_miss_cnt =
                g_ivf_on_disk_cache_stats.miss_cnt - cache_miss_cnt_before;
    }

    return Status::OK();
}

doris::Status FaissVectorIndex::save(AnnIndexSink* sink) {
    auto start_time = std::chrono::high_resolution_clock::now();

    // Every IVF scanner can use the same row-to-list map. Build it before the
    // on-disk writer replaces the in-memory lists with metadata-only lists.
    const auto* index = dynamic_cast<const faiss::IndexIVF*>(_index.get());
    if (index != nullptr && index->ntotal > 0) {
        const size_t rows = _segment_rows == 0 ? cast_set<size_t>(index->ntotal) : _segment_rows;
        RETURN_IF_CATCH_EXCEPTION({ RETURN_IF_ERROR(IvfRowIdMap::write(sink, *index, rows)); });
    }

    if (_index_type == AnnIndexType::IVF_ON_DISK) {
        // IVF_ON_DISK: write ivf data to a separate file, then write index metadata.
        //
        // Why do we replace invlists here in save() instead of at build() time?
        // During build/train/add, IndexIVF needs a writable ArrayInvertedLists to
        // receive vectors via add_entries(). PreadInvertedLists inherits from
        // ReadOnlyInvertedLists and does not support writes. The original
        // OnDiskInvertedLists does support writes but requires mmap on a real file,
        // which is unavailable at build time (the sink is only passed to save()).
        // So the standard faiss pattern is: build in-memory with ArrayInvertedLists,
        // then convert to on-disk format at serialization time. The replace_invlists
        // call in Step 2 is purely a serialization format switch (to emit "ilod"
        // fourcc instead of "ilar"), not a runtime data structure change.
        //
        // Step 1: The in-memory index has ArrayInvertedLists. Write them to ann.ivfdata
        //         by converting to OnDiskInvertedLists format:
        //         For each list: [codes: capacity*code_size][ids: capacity*sizeof(idx_t)]
        auto* ivf = dynamic_cast<faiss::IndexIVF*>(_index.get());
        DCHECK(ivf != nullptr);
        auto* ails = dynamic_cast<faiss::ArrayInvertedLists*>(ivf->invlists);
        DCHECK(ails != nullptr);

        const size_t nlist = ails->nlist;
        const size_t code_size = ails->code_size;

        // Build OnDiskOneList metadata and write data to ann.ivfdata
        std::vector<faiss::OnDiskOneList> lists(nlist);
        auto ivfdata_output = DORIS_TRY(sink->create_output(faiss_ivfdata_file_name));
        size_t offset = 0;
        for (size_t i = 0; i < nlist; i++) {
            size_t list_size = ails->list_size(i);
            lists[i].size = list_size;
            lists[i].capacity = list_size;
            lists[i].offset = offset;

            if (list_size > 0) {
                // Write codes
                const uint8_t* codes = ails->get_codes(i);
                size_t codes_bytes = list_size * code_size;
                RETURN_IF_ERROR(ivfdata_output->append(codes, codes_bytes));

                // Write ids
                const faiss::idx_t* ids = ails->get_ids(i);
                size_t ids_bytes = list_size * sizeof(faiss::idx_t);
                RETURN_IF_ERROR(ivfdata_output->append(ids, ids_bytes));
            }

            offset += list_size * (code_size + sizeof(faiss::idx_t));
        }
        size_t totsize = offset;
        RETURN_IF_ERROR(close_output(ivfdata_output.get(), "IVF data output"));

        // Step 2: Replace ArrayInvertedLists with OnDiskInvertedLists so that
        //         write_index serializes in "ilod" format (metadata only).
        auto* od = new faiss::OnDiskInvertedLists();
        od->nlist = nlist;
        od->code_size = code_size;
        od->lists = std::move(lists);
        od->totsize = totsize;
        od->ptr = nullptr;
        od->read_only = true;
        // filename is not used during load (we use separate ivfdata file),
        // but write it for format completeness.
        od->filename = faiss_ivfdata_file_name;
        ivf->replace_invlists(od, true);
    }
    // HNSW / IVF: write the full index to ann.faiss. IVF_ON_DISK, Step 3: write
    // the index metadata to ann.faiss (includes "ilod" fourcc).
    // Native FAISS serialization includes the IVF labels / HNSW IDMap.
    RETURN_IF_ERROR(write_index_file(_index.get(), sink));

    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);
    LOG_INFO(fmt::format("Faiss index saved to {}, {}, rows {}, cost {} ms", sink->debug_string(),
                         faiss_index_fila_name, _index->ntotal, duration.count()));

    return doris::Status::OK();
}

doris::Status FaissVectorIndex::load(AnnIndexSource* source, const io::IOContext* io_ctx) {
    auto start_time = std::chrono::high_resolution_clock::now();
    auto idx_input = DORIS_TRY(source->open_input(faiss_index_fila_name));
    FaissIndexReader reader(idx_input.get(), io_ctx);
    std::unique_ptr<faiss::Index> idx;

    _reset_row_metadata();
    _segment_rows = 0;

    if (_index_type == AnnIndexType::IVF_ON_DISK) {
        // IVF_ON_DISK load:
        // 1. Read index metadata from ann.faiss with IO_FLAG_SKIP_IVF_DATA.
        //    This reads "ilod" metadata (lists[], slots[], etc.) without mmap.
        // 2. Replace the OnDiskInvertedLists with PreadInvertedLists.
        // 3. Open ann.ivfdata as an AnnIndexInput and bind it as RandomAccessReader.
        //
        // IO_FLAG_SKIP_IVF_DATA: read only index metadata (quantizer, PQ codebook,
        //   inverted-list slot table) without loading the bulk inverted-list data.
        //
        // IO_FLAG_SKIP_PRECOMPUTE_TABLE: skip rebuilding the IVFPQ precomputed
        //   distance table.  The table is NOT serialized on disk; FAISS recomputes
        //   it from quantizer centroids and PQ codebook on every read_index() call
        //   (see index_read.cpp read_ivfpq(), IndexIVFPQ.cpp precompute_table()).
        //
        //   Per-segment table memory:
        //     logical_elems = nlist * pq.M * pq.ksub         (floats)
        //     logical_bytes = logical_elems * sizeof(float)   (bytes)
        //     actual_bytes  = next_power_of_2(logical_elems) * sizeof(float)
        //                     (AlignedTable rounds up to next power of two)
        //
        //   Concrete example  (nlist=1024, pq_m=384, pq_nbits=8, ksub=2^8=256):
        //     logical_elems = 1024 * 384 * 256 = 100,663,296
        //     logical_bytes = 100,663,296 * 4  = 402,653,184  (384 MiB)
        //     next_pow2     = 2^27             = 134,217,728
        //     actual_bytes  = 134,217,728 * 4  = 536,870,912  (512 MiB per segment)
        //
        //   With 146 segments loaded simultaneously:
        //     total = 146 * 512 MiB = 74,752 MiB  (~73 GiB untracked RSS)
        //
        //   FAISS has a per-table guard (precomputed_table_max_bytes = 2 GiB) but
        //   it checks only the single-table logical size (384 MiB << 2 GiB), so it
        //   cannot prevent the multi-segment accumulation.
        //
        //   For IVF_ON_DISK the search bottleneck is disk/network I/O, not per-list
        //   CPU distance computation.  Skipping the table makes search fall back to
        //   on-the-fly compute_residual() + compute_distance_table() per (query,
        //   inverted-list) pair, which is functionally identical and correct.
        constexpr int kIVFOnDiskReadFlags =
                faiss::IO_FLAG_SKIP_IVF_DATA | faiss::IO_FLAG_SKIP_PRECOMPUTE_TABLE;
        RETURN_IF_CATCH_EXCEPTION(idx.reset(faiss::read_index(&reader, kIVFOnDiskReadFlags)));

        // Replace OnDiskInvertedLists (metadata-only) with PreadInvertedLists
        faiss::PreadInvertedLists* pread = faiss::replace_with_pread_invlists(idx.get());

        // Open ann.ivfdata and bind the cached random access reader. It keeps the
        // input for every search to come, each read charged to that search's context.
        auto ivfdata_input = DORIS_TRY(source->open_input(faiss_ivfdata_file_name));
        const size_t ivfdata_size = static_cast<size_t>(ivfdata_input->length());
        pread->set_reader(std::make_unique<CachedRandomAccessReader>(
                std::move(ivfdata_input), _ivfdata_cache_key_prefix, ivfdata_size));
    } else {
        // HNSW / IVF: load the full index from ann.faiss
        // IO_FLAG_SKIP_PRECOMPUTE_TABLE: skip rebuilding IVFPQ precomputed
        // distance tables for in-memory IVF.  Same rationale as IVF_ON_DISK –
        // each segment's table can be hundreds of MiBs (see calculation above),
        // and the per-list on-the-fly compute_residual() + compute_distance_table()
        // is negligible compared to overall search cost.
        // The flag is a no-op for HNSW (no IVF code path is reached).
        const int read_flags =
                (_index_type == AnnIndexType::IVF) ? faiss::IO_FLAG_SKIP_PRECOMPUTE_TABLE : 0;
        RETURN_IF_CATCH_EXCEPTION(idx.reset(faiss::read_index(&reader, read_flags)));
    }

    if (dynamic_cast<const faiss::IndexIVF*>(idx.get()) != nullptr) {
        const bool has_map = DORIS_TRY(source->has_file(ivf_map_file_name));
        if (has_map) {
            _ivf_map_input = DORIS_TRY(source->open_input(ivf_map_file_name));
        }
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);
    VLOG_DEBUG << fmt::format("Load {} index from {} costs {} ms, rows {}",
                              ann_index_type_to_string(_index_type), source->debug_string(),
                              duration.count(), idx->ntotal);
    _index = std::move(idx);
    DorisMetrics::instance()->ann_index_in_memory_rows_cnt->increment(_index->ntotal);

    return doris::Status::OK();
}

} // namespace doris::segment_v2
