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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "common/check.h"
#include "gen_cpp/PlanNodes_types.h"

namespace doris {

struct ConditionCacheSplitContext;
class Status;
class MemTrackerLimiter;
class ShardedKVCache;
namespace format::parquet {
class AuthenticatedFooterCache;
}
std::shared_ptr<format::parquet::AuthenticatedFooterCache> scan_footer_cache(ShardedKVCache* cache);

class SplitPayloadCharge {
public:
    using FooterCache = std::weak_ptr<format::parquet::AuthenticatedFooterCache>;
    static Status acquire(const TFileRangeDesc& range,
                          const std::shared_ptr<MemTrackerLimiter>& tracker,
                          std::shared_ptr<SplitPayloadCharge>* charge,
                          const FooterCache& cache = {});
    static Status reserve_keys(const TFileEncryptionInfo& info,
                               const std::shared_ptr<SplitPayloadCharge>& source,
                               std::shared_ptr<SplitPayloadCharge>* charge);
    // A descriptor copy owns its nested strings independently of the original.
    static Status duplicate(const std::shared_ptr<SplitPayloadCharge>& source,
                            std::shared_ptr<SplitPayloadCharge>* charge);
    // Only private, unpublished copies can transfer or discard part of their reservation.
    std::unique_ptr<SplitPayloadCharge> detach_keys(const TFileEncryptionInfo& info);
    static bool try_consume(const std::shared_ptr<MemTrackerLimiter>& tracker, int64_t bytes,
                            const FooterCache& cache,
                            format::parquet::AuthenticatedFooterCache* local = nullptr);
    int64_t bytes() const { return _bytes; }
    Status grow(int64_t bytes);
    void shrink_to(const TFileRangeDesc& range);
    const FooterCache& footer_cache() const { return _footer_cache; }
    const std::shared_ptr<MemTrackerLimiter>& tracker() const { return _tracker; }
    ~SplitPayloadCharge();
    SplitPayloadCharge(const SplitPayloadCharge&) = delete;
    SplitPayloadCharge& operator=(const SplitPayloadCharge&) = delete;

    static Status reserve(int64_t bytes, const std::shared_ptr<MemTrackerLimiter>& tracker,
                          std::shared_ptr<SplitPayloadCharge>* charge,
                          const FooterCache& cache = {});

private:
    SplitPayloadCharge() = default;
    std::shared_ptr<MemTrackerLimiter> _tracker;
    // TopN mappings can outlive the operator and must not keep its cache alive.
    FooterCache _footer_cache;
    int64_t _bytes = 0;
};

// Opaque immutable metadata shared by physical children generated from one parent split. Concrete
// file formats own the derived type so scanner and split-source layers do not depend on internals.
class FileContext {
public:
    virtual ~FileContext() = default;
};

// Tracks completion of one FE source range after BE refinement. Generated children share this
// object, so the FE range is reported finished only when its final physical child completes.
class SourceSplitProgress {
public:
    void reset_for_children(size_t children) {
        // DORIS_CHECK's streaming failure branch deliberately expands to an unbraced else.
        // NOLINTNEXTLINE(readability-inconsistent-ifelse-braces)
        DORIS_CHECK(children > 0);
        _remaining.store(children, std::memory_order_release);
    }

    bool complete_one() {
        const size_t previous = _remaining.fetch_sub(1, std::memory_order_acq_rel);
        // DORIS_CHECK's streaming failure branch deliberately expands to an unbraced else.
        // NOLINTNEXTLINE(readability-inconsistent-ifelse-braces)
        DORIS_CHECK(previous > 0);
        return previous == 1;
    }

    std::optional<double> adaptive_batch_bytes_per_row() const {
        std::scoped_lock lock(_adaptive_batch_lock);
        return _adaptive_batch_bytes_per_row;
    }

    bool update_adaptive_batch_bytes_per_row(double bytes_per_row) {
        // DORIS_CHECK's streaming failure branch deliberately expands to an unbraced else.
        // NOLINTNEXTLINE(readability-inconsistent-ifelse-braces)
        DORIS_CHECK(bytes_per_row > 0);
        std::scoped_lock lock(_adaptive_batch_lock);
        // Sibling scanners can finish probes concurrently. Merge their samples under the source
        // lock so later physical children never regress to a fresh small probe.
        const bool first_source_sample = !_adaptive_batch_bytes_per_row.has_value();
        _adaptive_batch_bytes_per_row =
                _adaptive_batch_bytes_per_row.has_value()
                        ? 0.9 * *_adaptive_batch_bytes_per_row + 0.1 * bytes_per_row
                        : bytes_per_row;
        return first_source_sample;
    }

private:
    std::atomic<size_t> _remaining {1};
    mutable std::mutex _adaptive_batch_lock;
    std::optional<double> _adaptive_batch_bytes_per_row;
};

// BE-local scheduling envelope. It deliberately carries no Thrift fields: FE ranges remain the
// source of table-format semantics, while generated physical children add only opaque metadata and
// format-local subrange ids.
struct FileScanSplit {
    // Members unwind in reverse order. Keep both raw and shared child descriptors
    // charged until their nested strings and delete lists have been destroyed.
    std::shared_ptr<SplitPayloadCharge> payload_charge;
    TFileRangeDesc range;
    std::shared_ptr<const TFileRangeDesc> source_range;
    int64_t start_offset = 0;
    int64_t size = -1;
    bool clear_table_level_row_count = false;
    std::shared_ptr<const FileContext> file_context;
    std::shared_ptr<ConditionCacheSplitContext> condition_cache_split_context;
    int64_t format_split_id = -1;
    int64_t format_split_id_end = -1;
    bool is_source_split = false;
    uint64_t source_split_id = 0;
    std::shared_ptr<SourceSplitProgress> source_progress;

    // GLOBAL_ROWID second-phase reads batch by the FE source mapping, while start_offset/size above
    // identify only this first-phase physical child.
    const TFileRangeDesc& source_identity_range() const {
        return source_range == nullptr ? range : *source_range;
    }

    TFileRangeDesc materialize_range() const {
        auto materialized = source_range == nullptr ? range : *source_range;
        if (source_range != nullptr) {
            materialized.__set_start_offset(start_offset);
            materialized.__set_size(size);
        }
        if (clear_table_level_row_count && materialized.__isset.table_format_params) {
            materialized.table_format_params.__isset.table_level_row_count = false;
        }
        return materialized;
    }
};

} // namespace doris
