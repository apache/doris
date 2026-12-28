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
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/field.h"
#include "exprs/vexpr_fwd.h"
#include "format_v2/column_data.h"
#include "format_v2/file_format.h"
#include "format_v2/file_scan_context.h"
#include "gen_cpp/PlanNodes_types.h"
#include "io/io_common.h"
namespace doris {
class Block;
class RuntimeState;
class RuntimeProfile;
class SlotDescriptor;
class ShardedKVCache;
namespace format {
class PredicateSnapshot;
struct FileReaderServices;
struct ProjectedColumnBuildContext {
    const TFileScanRangeParams* scan_params = nullptr;
    const TFileRangeDesc* range = nullptr;
    RuntimeState* runtime_state = nullptr;
    const SlotDescriptor* slot_desc = nullptr;
    std::optional<ColumnDefinition> schema_column = std::nullopt;
    size_t next_file_column_idx = 0;
};

struct TableReadOptions {
    // Columns need to be read from file and output by table reader. They are all in table/global
    // schema semantics.
    const std::vector<ColumnDefinition> projected_columns;
    // All complex conjuncts from scan operator
    const VExprContextSPtrs conjuncts;
    // File format of the underlying data files, needed for reader initialization and reader-level
    // filter pushdown.
    const FileFormat format;
    TFileScanRangeParams* scan_params;
    std::shared_ptr<io::IOContext> io_ctx;
    RuntimeState* runtime_state;
    RuntimeProfile* scanner_profile;
    std::shared_ptr<const FileReaderServices> file_reader_services = nullptr;
    // File formats without complete self-describing metadata, such as CSV, Text, and JSON, need
    // the FE-planned physical file slots to build their file-local schema and deserialize values.
    const std::vector<SlotDescriptor*>* file_slot_descs = nullptr;
    // Push-down aggregate type.
    const TPushAggOp::type push_down_agg_type = TPushAggOp::type::NONE;
    // Table/global indices of explicit COUNT arguments. nullopt means an old FE did not send the
    // semantic argument field, while an explicit empty vector means COUNT(*)/COUNT(1). Keeping
    // those states separate prevents a rolling-upgrade plan from being reinterpreted by a new BE.
    const std::optional<std::vector<GlobalIndex>> push_down_count_columns = std::nullopt;
    // A protected COUNT(*) still reads physical rows to authenticate data and delete files.
    // Keep its argument-free projection separate from permission to use metadata aggregates.
    const bool count_star_projection_only = false;
    // Initial digest of predicates available during scanner open. Scanner-driven splits override it
    // with SplitReadOptions::condition_cache_digest after collecting late-arrival runtime filters.
    // A zero digest disables condition cache.
    uint64_t condition_cache_digest = 0;
    // Scanner-owned immutable semantics, shared across executable clones and physical splits.
    // Standalone callers may omit it; only readers opting into adaptive sharing request its key.
    std::shared_ptr<const PredicateSnapshot> predicate_snapshot = nullptr;
};

struct SplitReadOptions {
    // Split-level information for reader initialization, which may include file path, partition values, delete file info, etc. The content is table format specific and opaque to table reader base class; it's the responsibility of the concrete table reader implementation to parse necessary information for reader initialization and filter pushdown.
    std::shared_ptr<SplitPayloadCharge> partition_charge = nullptr;
    std::map<std::string, Field> partition_values;
    // Latest scanner conjuncts rewritten to table/global column indices. Runtime filters may
    // arrive after NativeTableReader::init(), so scanner-driven splits replace the initial snapshot.
    // nullopt preserves the initial snapshot for standalone NativeTableReader callers.
    std::optional<VExprContextSPtrs> conjuncts = std::nullopt;
    // Independent clones used for partition pruning because evaluation prepares and opens them
    // against a synthetic partition block before the file reader opens its row-level conjuncts.
    VExprContextSPtrs partition_prune_conjuncts;
    // Table-level COUNT may emit one metadata-derived batch and resume on a later scheduler turn.
    // It is safe only after every runtime filter assigned to the scanner has arrived; otherwise a
    // filter could arrive after synthetic rows have already been returned and those rows cannot be
    // retracted. Standalone NativeTableReader callers have no scanner runtime-filter lifecycle.
    bool all_runtime_filters_applied = true;
    // Digest for the exact scanner conjunct snapshot attached to this split. FileScannerV2 rebuilds
    // it after collecting late-arrival RFs, so different RF payloads cannot share a cache entry. A
    // zero value explicitly disables condition cache for this split.
    std::optional<uint64_t> condition_cache_digest;
    ShardedKVCache* cache = nullptr;
    std::optional<TFileEncryptionInfo> file_encryption = std::nullopt;
    std::shared_ptr<SplitPayloadCharge> payload_charge = nullptr;
    TFileRangeDesc current_range;
    FileFormat current_split_format = FileFormat::PARQUET;
    std::shared_ptr<const FileContext> file_context = nullptr;
    // Generated physical children keep the FE source coordinates in the cache key so serial and
    // refined scans address the same predicate bitmap.
    std::optional<std::pair<int64_t, int64_t>> condition_cache_source_range = std::nullopt;
    std::shared_ptr<ConditionCacheSplitContext> condition_cache_split_context = nullptr;
    int64_t format_split_id = -1;
    int64_t format_split_id_end = -1;
    std::optional<GlobalRowIdContext> global_rowid_context;
    // Invoked synchronously after partition pruning, before any reader opens the split.
    std::function<Status(std::optional<GlobalRowIdContext>*)> init_global_rowid_context = nullptr;
    // Optional absolute file-row selection used by TopN two-phase materialization. NativeTableReader
    // carries it unchanged into the format-neutral FileScanRequest.
    std::optional<std::vector<int64_t>> row_ids = std::nullopt;
    // Must describe conjuncts above. A late RF replaces this owner rather than mutating its key.
    std::shared_ptr<const PredicateSnapshot> predicate_snapshot = nullptr;
};

// nullopt keeps the prepared reader. A present plan replaces the source split, even when
// pruning removed every child and the scanner only needs to record completion.
using ScanSplitPlan = std::optional<std::vector<FileScanSplit>>;

// Scanner-facing execution protocol, independent of native, JNI or Arrow implementation state.
// The caller builds the projection before init(), then prepares and consumes one split at a time.
// A reader is driven serially by its scanner; concurrent stop notification travels through IOContext.
// Query options and referenced services must outlive the reader. close() is an explicit lifecycle
// operation: destruction alone is not a substitute for stopping underlying readers and prefetch.
class ITableReader {
public:
    virtual ~ITableReader() = default;

    // Establish query-scoped projection, predicates and services. No split has been selected yet;
    // implementations may defer physical reader creation until prepare_split() or get_block().
    virtual Status init(TableReadOptions&& options) = 0;

    // Apply the scanner's current batch-size hint to active and subsequently created readers.
    // Implementations with a constructor-frozen size may retain the stable query batch size.
    virtual void set_batch_size(size_t batch_size) = 0;

    // Replace the previous split's state with this split's range, partitions and predicate snapshot.
    // Reset EOF/count state and perform safe pruning; preparation need not open a physical reader.
    // Return SPLIT_PRUNED when partition predicates reject the entire split. The scanner then
    // completes the range without aborting, planning children or reading rows.
    virtual Status prepare_split(const SplitReadOptions& options) = 0;

    // Replace predicates for the current split, including before lazy reader creation. An optional
    // digest identifies that exact snapshot; RF completeness is monotonic within the split.
    // Physical implementations activate compatible requests only at a safe decoding boundary.
    virtual Status refresh_conjuncts(
            VExprContextSPtrs conjuncts,
            std::optional<uint64_t> condition_cache_digest = std::nullopt,
            bool all_runtime_filters_applied = false,
            std::shared_ptr<const PredicateSnapshot> predicate_snapshot = nullptr) = 0;

    // Report an aggregate path actually selected for this split, not eligibility or an opcode.
    // COUNT carriers and MIN/MAX candidates must not train the scanner's physical row-width
    // predictor. Unsupported aggregates that fall back to ordinary rows report false.
    virtual bool current_split_uses_aggregate_pushdown() const = 0;

    virtual Result<ScanSplitPlan> build_physical_splits(const FileScanSplit& source_split) = 0;

    // Discard an incomplete or failed split without publishing partial cache results. Successful
    // abort leaves the reader reusable by the next prepare_split(); cleanup errors are propagated.
    virtual Status abort_split() = 0;
    // A reused reader must drop decoded constants before admission of the next remote batch.
    virtual void release_partition_values() {}

    // Fill the caller's output schema and report split completion through eos. An empty block
    // alone is not EOF: filters and load rejection can discard an entire nonterminal batch.
    virtual Status get_block(Block* block, bool* eos) = 0;

    // Release query/split execution resources, including partially opened readers. Implementations
    // must tolerate repeated successful close calls and return resource-specific cleanup errors.
    virtual Status close() = 0;

    // Return cumulative scanner-lifetime hits, including previously selected hybrid children.
    virtual int64_t condition_cache_hit_count() const = 0;

    // Describe execution state for diagnostics without opening a reader or advancing a split.
    virtual std::string debug_string() const = 0;

    // Annotate one table-global column while Scanner builds its projection, before init(). Use
    // context rather than reader runtime members; file-local matching remains ColumnMapper's job.
    virtual Status annotate_projected_column(const TFileScanSlotInfo& slot_info,
                                             ProjectedColumnBuildContext* context,
                                             ColumnDefinition* column) const = 0;

#ifndef NDEBUG
    // Assert pre-init projection invariants after annotation. FE builds positional indexes from
    // the same file slots, so unused entries indicate an internal contract violation, not bad data.
    virtual void validate_projected_columns(const ProjectedColumnBuildContext& context) const = 0;
#endif
};
} // namespace format
} // namespace doris
