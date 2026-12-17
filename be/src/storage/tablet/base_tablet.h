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

#include <gen_cpp/olap_common.pb.h>

#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>

#include "common/metrics/metrics.h"
#include "common/status.h"
#include "io/io_common.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/partial_update_info.h"
#include "storage/segment/segment.h"
#include "storage/tablet/tablet_fwd.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/version_graph.h"
#include "util/bthread_shared_mutex.h"

namespace doris {
namespace changelog {
struct ResolvedChangelogLayout;
}
struct RowSetSplits;
struct RowsetWriterContext;
class RowsetWriter;
class CalcDeleteBitmapToken;
class SegmentCacheHandle;
class RowIdConversion;
struct PartialUpdateInfo;
class PartialUpdateReadPlan;
struct CaptureRowsetOps;
struct CaptureRowsetResult;
struct TabletReadSource;
class FixedReadPlan;

struct TabletWithVersion {
    BaseTabletSPtr tablet;
    int64_t version;
};

enum class CompactionStage { NOT_SCHEDULED, PENDING, EXECUTING };

// Base class for all tablet classes
class BaseTablet : public std::enable_shared_from_this<BaseTablet> {
public:
    explicit BaseTablet(TabletMetaSharedPtr tablet_meta);
    virtual ~BaseTablet();
    BaseTablet(const BaseTablet&) = delete;
    BaseTablet& operator=(const BaseTablet&) = delete;

    TabletState tablet_state() const { return _tablet_meta->tablet_state(); }
    Status set_tablet_state(TabletState state);
    int64_t table_id() const { return _tablet_meta->table_id(); }
    size_t row_size() const { return _tablet_meta->tablet_schema()->row_size(); }
    int64_t index_id() const { return _tablet_meta->index_id(); }
    int64_t partition_id() const { return _tablet_meta->partition_id(); }
    int64_t tablet_id() const { return _tablet_meta->tablet_id(); }
    int32_t schema_hash() const { return _tablet_meta->schema_hash(); }
    CompressKind compress_kind() const { return _tablet_meta->tablet_schema()->compress_kind(); }
    KeysType keys_type() const { return _tablet_meta->tablet_schema()->keys_type(); }
    size_t num_key_columns() const { return _tablet_meta->tablet_schema()->num_key_columns(); }
    int64_t ttl_seconds() const { return _tablet_meta->ttl_seconds(); }
    // See TabletMeta::file_cache_ttl_expiration_time().
    int64_t file_cache_ttl_expiration_time() const {
        return _tablet_meta->file_cache_ttl_expiration_time();
    }
    // currently used by schema change, inverted index building, and cooldown
    std::timed_mutex& get_schema_change_lock() { return _schema_change_lock; }
    bool enable_unique_key_merge_on_write() const {
#ifdef BE_TEST
        if (_tablet_meta == nullptr) {
            return false;
        }
#endif
        return _tablet_meta->enable_unique_key_merge_on_write();
    }

    bool need_read_delete_bitmap() const {
        return _tablet_meta->enable_unique_key_merge_on_write() ||
               _tablet_meta->is_changelog_tablet();
    }

    bool is_changelog_tablet() const { return _tablet_meta->is_changelog_tablet(); }

    // Property encapsulated in TabletMeta
    const TabletMetaSharedPtr& tablet_meta() const { return _tablet_meta; }

    BinlogConfig binlog_config() const {
        std::shared_lock rlock(_meta_lock);
        return _tablet_meta->binlog_config();
    }

    int32_t max_version_config();

    // FIXME(plat1ko): It is not appropriate to expose this lock
    BthreadSharedMutex& get_header_lock() { return _meta_lock; }

    void update_max_version_schema(const TabletSchemaSPtr& tablet_schema);

    TabletSchemaSPtr tablet_schema() const {
        std::shared_lock rlock(_meta_lock);
        return _max_version_schema;
    }

    void set_alter_failed(bool alter_failed) { _alter_failed = alter_failed; }
    bool is_alter_failed() { return _alter_failed; }

    virtual std::string tablet_path() const = 0;

    virtual bool exceed_version_limit(int32_t limit) = 0;

    virtual Result<std::unique_ptr<RowsetWriter>> create_rowset_writer(RowsetWriterContext& context,
                                                                       bool vertical) = 0;

    virtual Status capture_rs_readers(const Version& spec_version,
                                      std::vector<RowSetSplits>* rs_splits,
                                      const CaptureRowsetOps& opts) = 0;

    virtual size_t tablet_footprint() = 0;

    // this method just return the compaction sum on each rowset
    // note(tsy): we should unify the compaction score calculation finally
    uint32_t get_real_compaction_score() const;
    // MUST hold shared `_meta_lock`. Use this variant when the caller already
    // holds the header lock to avoid recursively re-acquiring the (now
    // writer-preferring) `_meta_lock`, which would self-deadlock.
    uint32_t get_real_compaction_score_unlocked() const;

    // MUST hold shared meta lock
    Status capture_rs_readers_unlocked(const Versions& version_path,
                                       std::vector<RowSetSplits>* rs_splits) const;

    // _rs_version_map and _stale_rs_version_map should be protected by _meta_lock
    // The caller must call hold _meta_lock when call this three function.
    RowsetSharedPtr get_rowset_by_version(const Version& version, bool find_is_stale = false) const;
    RowsetSharedPtr get_stale_rowset_by_version(const Version& version) const;
    RowsetSharedPtr get_rowset_with_max_version() const;

    Status get_all_rs_id(int64_t max_version, RowsetIdUnorderedSet* rowset_ids) const;
    Status get_all_rs_id_unlocked(int64_t max_version, RowsetIdUnorderedSet* rowset_ids) const;

    // Get the missed versions until the spec_version.
    Versions get_missed_versions(int64_t spec_version) const;
    Versions get_missed_versions_unlocked(int64_t spec_version) const;

    void generate_tablet_meta_copy(TabletMeta& new_tablet_meta, bool cloud_get_rowset_meta) const;
    void generate_tablet_meta_copy_unlocked(TabletMeta& new_tablet_meta,
                                            bool cloud_get_rowset_meta) const;

    bool scan_expired_changelog_rowsets();

    virtual int64_t max_version_unlocked() const { return _tablet_meta->max_version().second; }

    static TabletSchemaSPtr tablet_schema_with_merged_max_schema_version(
            const std::vector<RowsetMetaSharedPtr>& rowset_metas);

    ////////////////////////////////////////////////////////////////////////////
    // begin MoW functions
    ////////////////////////////////////////////////////////////////////////////
    std::vector<RowsetSharedPtr> get_rowset_by_ids(
            const RowsetIdUnorderedSet* specified_rowset_ids);

    // Lookup a row with TupleDescriptor and fill Block
    Status lookup_row_data(const Slice& encoded_key, const RowLocation& row_location,
                           RowsetSharedPtr rowset, OlapReaderStatistics& stats, std::string& values,
                           bool write_to_cache = false, const io::IOContext* io_ctx = nullptr);

    // Reuse the segment returned by lookup_row_key. The caller must keep the segment and
    // its acquired rowset alive until this method returns.
    Status lookup_row_data(const Slice& encoded_key, const RowLocation& row_location,
                           const segment_v2::SegmentSharedPtr& segment, RowsetSharedPtr rowset,
                           OlapReaderStatistics& stats, std::string& values,
                           bool write_to_cache = false, const io::IOContext* io_ctx = nullptr);
    // Lookup the row location of `encoded_key`, the function sets `row_location` on success.
    // NOTE: the method only works in unique key model with primary key index, you will got a
    //       not supported error in other data model.
    Status lookup_row_key(const Slice& encoded_key, TabletSchema* latest_schema, bool with_seq_col,
                          const std::vector<RowsetSharedPtr>& specified_rowsets,
                          RowLocation* row_location, int64_t version,
                          std::vector<std::unique_ptr<SegmentCacheHandle>>& segment_caches,
                          RowsetSharedPtr* rowset = nullptr, bool with_rowid = true,
                          std::string* encoded_seq_value = nullptr,
                          OlapReaderStatistics* stats = nullptr,
                          DeleteBitmapPtr tablet_delete_bitmap = nullptr,
                          const io::IOContext* io_ctx = nullptr,
                          segment_v2::SegmentSharedPtr* segment = nullptr);

    // calc delete bitmap when flush memtable, use a fake version to calc
    // For example, cur max version is 5, and we use version 6 to calc but
    // finally this rowset publish version with 8, we should make up data
    // for rowset 6-7. Also, if a compaction happens between commit_txn and
    // publish_txn, we should remove compaction input rowsets' delete_bitmap
    // and build newly generated rowset's delete_bitmap
    static Status calc_delete_bitmap(const BaseTabletSPtr& tablet, RowsetSharedPtr rowset,
                                     const std::vector<segment_v2::SegmentSharedPtr>& segments,
                                     const std::vector<RowsetSharedPtr>& specified_rowsets,
                                     DeleteBitmapPtr delete_bitmap, int64_t version,
                                     CalcDeleteBitmapToken* token,
                                     RowsetWriter* rowset_writer = nullptr,
                                     DeleteBitmapPtr tablet_delete_bitmap = nullptr);

    Status calc_segment_delete_bitmap(RowsetSharedPtr rowset,
                                      const segment_v2::SegmentSharedPtr& seg,
                                      const std::vector<RowsetSharedPtr>& specified_rowsets,
                                      DeleteBitmapPtr delete_bitmap, int64_t end_version,
                                      RowsetWriter* rowset_writer,
                                      DeleteBitmapPtr tablet_delete_bitmap = nullptr,
                                      int64_t queue_time_us = 0);

    Status calc_delete_bitmap_between_segments(
            TabletSchemaSPtr schema, RowsetId rowset_id,
            const std::vector<segment_v2::SegmentSharedPtr>& segments,
            DeleteBitmapPtr delete_bitmap, int64_t queue_time_us = 0);

    static Status commit_phase_update_delete_bitmap(
            const BaseTabletSPtr& tablet, const RowsetSharedPtr& rowset,
            RowsetIdUnorderedSet& pre_rowset_ids, DeleteBitmapPtr delete_bitmap,
            const std::vector<segment_v2::SegmentSharedPtr>& segments, int64_t txn_id,
            CalcDeleteBitmapToken* token, RowsetWriter* rowset_writer = nullptr);

    static void add_sentinel_mark_to_delete_bitmap(DeleteBitmap* delete_bitmap,
                                                   const RowsetIdUnorderedSet& rowsetids);

    Status check_delete_bitmap_correctness(DeleteBitmapPtr delete_bitmap, int64_t max_version,
                                           int64_t txn_id, const RowsetIdUnorderedSet& rowset_ids,
                                           std::vector<RowsetSharedPtr>* rowsets = nullptr);

    static const signed char* get_delete_sign_column_data(const Block& block,
                                                          size_t rows_at_least = 0);

    static Status generate_default_value_block(
            const TabletSchema& schema, const std::vector<uint32_t>& cids,
            const PartialUpdateInfo& partial_update_info, const Block& row_block,
            Block& default_value_block, const std::map<uint32_t, uint32_t>* row_indices = nullptr);

    static Status generate_new_block_for_partial_update(
            TabletSchemaSPtr rowset_schema, const PartialUpdateInfo* partial_update_info,
            const FixedReadPlan& read_plan_ori, const FixedReadPlan& read_plan_update,
            const std::map<RowsetId, RowsetSharedPtr>& rsid_to_rowset, Block* output_block);

    static Status generate_new_block_for_flexible_partial_update(
            TabletSchemaSPtr rowset_schema, const PartialUpdateInfo* partial_update_info,
            std::set<uint32_t>& rids_be_overwritten, const FixedReadPlan& read_plan_ori,
            const FixedReadPlan& read_plan_update,
            const std::map<RowsetId, RowsetSharedPtr>& rsid_to_rowset, Block* output_block);

    // We use the TabletSchema from the caller because the TabletSchema in the rowset'meta
    // may be outdated due to schema change. Also note that the the cids should indicate the indexes
    // of the columns in the TabletSchema passed in.
    static Status fetch_value_through_row_column(RowsetSharedPtr input_rowset,
                                                 const TabletSchema& tablet_schema, uint32_t segid,
                                                 const std::vector<uint32_t>& rowids,
                                                 const std::vector<uint32_t>& cids, Block& block);

    static Status fetch_values_by_rowids(RowsetSharedPtr input_rowset,
                                         const TabletSchema& tablet_schema, uint32_t segid,
                                         const std::vector<uint32_t>& rowids,
                                         const std::vector<uint32_t>& cids,
                                         MutableColumns& dst_columns);

    static Status fetch_value_by_rowids(RowsetSharedPtr input_rowset, uint32_t segid,
                                        const std::vector<uint32_t>& rowids,
                                        const TabletColumn& tablet_column, MutableColumnPtr& dst);

    virtual Result<std::unique_ptr<RowsetWriter>> create_transient_rowset_writer(
            const Rowset& rowset, std::shared_ptr<PartialUpdateInfo> partial_update_info,
            int64_t txn_expiration = 0) = 0;

    static Status update_delete_bitmap(
            const BaseTabletSPtr& self, TabletTxnInfo* txn_info, int64_t txn_id,
            int64_t txn_expiration = 0, DeleteBitmapPtr tablet_delete_bitmap = nullptr,
            std::shared_ptr<const changelog::ResolvedChangelogLayout> changelog_layout = nullptr);
    virtual Status save_delete_bitmap(const TabletTxnInfo* txn_info, int64_t txn_id,
                                      DeleteBitmapPtr delete_bitmap, RowsetWriter* rowset_writer,
                                      const RowsetIdUnorderedSet& cur_rowset_ids,
                                      int64_t lock_id = -1, int64_t next_visible_version = -1) = 0;
    virtual CalcDeleteBitmapExecutor* calc_delete_bitmap_executor() = 0;

    Status calc_compaction_output_rowset_delete_bitmap(
            const std::vector<RowsetSharedPtr>& input_rowsets, const RowsetSharedPtr& output_rowset,
            const RowIdConversion& rowid_conversion, uint64_t start_version, uint64_t end_version,
            std::set<RowLocation>* missed_rows,
            std::map<RowsetSharedPtr, std::list<std::pair<RowLocation, RowLocation>>>* location_map,
            const DeleteBitmap& input_delete_bitmap, DeleteBitmap* output_rowset_delete_bitmap);

    Status check_rowid_conversion(
            RowsetSharedPtr dst_rowset,
            const std::map<RowsetSharedPtr, std::list<std::pair<RowLocation, RowLocation>>>&
                    location_map);

    // Compute against pinned rowsets without reading the tablet's version map.
    // The caller serializes updates to the base bitmap with the rowset update lock.
    static Status calc_delete_bitmap_for_rowset(const BaseTabletSPtr& self,
                                                const RowsetSharedPtr& rowset,
                                                std::vector<RowsetSharedPtr>& base_rowsets,
                                                const RowsetIdUnorderedSet& base_ids,
                                                const DeleteBitmapPtr& delete_bitmap);
    void merge_delete_bitmap_for_rowset(const DeleteBitmap& delete_bitmap, int64_t version);

    static Status update_delete_bitmap_without_lock(
            const BaseTabletSPtr& self, const RowsetSharedPtr& rowset,
            const std::vector<RowsetSharedPtr>* specified_base_rowsets = nullptr);

    using DeleteBitmapKeyRanges =
            std::vector<std::tuple<DeleteBitmap::BitmapKey, DeleteBitmap::BitmapKey>>;
    void agg_delete_bitmap_for_stale_rowsets(
            Version version, DeleteBitmapKeyRanges& remove_delete_bitmap_key_ranges);
    void check_agg_delete_bitmap_for_stale_rowsets(int64_t& useless_rowset_count,
                                                   int64_t& useless_rowset_version_count);
    ////////////////////////////////////////////////////////////////////////////
    // end MoW functions
    ////////////////////////////////////////////////////////////////////////////

    RowsetSharedPtr get_rowset(const RowsetId& rowset_id);

    std::vector<RowsetSharedPtr> get_snapshot_rowset(bool include_stale_rowset = false) const;

    virtual void clear_cache() = 0;

    // Find the first consecutive empty rowsets. output->size() >= limit
    void calc_consecutive_empty_rowsets(std::vector<RowsetSharedPtr>* empty_rowsets,
                                        const std::vector<RowsetSharedPtr>& candidate_rowsets,
                                        int64_t limit);

    void traverse_rowsets(std::function<void(const RowsetSharedPtr&)> visitor,
                          bool include_stale = false) {
        std::shared_lock rlock(_meta_lock);
        traverse_rowsets_unlocked(visitor, include_stale);
    }

    void traverse_rowsets_unlocked(std::function<void(const RowsetSharedPtr&)> visitor,
                                   bool include_stale = false) const {
        for (auto& [v, rs] : _rs_version_map) {
            visitor(rs);
        }
        if (!include_stale) return;
        for (auto& [v, rs] : _stale_rs_version_map) {
            visitor(rs);
        }
    }

    Status calc_file_crc(uint32_t* crc_value, int64_t start_version, int64_t end_version,
                         uint32_t* rowset_count, int64_t* file_count);

    Status show_nested_index_file(std::string* json_meta);

    TabletUid tablet_uid() const { return _tablet_meta->tablet_uid(); }
    TabletInfo get_tablet_info() const { return TabletInfo(tablet_id(), tablet_uid()); }

    void get_base_rowset_delete_bitmap_count(
            uint64_t* max_base_rowset_delete_bitmap_score,
            int64_t* max_base_rowset_delete_bitmap_score_tablet_id);

    virtual Status check_delete_bitmap_cache(int64_t txn_id, DeleteBitmap* expected_delete_bitmap) {
        return Status::OK();
    }

    void prefill_dbm_agg_cache(const RowsetSharedPtr& rowset, int64_t version);
    void prefill_dbm_agg_cache_after_compaction(const RowsetSharedPtr& output_rowset);

    [[nodiscard]] Result<CaptureRowsetResult> capture_consistent_rowsets_unlocked(
            const Version& version_range, const CaptureRowsetOps& options) const;

    [[nodiscard]] virtual Result<std::vector<Version>> capture_consistent_versions_unlocked(
            const Version& version_range, const CaptureRowsetOps& options) const;

    [[nodiscard]] Result<std::vector<RowSetSplits>> capture_rs_readers_unlocked(
            const Version& version_range, const CaptureRowsetOps& options) const;

    [[nodiscard]] Result<TabletReadSource> capture_read_source(const Version& version_range,
                                                               const CaptureRowsetOps& options);

protected:
    Status _lookup_row_data(const Slice& encoded_key, const RowLocation& row_location,
                            const segment_v2::SegmentSharedPtr* segment, RowsetSharedPtr rowset,
                            OlapReaderStatistics& stats, std::string& values, bool write_to_cache,
                            const io::IOContext* io_ctx) const;

    // Protected by the tablet header lock; discovery resumes after this version.
    Version _changelog_ttl_scan_cursor {-1, -1};

    // Find the missed versions until the spec_version.
    //
    // for example:
    //     [0-4][5-5][8-8][9-9][14-14]
    // for cloud, if spec_version = 12, it will return [6-7],[10-12]
    // for local, if spec_version = 12, it will return [6, 6], [7, 7], [10, 10], [11, 11], [12, 12]
    virtual Versions calc_missed_versions(int64_t spec_version,
                                          Versions existing_versions) const = 0;

    void _print_missed_versions(const Versions& missed_versions) const;
    bool _reconstruct_version_tracker_if_necessary();

    static void _rowset_ids_difference(const RowsetIdUnorderedSet& cur,
                                       const RowsetIdUnorderedSet& pre,
                                       RowsetIdUnorderedSet* to_add, RowsetIdUnorderedSet* to_del);

    // We can only know if a key is excluded from the segment
    // based on strictly order compare result with segments key bounds
    static bool _key_is_not_in_segment(Slice key, const KeyBoundsPB& segment_key_bounds,
                                       bool is_segments_key_bounds_truncated);

    Status sort_block(Block& in_block, Block& output_block,
                      std::vector<uint32_t>* permutation = nullptr);

    Result<CaptureRowsetResult> _remote_capture_rowsets(const Version& version_range) const;

    mutable BthreadSharedMutex _meta_lock;
    TimestampedVersionTracker _timestamped_version_tracker;

    // After version 0.13, all newly created rowsets are saved in _rs_version_map.
    // And if rowset being compacted, the old rowsets will be saved in _stale_rs_version_map;
    std::unordered_map<Version, RowsetSharedPtr, HashOfVersion> _rs_version_map;
    // This variable _stale_rs_version_map is used to record these rowsets which are be compacted.
    // These _stale rowsets are been removed when rowsets' pathVersion is expired,
    // this policy is judged and computed by TimestampedVersionTracker.
    std::unordered_map<Version, RowsetSharedPtr, HashOfVersion> _stale_rs_version_map;
    const TabletMetaSharedPtr _tablet_meta;
    TabletSchemaSPtr _max_version_schema;

    // `_alter_failed` is used to indicate whether the tablet failed to perform a schema change
    std::atomic<bool> _alter_failed = false;

    // metrics of this tablet
    std::shared_ptr<MetricEntity> _metric_entity;

protected:
    std::timed_mutex _schema_change_lock;

public:
    IntCounter* query_scan_bytes = nullptr;
    IntCounter* query_scan_rows = nullptr;
    IntCounter* query_scan_count = nullptr;
    IntCounter* flush_bytes = nullptr;
    IntCounter* flush_finish_count = nullptr;
    // Last time this tablet was scanned by a query / flushed by a load (ms since epoch),
    // named after the counter each one accompanies (query_scan_count / flush_finish_count).
    // Set only on the query scan path and the memtable flush path respectively, so they are
    // NOT polluted by compaction / snapshot / agent tasks the way CloudTablet::
    // last_access_time_ms is. Do NOT shorten to last_load_time_ms: CloudTablet already has
    // a field by that name tracking load start for the compaction freeze check.
    std::atomic<int64_t> last_query_scan_time_ms {0};
    std::atomic<int64_t> last_load_flush_time_ms {0};
    // Snapshots taken at the last SUCCESSFULLY DELIVERED report. Committed only after
    // handle_report() returns true, never with exchange() during collection -- see
    // ActiveTabletCollector::commit(). Seeded in the constructor from the counters' current
    // values, which are shared with any other live BaseTablet for the same tablet id.
    std::atomic<int64_t> last_reported_scan_count {0};
    std::atomic<int64_t> last_reported_flush_count {0};
    // Monotonic clock of that commit -- NOT wall clock. Its only use is the
    // `now - last_reported_mono_ms` subtraction that yields the delta window; a backward
    // NTP step on the wall clock would clamp that window to 1 ms and inflate every rate
    // by orders of magnitude. The two last_*_time_ms fields above must stay wall clock:
    // they are shipped to FE, which compares them against its own clock.
    //
    // Shared by every tablet in a round, because commit() is all-or-nothing: a dropped
    // report (5 retries exhausted, or handle_report() returning false) advances no
    // baseline at all, so the next round's delta spans several intervals. Backends also
    // report on independent phases. FE compares entries across backends and across
    // rounds, so it must normalise delta by this window rather than compare raw counts.
    std::atomic<int64_t> last_reported_mono_ms {0};
    std::atomic<int64_t> published_count = 0;
    std::atomic<int64_t> read_block_count = 0;
    std::atomic<int64_t> write_count = 0;
    std::atomic<int64_t> compaction_count = 0;

    CompactionStage compaction_stage = CompactionStage::NOT_SCHEDULED;
    // Separate sample_infos for each compaction type to avoid race condition
    // when different types of compaction run concurrently on the same tablet
    std::mutex cumu_sample_info_lock;
    std::mutex base_sample_info_lock;
    std::mutex full_sample_info_lock;
    std::vector<CompactionSampleInfo> cumu_sample_infos;
    std::vector<CompactionSampleInfo> base_sample_infos;
    std::vector<CompactionSampleInfo> full_sample_infos;
    // Base and cumulative compactions run concurrently. Keep the latest merge result;
    // a successful merge must clear a previous memory error.
    AtomicStatus last_compaction_status;

    std::mutex& get_sample_info_lock(ReaderType reader_type) {
        switch (reader_type) {
        case ReaderType::READER_CUMULATIVE_COMPACTION:
            return cumu_sample_info_lock;
        case ReaderType::READER_BASE_COMPACTION:
            return base_sample_info_lock;
        case ReaderType::READER_FULL_COMPACTION:
            return full_sample_info_lock;
        default:
            // For other compaction types, use base_sample_info_lock as default
            return base_sample_info_lock;
        }
    }

    std::vector<CompactionSampleInfo>& get_sample_infos(ReaderType reader_type) {
        switch (reader_type) {
        case ReaderType::READER_CUMULATIVE_COMPACTION:
            return cumu_sample_infos;
        case ReaderType::READER_BASE_COMPACTION:
            return base_sample_infos;
        case ReaderType::READER_FULL_COMPACTION:
            return full_sample_infos;
        default:
            // For other compaction types, use base_sample_infos as default
            return base_sample_infos;
        }
    }

    // Density ratio for sparse optimization (non_null_cells / total_cells)
    // Value range: [0.0, 1.0], smaller value means more sparse
    // Default 1.0 means no history data, will not enable sparse optimization initially
    std::atomic<double> compaction_density {1.0};
};

struct CaptureRowsetOps {
    bool skip_missing_versions = false;
    bool quiet = false;
    bool include_stale_rowsets = true;
    bool enable_fetch_rowsets_from_peers = false;

    // ======== only take effect in cloud mode ========

    // Enable preference for cached/warmed-up rowsets when building version paths.
    // When enabled, the capture process will prioritize already cached rowsets
    // to avoid cold data reads and improve query performance.
    bool enable_prefer_cached_rowset {false};

    // Query freshness tolerance in milliseconds.
    // Defines the time window for considering data as "fresh enough".
    // Rowsets that became visible within this time range can be skipped if not warmed up,
    // but older rowsets (before current_time - query_freshness_tolerance_ms) that are
    // not warmed up will trigger fallback to normal capture.
    // Set to -1 to disable freshness tolerance checking.
    int64_t query_freshness_tolerance_ms {-1};
};

struct CaptureRowsetResult {
    std::vector<RowsetSharedPtr> rowsets;
    std::shared_ptr<DeleteBitmap> delete_bitmap;
};

struct TabletReadSource {
    std::vector<RowSetSplits> rs_splits;
    std::vector<RowsetMetaSharedPtr> delete_predicates;
    std::shared_ptr<DeleteBitmap> delete_bitmap;
    // Fill delete predicates with `rs_splits`
    void fill_delete_predicates();
};

} /* namespace doris */
