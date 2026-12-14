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

#include <gen_cpp/segment_v2.pb.h>

#include <memory>
#include <string>

#include "common/status.h"
#include "storage/index/indexed_column_reader.h"
#include "storage/segment/external_col_meta_util.h"
#include "storage/segment/stream_reader.h"
#include "storage/segment/variant/variant_statistics.h"

namespace doris::segment_v2 {

// Encapsulates reading of externalized Variant subcolumn metas.
// It discovers key/value indexed-columns from SegmentFooterPB, supports:
// - availability check
// - lookup ColumnMetaPB by relative path
// - bulk load of all metas into SubcolumnColumnMetaInfo and VariantStatistics
class VariantExternalMetaReader {
public:
    VariantExternalMetaReader() = default;

    // Initialize by locating and opening ext meta key/value indexed columns.
    // root_uid is used to find suffixed keys like: variant_meta_keys.<root_uid>
    //
    // NOTE: footer is kept as shared_ptr to ensure its lifetime is at least as
    // long as this reader; callers should pass in the same footer shared_ptr
    // they own (e.g. from Segment::_get_segment_footer).
    Status init_from_footer(
            std::shared_ptr<const SegmentFooterPB> footer, const io::FileReaderSPtr& file_reader,
            int32_t root_uid, OlapReaderStatistics* stats = nullptr,
            const io::IOContext* source_io_ctx = nullptr,
            std::shared_ptr<const ExternalColMetaUtil::ExternalMetaPointers> shared_ptrs = nullptr);

    bool available() const { return _key_reader != nullptr; }

#ifdef BE_TEST
    // Test-only: expose the adopted offset table so tests can verify it is shared with the
    // segment's ColumnMetaAccessor (same underlying object) rather than re-parsed per reader.
    const std::shared_ptr<const ExternalColMetaUtil::ExternalMetaPointers>& meta_ptrs_for_test()
            const {
        return _meta_ptrs;
    }
#endif

    // Lookup a single ColumnMetaPB by relative path. Returns NOT_FOUND if missing/unavailable.
    Status lookup_meta_by_path(const std::string& rel_path, ColumnMetaPB* out_meta,
                               OlapReaderStatistics* stats = nullptr,
                               const io::IOContext* source_io_ctx = nullptr) const;

    // Check whether there exists any key in external meta that starts with `prefix`.
    // This performs a lower_bound (seek_at_or_after) on the sorted key column
    // and verifies the first key is prefixed by `prefix`.
    Status has_prefix(const std::string& prefix, bool* out, OlapReaderStatistics* stats = nullptr,
                      const io::IOContext* source_io_ctx = nullptr) const;

    // Load all external metas, skipping paths already present in the output tree.
    Status load_all(SubcolumnColumnMetaInfo* out_meta_tree, VariantStatistics* out_stats,
                    OlapReaderStatistics* stats = nullptr,
                    const io::IOContext* source_io_ctx = nullptr);

private:
    // helpers
    Status _find_key_meta(const SegmentFooterPB& footer, int32_t root_uid,
                          const MetadataPairPB** keys_meta_pair) const;

    std::unique_ptr<IndexedColumnReader> _key_reader;

    // Shared footer to access Column Meta Region info (column_meta_entries).
    // Using shared_ptr prevents dangling pointer when the original owner releases it.
    std::shared_ptr<const SegmentFooterPB> _footer;
    // Shared, immutable offset table. Adopted from the segment's ColumnMetaAccessor when
    // available (shared_ptrs != nullptr) to avoid re-parsing a per-reader copy; otherwise
    // parsed here. Shared ownership keeps the table alive after cache eviction.
    std::shared_ptr<const ExternalColMetaUtil::ExternalMetaPointers> _meta_ptrs;
    io::FileReaderSPtr _file_reader;

    // Global column_id of the variant root in external Column Meta Region.
    // For its non-sparse subcolumns, their column_id is derived as:
    //   root_col_id + 1 + key_ordinal
    uint32_t _root_col_id = 0;
};

} // namespace doris::segment_v2
