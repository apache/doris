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

#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/logging.h" // DCHECK
#include "common/status.h"
#include "exec/sink/autoinc_buffer.h"
#include "storage/changelog_types.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h" // DataWriteType
#include "storage/rowset/rowset_fwd.h"
#include "storage/tablet/tablet_fwd.h"    // BaseTabletSPtr
#include "storage/tablet/tablet_schema.h" // TabletSchemaSPtr
#include "storage/utils.h"                // CHANGELOG_*_COL

namespace doris {

class AutoIncIDBuffer;
class PChangelogWriteColumnMappings;
class TChangelogWriteColumnMappings;
struct PartialUpdateInfo;
struct MowContext;

namespace changelog {

// A layout belongs to exactly these two pinned schemas. Writers share it for
// their operation; no CID is stored in rowset metadata or reused after recovery.
struct ResolvedChangelogLayout {
    TabletSchemaSPtr source_schema;
    TabletSchemaSPtr target_schema;
    std::vector<uint32_t> current_source_cids;
    std::vector<uint32_t> current_target_cids;
    std::vector<bool> current_nullable_widening;
    std::vector<uint32_t> before_source_cids;
    std::vector<uint32_t> before_target_cids;
    uint32_t tso_cid;
    uint32_t lsn_cid;
    uint32_t op_cid;
    int32_t prev_commit_tso_cid = -1;
    bool need_historical_value;
};

Status validate_mapping(const PChangelogWriteColumnMappings& mapping);
Status mapping_from_thrift(const TChangelogWriteColumnMappings& input,
                           PChangelogWriteColumnMappings* output);
Status resolve_layout(const TabletSchemaSPtr& source, const TabletSchemaSPtr& target,
                      const PChangelogWriteColumnMappings& mapping,
                      std::shared_ptr<const ResolvedChangelogLayout>* result);

// ATTN(changelog-rename): formerly "__BEFORE__<col>__"
inline std::string build_before_column_name(std::string_view name) {
    std::string before_name(CHANGELOG_BEFORE_PREFIX);
    before_name.append(name.data(), name.size());
    before_name.append("__");
    return before_name;
}

} // namespace changelog

constexpr int64_t kChangelogLsnAutoIncId = -1;

// Allocate per-row LSNs.
// The caller must provide a valid auto-inc buffer (typically from GlobalAutoIncBuffers).
inline Status allocate_lsn(const std::shared_ptr<AutoIncIDBuffer>& lsn_buffer, size_t num_rows,
                           std::vector<int64_t>& lsn_ids) {
    if (lsn_buffer == nullptr) {
        return Status::InternalError("try to get lsn buffer but null");
    }
    DCHECK(num_rows > 0);

    std::vector<std::pair<int64_t, size_t>> ranges;
    RETURN_IF_ERROR(lsn_buffer->sync_request_ids(num_rows, &ranges));

    lsn_ids.clear();
    lsn_ids.reserve(num_rows);
    for (const auto& [start, length] : ranges) {
        for (size_t i = 0; i < length; ++i) {
            DCHECK_LE(start, std::numeric_limits<int64_t>::max() - static_cast<int64_t>(i));
            lsn_ids.push_back(start + static_cast<int64_t>(i));
        }
    }
    DCHECK_EQ(lsn_ids.size(), num_rows);
    return Status::OK();
}

constexpr int64_t kTsoLogicalBits = 18;

inline int64_t extract_tso_physical_time(int64_t tso) {
    return tso <= 0 ? 0 : tso >> kTsoLogicalBits;
}

inline int64_t changelog_ttl_cutoff_tso(int64_t reference_tso, int64_t ttl_seconds) {
    DCHECK_GT(reference_tso, 0);
    DCHECK_GE(ttl_seconds, 0);
    const int64_t reference_ms = extract_tso_physical_time(reference_tso);
    if (ttl_seconds > reference_ms / 1000) {
        return 0;
    }
    constexpr int64_t kMaxLogical = (1L << kTsoLogicalBits) - 1;
    return ((reference_ms - ttl_seconds * 1000) << kTsoLogicalBits) | kMaxLogical;
}

namespace segment_v2 {

// The conflict lookup used the publishing transaction's delete bitmap. Keep its selected
// row pinned through the dual flush so the changelog reads exactly that version of the key.
struct ChangelogPredecessor {
    RowsetSharedPtr rowset;
    RowLocation location;
    bool same_parent;
};

using ChangelogPredecessors = std::vector<ChangelogPredecessor>;

class SegmentAllocatedLsnMap {
public:
    struct Batch {
        ConstAllocatedLsnVectorSharedPtr lsns;
        std::shared_ptr<const ChangelogPredecessors> predecessors;
    };

    void insert_segment_allocated_lsns(
            int64_t seg_id, ConstAllocatedLsnVectorSharedPtr lsn_ids,
            std::shared_ptr<const ChangelogPredecessors> predecessors = nullptr) {
        std::lock_guard<std::mutex> l(_mutex);
        _batches.emplace(seg_id, Batch {std::move(lsn_ids), std::move(predecessors)});
    }

    void remove_segment(int64_t seg_id) {
        std::lock_guard<std::mutex> l(_mutex);
        _batches.erase(seg_id);
    }

    bool contains_segment(int64_t seg_id) const {
        std::lock_guard<std::mutex> l(_mutex);
        return _batches.count(seg_id) > 0;
    }

    Batch take_segment_batch(int64_t seg_id) {
        std::lock_guard<std::mutex> l(_mutex);
        auto node = _batches.extract(seg_id);
        DORIS_CHECK(!node.empty()) << "Missing changelog batch for segment " << seg_id;
        return std::move(node.mapped());
    }

private:
    mutable std::mutex _mutex;
    std::map<int64_t, Batch> _batches;
};

struct SegmentWriteChangelogOptions {
public:
    std::shared_ptr<const changelog::ResolvedChangelogLayout> layout;

    // source context, used for retrieving historical row and building changelog block
    struct SourceWriteDataOptions {
        BaseTabletSPtr base_tablet = nullptr;
        std::shared_ptr<PartialUpdateInfo> partial_update_info;
        std::shared_ptr<MowContext> mow_context;
        bool is_transient_rowset_writer = false;
        DataWriteType source_write_type = DataWriteType::TYPE_DEFAULT;
        // input rowset's changelog rowset, read LSN from it at publish time
        RowsetSharedPtr changelog_rowset = nullptr;
        int64_t publish_commit_tso = -1;
        RowsetIdUnorderedSet invisible_rowset_ids;
        // Engaged when the flush rowset IDs are missing or have been replaced.
        // An empty vector means the publish delta already covers the full read view.
        std::optional<std::vector<RowsetSharedPtr>> remaining_predecessor_rowsets;
    } source;
};
} // namespace segment_v2

} // namespace doris
