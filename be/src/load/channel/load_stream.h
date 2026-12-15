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

#include <bthread/mutex.h>
#include <gen_cpp/olap_common.pb.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "brpc/stream.h"
#include "butil/iobuf.h"
#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/status.h"
#include "load/channel/load_stream_writer.h"
#include "runtime/runtime_profile.h"
#include "runtime/workload_management/resource_context.h"

namespace doris {

class LoadStreamMgr;
class ThreadPoolToken;
class OlapTableSchemaParam;

// origin_segid(index) -> new_segid(value in vector)
using SegIdMapping = std::vector<uint32_t>;
using FailedTablets = std::vector<std::pair<int64_t, Status>>;
class TabletStream {
public:
    TabletStream(const PUniqueId& load_id, int64_t id, int64_t txn_id,
                 LoadStreamMgr* load_stream_mgr, RuntimeProfile* profile);

    Status init(std::shared_ptr<OlapTableSchemaParam> schema, int64_t index_id,
                int64_t partition_id);

    Status append_data(const PStreamHeader& header, butil::IOBuf* data);
    Status add_segment(const PStreamHeader& header, butil::IOBuf* data);
    void add_num_segments(int64_t num_segments) { _num_segments += num_segments; }
    void disable_num_segments_check() { _check_num_segments = false; }
    // Wait for all pending flush tasks to complete and shut down the flush token.
    // Safe to call multiple times.
    void wait_for_flush_tasks();
    void pre_close();
    Status close();
    int64_t id() const { return _id; }

    friend std::ostream& operator<<(std::ostream& ostr, const TabletStream& tablet_stream);

private:
    Status _run_in_heavy_work_pool(std::function<Status()> fn);

    int64_t _id;
    LoadStreamWriterSharedPtr _load_stream_writer;
    std::unique_ptr<ThreadPoolToken> _flush_token;
    std::unordered_map<int64_t, std::unique_ptr<SegIdMapping>> _segids_mapping;
    std::atomic<uint32_t> _next_segid;
    int64_t _num_segments = 0;
    bool _check_num_segments = true;
    bool _flush_tasks_done = false;
    bthread::Mutex _lock;
    AtomicStatus _status;
    PUniqueId _load_id;
    int64_t _txn_id;
    RuntimeProfile* _profile = nullptr;
    RuntimeProfile::Counter* _append_data_timer = nullptr;
    RuntimeProfile::Counter* _add_segment_timer = nullptr;
    RuntimeProfile::Counter* _close_wait_timer = nullptr;
    LoadStreamMgr* _load_stream_mgr = nullptr;
};

using TabletStreamSharedPtr = std::shared_ptr<TabletStream>;

class IndexStream {
public:
    IndexStream(const PUniqueId& load_id, int64_t id, int64_t txn_id,
                std::shared_ptr<OlapTableSchemaParam> schema, LoadStreamMgr* load_stream_mgr,
                RuntimeProfile* profile);
    ~IndexStream();

    Status append_data(const PStreamHeader& header, butil::IOBuf* data);

    void close(const std::vector<PTabletID>& tablets_to_commit,
               std::vector<int64_t>* success_tablet_ids, FailedTablets* failed_tablet_ids);

    void get_all_write_tablet_ids(std::vector<int64_t>* tablet_ids);

private:
    void _init_tablet_stream(TabletStreamSharedPtr& tablet_stream, int64_t tablet_id,
                             int64_t partition_id);

private:
    int64_t _id;
    std::unordered_map<int64_t /*tabletid*/, TabletStreamSharedPtr> _tablet_streams_map;
    bthread::Mutex _lock;
    PUniqueId _load_id;
    int64_t _txn_id;
    std::shared_ptr<OlapTableSchemaParam> _schema;
    std::unordered_map<int64_t, int64_t> _tablet_partitions;
    RuntimeProfile* _profile = nullptr;
    RuntimeProfile::Counter* _append_data_timer = nullptr;
    RuntimeProfile::Counter* _close_wait_timer = nullptr;
    LoadStreamMgr* _load_stream_mgr = nullptr;
};
using IndexStreamSharedPtr = std::shared_ptr<IndexStream>;

using StreamId = brpc::StreamId;
class LoadStream : public brpc::StreamInputHandler {
public:
    LoadStream(const PUniqueId& load_id, LoadStreamMgr* load_stream_mgr, bool enable_profile);
    ~LoadStream() override;

    Status init(const POpenLoadStreamRequest* request);

    void add_source(int64_t src_id) {
        std::lock_guard<std::mutex> lock_guard(_open_streams_lock);
        _open_streams[src_id]++;
        if (_is_incremental) {
            _total_streams.fetch_add(1, std::memory_order_acq_rel);
        }
        _active_streams.fetch_add(1, std::memory_order_acq_rel);
    }

    // Undo add_source() when brpc::StreamAccept fails before brpc takes ownership.
    // Note: `_active_streams` must be decremented AFTER unlocking `_open_streams_lock`
    // so `this` cannot be destroyed while `_open_streams_lock` is being unlocked.
    bool rollback_source(int64_t src_id) {
        {
            std::lock_guard<std::mutex> lock_guard(_open_streams_lock);
            auto it = _open_streams.find(src_id);
            // Guard find() against duplicate/concurrent rollback or close after decoupling
            // _open_streams_lock so missing src_id never inserts -1 via operator[].
            if (it != _open_streams.end() && --it->second == 0) {
                _open_streams.erase(it);
            }
            if (_is_incremental) {
                _total_streams.fetch_sub(1, std::memory_order_acq_rel);
            }
        }
        return _active_streams.fetch_sub(1, std::memory_order_acq_rel) <= 1;
    }

    void on_accept_failed(int64_t src_id);

    int32_t active_streams() const { return _active_streams.load(std::memory_order_acquire); }

    bool can_release() const {
        if (_active_streams.load(std::memory_order_acquire) > 0) {
            return false;
        }
        int32_t closed = _close_rpc_cnt.load(std::memory_order_acquire);
        int32_t failed_accept = _failed_accept_cnt.load(std::memory_order_acquire);
        int32_t total = _total_streams.load(std::memory_order_acquire);
        // `closed + failed_accept >= total` covers single-stream accept failure (0 + 1 >= 1),
        // incremental accept failure (rollback_source() decrements _total_streams back to 0, so
        // 0 + 0 >= 0), and all-failed multi-stream opens (0 + total >= total). When `0 <
        // failed_accept < total` and remaining streams from LoadStreamStubs::open() or concurrent
        // senders have not opened yet, keep LoadStream alive so failed_accept is preserved until
        // the remaining streams close instead of creating a fresh LoadStream that would leak.
        return closed + failed_accept >= total;
    }

    // Count this CLOSE_LOAD. Returns true once CLOSE_LOAD from all streams has been
    // received (i.e. the load is ready to commit). Only counts and commits; stream
    // closing is handled by the caller in _dispatch to keep EOS-before-close ordering.
    bool close(int64_t src_id, const std::vector<PTabletID>& tablets_to_commit,
               std::vector<int64_t>* success_tablet_ids, FailedTablets* failed_tablet_ids);

    // Close/park `stream_id` after its EOS was sent, then return stream ids that are
    // now safe to close. A non-incremental stream is returned right away; an incremental
    // stream is parked (fencing) until all CLOSE_LOADs arrive, after which any thread
    // reaching here drains the parked streams. Only a stream whose EOS was sent is ever
    // returned -- this closes both the split-lock leak race and the close-before-EOS race.
    std::vector<int64_t> mark_eos_sent_and_collect(int64_t stream_id, bool is_incremental);

    // callbacks called by brpc
    int on_received_messages(StreamId id, butil::IOBuf* const messages[], size_t size) override;
    void on_idle_timeout(StreamId id) override;
    void on_closed(StreamId id) override;

    friend std::ostream& operator<<(std::ostream& ostr, const LoadStream& load_stream);

private:
    void _parse_header(butil::IOBuf* const message, PStreamHeader& hdr);
    void _dispatch(StreamId id, const PStreamHeader& hdr, butil::IOBuf* data);
    Status _append_data(const PStreamHeader& header, butil::IOBuf* data);

    void _report_result(StreamId stream, const Status& status,
                        const std::vector<int64_t>& success_tablet_ids,
                        const FailedTablets& failed_tablets, bool eos);
    void _report_schema(StreamId stream, const PStreamHeader& hdr);
    void _report_tablet_load_info(StreamId stream, int64_t index_id);
    void _collect_tablet_load_info_from_tablets(
            const std::vector<int64_t>& tablet_ids,
            google::protobuf::RepeatedPtrField<PTabletLoadRowsetInfo>* tablet_load_infos);

    // report failure for one message
    void _report_failure(StreamId stream, const Status& status, const PStreamHeader& header) {
        FailedTablets failed_tablets;
        if (header.has_tablet_id()) {
            failed_tablets.emplace_back(header.tablet_id(), status);
        }
        _report_result(stream, status, {}, failed_tablets, false);
    }

    Status _write_stream(StreamId stream, butil::IOBuf& buf);

private:
    PUniqueId _load_id;
    std::unordered_map<int64_t, IndexStreamSharedPtr> _index_streams_map;
    std::atomic<int32_t> _total_streams = 0;
    std::atomic<int32_t> _close_load_cnt = 0;
    // Only used by close_load.force_last_source, protected by _lock.
    int64_t _debug_last_close_src_id = -1;
    std::atomic<int32_t> _close_rpc_cnt = 0;
    std::atomic<int32_t> _failed_accept_cnt = 0;
    std::atomic<int32_t> _active_streams = 0;
    std::vector<PTabletID> _tablets_to_commit;
    bthread::Mutex _lock;
    std::mutex _open_streams_lock;
    std::unordered_map<int64_t, int32_t> _open_streams;
    int64_t _txn_id = 0;
    std::shared_ptr<OlapTableSchemaParam> _schema;
    bool _enable_profile = false;
    std::unique_ptr<RuntimeProfile> _profile;
    RuntimeProfile::Counter* _append_data_timer = nullptr;
    RuntimeProfile::Counter* _close_wait_timer = nullptr;
    LoadStreamMgr* _load_stream_mgr = nullptr;
    std::shared_ptr<ResourceContext> _resource_ctx;
    // Streams whose EOS has been sent and are waiting to be closed. A stream is added
    // here (under _lock) only after its _report_result() finished, and drained once
    // _all_close_load_received becomes true. Replaces the old _closing_stream_ids whose
    // registration happened in a separate lock scope from the all-received check,
    // causing a race that leaked (never-closed) streams.
    std::vector<int64_t> _eos_sent_stream_ids;
    bool _all_close_load_received = false;
    bool _is_incremental = false;
};

using LoadStreamPtr = std::shared_ptr<LoadStream>;

} // namespace doris
