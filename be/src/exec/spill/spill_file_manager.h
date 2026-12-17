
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
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/metrics/metrics.h"
#include "common/status.h"
#include "exec/spill/spill_data_dir.h"
#include "exec/spill/spill_file.h"
#include "util/stopwatch.hpp"
#include "util/threadpool.h"

namespace doris {
#include "common/compile_check_begin.h"
class RuntimeProfile;
template <typename T>
class AtomicCounter;
using IntAtomicCounter = AtomicCounter<int64_t>;
template <typename T>
class AtomicGauge;
using UIntGauge = AtomicGauge<uint64_t>;
class MetricEntity;
struct MetricPrototype;
class QueryContext;
class ResourceContext;
class RuntimeState;

class LocalSpillDataDir;
class RemoteSpillDataDir;
class SpillFileManager;
struct StorePath;

// Reconcile the byte counter for one remote spill prefix with the objects still listed there.
// Used after uncertain publication or partial deletion, never on the normal write path.
Status reconcile_remote_spill_bytes(SpillDataDir* data_dir, const io::FileSystemSPtr& fs,
                                    const std::string& dir, int64_t* accounted_bytes);

// Adapts one external writer to the same root selection, capacity accounting and query cleanup
// used by Doris spill files.
class ExternalSpillSession {
public:
    ~ExternalSpillSession();

    Status get_paths(std::vector<std::string>* paths);

    Status reserve(const std::string& path, int64_t bytes);

    void update_accounting(const std::string& path, int64_t current_bytes_delta,
                           int64_t write_bytes, int64_t read_bytes);

private:
    friend class SpillFileManager;

    ExternalSpillSession(SpillFileManager* manager, QueryContext* query_context,
                         std::string relative_path);
    bool _contains(const std::string& path) const;

    SpillFileManager* _manager;
    std::weak_ptr<QueryContext> _query_context;
    std::shared_ptr<ResourceContext> _resource_context;
    std::string _query_id;
    std::string _relative_path;
    SpillDataDir* _data_dir = nullptr;
    std::string _path;
    int64_t _accounted_bytes = 0;
    std::mutex _mutex;
};

class SpillFileManager {
public:
    ~SpillFileManager();
    // Builds the spill stores from the configuration: the remote store when
    // spill_storage_type is "remote", and one local store per configured spill path.
    explicit SpillFileManager(const std::vector<StorePath>& spill_store_paths);
    SpillFileManager(
            std::unordered_map<std::string, std::unique_ptr<SpillDataDir>>&& spill_store_map);

    // Validates the spill configuration and initializes the stores.
    Status init();

    // A negative budget uses the graceful shutdown post-delay; zero only stops the worker.
    void stop(int32_t max_work_time_ms = -1);

    // Only for callers about to _exit(): an in-flight request may outlive this wait.
    // The manager and its dependencies must remain alive. Use stop() before destruction.
    void prepare_for_fast_exit(std::chrono::milliseconds cleanup_budget);

    Status reclaim_spill_space(SpillDataDir* store, int64_t bytes, RuntimeState* state);

    // Create SpillFile and register it
    // @param relative_path  Operator-formatted path under the spill root,
    //                       e.g. "query_id/sort-node_id-task_id-unique_id"
    Status create_spill_file(const std::string& relative_path, SpillFileSPtr& spill_file);

    // Create a lazy managed session for an external spill implementation. A spill root is selected
    // and registered only when the external implementation first requests its path.
    Status create_external_spill_session(const std::string& relative_path,
                                         QueryContext* query_context,
                                         std::unique_ptr<ExternalSpillSession>* spill_session);

    /// Get a unique ID for constructing spill file paths.
    uint64_t next_id() { return id_++; }

    // Enqueue SpillFile data for background deletion.
    void delete_spill_file(SpillFileSPtr spill_file);

    // Enqueue a per-query local directory during query teardown, without filesystem I/O.
    // This also removes empty query directories and residual files left by external writers.
    // A no-op for the remote store: its spill is deleted per spill file only.
    void delete_query_spill_directory(const std::string& query_id, SpillDataDir* data_dir);

    // Take over a spill file directory for background deletion. Its objects are still stored, so
    // `charged_bytes` stay charged to `data_dir` until a retry deletes them; otherwise a
    // deletion outage would free capacity that is still in use.
    void queue_spill_directory_deletion(SpillDataDir* data_dir, io::FileSystemSPtr fs,
                                        std::string dir, int64_t charged_bytes,
                                        int64_t persisted_bytes, std::string query_id,
                                        std::vector<std::string> file_log_contexts = {});

    void gc(int32_t max_work_time_ms);

    void update_spill_write_bytes(int64_t bytes) { _spill_write_bytes_counter->increment(bytes); }

    void update_spill_read_bytes(int64_t bytes) { _spill_read_bytes_counter->increment(bytes); }

    /// Bytes successfully uploaded by spill to object storage.
    void update_spill_remote_write(int64_t bytes);

    /// Bytes and GET requests issued by spill against object storage.
    void update_spill_remote_read(int64_t bytes, int64_t get_requests);

    /// Queued cleanup requests, coalesced when GC drains a batch.
    size_t pending_delete_dir_count();

    /// Bytes of completed spill objects this process currently holds in object storage;
    /// uncommitted capacity reservations are excluded. Sent to the master FE with every disk
    /// report (cloud mode) for SHOW DATA.
    int64_t remote_spill_data_bytes();

private:
    friend class ExternalSpillSession;

    struct PendingSpillDirectory {
        int failed_count {0};
        // A query directory or the directory of one spill file.
        std::string dir;
        std::string query_id;
        SpillDataDir* data_dir {nullptr};
        // Pinned for remote spill: a later change of the spill vault must not redirect GC.
        io::FileSystemSPtr fs;
        // Bytes of the objects under `dir` still charged to `data_dir`; released once deleted.
        int64_t charged_bytes {0};
        int64_t persisted_bytes {0};
        // Per-file identities/sizes survive directory merging, until successful deletion.
        std::vector<std::string> file_log_contexts;
    };

    struct SpillGcStats {
        bool has_work = false;
        size_t backlog_dirs = 0;
        size_t deleted_dirs = 0;
        size_t deleted_files = 0;
        size_t failed_deletes = 0;
    };

    void _init_metrics();
    Status _init_spill_store_map();
    Status _init_local_spill_directories();
    void _spill_gc_thread_callback();
    void _drain_pending_deletes_until(std::chrono::steady_clock::time_point deadline);
    Status _try_delete_spill_directory(const PendingSpillDirectory& pending_directory);
    /// Process queued deletions within the GC work budget, retaining failures for retry.
    void _retry_pending_spill_directories(const MonotonicStopWatch& watch, int64_t max_work_time_ns,
                                          bool remote, SpillDataDir* local_target = nullptr,
                                          int64_t bytes = 0);
    void _gc_spill_store(LocalSpillDataDir* store_dir, const MonotonicStopWatch& watch,
                         int64_t max_work_time_ns, SpillGcStats* stats);
    /// Append without scanning the backlog; coalescing runs only on a drained GC batch.
    void _add_pending_directory(PendingSpillDirectory pending_directory);
    static std::list<PendingSpillDirectory> _coalesce_pending_directories(
            std::list<PendingSpillDirectory> pending_directories);
    Status _initialize_external_spill_session(ExternalSpillSession* spill_session);
    void _release_external_spill_session(ExternalSpillSession* spill_session);
    SpillDataDir* _get_local_store_for_spill();

    std::unordered_map<std::string, std::unique_ptr<SpillDataDir>> _spill_store_map;
    // Views of _spill_store_map by kind. With spill_storage_type=remote a BE has the remote store
    // for query spill and keeps its local stores for external writers.
    std::vector<LocalSpillDataDir*> _local_stores;
    RemoteSpillDataDir* _remote_store = nullptr;

    std::shared_ptr<Thread> _spill_gc_thread;

    // A local admission retry may wait for local GC, but never for an object-store request.
    std::mutex _local_spill_gc_mutex;
    std::mutex _remote_spill_gc_mutex;
    // Protects both queues, external directory leases, and GC wakeup/progress state.
    // Never held across filesystem I/O.
    std::mutex _pending_spill_directories_mutex;
    std::condition_variable _spill_gc_cv;
    bool _stopping_gc = false;
    bool _spill_gc_finished = false;
    std::optional<std::chrono::steady_clock::time_point> _fast_exit_deadline;
    bool _remote_gc_requested = false;
    bool _remote_gc_active = false;
    uint64_t _remote_gc_epoch = 0;
    std::list<PendingSpillDirectory> _pending_local_spill_directories;
    std::list<PendingSpillDirectory> _pending_remote_spill_directories;
    std::unordered_map<std::string, size_t> _external_spill_directory_leases;

    std::atomic_uint64_t id_ = 0;

    std::shared_ptr<MetricEntity> _entity {nullptr};

    std::unique_ptr<doris::MetricPrototype> _spill_write_bytes_metric {nullptr};
    std::unique_ptr<doris::MetricPrototype> _spill_read_bytes_metric {nullptr};

    IntAtomicCounter* _spill_write_bytes_counter {nullptr};
    IntAtomicCounter* _spill_read_bytes_counter {nullptr};

    std::unique_ptr<doris::MetricPrototype> _spill_remote_write_bytes_metric {nullptr};
    std::unique_ptr<doris::MetricPrototype> _spill_remote_read_bytes_metric {nullptr};
    std::unique_ptr<doris::MetricPrototype> _spill_remote_get_requests_metric {nullptr};
    std::unique_ptr<doris::MetricPrototype> _spill_pending_delete_dir_count_metric {nullptr};

    IntAtomicCounter* _spill_remote_write_bytes_counter {nullptr};
    IntAtomicCounter* _spill_remote_read_bytes_counter {nullptr};
    IntAtomicCounter* _spill_remote_get_requests_counter {nullptr};
    IntGauge* _spill_pending_delete_dir_count_gauge {nullptr};
};
#include "common/compile_check_end.h"
} // namespace doris
