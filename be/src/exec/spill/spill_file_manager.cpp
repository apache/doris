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

#include "exec/spill/spill_file_manager.h"

#include <bvar/bvar.h>
#include <fmt/format.h>
#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iterator>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cloud/config.h"
#include "common/config.h"
#include "common/logging.h"
#include "common/metrics/doris_metrics.h"
#include "common/spill_storage_type.h"
#include "exec/spill/local_spill_data_dir.h"
#include "exec/spill/remote_spill_data_dir.h"
#include "exec/spill/spill_file.h"
#include "io/fs/file_system.h"
#include "io/fs/local_file_system.h"
#include "runtime/query_context.h"
#include "runtime/runtime_state.h"
#include "storage/options.h"
#include "util/debug_points.h"
#include "util/pretty_printer.h"
#include "util/uid_util.h"

namespace doris {
#include "common/compile_check_begin.h"

Status reconcile_remote_spill_bytes(SpillDataDir* data_dir, const io::FileSystemSPtr& fs,
                                    const std::string& dir, int64_t* accounted_bytes) {
    DORIS_CHECK(data_dir->is_remote());
    std::vector<io::FileInfo> objects;
    bool exists = false;
    RETURN_IF_ERROR(fs->list(dir, true, &objects, &exists));
    int64_t actual_bytes = 0;
    for (const auto& object : objects) {
        if (object.is_file) {
            actual_bytes += object.file_size;
        }
    }
    const int64_t delta = actual_bytes - *accounted_bytes;
    if (delta > 0) {
        data_dir->record_persisted_bytes(delta);
    } else if (delta < 0) {
        data_dir->release_persisted_bytes(-delta);
    }
    *accounted_bytes = actual_bytes;
    return Status::OK();
}

// BE-wide object storage traffic of spill. Rates are derived by the monitoring system.
bvar::Adder<int64_t> g_spill_remote_read_bytes("spill_remote_read_bytes");
bvar::Adder<int64_t> g_spill_remote_write_bytes("spill_remote_write_bytes");
bvar::Adder<int64_t> g_spill_remote_get_requests("spill_remote_get_requests");

namespace {
std::unordered_map<std::string, std::unique_ptr<SpillDataDir>> create_spill_store_map(
        const std::vector<StorePath>& spill_store_paths) {
    std::unordered_map<std::string, std::unique_ptr<SpillDataDir>> spill_store_map;
    if (spill_storage_type::is_remote(config::spill_storage_type)) {
        // One remote store, see RemoteSpillDataDir for the object layout.
        spill_store_map.emplace(
                spill_storage_type::REMOTE,
                std::make_unique<RemoteSpillDataDir>(config::spill_remote_storage_vault_id));
    }
    // External spill sessions need native local paths even when query spill uses object
    // storage. Query spill selects the remote store; external sessions select these roots.
    for (const auto& spill_path : spill_store_paths) {
        spill_store_map.emplace(spill_path.path, std::make_unique<LocalSpillDataDir>(
                                                         spill_path.path, spill_path.capacity_bytes,
                                                         spill_path.storage_medium));
    }
    return spill_store_map;
}
} // namespace

ExternalSpillSession::ExternalSpillSession(SpillFileManager* manager, QueryContext* query_context,
                                           std::string relative_path)
        : _manager(manager),
          _query_context(query_context->weak_from_this()),
          _resource_context(query_context->resource_ctx()),
          _query_id(print_id(query_context->query_id())),
          _relative_path(std::move(relative_path)) {
    DCHECK(_manager != nullptr);
    DCHECK(!_query_context.expired());
    DCHECK(_resource_context != nullptr);
}

ExternalSpillSession::~ExternalSpillSession() {
    _manager->_release_external_spill_session(this);
}

Status ExternalSpillSession::get_paths(std::vector<std::string>* paths) {
    if (paths == nullptr) {
        return Status::InvalidArgument("External spill paths output must not be null");
    }
    std::lock_guard lock(_mutex);
    if (_data_dir == nullptr) {
        RETURN_IF_ERROR(_manager->_initialize_external_spill_session(this));
    }
    *paths = {_path};
    return Status::OK();
}

bool ExternalSpillSession::_contains(const std::string& path) const {
    return path == _path ||
           (path.size() > _path.size() && path.starts_with(_path) && path[_path.size()] == '/');
}

Status ExternalSpillSession::reserve(const std::string& path, int64_t bytes) {
    if (bytes <= 0) {
        return Status::InvalidArgument("External spill reservation must be positive: {}", bytes);
    }

    std::lock_guard lock(_mutex);
    if (_data_dir == nullptr || !_contains(path)) {
        return Status::InvalidArgument("External spill path is not managed by Doris: {}", path);
    }
    if (bytes > std::numeric_limits<int64_t>::max() - _accounted_bytes) {
        return Status::InvalidArgument("External spill reservation overflows: bytes={}", bytes);
    }
    RETURN_IF_ERROR(_data_dir->try_reserve(bytes));
    _accounted_bytes += bytes;
    return Status::OK();
}

void ExternalSpillSession::update_accounting(const std::string& path, int64_t current_bytes_delta,
                                             int64_t write_bytes, int64_t read_bytes) {
    int64_t released_bytes = 0;
    SpillDataDir* data_dir = nullptr;
    {
        std::lock_guard lock(_mutex);
        if (_data_dir == nullptr || !_contains(path)) {
            LOG(WARNING) << "Ignoring accounting for unmanaged external spill path: " << path;
            return;
        }
        data_dir = _data_dir;
        if (current_bytes_delta < 0) {
            const int64_t requested_release =
                    current_bytes_delta == std::numeric_limits<int64_t>::min()
                            ? std::numeric_limits<int64_t>::max()
                            : -current_bytes_delta;
            released_bytes = std::min(requested_release, _accounted_bytes);
            _accounted_bytes -= released_bytes;
        }
    }
    if (released_bytes > 0) {
        data_dir->release(released_bytes);
    }
    if (write_bytes > 0) {
        _resource_context->io_context()->update_spill_write_bytes_to_local_storage(write_bytes);
        _manager->update_spill_write_bytes(write_bytes);
    }
    if (read_bytes > 0) {
        _resource_context->io_context()->update_spill_read_bytes_from_local_storage(read_bytes);
        _manager->update_spill_read_bytes(read_bytes);
    }
}

SpillFileManager::~SpillFileManager() {
    // stop() performs the bounded final cleanup before filesystem teardown.
    // Remote leftovers after failed requests still require a bucket lifecycle rule.
    DorisMetrics::instance()->metric_registry()->deregister_entity(_entity);
}

SpillFileManager::SpillFileManager(const std::vector<StorePath>& spill_store_paths)
        : SpillFileManager(create_spill_store_map(spill_store_paths)) {}

SpillFileManager::SpillFileManager(
        std::unordered_map<std::string, std::unique_ptr<SpillDataDir>>&& spill_store_map)
        : _spill_store_map(std::move(spill_store_map)) {
    for (auto& [path, store] : _spill_store_map) {
        if (store->is_remote()) {
            auto* remote = dynamic_cast<RemoteSpillDataDir*>(store.get());
            DCHECK(remote != nullptr) << "remote spill store must be a RemoteSpillDataDir";
            DCHECK(_remote_store == nullptr) << "at most one remote spill store";
            _remote_store = remote;
        } else {
            auto* local = dynamic_cast<LocalSpillDataDir*>(store.get());
            DCHECK(local != nullptr) << "local spill store must be a LocalSpillDataDir";
            _local_stores.push_back(local);
        }
    }
    // init() may fail before starting GC. Every constructed manager must still own a
    // valid metric entity, including on that failure path when its destructor deregisters it.
    _init_metrics();
}

void SpillFileManager::stop(int32_t max_work_time_ms) {
    {
        std::lock_guard lock(_pending_spill_directories_mutex);
        _stopping_gc = true;
    }
    _spill_gc_cv.notify_all();
    if (_spill_gc_thread) {
        _spill_gc_thread->join();
        _spill_gc_thread.reset();
    }
    if (max_work_time_ms < 0) {
        max_work_time_ms = config::grace_shutdown_post_delay_seconds * 1000;
    }
    if (max_work_time_ms > 0) {
        _drain_pending_deletes_until(std::chrono::steady_clock::now() +
                                     std::chrono::milliseconds(max_work_time_ms));
    }
}

void SpillFileManager::prepare_for_fast_exit(std::chrono::milliseconds cleanup_budget) {
    const auto deadline = std::chrono::steady_clock::now() + cleanup_budget;
    std::unique_lock lock(_pending_spill_directories_mutex);
    _fast_exit_deadline = deadline;
    _stopping_gc = true;
    _spill_gc_cv.notify_all();
    // The same deadline includes any periodic deletion already in progress. Do not join:
    // an object-storage request can outlive the remaining shutdown budget.
    if (_spill_gc_thread) {
        _spill_gc_cv.wait_until(lock, deadline, [&] { return _spill_gc_finished; });
    }
}

void SpillFileManager::_drain_pending_deletes_until(
        std::chrono::steady_clock::time_point deadline) {
    MonotonicStopWatch watch;
    watch.start();
    const auto budget_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                   deadline - std::chrono::steady_clock::now())
                                   .count();
    if (budget_ns <= 0) {
        return;
    }
    // Only local leftovers can be picked up at startup, so prefer remote work here.
    _retry_pending_spill_directories(watch, budget_ns, true);
    if (watch.elapsed_time() < budget_ns) {
        _retry_pending_spill_directories(watch, budget_ns, false);
    }
    if (auto remaining = pending_delete_dir_count(); remaining > 0) {
        LOG(WARNING) << "Spill cleanup incomplete at shutdown: " << remaining
                     << " directories remain after the final pass";
    }
}

Status SpillFileManager::reclaim_spill_space(SpillDataDir* store, int64_t bytes,
                                             RuntimeState* state) {
    if (!store->is_remote()) {
        MonotonicStopWatch watch;
        watch.start();
        _retry_pending_spill_directories(watch, int64_t(config::spill_gc_work_time_ms) * 1000000,
                                         false, store, bytes);
        return Status::OK();
    }
    if (state == nullptr) {
        return Status::OK();
    }

    // Request a remote-only pass and leave network timeouts to the GC worker. Poll cancellation
    // even when an object-store request outlives the admission deadline.
    using namespace std::chrono_literals;
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    std::unique_lock lock(_pending_spill_directories_mutex);
    RETURN_IF_CANCELLED(state);
    if (_stopping_gc || (!_remote_gc_active && _pending_remote_spill_directories.empty())) {
        return Status::OK();
    }

    auto target_epoch = _remote_gc_epoch + 1;
    if (!_pending_remote_spill_directories.empty()) {
        // In-flight GC owns a snapshot; newly queued files need a follow-up pass.
        target_epoch += _remote_gc_active;
        _remote_gc_requested = true;
        _spill_gc_cv.notify_all();
    }
    while (!_stopping_gc && _remote_gc_epoch < target_epoch && store->reach_capacity_limit(bytes)) {
        RETURN_IF_CANCELLED(state);
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            break;
        }
        _spill_gc_cv.wait_until(lock, std::min(deadline, now + 10ms));
    }
    RETURN_IF_CANCELLED(state);
    return Status::OK();
}

Status SpillFileManager::init() {
    LOG(INFO) << "init spill stream manager";
    if (spill_storage_type::is_remote(config::spill_storage_type)) {
        if (!config::is_cloud_mode()) {
            return Status::InvalidArgument("remote spill is only supported in cloud mode");
        }
        if (config::spill_file_part_size_bytes < config::s3_write_buffer_size) {
            // Every part ends with a partially filled upload buffer that still allocates
            // s3_write_buffer_size, so tiny parts waste upload memory.
            LOG(WARNING) << "spill_file_part_size_bytes (" << config::spill_file_part_size_bytes
                         << ") is below s3_write_buffer_size (" << config::s3_write_buffer_size
                         << "); every spill part will hold a mostly empty upload buffer";
        }
        LOG(INFO) << "query spill data will be written to object storage; local spill paths "
                     "remain available to external writers that require native file paths";
    }
    RETURN_IF_ERROR(_init_spill_store_map());

    RETURN_IF_ERROR(_init_local_spill_directories());

    RETURN_IF_ERROR(Thread::create(
            "Spill", "spill_gc_thread", [this]() { this->_spill_gc_thread_callback(); },
            &_spill_gc_thread));
    LOG(INFO) << "spill gc thread started";

    return Status::OK();
}

Status SpillFileManager::_init_local_spill_directories() {
    for (auto* store : _local_stores) {
        auto gc_dir_root_dir = store->get_spill_data_gc_path();
        bool exists = true;
        RETURN_IF_ERROR(io::global_local_filesystem()->exists(gc_dir_root_dir, &exists));
        if (!exists) {
            RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(gc_dir_root_dir));
        }

        auto spill_dir = store->get_spill_data_path();
        RETURN_IF_ERROR(io::global_local_filesystem()->exists(spill_dir, &exists));
        if (!exists) {
            RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(spill_dir));
        } else {
            auto suffix = UniqueId::gen_uid().to_string();
            auto gc_dir = store->get_spill_data_gc_path(suffix);
            // Failure to quarantine the old root must fail startup; silently reusing it
            // would mix stale files with new queries. A UUID avoids GC-name collisions.
            RETURN_IF_ERROR(io::global_local_filesystem()->rename(spill_dir, gc_dir));
            RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(spill_dir));
        }
    }

    return Status::OK();
}

void SpillFileManager::_init_metrics() {
    _entity = DorisMetrics::instance()->metric_registry()->register_entity("spill",
                                                                           {{"name", "spill"}});

    _spill_write_bytes_metric = std::make_unique<doris::MetricPrototype>(
            doris::MetricType::COUNTER, doris::MetricUnit::BYTES, "spill_write_bytes");
    _spill_write_bytes_counter = (IntAtomicCounter*)(_entity->register_metric<IntAtomicCounter>(
            _spill_write_bytes_metric.get()));

    _spill_read_bytes_metric = std::make_unique<doris::MetricPrototype>(
            doris::MetricType::COUNTER, doris::MetricUnit::BYTES, "spill_read_bytes");
    _spill_read_bytes_counter = (IntAtomicCounter*)(_entity->register_metric<IntAtomicCounter>(
            _spill_read_bytes_metric.get()));

    auto register_counter = [&](std::unique_ptr<doris::MetricPrototype>& proto,
                                doris::MetricUnit unit, const char* name) {
        proto = std::make_unique<doris::MetricPrototype>(doris::MetricType::COUNTER, unit, name);
        return (IntAtomicCounter*)(_entity->register_metric<IntAtomicCounter>(proto.get()));
    };
    auto register_gauge = [&](std::unique_ptr<doris::MetricPrototype>& proto,
                              doris::MetricUnit unit, const char* name) {
        proto = std::make_unique<doris::MetricPrototype>(doris::MetricType::GAUGE, unit, name);
        return (IntGauge*)(_entity->register_metric<IntGauge>(proto.get()));
    };
    _spill_remote_write_bytes_counter = register_counter(
            _spill_remote_write_bytes_metric, doris::MetricUnit::BYTES, "spill_remote_write_bytes");
    _spill_remote_read_bytes_counter = register_counter(
            _spill_remote_read_bytes_metric, doris::MetricUnit::BYTES, "spill_remote_read_bytes");
    _spill_remote_get_requests_counter =
            register_counter(_spill_remote_get_requests_metric, doris::MetricUnit::REQUESTS,
                             "spill_remote_get_requests");
    _spill_pending_delete_dir_count_gauge =
            register_gauge(_spill_pending_delete_dir_count_metric, doris::MetricUnit::NOUNIT,
                           "spill_pending_delete_dir_count");
}

void SpillFileManager::update_spill_remote_write(int64_t bytes) {
    g_spill_remote_write_bytes << bytes;
    if (_spill_remote_write_bytes_counter != nullptr) {
        _spill_remote_write_bytes_counter->increment(bytes);
    }
}

void SpillFileManager::update_spill_remote_read(int64_t bytes, int64_t get_requests) {
    g_spill_remote_read_bytes << bytes;
    g_spill_remote_get_requests << get_requests;
    if (_spill_remote_read_bytes_counter != nullptr) {
        _spill_remote_read_bytes_counter->increment(bytes);
        _spill_remote_get_requests_counter->increment(get_requests);
    }
}

size_t SpillFileManager::pending_delete_dir_count() {
    std::lock_guard lock(_pending_spill_directories_mutex);
    return _pending_local_spill_directories.size() + _pending_remote_spill_directories.size();
}

// Retry failed query-directory deletions and clean up stale spill files.
void SpillFileManager::_spill_gc_thread_callback() {
    auto next_gc = std::chrono::steady_clock::now();
    auto schedule_periodic_gc = [&] {
        next_gc = std::chrono::steady_clock::now() +
                  std::chrono::milliseconds(config::spill_gc_interval_ms);
    };
    schedule_periodic_gc();
    while (true) {
        {
            std::unique_lock lock(_pending_spill_directories_mutex);
            _spill_gc_cv.wait_until(lock, next_gc,
                                    [&] { return _stopping_gc || _remote_gc_requested; });
            if (_stopping_gc) {
                const auto deadline = _fast_exit_deadline;
                lock.unlock();
                if (deadline) {
                    _drain_pending_deletes_until(*deadline);
                }
                lock.lock();
                _spill_gc_finished = true;
                lock.unlock();
                _spill_gc_cv.notify_all();
                return;
            }
        }
        const auto budget_ms = config::spill_gc_work_time_ms;
        if (std::chrono::steady_clock::now() < next_gc) {
            MonotonicStopWatch watch;
            watch.start();
            _retry_pending_spill_directories(watch, int64_t(budget_ms) * 1000000, true);
            continue;
        }
        gc(budget_ms);
        for (auto& [path, dir] : _spill_store_map) {
            WARN_IF_ERROR(dir->update_capacity(), "failed to refresh spill store capacity");
        }
        _spill_pending_delete_dir_count_gauge->set_value(pending_delete_dir_count());
        schedule_periodic_gc();
    }
}

Status SpillFileManager::_init_spill_store_map() {
    for (const auto& store : _spill_store_map) {
        RETURN_IF_ERROR(store.second->init());
    }

    return Status::OK();
}

SpillDataDir* SpillFileManager::_get_local_store_for_spill() {
    auto select_available = [&]() -> SpillDataDir* {
        LocalSpillDataDir* best_ssd = nullptr;
        LocalSpillDataDir* best_hdd = nullptr;
        double best_ssd_usage = 0;
        double best_hdd_usage = 0;
        for (auto* store : _local_stores) {
            if (store->reach_capacity_limit(0)) {
                continue;
            }
            const auto usage = store->get_disk_usage(0);
            if (store->storage_medium() == TStorageMedium::SSD) {
                if (best_ssd == nullptr || usage < best_ssd_usage) {
                    best_ssd = store;
                    best_ssd_usage = usage;
                }
            } else if (store->storage_medium() == TStorageMedium::HDD &&
                       (best_hdd == nullptr || usage < best_hdd_usage)) {
                best_hdd = store;
                best_hdd_usage = usage;
            }
        }
        return best_ssd != nullptr ? best_ssd : best_hdd;
    };
    if (auto* store = select_available(); store != nullptr) {
        return store;
    }
    // Consider every usable disk before making a caller wait for reclamation.
    for (auto* store : _local_stores) {
        WARN_IF_ERROR(reclaim_spill_space(store, 0, nullptr),
                      "failed to reclaim local spill space");
        if (auto* available = select_available(); available != nullptr) {
            return available;
        }
    }
    return nullptr;
}

Status SpillFileManager::create_spill_file(const std::string& relative_path,
                                           SpillFileSPtr& spill_file) {
    io::FileSystemSPtr remote_fs;
    if (_remote_store != nullptr) {
        auto status = _remote_store->ensure_ready(&remote_fs);
        if (!status.ok()) {
            LOG(WARNING) << "[spill][create] query_id="
                         << relative_path.substr(0, relative_path.find('/'))
                         << ", storage=remote, store=" << _remote_store->path()
                         << ", path=" << relative_path << ", bytes=0, parts=0, status=" << status;
            return status;
        }
    }
    // A remote file with no parts needs no capacity. Enforce the byte limit when the writer
    // knows the reservation size and can wait for GC with its query cancellation state.
    SpillDataDir* data_dir = _remote_store != nullptr ? static_cast<SpillDataDir*>(_remote_store)
                                                      : _get_local_store_for_spill();
    if (data_dir == nullptr) {
        auto status = Status::Error<ErrorCode::NO_AVAILABLE_ROOT_PATH>(
                "no available disk can be used for spill.");
        LOG(WARNING) << "[spill][create] query_id="
                     << relative_path.substr(0, relative_path.find('/'))
                     << ", storage=" << (_remote_store != nullptr ? "remote" : "local")
                     << ", fs_id=" << (remote_fs != nullptr ? remote_fs->id() : "unselected")
                     << ", path=" << relative_path << ", bytes=0, parts=0, status=" << status;
        return status;
    }

    auto fs = data_dir->is_remote() ? remote_fs : data_dir->fs();
    DORIS_CHECK(fs != nullptr);
    spill_file = std::make_shared<SpillFile>(data_dir, std::move(fs), relative_path);
    return Status::OK();
}

Status SpillFileManager::create_external_spill_session(
        const std::string& relative_path, QueryContext* query_context,
        std::unique_ptr<ExternalSpillSession>* spill_session) {
    if (query_context == nullptr || spill_session == nullptr) {
        return Status::InvalidArgument(
                "External spill session requires QueryContext and output session");
    }

    spill_session->reset(new ExternalSpillSession(this, query_context, relative_path));
    return Status::OK();
}

Status SpillFileManager::_initialize_external_spill_session(ExternalSpillSession* spill_session) {
    auto query_context = spill_session->_query_context.lock();
    if (query_context == nullptr) {
        return Status::Cancelled("Query ended before the external spill session was initialized");
    }
    auto* data_dir = _get_local_store_for_spill();
    if (data_dir == nullptr) {
        return Status::Error<ErrorCode::NO_AVAILABLE_ROOT_PATH>(
                "external spill requires an available local spill root");
    }

    const auto query_dir = data_dir->get_spill_data_path(spill_session->_query_id);
    {
        // QueryContext teardown uses the regular pending-deletion path while this lease is live.
        std::lock_guard lock(_pending_spill_directories_mutex);
        ++_external_spill_directory_leases[query_dir];
    }
    query_context->record_spill_data_dir(data_dir);
    spill_session->_data_dir = data_dir;
    spill_session->_path = query_dir + "/" + spill_session->_relative_path;
    return Status::OK();
}

void SpillFileManager::_release_external_spill_session(ExternalSpillSession* spill_session) {
    std::lock_guard session_lock(spill_session->_mutex);
    if (spill_session->_data_dir == nullptr) {
        return;
    }

    if (spill_session->_accounted_bytes > 0) {
        // External implementations own their logical reservations; query-directory GC cleans
        // any files they leave behind after their callbacks release the directory lease.
        spill_session->_data_dir->release(spill_session->_accounted_bytes);
        spill_session->_accounted_bytes = 0;
    }

    const auto query_dir = spill_session->_data_dir->get_spill_data_path(spill_session->_query_id);
    std::lock_guard directory_lock(_pending_spill_directories_mutex);
    auto it = _external_spill_directory_leases.find(query_dir);
    DORIS_CHECK(it != _external_spill_directory_leases.end());
    DORIS_CHECK_GT(it->second, 0);
    if (--it->second == 0) {
        _external_spill_directory_leases.erase(it);
    }
}

void SpillFileManager::delete_spill_file(SpillFileSPtr spill_file) {
    if (!spill_file) {
        LOG(WARNING) << "[spill][delete] null spill_file";
        return;
    }
    spill_file->gc();
}

void SpillFileManager::delete_query_spill_directory(const std::string& query_id,
                                                    SpillDataDir* data_dir) {
    if (data_dir->is_remote()) {
        // Remote spill is deleted per spill file, when the SpillFile is destroyed (retried by the
        // GC thread when that failed); nothing is deleted by directory on object storage.
        return;
    }
    PendingSpillDirectory pending_directory {
            .failed_count = 0,
            .dir = data_dir->get_spill_data_path(query_id),
            .query_id = query_id,
            .data_dir = data_dir,
            .fs = data_dir->fs(),
            .charged_bytes = 0,
            .persisted_bytes = 0,
            .file_log_contexts = {},
    };

    _add_pending_directory(std::move(pending_directory));
}

void SpillFileManager::queue_spill_directory_deletion(SpillDataDir* data_dir, io::FileSystemSPtr fs,
                                                      std::string dir, int64_t charged_bytes,
                                                      int64_t persisted_bytes, std::string query_id,
                                                      std::vector<std::string> file_log_contexts) {
    _add_pending_directory({.failed_count = 0,
                            .dir = std::move(dir),
                            .query_id = std::move(query_id),
                            .data_dir = data_dir,
                            .fs = std::move(fs),
                            .charged_bytes = charged_bytes,
                            .persisted_bytes = persisted_bytes,
                            .file_log_contexts = std::move(file_log_contexts)});
}

void SpillFileManager::_add_pending_directory(PendingSpillDirectory pending_directory) {
    // Normal SpillFile teardown uses this path too. A sibling-heavy backlog must not make
    // each producer scan all earlier entries while holding the shared queue mutex.
    std::lock_guard lock(_pending_spill_directories_mutex);
    auto& queue = pending_directory.data_dir->is_remote() ? _pending_remote_spill_directories
                                                          : _pending_local_spill_directories;
    queue.emplace_back(std::move(pending_directory));
}

std::list<SpillFileManager::PendingSpillDirectory> SpillFileManager::_coalesce_pending_directories(
        std::list<PendingSpillDirectory> pending_directories) {
    using DirectoryIterator = std::list<PendingSpillDirectory>::iterator;
    struct IndexedDirectory {
        DirectoryIterator entry;
        bool emitted = false;
    };
    using DirectoryIndex = std::unordered_map<std::string_view, IndexedDirectory>;
    std::list<PendingSpillDirectory> coalesced;
    // Keep absorbed nodes alive until the index is destroyed: its string_views borrow dir.
    std::list<PendingSpillDirectory> absorbed;
    std::unordered_map<SpillDataDir*, std::unordered_map<io::FileSystem*, DirectoryIndex>> indices;
    for (auto it = pending_directories.begin(); it != pending_directories.end(); ++it) {
        indices[it->data_dir][it->fs.get()].try_emplace(it->dir, IndexedDirectory {.entry = it});
    }
    while (!pending_directories.empty()) {
        auto current = pending_directories.begin();
        auto& index = indices.at(current->data_dir).at(current->fs.get());
        const std::string_view dir = current->dir;
        auto* root = &index.at(dir);
        // Search component-boundary ancestors, not the backlog. Indexing the whole batch
        // first also finds a parent enqueued after its children. For q/run-1 and q/run-10,
        // neither is an ancestor; only an indexed q can absorb both.
        for (auto slash = dir.find('/'); slash != std::string_view::npos;
             slash = dir.find('/', slash + 1)) {
            if (auto it = index.find(dir.substr(0, slash)); it != index.end()) {
                root = &it->second;
                break;
            }
        }
        if (!root->emitted) {
            // Emit groups at their first encountered member, not in path/hash order, so a
            // time-sliced retry still puts untried directories before earlier failures.
            coalesced.splice(coalesced.end(), pending_directories, root->entry);
            root->emitted = true;
        }
        auto& ancestor = *root->entry;
        // A duplicate/descendant contributes its metadata once; the root already carries
        // its own charge and must not add itself after being spliced to coalesced.
        if (&ancestor != &*current) {
            ancestor.charged_bytes += current->charged_bytes;
            ancestor.persisted_bytes += current->persisted_bytes;
            ancestor.failed_count = std::max(ancestor.failed_count, current->failed_count);
            ancestor.file_log_contexts.insert(
                    ancestor.file_log_contexts.end(),
                    std::make_move_iterator(current->file_log_contexts.begin()),
                    std::make_move_iterator(current->file_log_contexts.end()));
            absorbed.splice(absorbed.end(), pending_directories, current);
        }
    }
    return coalesced;
}

Status SpillFileManager::_try_delete_spill_directory(
        const PendingSpillDirectory& pending_directory) {
    {
        std::lock_guard lock(_pending_spill_directories_mutex);
        if (_external_spill_directory_leases.contains(pending_directory.dir)) {
            return Status::InternalError("external spill directory is still in use: {}",
                                         pending_directory.dir);
        }
    }
    DBUG_EXECUTE_IF("fault_inject::spill_file_manager::delete_query_spill_directory", {
        return Status::Error<INTERNAL_ERROR>("injected query spill directory deletion failure");
    });
    // Every pending directory was written through the store, which was ready by then and
    // never goes back.
    auto fs = pending_directory.fs != nullptr ? pending_directory.fs
                                              : pending_directory.data_dir->fs();
    DORIS_CHECK(fs != nullptr) << "spill store " << pending_directory.data_dir->path()
                               << " is not ready";
    DBUG_EXECUTE_IF("fault_inject::spill_file::gc",
                    { return Status::Error<INTERNAL_ERROR>("fault_inject spill_file gc failed"); });
    auto status = fs->delete_directory(pending_directory.dir);
    if (status.ok()) {
        pending_directory.data_dir->record_spill_file_deleted(
                pending_directory.file_log_contexts.size());
        for (const auto& file_context : pending_directory.file_log_contexts) {
            LOG(INFO) << "[spill][delete] " << file_context << ", cleanup="
                      << (pending_directory.data_dir->is_remote() ? "object_prefix" : "directory")
                      << ", retry_count=" << pending_directory.failed_count << ", status=OK";
        }
        if (pending_directory.file_log_contexts.empty()) {
            LOG(INFO) << "[spill][delete_directory] query_id=" << pending_directory.query_id
                      << ", storage="
                      << (pending_directory.data_dir->is_remote() ? "remote" : "local")
                      << ", fs_id=" << fs->id() << ", path=" << pending_directory.dir
                      << ", retry_count=" << pending_directory.failed_count << ", status=OK";
        }
    }
    return status;
}

void SpillFileManager::_retry_pending_spill_directories(const MonotonicStopWatch& watch,
                                                        int64_t max_work_time_ns, bool remote,
                                                        SpillDataDir* local_target, int64_t bytes) {
    std::lock_guard gc_lock(remote ? _remote_spill_gc_mutex : _local_spill_gc_mutex);
    if (local_target != nullptr && !local_target->reach_capacity_limit(bytes)) {
        return;
    }
    auto& queue = remote ? _pending_remote_spill_directories : _pending_local_spill_directories;
    std::list<PendingSpillDirectory> pending_directories;
    bool admission_requested = false;
    {
        std::lock_guard lock(_pending_spill_directories_mutex);
        if (queue.empty() && (!remote || !_remote_gc_requested)) {
            return;
        }
        if (remote) {
            admission_requested = std::exchange(_remote_gc_requested, false);
            _remote_gc_active = true;
        }
        if (local_target == nullptr) {
            pending_directories.swap(queue);
        } else {
            for (auto it = queue.begin(); it != queue.end();) {
                auto current = it++;
                if (current->data_dir == local_target) {
                    pending_directories.splice(pending_directories.end(), queue, current);
                }
            }
        }
    }
    DBUG_EXECUTE_IF("fault_inject::spill_file_manager::retry_pending_spill_directories_after_drain",
                    { DBUG_RUN_CALLBACK(); });

    // Index/coalesce only the owned batch, outside the producer mutex.
    pending_directories = _coalesce_pending_directories(std::move(pending_directories));
    if (local_target != nullptr || admission_requested) {
        // An empty/unrelated directory must not spend the single guaranteed admission attempt.
        std::list<PendingSpillDirectory> uncharged;
        for (auto it = pending_directories.begin(); it != pending_directories.end();) {
            auto current = it++;
            if (current->charged_bytes == 0) {
                uncharged.splice(uncharged.end(), pending_directories, current);
            }
        }
        pending_directories.splice(pending_directories.end(), uncharged);
    }
    // Limit repeated warnings for a persistently unavailable directory while retaining it for
    // every subsequent retry.
    std::list<PendingSpillDirectory> untried_directories;
    std::list<PendingSpillDirectory> failed_directories;
    size_t tried = 0;
    while (!pending_directories.empty()) {
        auto current = pending_directories.begin();
        auto& pending_directory = *current;
        // A remote deletion can wait for a request timeout: after the time slice is used up the
        // remaining directories are queued again without being tried, ahead of the ones that
        // just failed, so that a slow failing directory cannot starve the others.
        if (tried > 0 &&
            (watch.elapsed_time() >= max_work_time_ns ||
             (local_target != nullptr && !local_target->reach_capacity_limit(bytes)))) {
            untried_directories.splice(untried_directories.end(), pending_directories);
            break;
        }
        ++tried;
        auto status = _try_delete_spill_directory(pending_directory);
        if (status.ok()) {
            pending_directory.data_dir->release(pending_directory.charged_bytes);
            pending_directory.data_dir->release_persisted_bytes(pending_directory.persisted_bytes);
            pending_directories.erase(current);
            continue;
        }

        if (pending_directory.data_dir->is_remote()) {
            const int64_t previous_persisted_bytes = pending_directory.persisted_bytes;
            auto reconcile_status = reconcile_remote_spill_bytes(
                    pending_directory.data_dir, pending_directory.fs, pending_directory.dir,
                    &pending_directory.persisted_bytes);
            if (reconcile_status.ok()) {
                // Only a successful listing confirms reclamation. Never release more than
                // the remaining reservation, or release the same deleted bytes twice.
                const int64_t reclaimed =
                        std::min(pending_directory.charged_bytes,
                                 std::max(int64_t(0), previous_persisted_bytes -
                                                              pending_directory.persisted_bytes));
                pending_directory.data_dir->release(reclaimed);
                pending_directory.charged_bytes -= reclaimed;
            } else {
                LOG_EVERY_T(WARNING, 60)
                        << "failed to reconcile remote spill bytes after deletion, query_id="
                        << pending_directory.query_id << ", fs_id=" << pending_directory.fs->id()
                        << ", path=" << pending_directory.dir << ", status=" << reconcile_status;
            }
        }

        ++pending_directory.failed_count;
        LOG_EVERY_T(WARNING, 60) << "[spill][delete_retry] query_id=" << pending_directory.query_id
                                 << ", storage="
                                 << (pending_directory.data_dir->is_remote() ? "remote" : "local")
                                 << ", fs_id="
                                 << (pending_directory.fs != nullptr
                                             ? pending_directory.fs->id()
                                             : pending_directory.data_dir->fs()->id())
                                 << ", path=" << pending_directory.dir
                                 << ", charged_bytes=" << pending_directory.charged_bytes
                                 << ", persisted_bytes=" << pending_directory.persisted_bytes
                                 << ", files=" << pending_directory.file_log_contexts.size()
                                 << ", failed_attempts=" << pending_directory.failed_count
                                 << ", status=" << status;
        failed_directories.splice(failed_directories.end(), pending_directories, current);
    }

    // Return complete batches in constant time under the mutex. Requests enqueued while
    // GC was doing I/O remain intact and will coalesce with these retries on the next pass.
    untried_directories.splice(untried_directories.end(), failed_directories);
    {
        std::lock_guard lock(_pending_spill_directories_mutex);
        queue.splice(queue.begin(), untried_directories);
        if (remote) {
            _remote_gc_active = false;
            ++_remote_gc_epoch;
        }
    }
    if (remote) {
        _spill_gc_cv.notify_all();
    }
}

void SpillFileManager::gc(int32_t max_work_time_ms) {
    bool has_work = false;
    int64_t max_work_time_ns = max_work_time_ms * 1000L * 1000L;
    MonotonicStopWatch watch;
    watch.start();
    std::vector<std::string> store_summaries;
    Defer defer {[&]() {
        if (has_work) {
            std::string msg(
                    fmt::format("spill gc time: {}",
                                PrettyPrinter::print(watch.elapsed_time(), TUnit::TIME_NS)));
            msg += ", spill storage:\n";
            for (const auto& summary : store_summaries) {
                msg += "    " + summary;
                msg += "\n";
            }
            LOG(INFO) << msg;
        }
    }};
    _retry_pending_spill_directories(watch, max_work_time_ns, false);
    _retry_pending_spill_directories(watch, max_work_time_ns, true);
    for (auto* store_dir : _local_stores) {
        SpillGcStats stats;
        _gc_spill_store(store_dir, watch, max_work_time_ns, &stats);
        has_work |= stats.has_work;
        store_summaries.emplace_back(fmt::format(
                "{}, gc backlog: {} query dirs, deleted this round: {} dirs, {} files, failed: {}",
                store_dir->debug_string(), stats.backlog_dirs, stats.deleted_dirs,
                stats.deleted_files, stats.failed_deletes));
    }
}

void SpillFileManager::_gc_spill_store(LocalSpillDataDir* store_dir,
                                       const MonotonicStopWatch& watch, int64_t max_work_time_ns,
                                       SpillGcStats* stats) {
    std::string gc_root_dir = store_dir->get_spill_data_gc_path();
    std::error_code ec;
    bool exists = std::filesystem::exists(gc_root_dir, ec);
    if (ec || !exists) {
        return;
    }
    std::vector<io::FileInfo> dirs;
    auto st = io::global_local_filesystem()->list(gc_root_dir, false, &dirs, &exists);
    if (!st.ok()) {
        return;
    }

    auto delete_entry = [&](const std::string& abs_path, bool is_file) {
        Status delete_st = is_file ? io::global_local_filesystem()->delete_file(abs_path)
                                   : io::global_local_filesystem()->delete_directory(abs_path);
        if (!delete_st.ok()) {
            ++stats->failed_deletes;
            LOG_EVERY_T(WARNING, 60) << fmt::format("failed to delete spill gc entry {}: {}",
                                                    abs_path, delete_st.to_string());
            return false;
        }
        if (is_file) {
            ++stats->deleted_files;
        } else {
            ++stats->deleted_dirs;
        }
        return true;
    };

    for (const auto& dir : dirs) {
        stats->has_work = true;
        if (dir.is_file) {
            continue;
        }
        ++stats->backlog_dirs;
        std::string abs_dir = fmt::format("{}/{}", gc_root_dir, dir.file_name);
        std::vector<io::FileInfo> files;
        st = io::global_local_filesystem()->list(abs_dir, false, &files, &exists);
        if (!st.ok()) {
            continue;
        }
        if (files.empty()) {
            if (delete_entry(abs_dir, false)) {
                --stats->backlog_dirs;
            }
            continue;
        }

        for (const auto& file : files) {
            auto abs_file_path = fmt::format("{}/{}", abs_dir, file.file_name);
            delete_entry(abs_file_path, file.is_file);
            if (watch.elapsed_time() > max_work_time_ns) {
                break;
            }
        }
    }
}

int64_t SpillFileManager::remote_spill_data_bytes() {
    return _remote_store != nullptr ? _remote_store->get_persisted_bytes() : 0;
}

#include "common/compile_check_end.h"
} // namespace doris
