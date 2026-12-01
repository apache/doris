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
#include <filesystem>
#include <iterator>
#include <limits>
#include <memory>
#include <random>
#include <string>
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
#include "storage/options.h"
#include "util/debug_points.h"
#include "util/pretty_printer.h"
#include "util/time.h"
#include "util/uid_util.h"

namespace doris {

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
        spill_store_map.emplace(spill_storage_type::S3, std::make_unique<RemoteSpillDataDir>(
                                                                config::spill_s3_storage_vault_id));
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
    // QueryContext destruction can still queue failed deletions after stop(), for example while
    // VDataStreamMgr is being destroyed. Retry them once more before dropping the in-memory state.
    // A local directory that still cannot be deleted remains under the active spill root and is
    // moved to the GC root by init() after restart; remote objects are left to the lifecycle rule
    // of the bucket.
    _retry_pending_local_spill_directories();
    DorisMetrics::instance()->metric_registry()->deregister_entity(_entity);
}

SpillFileManager::SpillFileManager(const std::vector<StorePath>& spill_store_paths)
        : SpillFileManager(create_spill_store_map(spill_store_paths)) {}

SpillFileManager::SpillFileManager(
        std::unordered_map<std::string, std::unique_ptr<SpillDataDir>>&& spill_store_map)
        : _spill_store_map(std::move(spill_store_map)), _stop_background_threads_latch(1) {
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
}

void SpillFileManager::stop() {
    _stop_background_threads_latch.count_down();
    if (_spill_gc_thread) {
        _spill_gc_thread->join();
    }
    // The GC thread may observe the stop latch before processing a recently queued failed deletion.
    // Retry the pending directories after the thread exits; later failures get one final retry in
    // the destructor. Neither retries remote directories, so that an unavailable object store does
    // not delay shutdown; they stay queued for a later gc() and are otherwise left to the
    // lifecycle rule of the bucket.
    _retry_pending_local_spill_directories();
}

Status SpillFileManager::init() {
    LOG(INFO) << "init spill stream manager";
    if (spill_storage_type::is_remote(config::spill_storage_type)) {
        if (!config::is_cloud_mode()) {
            return Status::InvalidArgument("spill_storage_type=s3 is only supported in cloud mode");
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

    _init_metrics();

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
            auto suffix = ToStringFromUnixMillis(UnixMillis());
            auto gc_dir = store->get_spill_data_gc_path(suffix);
            if (std::filesystem::exists(gc_dir)) {
                LOG(WARNING) << "gc dir already exists: " << gc_dir;
            }
            (void)io::global_local_filesystem()->rename(spill_dir, gc_dir);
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
    return _pending_spill_directories.size();
}

// Retry failed query-directory deletions and clean up stale spill files.
void SpillFileManager::_spill_gc_thread_callback() {
    while (!_stop_background_threads_latch.wait_for(
            std::chrono::milliseconds(config::spill_gc_interval_ms))) {
        gc(config::spill_gc_work_time_ms);
        for (auto& [path, dir] : _spill_store_map) {
            static_cast<void>(dir->update_capacity());
        }
        if (_spill_pending_delete_dir_count_gauge != nullptr) {
            _spill_pending_delete_dir_count_gauge->set_value(pending_delete_dir_count());
        }
    }
}

Status SpillFileManager::_init_spill_store_map() {
    for (const auto& store : _spill_store_map) {
        RETURN_IF_ERROR(store.second->init());
    }

    return Status::OK();
}

std::vector<SpillDataDir*> SpillFileManager::_get_stores_for_spill(
        TStorageMedium::type storage_medium) {
    if (_remote_store != nullptr) {
        // Query spill always uses object storage in S3 mode. Local roots are reserved for
        // external writers that need native file paths.
        if (_remote_store->reach_capacity_limit(0)) {
            return {};
        }
        return {_remote_store};
    }
    return _get_local_stores_for_spill(storage_medium);
}

std::vector<SpillDataDir*> SpillFileManager::_get_local_stores_for_spill(
        TStorageMedium::type storage_medium) {
    std::vector<std::pair<SpillDataDir*, double>> stores_with_usage;
    for (auto* store : _local_stores) {
        if (store->storage_medium() == storage_medium && !store->reach_capacity_limit(0)) {
            stores_with_usage.emplace_back(store, store->get_disk_usage(0));
        }
    }
    if (stores_with_usage.empty()) {
        return {};
    }

    std::ranges::sort(stores_with_usage, [](auto&& a, auto&& b) { return a.second < b.second; });

    // Shuffle the disks that are effectively as empty as the emptiest one, so concurrent
    // callers do not all land on the same disk.
    //
    // _get_disk_usage() is derived from SpillDataDir::_available_bytes, which is only
    // refreshed by the GC thread every config::spill_gc_interval_ms (2s by default). Within
    // that window every caller computes an identical usage vector, sorts it identically and
    // would otherwise pick an identical winner -- so all spill files created during those
    // two seconds pile onto one disk while the others stay idle. Randomizing among the
    // near-equal head of the list keeps the "prefer the emptiest disk" intent (a disk that
    // is genuinely emptier by more than the band still wins outright) while spreading load
    // across disks whose usage only differs by sampling noise.
    const double lowest_usage = stores_with_usage.front().second;
    auto equally_empty_end =
            std::ranges::find_if(stores_with_usage, [lowest_usage](const auto& entry) {
                return entry.second > lowest_usage + USAGE_EQUIVALENCE_BAND;
            });
    std::shuffle(stores_with_usage.begin(), equally_empty_end, _rng_for_store_selection());

    std::vector<SpillDataDir*> stores;
    for (const auto& [store, _] : stores_with_usage) {
        stores.emplace_back(store);
    }
    return stores;
}

std::mt19937& SpillFileManager::_rng_for_store_selection() {
    // Thread-local so concurrent callers draw independent permutations without contending
    // on a shared generator.
    static thread_local std::mt19937 rng(std::random_device {}());
    return rng;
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
    auto data_dirs = _get_stores_for_spill(TStorageMedium::type::SSD);
    if (data_dirs.empty()) {
        data_dirs = _get_stores_for_spill(TStorageMedium::type::HDD);
    }
    if (data_dirs.empty()) {
        auto status = Status::Error<ErrorCode::NO_AVAILABLE_ROOT_PATH>(
                "no available disk can be used for spill.");
        LOG(WARNING) << "[spill][create] query_id="
                     << relative_path.substr(0, relative_path.find('/'))
                     << ", storage=" << (_remote_store != nullptr ? "remote" : "local")
                     << ", fs_id=" << (remote_fs != nullptr ? remote_fs->id() : "unselected")
                     << ", path=" << relative_path << ", bytes=0, parts=0, status=" << status;
        return status;
    }

    // Select the first available data dir (sorted by usage ascending, with the
    // equally-empty head shuffled -- see _get_stores_for_spill)
    SpillDataDir* data_dir = data_dirs.front();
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
    auto* data_dir = _get_local_store_for_external_spill();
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
        // Match SpillFile::gc(): QueryContext owns physical cleanup and its retry path, while the
        // writer releases logical usage when its lifetime ends.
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

SpillDataDir* SpillFileManager::_get_local_store_for_external_spill() {
    // External writers use native filesystem paths, not Doris FileSystem objects.
    auto data_dirs = _get_local_stores_for_spill(TStorageMedium::type::SSD);
    if (data_dirs.empty()) {
        data_dirs = _get_local_stores_for_spill(TStorageMedium::type::HDD);
    }
    // Select the first available data dir (sorted by usage ascending).
    return data_dirs.empty() ? nullptr : data_dirs.front();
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
            .fs = nullptr,
            .charged_bytes = 0,
            .persisted_bytes = 0,
            .file_log_contexts = {},
    };

    auto status = _try_delete_spill_directory(pending_directory);
    if (!status.ok()) {
        LOG(WARNING) << "[spill][delete_query] query_id=" << query_id
                     << ", storage=local, path=" << pending_directory.dir
                     << ", retry_queued=true, status=" << status;
        ++pending_directory.failed_count;
        _add_pending_directory(std::move(pending_directory));
    }
}

void SpillFileManager::retry_spill_directory_deletion(SpillDataDir* data_dir, io::FileSystemSPtr fs,
                                                      std::string dir, int64_t charged_bytes,
                                                      int64_t persisted_bytes, std::string query_id,
                                                      std::vector<std::string> file_log_contexts) {
    _add_pending_directory({.failed_count = 1,
                            .dir = std::move(dir),
                            .query_id = std::move(query_id),
                            .data_dir = data_dir,
                            .fs = std::move(fs),
                            .charged_bytes = charged_bytes,
                            .persisted_bytes = persisted_bytes,
                            .file_log_contexts = std::move(file_log_contexts)});
}

void SpillFileManager::_add_pending_directory(PendingSpillDirectory pending_directory) {
    auto is_under = [](const std::string& dir, const std::string& ancestor) {
        return dir.size() > ancestor.size() && dir.starts_with(ancestor) &&
               dir[ancestor.size()] == '/';
    };
    std::lock_guard lock(_pending_spill_directories_mutex);
    for (auto& pending : _pending_spill_directories) {
        if (pending.data_dir == pending_directory.data_dir && pending.fs == pending_directory.fs &&
            (pending.dir == pending_directory.dir ||
             is_under(pending_directory.dir, pending.dir))) {
            // Deleting the pending ancestor deletes these objects too.
            pending.charged_bytes += pending_directory.charged_bytes;
            pending.persisted_bytes += pending_directory.persisted_bytes;
            pending.file_log_contexts.insert(
                    pending.file_log_contexts.end(),
                    std::make_move_iterator(pending_directory.file_log_contexts.begin()),
                    std::make_move_iterator(pending_directory.file_log_contexts.end()));
            return;
        }
    }
    std::erase_if(_pending_spill_directories, [&](const PendingSpillDirectory& pending) {
        if (pending.data_dir == pending_directory.data_dir && pending.fs == pending_directory.fs &&
            is_under(pending.dir, pending_directory.dir)) {
            pending_directory.charged_bytes += pending.charged_bytes;
            pending_directory.persisted_bytes += pending.persisted_bytes;
            pending_directory.file_log_contexts.insert(pending_directory.file_log_contexts.end(),
                                                       pending.file_log_contexts.begin(),
                                                       pending.file_log_contexts.end());
            return true;
        }
        return false;
    });
    _pending_spill_directories.emplace_back(std::move(pending_directory));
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

void SpillFileManager::_retry_pending_local_spill_directories() {
    MonotonicStopWatch watch;
    watch.start();
    _retry_pending_spill_directories(watch, std::numeric_limits<int64_t>::max(),
                                     /*retry_remote=*/false);
}

void SpillFileManager::_retry_pending_spill_directories(const MonotonicStopWatch& watch,
                                                        int64_t max_work_time_ns,
                                                        bool retry_remote) {
    std::vector<PendingSpillDirectory> pending_directories;
    {
        std::lock_guard lock(_pending_spill_directories_mutex);
        pending_directories.swap(_pending_spill_directories);
    }
    DBUG_EXECUTE_IF("fault_inject::spill_file_manager::retry_pending_spill_directories_after_drain",
                    { DBUG_RUN_CALLBACK(); });

    // Limit repeated warnings for a persistently unavailable directory while retaining it for
    // every subsequent retry.
    std::vector<PendingSpillDirectory> untried_directories;
    std::vector<PendingSpillDirectory> failed_directories;
    size_t tried = 0;
    for (auto& pending_directory : pending_directories) {
        // A remote deletion can wait for a request timeout: after the time slice is used up the
        // remaining directories are queued again without being tried, ahead of the ones that
        // just failed, so that a slow failing directory cannot starve the others.
        if ((!retry_remote && pending_directory.data_dir->is_remote()) ||
            (tried > 0 && watch.elapsed_time() >= max_work_time_ns)) {
            untried_directories.emplace_back(std::move(pending_directory));
            continue;
        }
        ++tried;
        auto status = _try_delete_spill_directory(pending_directory);
        if (status.ok()) {
            pending_directory.data_dir->release(pending_directory.charged_bytes);
            pending_directory.data_dir->release_persisted_bytes(pending_directory.persisted_bytes);
            continue;
        }

        if (pending_directory.data_dir->is_remote()) {
            auto reconcile_status = reconcile_remote_spill_bytes(
                    pending_directory.data_dir, pending_directory.fs, pending_directory.dir,
                    &pending_directory.persisted_bytes);
            if (!reconcile_status.ok()) {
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
        failed_directories.emplace_back(std::move(pending_directory));
    }

    // The directories kept are already merged with each other, so they go back as one batch;
    // only the ones queued while this pass ran are merged into them one by one. A backlog of
    // many spill-file prefixes (an outage during a partitioned spill) thus costs one rescan
    // per new entry, not one per kept entry.
    std::vector<PendingSpillDirectory> queued_meanwhile;
    {
        std::lock_guard lock(_pending_spill_directories_mutex);
        queued_meanwhile.swap(_pending_spill_directories);
        _pending_spill_directories = std::move(untried_directories);
        _pending_spill_directories.insert(_pending_spill_directories.end(),
                                          std::make_move_iterator(failed_directories.begin()),
                                          std::make_move_iterator(failed_directories.end()));
    }
    for (auto& pending_directory : queued_meanwhile) {
        _add_pending_directory(std::move(pending_directory));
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
    _retry_pending_spill_directories(watch, max_work_time_ns, /*retry_remote=*/true);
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

} // namespace doris
