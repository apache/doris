// // Licensed to the Apache Software Foundation (ASF) under one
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

#include <brpc/server.h>

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>

#include "common/metric.h"
#include "meta-store/txn_kv.h"

namespace doris::cloud {

class InstanceSnapshotMeta;
class MetaServerInstanceWatcher;
class MetaServerRegister;
class ResourceManager;

class MetaServer {
public:
    MetaServer(std::shared_ptr<TxnKv> txn_kv);
    ~MetaServer() = default;

    /**
     * Starts to listen and server
     *
     * return 0 for success otherwise failure
     */
    int start(brpc::Server* server);

    void stop();

private:
    std::shared_ptr<TxnKv> txn_kv_;
    std::unique_ptr<MetaServerRegister> server_register_;
    std::unique_ptr<MetaServerInstanceWatcher> instance_watcher_;
};

class ServiceRegistryPB;

class MetaServerRegister {
public:
    MetaServerRegister(std::shared_ptr<TxnKv> txn_kv);
    ~MetaServerRegister();

    /**
     * Starts registering
     *
     * @return 0 on success, otherwise failure.
     */
    int start();

    /**
     * Notifies all the threads to quit and stop registering current server.
     * TODO(gavin): should we remove the server from the registry list actively
     *              when we call stop().
     */
    void stop();

private:
    /**
     * Prepares registry with given existing registry. If the server already
     * exists in the registry list, update mtime and lease, otherwise create a
     * new item for the server in the registry list.
     *
     * @param reg input and output param
     */
    void prepare_registry(ServiceRegistryPB* reg);

private:
    std::unique_ptr<std::thread> register_thread_;
    std::atomic<int> running_;
    std::mutex mtx_;
    std::condition_variable cv_;
    std::string id_;

    std::shared_ptr<TxnKv> txn_kv_; // Relies on other members, must be the
                                    // first to destruct
};

// Watches instance updates and notifies caches to refresh instance info
class MetaServerInstanceWatcher {
public:
    MetaServerInstanceWatcher(std::shared_ptr<TxnKv> txn_kv,
                              std::shared_ptr<ResourceManager> resource_manager,
                              std::shared_ptr<InstanceSnapshotMeta> snapshot_meta = nullptr)
            : running_(0),
              resource_manager_(std::move(resource_manager)),
              snapshot_meta_(std::move(snapshot_meta)),
              txn_kv_(std::move(txn_kv)) {}
    ~MetaServerInstanceWatcher();

    MetaServerInstanceWatcher(const MetaServerInstanceWatcher&) = delete;
    MetaServerInstanceWatcher& operator=(const MetaServerInstanceWatcher&) = delete;

    /**
     * Starts watching instance updates
     *
     * @return 0 on success, otherwise failure.
     */
    int start();

    /**
     * Notifies all the threads to quit
     */
    void stop();

private:
    void watch_instance_loop();

    TxnErrorCode watch_instance(std::unordered_map<std::string, std::string>& instance_kvs_,
                                std::string& original_value);

    // Scans all instance info and notify resource manager to refresh instance info
    // if there is any update.
    TxnErrorCode scan_and_notify_instance_updates(
            std::unordered_map<std::string, std::string>& instance_kvs_);

    TxnErrorCode trigger_instance_watch();

    std::thread instance_watch_thread_;
    std::atomic<int> running_;
    std::mutex mtx_;
    std::condition_variable cv_;

    std::shared_ptr<ResourceManager> resource_manager_;
    std::shared_ptr<InstanceSnapshotMeta> snapshot_meta_;
    std::shared_ptr<TxnKv> txn_kv_; // Relies on other members, must be the
                                    // first to destruct
};

} // namespace doris::cloud
