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

#include <optional>
#include <string>
#include <utility>

namespace doris::io {

int inode_used_percentage(unsigned long long inode_total, unsigned long long inode_free);

// How full the filesystem holding `path` is: (space used %, inodes used %), both rounded up as
// df(1) rounds them. Returns statfs()'s result and fills `percent` only when that is 0.
// BlockFileCache::check_disk_resource_limit() and check_need_evict_cache_in_advance() decide
// from these two numbers whether the cache must stop growing and evict ahead of demand.
int disk_used_percentage(const std::string& path, std::pair<int, int>* percent);

#ifdef BE_TEST
// Unit tests must not depend on how full the disk of the machine running them is. Left to
// statfs(), a cache whose directory sits on a 90% full disk enters disk resource limit mode, where
// a block is admitted only after five times its size has been evicted. An empty cache has nothing
// to evict, so every block it is asked for comes back SKIP_CACHE, and a test of anything that
// caches passes on one machine and fails on another for a reason it never set up.
//
// While a usage is simulated, disk_used_percentage() reports it for every path instead of the
// statfs() numbers. statfs() still runs, so a path that does not exist still fails. doris_be_test
// simulates a disk with room to spare for the whole process (run_all_tests.cpp); a test that needs
// another level, such as one past a threshold, sets it with ScopedSimulatedDiskUsage.
// std::nullopt reports the real numbers again.
void set_simulated_disk_usage(std::optional<std::pair<int, int>> usage);
std::optional<std::pair<int, int>> simulated_disk_usage();

// Simulates `usage` until it goes out of scope, then restores what was simulated before, so a test
// hands the next one the disk it found.
class ScopedSimulatedDiskUsage {
public:
    explicit ScopedSimulatedDiskUsage(std::optional<std::pair<int, int>> usage)
            : _previous(simulated_disk_usage()) {
        set_simulated_disk_usage(usage);
    }
    ~ScopedSimulatedDiskUsage() { set_simulated_disk_usage(_previous); }

    ScopedSimulatedDiskUsage(const ScopedSimulatedDiskUsage&) = delete;
    ScopedSimulatedDiskUsage& operator=(const ScopedSimulatedDiskUsage&) = delete;

private:
    const std::optional<std::pair<int, int>> _previous;
};
#endif

} // namespace doris::io
