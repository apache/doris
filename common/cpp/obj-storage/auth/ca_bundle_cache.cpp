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

#include "cpp/obj-storage/auth/ca_bundle_cache.h"

#include <filesystem>
#include <sstream>
#include <utility>
#include <vector>

namespace doris {

std::string get_valid_ca_cert_path(const std::vector<std::string>& ca_cert_file_paths) {
    for (const auto& path : ca_cert_file_paths) {
        if (std::filesystem::exists(path)) {
            return path;
        }
    }
    return "";
}

std::string CaBundleCache::_resolve(const std::string& configured_paths) {
    std::istringstream input(configured_paths);
    std::vector<std::string> candidates;
    for (std::string candidate; std::getline(input, candidate, ';');) {
        candidates.push_back(std::move(candidate));
    }
    return get_valid_ca_cert_path(candidates);
}

std::string CaBundleCache::path(const std::string& configured_paths) {
    return path_with_provider([&]() -> const std::string& { return configured_paths; });
}

} // namespace doris
