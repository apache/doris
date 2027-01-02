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

#include <mutex>
#include <string>
#include <vector>

namespace doris {

std::string get_valid_ca_cert_path(const std::vector<std::string>& ca_cert_file_paths);

class CaBundleCache {
public:
    // Retry until a candidate exists, then keep the selected path for this instance.
    std::string path(const std::string& configured_paths);

    template <typename PathsProvider>
    std::string path_with_provider(PathsProvider&& provider) {
        std::lock_guard lock(_lock);
        if (_path.empty()) {
            _path = _resolve(provider());
        }
        return _path;
    }

private:
    static std::string _resolve(const std::string& configured_paths);

    std::mutex _lock;
    std::string _path;
};

} // namespace doris
