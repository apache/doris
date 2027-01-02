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

#include "testutil/adbc_sqlite_driver.h"

#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif

#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>

namespace doris {

namespace {

#ifdef __APPLE__
constexpr const char* kSqliteDriverFile = "libadbc_driver_sqlite.dylib";
#else
constexpr const char* kSqliteDriverFile = "libadbc_driver_sqlite.so";
#endif

std::filesystem::path self_executable_dir() {
    std::error_code ec;
#ifdef __APPLE__
    uint32_t buf_size = 0;
    _NSGetExecutablePath(nullptr, &buf_size);
    if (buf_size > 0) {
        std::string buf(buf_size, '\0');
        if (_NSGetExecutablePath(buf.data(), &buf_size) == 0) {
            auto canonical = std::filesystem::weakly_canonical(buf.c_str(), ec);
            if (!ec) {
                return canonical.parent_path();
            }
        }
    }
#else
    auto self_exe = std::filesystem::read_symlink("/proc/self/exe", ec);
    if (!ec) {
        return self_exe.parent_path();
    }
#endif
    return {};
}

// run-be-ut.sh exports both, defaulting DORIS_THIRDPARTY to ${DORIS_HOME}/thirdparty.
std::string thirdparty_dir() {
    if (const char* tp = std::getenv("DORIS_THIRDPARTY"); tp != nullptr && *tp != '\0') {
        return tp;
    }
    if (const char* home = std::getenv("DORIS_HOME"); home != nullptr && *home != '\0') {
        return std::string(home) + "/thirdparty";
    }
    return "thirdparty";
}

} // namespace

std::string adbc_sqlite_driver_path() {
    std::vector<std::filesystem::path> candidates;
    // Prefer the in-graph driver built alongside doris_be_test (matching active
    // sanitizer and libc++ ABI) over any legacy prebuilt thirdparty/installed copy.
    if (auto exe_dir = self_executable_dir(); !exe_dir.empty()) {
        candidates.push_back(exe_dir.parent_path() / "thirdparty" / "installed" / "lib64" /
                             kSqliteDriverFile);
    }
    for (const char* env_name : {"DORIS_TEST_BINARY_DIR", "DORIS_HOME"}) {
        if (const char* val = std::getenv(env_name); val != nullptr && *val != '\0') {
            std::filesystem::path base(val);
            candidates.push_back(base / ".." / "thirdparty" / "installed" / "lib64" /
                                 kSqliteDriverFile);
        }
    }
    std::filesystem::path fallback =
            std::filesystem::path(thirdparty_dir()) / "installed" / "lib64" / kSqliteDriverFile;
    candidates.push_back(fallback);

    std::error_code ec;
    for (const auto& candidate : candidates) {
        if (std::filesystem::exists(candidate, ec) && !ec) {
            auto resolved = std::filesystem::weakly_canonical(candidate, ec);
            return ec ? candidate.string() : resolved.string();
        }
    }
    return fallback.string();
}

bool adbc_sqlite_driver_available() {
    std::error_code ec;
    return std::filesystem::exists(adbc_sqlite_driver_path(), ec) && !ec;
}

} // namespace doris
