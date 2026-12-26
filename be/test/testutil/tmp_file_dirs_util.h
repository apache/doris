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

#include <memory>

namespace doris::segment_v2 {
class TmpFileDirs;
} // namespace doris::segment_v2

namespace doris::test {

// Gives ExecEnv a tmp file directory unless it has one. doris_be_test installs one before any
// test runs (snii_test_env.cpp) and suites that install their own put it back
// (ScopedTmpFileDirs), so this only matters to a test that may run without that environment.
void ensure_tmp_file_dirs();

// Installs a suite's own TmpFileDirs into ExecEnv and puts back the one it replaced.
//
// ExecEnv holds one TmpFileDirs for the whole process; IndexFileWriter and the SNII writer take
// their temp directories from it. doris_be_test installs a shared one before any test runs
// (snii_test_env.cpp), and many suites write index files counting on it. Suites that installed
// their own used to keep it installed, or reset ExecEnv's to null in TearDown. After such a
// TearDown every later suite in the same process that writes index temp files dereferenced
// null: CloudFileCacheWriteIndexOnlyTest and then BkdStagedBlobFileTest in one process crashed
// in TmpFileDirs::get_tmp_file_dir() (SEGV at 0x18, the address of its _next_index).
class ScopedTmpFileDirs {
public:
    // Out of line, like the destructor: a constructor may destroy the members it built, so an
    // inline one would need TmpFileDirs complete in every file that includes this header.
    ScopedTmpFileDirs();
    // Installs `dirs` right away, for a guard that lives in a test body.
    explicit ScopedTmpFileDirs(std::unique_ptr<segment_v2::TmpFileDirs> dirs);
    ~ScopedTmpFileDirs();

    ScopedTmpFileDirs(const ScopedTmpFileDirs&) = delete;
    ScopedTmpFileDirs& operator=(const ScopedTmpFileDirs&) = delete;

    // Makes `dirs` ExecEnv's TmpFileDirs. Only the first call keeps the one it replaces, so a
    // test that installs twice (collection_statistics_test writes two segments, each installing
    // its own) still puts back the original one, not its own first install.
    void install(std::unique_ptr<segment_v2::TmpFileDirs> dirs);
    // Puts back what the first install() replaced. The destructor calls it too, so a fixture
    // that restores in TearDown is not restored a second time when it is destroyed.
    void restore();

private:
    bool _installed = false;
    std::unique_ptr<segment_v2::TmpFileDirs> _previous;
};

} // namespace doris::test
