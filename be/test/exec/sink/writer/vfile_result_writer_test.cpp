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

#include "exec/sink/writer/vfile_result_writer.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <iterator>

#include "exec/operator/result_sink_operator.h"
#include "runtime/runtime_state.h"
#include "testutil/scoped_temp_dir.h"

namespace doris {

TEST(VFileResultWriterTest, RejectsLegacyLocalOutfileBeforeCleanupOrWrite) {
    for (bool delete_existing : {false, true}) {
        SCOPED_TRACE(delete_existing);
        test::ScopedTempDirectory directory("outfile-data");
        const auto existing = directory.path() / "preexisting";
        ASSERT_TRUE(std::filesystem::create_directory(existing));

        TResultFileSinkOptions thrift_options;
        thrift_options.__set_file_path((directory.path() / "part-").string());
        thrift_options.__set_file_format(TFileFormatType::FORMAT_CSV_PLAIN);
        thrift_options.__set_delete_existing_files(delete_existing);
        ResultFileOptions options(thrift_options);
        RuntimeState state;
        const VExprContextSPtrs output_exprs;
        VFileResultWriter writer(&options, TStorageBackendType::LOCAL, TUniqueId(), output_exprs,
                                 nullptr, nullptr, false, RowDescriptor(), nullptr, nullptr);

        EXPECT_TRUE(writer.open(&state, state.runtime_profile())
                            .is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
        ASSERT_TRUE(std::filesystem::is_directory(existing));
        EXPECT_EQ(std::distance(std::filesystem::directory_iterator(directory.path()),
                                std::filesystem::directory_iterator()),
                  1);
    }
}

} // namespace doris
