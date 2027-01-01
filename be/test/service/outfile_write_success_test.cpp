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

#include <gen_cpp/DataSinks_types.h>
#include <google/protobuf/stubs/callback.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <future>
#include <utility>

#include "common/config.h"
#include "service/internal_service.h"
#include "testutil/scoped_temp_dir.h"
#include "util/thrift_util.h"

namespace doris {

TEST(OutfileWriteSuccessTest, RejectsLegacyLocalOutfileMarker) {
    auto heavy = std::exchange(config::brpc_heavy_work_pool_threads, 1);
    auto light = std::exchange(config::brpc_light_work_pool_threads, 1);
    auto peer = std::exchange(config::brpc_peer_fetch_pool_threads, 1);
    auto flight = std::exchange(config::brpc_arrow_flight_work_pool_threads, 1);
    PInternalService service(nullptr);
    config::brpc_heavy_work_pool_threads = heavy;
    config::brpc_light_work_pool_threads = light;
    config::brpc_peer_fetch_pool_threads = peer;
    config::brpc_arrow_flight_work_pool_threads = flight;

    test::ScopedTempDirectory directory("outfile-marker");
    TResultFileSinkOptions options;
    options.__set_file_path(directory.path().string() + "/");
    options.__set_file_format(TFileFormatType::FORMAT_CSV_PLAIN);
    options.__set_success_file_name("_SUCCESS");
    TResultFileSink sink;
    sink.__set_file_options(options);
    sink.__set_storage_backend_type(TStorageBackendType::LOCAL);

    ThriftSerializer serializer(false, 128);
    POutfileWriteSuccessRequest request;
    ASSERT_TRUE(serializer.serialize(&sink, request.mutable_result_file_sink()).ok());
    POutfileWriteSuccessResult response;
    std::promise<void> completed;
    auto done = completed.get_future();
    service.outfile_write_success(
            nullptr, &request, &response,
            google::protobuf::NewCallback(&completed, &std::promise<void>::set_value));
    done.get();

    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(response.status().status_code(), TStatusCode::NOT_IMPLEMENTED_ERROR);
    EXPECT_TRUE(std::filesystem::is_empty(directory.path()));
}

} // namespace doris
