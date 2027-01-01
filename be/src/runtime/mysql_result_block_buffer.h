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

#include <gen_cpp/PaloInternalService_types.h>

#include <cstdint>
#include <limits>
#include <memory>

#include "common/be_mock_util.h"
#include "common/factory_creator.h"
#include "common/status.h"
#include "runtime/result_block_buffer.h"

namespace google::protobuf {
class Closure;
} // namespace google::protobuf

namespace doris {
class PFetchDataResult;

class GetResultBatchCtx {
public:
    using ResultType = TFetchDataResult;
    ENABLE_FACTORY_CREATOR(GetResultBatchCtx)
    GetResultBatchCtx(PFetchDataResult* result, google::protobuf::Closure* done)
            : _result(result), _done(done) {}
#ifdef BE_TEST
    GetResultBatchCtx() = default;
#endif
    MOCK_FUNCTION ~GetResultBatchCtx() = default;
    MOCK_FUNCTION void on_failure(const Status& status);
    MOCK_FUNCTION void on_close(int64_t packet_seq, int64_t returned_rows = 0);
    MOCK_FUNCTION Status on_data(const std::shared_ptr<TFetchDataResult>& t_result,
                                 int64_t packet_seq, ResultBlockBufferBase* buffer);

private:
#ifndef BE_TEST
    const int32_t _max_msg_size = std::numeric_limits<int32_t>::max();
#else
    int32_t _max_msg_size = std::numeric_limits<int32_t>::max();
#endif

    PFetchDataResult* _result = nullptr;
    google::protobuf::Closure* _done = nullptr;
};

using MySQLResultBlockBuffer = ResultBlockBuffer<GetResultBatchCtx>;

} // namespace doris
