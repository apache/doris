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

#include <arrow/type.h>
#include <cctz/time_zone.h>

#include <condition_variable>
#include <cstdint>
#include <limits>
#include <memory>

#include "common/be_mock_util.h"
#include "common/factory_creator.h"
#include "common/status.h"
#include "runtime/result_block_buffer.h"
#include "runtime/runtime_profile.h"

namespace google::protobuf {
class Closure;
} // namespace google::protobuf

namespace doris {
class Block;
class PFetchArrowDataResult;
class QueryContext;

class GetArrowResultBatchCtx {
public:
    using ResultType = Block;
    ENABLE_FACTORY_CREATOR(GetArrowResultBatchCtx)
    GetArrowResultBatchCtx(PFetchArrowDataResult* result, google::protobuf::Closure* done)
            : _result(result), _done(done) {}
#ifdef BE_TEST
    GetArrowResultBatchCtx() = default;
#endif
    MOCK_FUNCTION ~GetArrowResultBatchCtx() = default;

    MOCK_FUNCTION void on_failure(const Status& status);
    MOCK_FUNCTION void on_close(int64_t packet_seq, int64_t /* returned_rows */);
    MOCK_FUNCTION Status on_data(const std::shared_ptr<Block>& block, const int64_t packet_seq,
                                 ResultBlockBufferBase* buffer);

private:
#ifndef BE_TEST
    const int32_t _max_msg_size = std::numeric_limits<int32_t>::max();
#else
    int32_t _max_msg_size = std::numeric_limits<int32_t>::max();
#endif
    PFetchArrowDataResult* _result = nullptr;
    google::protobuf::Closure* _done = nullptr;
};

class ArrowFlightResultBlockBuffer final : public ResultBlockBuffer<GetArrowResultBatchCtx> {
public:
    using ResultType = Block;
    ArrowFlightResultBlockBuffer(TUniqueId id, RuntimeState* state,
                                 std::shared_ptr<arrow::Schema> schema, int buffer_size);
    ~ArrowFlightResultBlockBuffer() override = default;
    // A timed wait may return OK with no block and eos=false; the caller must retry.
    Status get_arrow_batch(std::shared_ptr<Block>* result, bool* eos);
    // Cancels only the query. ResultBufferMgr::cancel_query_buffers() cancels its buffers.
    void cancel_query(const Status& reason);
    void get_timezone(cctz::time_zone& timezone_obj) { timezone_obj = _timezone_obj; }
    Status get_schema(std::shared_ptr<arrow::Schema>* arrow_schema);

private:
    friend class GetArrowResultBatchCtx;
    void _wake_blocked_readers() override { _arrow_data_arrival.notify_all(); }

    // get arrow flight result is a sync method, need wait for data ready and return result.
    // TODO, waiting for data will block pipeline, so use a request pool to save requests waiting for data.
    std::condition_variable _arrow_data_arrival;
    const std::shared_ptr<arrow::Schema> _arrow_schema;
    // only used for ArrowFlightBatchRemoteReader
    RuntimeProfile _profile;
    RuntimeProfile::Counter* _serialize_batch_ns_timer = nullptr;
    RuntimeProfile::Counter* _uncompressed_bytes_counter = nullptr;
    RuntimeProfile::Counter* _compressed_bytes_counter = nullptr;
    cctz::time_zone _timezone_obj;
    std::weak_ptr<QueryContext> _query_ctx;
};

} // namespace doris
