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

#include "common/status.h"
#include "exec/sink/writer/result_writer.h"
#include "exprs/vexpr_fwd.h"
#include "runtime/result_block_buffer.h"
#include "runtime/runtime_profile.h"

namespace doris {
class RuntimeState;
class PFetchArrowDataResult;
class QueryContext;

class Block;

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
    void cancel_query(const Status& reason);
    const TUniqueId& query_id() const { return _query_id; }
    void get_timezone(cctz::time_zone& timezone_obj) { timezone_obj = _timezone_obj; }
    Status get_schema(std::shared_ptr<arrow::Schema>* arrow_schema,
                      std::optional<bool> include_doris_date_encoding = std::nullopt);

private:
    friend class GetArrowResultBatchCtx;
    const std::shared_ptr<arrow::Schema> _arrow_schema;
    const std::shared_ptr<arrow::Schema> _unmarked_arrow_schema;
    // Protected by _lock; old FEs initially see the common schema. Absent policy reads
    // retain whichever schema the FE negotiated before issuing tickets.
    std::shared_ptr<arrow::Schema> _public_arrow_schema;
    bool _date_encoding_downgraded = false;
    // only used for ArrowFlightBatchRemoteReader
    RuntimeProfile _profile;
    RuntimeProfile::Counter* _serialize_batch_ns_timer = nullptr;
    RuntimeProfile::Counter* _uncompressed_bytes_counter = nullptr;
    RuntimeProfile::Counter* _compressed_bytes_counter = nullptr;
    cctz::time_zone _timezone_obj;
    const TUniqueId _query_id;
    std::weak_ptr<QueryContext> _query_ctx;
};

class VArrowFlightResultWriter final : public ResultWriter {
public:
    VArrowFlightResultWriter(std::shared_ptr<ResultBlockBufferBase> sinker,
                             const VExprContextSPtrs& output_vexpr_ctxs,
                             RuntimeProfile* parent_profile);

    Status init(RuntimeState* state) override;

    Status write(RuntimeState* state, Block& block) override;

    Status close(Status) override;

private:
    void _init_profile();

    std::shared_ptr<ArrowFlightResultBlockBuffer> _sinker = nullptr;

    const VExprContextSPtrs& _output_vexpr_ctxs;

    RuntimeProfile* _parent_profile = nullptr; // parent profile from result sink. not owned
    // total time cost on append batch operation
    RuntimeProfile::Counter* _append_row_batch_timer = nullptr;
    // file write timer, child timer of _append_row_batch_timer
    RuntimeProfile::Counter* _result_send_timer = nullptr;
    // number of sent rows
    RuntimeProfile::Counter* _sent_rows_counter = nullptr;
    // size of sent data
    RuntimeProfile::Counter* _bytes_sent_counter = nullptr;
    // If true, no block will be sent
    bool _is_dry_run = false;

    uint64_t _bytes_sent = 0;
};
} // namespace doris
