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

#include "information_schema/schema_table_stream_consumption_scanner.h"

#include <algorithm>
#include <cstddef>

#include "core/block/block.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/define_primitive_type.h"
#include "core/string_ref.h"
#include "gen_cpp/FrontendService_types.h"
#include "information_schema/schema_helper.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "util/client_cache.h"
#include "util/thrift_rpc_helper.h"

namespace doris {

// Leading 7 columns known by older Master FE versions prior to adding monitoring diagnostics.
static constexpr size_t kLegacyTableStreamConsumptionColumnCount = 7;

std::vector<SchemaScanner::ColumnDesc>
        SchemaTableStreamConsumptionScanner::_s_table_stream_consumption_columns = {
                {"DB_NAME", TYPE_VARCHAR, sizeof(StringRef), true},
                {"STREAM_NAME", TYPE_VARCHAR, sizeof(StringRef), true},
                {"STREAM_ID", TYPE_BIGINT, sizeof(int64_t), true},
                {"UNIT", TYPE_VARCHAR, sizeof(StringRef), true},
                {"CONSUMPTION_STATUS", TYPE_VARCHAR, sizeof(StringRef), true},
                {"LAG", TYPE_VARCHAR, sizeof(StringRef), true},
                {"LAST_CONSUMPTION_TIME", TYPE_BIGINT, sizeof(int64_t), true},
                {"PENDING_AGE_SECONDS", TYPE_DOUBLE, sizeof(double), true},
                {"CAN_RESUME", TYPE_INT, sizeof(int32_t), true},
                {"UNRESUMABLE_REASON", TYPE_VARCHAR, sizeof(StringRef), true},
};

SchemaTableStreamConsumptionScanner::SchemaTableStreamConsumptionScanner()
        : SchemaScanner(_s_table_stream_consumption_columns,
                        TSchemaTableType::SCH_TABLE_STREAM_CONSUMPTION) {}

SchemaTableStreamConsumptionScanner::~SchemaTableStreamConsumptionScanner() = default;

Status SchemaTableStreamConsumptionScanner::start(RuntimeState* state) {
    _block_rows_limit = state->batch_size();
    _rpc_timeout_ms = state->execution_timeout() * 1000;
    return Status::OK();
}

TFetchSchemaTableDataRequest SchemaTableStreamConsumptionScanner::_build_fetch_request() const {
    return _build_fetch_request(_s_table_stream_consumption_columns.size());
}

TFetchSchemaTableDataRequest SchemaTableStreamConsumptionScanner::_build_fetch_request(
        size_t column_count) const {
    TSchemaTableRequestParams schema_table_request_params;
    size_t count = std::min(column_count, _s_table_stream_consumption_columns.size());
    std::vector<std::string> columns;
    columns.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        columns.emplace_back(_s_table_stream_consumption_columns[i].name);
    }
    schema_table_request_params.__set_columns_name(columns);
    if (_param != nullptr && _param->common_param != nullptr &&
        _param->common_param->frontend_conjuncts != nullptr) {
        schema_table_request_params.__set_frontend_conjuncts(
                *_param->common_param->frontend_conjuncts);
    }
    TFetchSchemaTableDataRequest request;
    request.__set_schema_table_name(TSchemaTableName::TABLE_STREAM_CONSUMPTION);
    request.__set_schema_table_params(schema_table_request_params);
    return request;
}

Status SchemaTableStreamConsumptionScanner::_fetch_from_fe(const TNetworkAddress& master_addr,
                                                           size_t column_count,
                                                           TFetchSchemaTableDataResult* result,
                                                           bool* fe_rejected) const {
    *fe_rejected = false;
    TFetchSchemaTableDataRequest request = _build_fetch_request(column_count);
    RETURN_IF_ERROR(ThriftRpcHelper::rpc<FrontendServiceClient>(
            master_addr.hostname, master_addr.port,
            [&request, result](FrontendServiceConnection& client) {
                client->fetchSchemaTableData(*result, request);
            },
            _rpc_timeout_ms));

    Status fe_status = Status::create(result->status);
    *fe_rejected = !fe_status.ok();
    return fe_status;
}

Status SchemaTableStreamConsumptionScanner::_process_table_stream_consumption_result(
        const TFetchSchemaTableDataResult& result) {
    const std::vector<TRow>& result_data = result.data_batch;

    _table_stream_consumption_block = Block::create_unique();
    for (size_t i = 0; i < _s_table_stream_consumption_columns.size(); ++i) {
        auto data_type = DataTypeFactory::instance().create_data_type(
                _s_table_stream_consumption_columns[i].type, true);
        _table_stream_consumption_block->insert(
                ColumnWithTypeAndName(data_type->create_column(), data_type,
                                      _s_table_stream_consumption_columns[i].name));
    }

    _table_stream_consumption_block->reserve(_block_rows_limit);

    size_t col_size = _s_table_stream_consumption_columns.size();
    if (!result_data.empty()) {
        col_size = result_data[0].column_value.size();
        if (col_size != _s_table_stream_consumption_columns.size() &&
            col_size != kLegacyTableStreamConsumptionColumnCount) {
            return Status::InternalError<false>(
                    "stream consumption schema is not match for FE and BE");
        }
    }

    size_t total_columns = _s_table_stream_consumption_columns.size();
    for (const TRow& row : result_data) {
        if (row.column_value.size() != col_size) {
            return Status::InternalError<false>(
                    "stream consumption schema is not match for FE and BE");
        }
        for (size_t j = 0; j < total_columns; ++j) {
            if (j < col_size) {
                RETURN_IF_ERROR(insert_block_column(row.column_value[j], static_cast<int>(j),
                                                    _table_stream_consumption_block.get(),
                                                    _s_table_stream_consumption_columns[j].type));
            } else {
                auto column_guard =
                        _table_stream_consumption_block->mutate_column_scoped(static_cast<int>(j));
                column_guard.mutable_column()->insert_default();
                column_guard.restore();
            }
        }
    }
    return Status::OK();
}

Status SchemaTableStreamConsumptionScanner::_get_table_stream_consumption_block_from_fe() {
    TNetworkAddress master_addr = ExecEnv::GetInstance()->cluster_info()->master_fe_addr;
    TFetchSchemaTableDataResult result;
    bool fe_rejected = false;
    Status status = _fetch_from_fe(master_addr, _s_table_stream_consumption_columns.size(), &result,
                                   &fe_rejected);
    if (!status.ok()) {
        if (!fe_rejected) {
            LOG(WARNING) << "fetch stream consumption from FE failed, errmsg=" << status;
            return status;
        }
        // During BE-before-FE rolling upgrades, an older Master FE only recognizes the leading 7 columns
        // and rejects unknown trailing monitoring column names in filterColumns(). Retry once with 7 columns.
        Status first_status = status;
        result = TFetchSchemaTableDataResult();
        status = _fetch_from_fe(master_addr, kLegacyTableStreamConsumptionColumnCount, &result,
                                &fe_rejected);
        if (!status.ok()) {
            LOG(WARNING) << "fetch stream consumption from FE failed, errmsg=" << first_status;
            return first_status;
        }
    }
    return _process_table_stream_consumption_result(result);
}

Status SchemaTableStreamConsumptionScanner::get_next_block_internal(Block* block, bool* eos) {
    if (!_is_init) {
        return Status::InternalError("Used before initialized.");
    }

    if (nullptr == block || nullptr == eos) {
        return Status::InternalError("input pointer is nullptr.");
    }

    if (_table_stream_consumption_block == nullptr) {
        RETURN_IF_ERROR(_get_table_stream_consumption_block_from_fe());
        _total_rows = (int)_table_stream_consumption_block->rows();
    }

    if (_row_idx == _total_rows) {
        *eos = true;
        return Status::OK();
    }

    int current_batch_rows = std::min(_block_rows_limit, _total_rows - _row_idx);
    ScopedMutableBlock scoped_mblock(block);
    auto& mblock = scoped_mblock.mutable_block();
    RETURN_IF_ERROR(
            mblock.add_rows(_table_stream_consumption_block.get(), _row_idx, current_batch_rows));
    _row_idx += current_batch_rows;

    *eos = _row_idx == _total_rows;
    return Status::OK();
}

} // namespace doris
