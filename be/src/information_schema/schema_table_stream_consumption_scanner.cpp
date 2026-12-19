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
                {"CAN_RESUME", TYPE_BIGINT, sizeof(int64_t), true},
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

bool SchemaTableStreamConsumptionScanner::_needs_monitoring_columns() const {
    if (_param == nullptr || _param->common_param == nullptr) {
        return false;
    }
    const auto& required = _param->common_param->required_columns;
    for (size_t i = kLegacyTableStreamConsumptionColumnCount;
         i < _s_table_stream_consumption_columns.size(); ++i) {
        if (required.contains(_s_table_stream_consumption_columns[i].name)) {
            return true;
        }
    }
    return false;
}

TFetchSchemaTableDataRequest SchemaTableStreamConsumptionScanner::_build_fetch_request() const {
    TSchemaTableRequestParams schema_table_request_params;
    // Request the 10-column schema only when the query actually projects a monitoring column.
    // Leaving columns_name unset for legacy-only queries keeps BE-before-FE rolling upgrades
    // compatible with older Master FEs in a single RPC and lets new Master FEs skip monitoring work.
    if (_needs_monitoring_columns()) {
        std::vector<std::string> columns;
        columns.reserve(_s_table_stream_consumption_columns.size());
        for (const auto& column : _s_table_stream_consumption_columns) {
            columns.emplace_back(column.name);
        }
        schema_table_request_params.__set_columns_name(columns);
    }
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

    bool needs_monitoring = _needs_monitoring_columns();
    size_t col_size = _s_table_stream_consumption_columns.size();
    if (!result_data.empty()) {
        col_size = result_data[0].column_value.size();
        bool valid_size =
                col_size == _s_table_stream_consumption_columns.size() ||
                (!needs_monitoring && col_size == kLegacyTableStreamConsumptionColumnCount);
        if (!valid_size) {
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
        for (size_t j = 0; j < col_size; ++j) {
            RETURN_IF_ERROR(insert_block_column(row.column_value[j], static_cast<int>(j),
                                                _table_stream_consumption_block.get(),
                                                _s_table_stream_consumption_columns[j].type));
        }
    }
    for (size_t j = col_size; j < total_columns; ++j) {
        auto column_guard = _table_stream_consumption_block->mutate_column_scoped(j);
        column_guard.mutable_column()->insert_many_defaults(result_data.size());
    }
    _row_idx = 0;
    _total_rows = static_cast<int>(_table_stream_consumption_block->rows());
    return Status::OK();
}

Status SchemaTableStreamConsumptionScanner::_get_table_stream_consumption_block_from_fe() {
    TNetworkAddress master_addr = ExecEnv::GetInstance()->cluster_info()->master_fe_addr;
    TFetchSchemaTableDataRequest request = _build_fetch_request();
    TFetchSchemaTableDataResult result;

    RETURN_IF_ERROR(ThriftRpcHelper::rpc<FrontendServiceClient>(
            master_addr.hostname, master_addr.port,
            [&request, &result](FrontendServiceConnection& client) {
                client->fetchSchemaTableData(result, request);
            },
            _rpc_timeout_ms));

    Status status(Status::create(result.status));
    if (!status.ok()) {
        LOG(WARNING) << "fetch stream consumption from FE failed, errmsg=" << status;
        return status;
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
