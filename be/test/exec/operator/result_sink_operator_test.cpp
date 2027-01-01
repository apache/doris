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

#include "exec/operator/result_sink_operator.h"

#include <arrow/type.h>
#include <gen_cpp/DataSinks_types.h>
#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <ctime>
#include <memory>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/object_pool.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_number.h"
#include "exec/operator/result_file_sink_operator.h"
#include "exec/sink/writer/varrow_flight_result_writer.h"
#include "exec/sink/writer/vmysql_result_writer.h"
#include "runtime/arrow_flight_result_block_buffer.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/mysql_result_block_buffer.h"
#include "runtime/result_buffer_mgr.h"
#include "testutil/desc_tbl_builder.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"

namespace doris {

// A result sink picks its buffer, its writer, and the Arrow schema by what the FE asks for. The
// tests drive the sink the way a pipeline does and look at what it has picked.
class ResultSinkOperatorTest : public testing::Test {
protected:
    void SetUp() override {
        _previous_mgr = std::exchange(ExecEnv::GetInstance()->_result_mgr, &_mgr);
        _start_time = time(nullptr);
        init_state(_state, 3);
        DescriptorTblBuilder builder(&_pool);
        const std::vector<std::pair<std::string, DataTypePtr>> columns {
                {"json", std::make_shared<DataTypeJsonb>()},
                {"map", std::make_shared<DataTypeMap>(std::make_shared<DataTypeInt32>(),
                                                      std::make_shared<DataTypeInt32>())}};
        auto& tuple = builder.declare_tuple();
        for (int slot_id = 0; slot_id < columns.size(); ++slot_id) {
            const auto& [name, type] = columns[slot_id];
            tuple << std::make_tuple(type, name);
            TSlotRef slot_ref;
            slot_ref.__set_slot_id(slot_id);
            slot_ref.__set_tuple_id(0);
            TExprNode node;
            node.__set_node_type(TExprNodeType::SLOT_REF);
            node.__set_num_children(0);
            node.__set_type(type->to_thrift());
            node.__set_slot_ref(slot_ref);
            node.__set_label(name);
            _output_exprs.emplace_back().nodes.push_back(node);
        }
        _desc_tbl = builder.build();
        _row_desc = RowDescriptor(*_desc_tbl, {0});
        _state.set_desc_tbl(_desc_tbl);
    }

    void TearDown() override {
        ExecEnv::GetInstance()->_result_mgr = _previous_mgr;
        // Deregisters the metric hook that captures the manager.
        _mgr.stop();
    }

    static void init_state(MockRuntimeState& state, int64_t instance) {
        state._query_id.hi = 1;
        state._query_id.lo = 2;
        state._fragment_instance_id.hi = 1;
        state._fragment_instance_id.lo = instance;
        state._query_options.__set_execution_timeout(100);
    }

    Status create_operator(const TResultSink& sink) {
        _state._sink_local_state.reset();
        _tsink.__set_type(TDataSinkType::RESULT_SINK);
        _tsink.__set_result_sink(sink);
        _op = std::make_shared<ResultSinkOperatorX>(0, 1, _row_desc, _output_exprs);
        RETURN_IF_ERROR(_op->init(_tsink));
        return _op->prepare(&_state);
    }

    Status create_file_operator() {
        _state._sink_local_state.reset();
        TResultFileSinkOptions options;
        options.__set_file_path("never_opened");
        options.__set_file_format(TFileFormatType::FORMAT_CSV_PLAIN);
        TResultFileSink sink;
        sink.__set_file_options(options);
        sink.__set_storage_backend_type(TStorageBackendType::LOCAL);
        _tsink.__set_type(TDataSinkType::RESULT_FILE_SINK);
        _tsink.__set_result_file_sink(sink);
        _op = std::make_shared<ResultFileSinkOperatorX>(0, _row_desc, _output_exprs);
        RETURN_IF_ERROR(_op->init(_tsink));
        return _op->prepare(&_state);
    }

    Status create_instance(MockRuntimeState& state) {
        _shared_states.push_back(_op->create_shared_state());
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = &_profile,
                                 .sender_id = 0,
                                 .shared_state = _shared_states.back().get(),
                                 .shared_state_map = {},
                                 .tsink = _tsink};
        return _op->setup_local_state(&state, info);
    }

    Status open_sink(const TResultSink& sink) {
        RETURN_IF_ERROR(create_operator(sink));
        RETURN_IF_ERROR(create_instance(_state));
        return _state.get_sink_local_state()->open(&_state);
    }

    template <typename WriterType>
    std::shared_ptr<WriterType> writer() {
        return std::dynamic_pointer_cast<WriterType>(
                static_cast<ResultSinkLocalState*>(_state.get_sink_local_state())->_writer);
    }

    // The buffer registered under `id`; there must not be another one. If the sink never closes,
    // the buffer goes 5 seconds after the execution timeout.
    template <typename BufferType>
    std::shared_ptr<BufferType> only_buffer(const TUniqueId& id) {
        EXPECT_EQ(_mgr._buffer_map.size(), 1);
        std::shared_ptr<BufferType> buffer;
        const auto status = _mgr.find_buffer(id, buffer);
        EXPECT_TRUE(status.ok()) << status;
        if (_mgr._timeout_map.empty()) {
            ADD_FAILURE() << "the buffer never expires";
            return buffer;
        }
        const auto cancel_time = _mgr._timeout_map.rbegin()->first;
        EXPECT_GE(cancel_time, _start_time + 105);
        EXPECT_LE(cancel_time, time(nullptr) + 105);
        return buffer;
    }

    void expect_mysql_sink(const TResultSink& sink, bool binary_rows) {
        const auto status = open_sink(sink);
        ASSERT_TRUE(status.ok()) << status;
        const auto buffer = only_buffer<MySQLResultBlockBuffer>(_state.fragment_instance_id());
        ASSERT_NE(buffer, nullptr);
        EXPECT_EQ(buffer->_buffer_limit, 32768);
        const auto mysql_writer = writer<VMysqlResultWriter>();
        ASSERT_NE(mysql_writer, nullptr);
        EXPECT_EQ(mysql_writer->_sinker, buffer);
        EXPECT_EQ(mysql_writer->_is_binary_format, binary_rows);
    }

    void expect_arrow_flight_sink(const TResultSink& sink, bool json_has_type_metadata,
                                  arrow::Type::type map_type) {
        const auto status = open_sink(sink);
        ASSERT_TRUE(status.ok()) << status;
        const auto buffer =
                only_buffer<ArrowFlightResultBlockBuffer>(_state.fragment_instance_id());
        ASSERT_NE(buffer, nullptr);
        EXPECT_EQ(buffer->_buffer_limit, 100);
        const auto arrow_writer = writer<VArrowFlightResultWriter>();
        ASSERT_NE(arrow_writer, nullptr);
        EXPECT_EQ(arrow_writer->_sinker, buffer);
        std::shared_ptr<arrow::Schema> schema;
        ASSERT_TRUE(buffer->get_schema(&schema).ok());
        ASSERT_EQ(schema->num_fields(), 2);
        EXPECT_EQ(schema->field(0)->name(), "json");
        EXPECT_EQ(schema->field(0)->HasMetadata(), json_has_type_metadata);
        EXPECT_EQ(schema->field(1)->name(), "map");
        EXPECT_EQ(schema->field(1)->type()->id(), map_type);
    }

    // Both instances belong to the query whose id finds `buffer`.
    template <typename BufferType>
    void open_two_instances(TResultSinkType::type type, std::shared_ptr<BufferType>* buffer) {
        _state._query_options.__set_enable_parallel_result_sink(true);
        init_state(_other_state, 4);
        _other_state._query_options = _state._query_options;
        TResultSink sink;
        sink.__set_type(type);
        ASSERT_TRUE(create_operator(sink).ok());
        ASSERT_TRUE(create_instance(_state).ok());
        ASSERT_TRUE(create_instance(_other_state).ok());
        *buffer = only_buffer<BufferType>(_state.query_id());
        ASSERT_NE(*buffer, nullptr);
    }

    ObjectPool _pool;
    DescriptorTbl* _desc_tbl = nullptr;
    RowDescriptor _row_desc;
    std::vector<TExpr> _output_exprs;
    TDataSink _tsink;
    RuntimeProfile _profile {"ResultSinkOperatorTest"};
    ResultBufferMgr _mgr;
    ResultBufferMgr* _previous_mgr = nullptr;
    time_t _start_time = 0;
    std::shared_ptr<DataSinkOperatorXBase> _op;
    std::vector<std::shared_ptr<BasicSharedState>> _shared_states;
    // They hold the local states of the sink, which use the members above.
    MockRuntimeState _state;
    MockRuntimeState _other_state;
};

DORIS_TEST_SUITE_CONFIG(ResultSinkOperatorTest) {
    config::arrow_flight_result_sink_buffer_size_rows = 100;
}

TEST_F(ResultSinkOperatorTest, SinkWithoutTypeSpeaksMySQL) {
    ASSERT_NO_FATAL_FAILURE(expect_mysql_sink(TResultSink(), false));
}

TEST_F(ResultSinkOperatorTest, MySQLSinkWithBinaryRows) {
    _state._query_options.__set_mysql_row_binary_format(true);
    TResultSink sink;
    sink.__set_type(TResultSinkType::MYSQL_PROTOCOL);
    ASSERT_NO_FATAL_FAILURE(expect_mysql_sink(sink, true));
}

// An FE that predates both options compares the schema with its own one, which has no type
// metadata.
TEST_F(ResultSinkOperatorTest, ArrowFlightSinkOfAnOldFE) {
    TResultSink sink;
    sink.__set_type(TResultSinkType::ARROW_FLIGHT_PROTOCOL);
    ASSERT_NO_FATAL_FAILURE(expect_arrow_flight_sink(sink, false, arrow::Type::MAP));
}

TEST_F(ResultSinkOperatorTest, ArrowFlightSinkWithTypeMetadata) {
    TResultSink sink;
    sink.__set_type(TResultSinkType::ARROW_FLIGHT_PROTOCOL);
    sink.__set_enable_arrow_type_metadata(true);
    ASSERT_NO_FATAL_FAILURE(expect_arrow_flight_sink(sink, true, arrow::Type::MAP));
}

TEST_F(ResultSinkOperatorTest, ArrowFlightSinkWithMapsAsLists) {
    TResultSink sink;
    sink.__set_type(TResultSinkType::ARROW_FLIGHT_PROTOCOL);
    sink.__set_arrow_flight_sql_map_as_list(true);
    ASSERT_NO_FATAL_FAILURE(expect_arrow_flight_sink(sink, false, arrow::Type::LIST));
}

// FILE is deprecated: OUTFILE has a sink of its own.
TEST_F(ResultSinkOperatorTest, OtherTypesAreRejected) {
    TResultSink sink;
    sink.__set_type(TResultSinkType::FILE);
    const auto status = open_sink(sink);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Unknown result sink type"), std::string::npos) << status;
}

// The instances of a parallel result sink share one buffer, which the client finds by the query id.
TEST_F(ResultSinkOperatorTest, ParallelMySQLInstancesShareTheBufferOfTheQuery) {
    std::shared_ptr<MySQLResultBlockBuffer> buffer;
    ASSERT_NO_FATAL_FAILURE(open_two_instances(TResultSinkType::MYSQL_PROTOCOL, &buffer));
    EXPECT_EQ(buffer->_result_sink_dependencies.size(), 2);
}

TEST_F(ResultSinkOperatorTest, ParallelArrowFlightInstancesShareTheBufferOfTheQuery) {
    std::shared_ptr<ArrowFlightResultBlockBuffer> buffer;
    ASSERT_NO_FATAL_FAILURE(open_two_instances(TResultSinkType::ARROW_FLIGHT_PROTOCOL, &buffer));
    EXPECT_EQ(buffer->_result_sink_dependencies.size(), 2);
    std::shared_ptr<arrow::Schema> schema;
    ASSERT_TRUE(buffer->get_schema(&schema).ok());
    EXPECT_EQ(schema->num_fields(), 2);
}

// The result of an OUTFILE query is the statistics of its files, which every client gets through
// the buffer for MySQL.
TEST_F(ResultSinkOperatorTest, OutfileUsesTheMySQLBuffer) {
    for (const bool parallel : {false, true}) {
        _state._query_options.__set_enable_parallel_outfile(parallel);
        auto status = create_file_operator();
        ASSERT_TRUE(status.ok()) << status;
        status = create_instance(_state);
        ASSERT_TRUE(status.ok()) << status;
        const auto& id = parallel ? _state.query_id() : _state.fragment_instance_id();
        const auto buffer = only_buffer<MySQLResultBlockBuffer>(id);
        ASSERT_NE(buffer, nullptr);
        EXPECT_EQ(buffer->_buffer_limit, 4096);
        EXPECT_TRUE(_mgr.cancel(id, Status::Cancelled("next mode")));
    }
}

} // namespace doris
