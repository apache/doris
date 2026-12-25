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
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/object_pool.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "cpp/sync_point.h"
#include "exec/operator/file_scan_operator.h"
#include "exec/scan/file_scanner.h"
#include "exec/scan/split_source_connector.h"
#include "format_v2/table/hive_reader.h"
#include "io/fs/hdfs/hdfs_mgr.h"
#include "io/fs/local_file_system.h"
#include "io/hdfs_util.h"
#include "load/group_commit/wal/wal_manager.h"
#include "runtime/cluster_info.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "runtime/user_function_cache.h"
#include "util/defer_op.h"

namespace doris {
class TestSplitSourceConnectorStub : public SplitSourceConnector {
private:
    std::mutex _range_lock;
    TFileScanRange _scan_range;
    int _range_index = 0;

public:
    TestSplitSourceConnectorStub(const TFileScanRange& scan_range) : _scan_range(scan_range) {}

    Status get_next(bool* has_next, TFileRangeDesc* range,
                    const std::atomic_bool* /*scanner_stop*/) override {
        std::lock_guard<std::mutex> l(_range_lock);
        if (_range_index < _scan_range.ranges.size()) {
            *has_next = true;
            *range = _scan_range.ranges[_range_index++];
        } else {
            *has_next = false;
        }
        return Status::OK();
    }

    int num_scan_ranges() override { return _scan_range.ranges.size(); }

    TFileScanRangeParams* get_params() override { return &_scan_range.params; }
};

// Returns a fake HDFS handler so reader construction never touches the network.
class FakeHdfsMgr final : public io::HdfsMgr {
public:
    Status _create_hdfs_fs_impl(const THdfsParams& hdfs_params, const std::string& fs_name,
                                std::shared_ptr<io::HdfsHandler>* fs_handler) override {
        *fs_handler = std::make_shared<io::HdfsHandler>(
                reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1)), false, "", "", fs_name);
        return Status::OK();
    }
};

// Registers a SyncPoint callback that returns a fixed value.
template <typename T>
static void set_mock_return(const std::string& point, T value, SyncPoint::CallbackGuard* guard) {
    SyncPoint::get_instance()->set_call_back(
            point,
            [value = std::move(value)](auto&& args) {
                auto* ret = try_any_cast_ret<T>(args);
                ret->first = std::move(value);
                ret->second = true;
            },
            guard);
}

// Injects a read-stage NOT_FOUND through the HDFS lazy-open sync points.
struct HdfsNotFoundGuard {
    SyncPoint::CallbackGuard open_guard;
    SyncPoint::CallbackGuard err_guard;
    SyncPoint::CallbackGuard close_guard;
    HdfsNotFoundGuard() {
        auto* sp = SyncPoint::get_instance();
        sp->enable_processing();
        set_mock_return<hdfsFile>("HdfsFileHandle::ensure_open::hdfsOpenFile", nullptr,
                                  &open_guard);
        set_mock_return<std::string>("HdfsFileHandle::ensure_open::hdfs_error",
                                     "No such file or directory", &err_guard);
        set_mock_return<int>("HdfsFileHandle::close::hdfsCloseFile", 0, &close_guard);
    }
    ~HdfsNotFoundGuard() { SyncPoint::get_instance()->disable_processing(); }
};

class VfileScannerExceptionTest : public testing::Test {
public:
    VfileScannerExceptionTest()
            : _runtime_state(TQueryGlobals()), _global_profile("<global profile>") {
        _runtime_state.resize_op_id_to_local_state(-1);
        init();
        _profile = _runtime_state.runtime_profile();
        WARN_IF_ERROR(_runtime_state.init(_unique_id, _query_options, _query_globals, _env),
                      "fail to init _runtime_state");
    }
    void init();
    void generate_scanner(std::shared_ptr<FileScanner>& scanner);
    // Fake HDFS CSV range with known size, so open is deferred to the first read.
    void prepare_hdfs_csv_range();

    void TearDown() override {
        WARN_IF_ERROR(_scan_node->close(&_runtime_state), "fail to close scan_node")
        // Avoid leaving a dangling _hdfs_mgr after _fake_hdfs_mgr is destroyed.
        ExecEnv::GetInstance()->_hdfs_mgr = _old_hdfs_mgr;
    }

protected:
    void SetUp() override {
        _old_hdfs_mgr = ExecEnv::GetInstance()->_hdfs_mgr;
        ExecEnv::GetInstance()->_hdfs_mgr = &_fake_hdfs_mgr;
    }

private:
    void _init_desc_table();

    FakeHdfsMgr _fake_hdfs_mgr;
    io::HdfsMgr* _old_hdfs_mgr = nullptr;
    ExecEnv* _env = nullptr;
    int64_t _backend_id = 1001;
    std::string _label_1 = "test1";
    std::string _label_2 = "test2";

    TupleId _dst_tuple_id = 0;
    RuntimeState _runtime_state;
    RuntimeProfile _global_profile;
    RuntimeProfile* _profile;
    ObjectPool _obj_pool;
    DescriptorTbl* _desc_tbl;
    std::vector<TNetworkAddress> _addresses;
    ScannerCounter _counter;
    std::vector<TExpr> _pre_filter;
    TPlanNode _tnode;
    TUniqueId _unique_id;
    TQueryOptions _query_options;
    TQueryGlobals _query_globals;
    std::shared_ptr<FileScanOperatorX> _scan_node = nullptr;
    std::vector<TFileRangeDesc> _ranges;
    TFileRangeDesc _range_desc;
    TFileScanRange _scan_range;
    std::unique_ptr<ShardedKVCache> _kv_cache = nullptr;
    std::unique_ptr<ClusterInfo> _cluster_info = nullptr;
};

void VfileScannerExceptionTest::_init_desc_table() {
    TDescriptorTable t_desc_table;

    // table descriptors
    TTableDescriptor t_table_desc;

    t_table_desc.id = 0;
    t_table_desc.tableType = TTableType::OLAP_TABLE;
    t_table_desc.numCols = 0;
    t_table_desc.numClusteringCols = 0;
    t_desc_table.tableDescriptors.push_back(t_table_desc);
    t_desc_table.__isset.tableDescriptors = true;

    int next_slot_id = 1;
    // TSlotDescriptor
    // int offset = 1;
    // int i = 0;
    // c1
    {
        TSlotDescriptor slot_desc;

        slot_desc.id = next_slot_id++;
        slot_desc.parent = 0;
        TTypeDesc type;
        {
            TTypeNode node;
            node.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar_type;
            scalar_type.__set_type(TPrimitiveType::VARCHAR);
            scalar_type.__set_len(32);
            node.__set_scalar_type(scalar_type);
            type.types.push_back(node);
        }
        slot_desc.slotType = type;
        slot_desc.columnPos = 0;
        slot_desc.byteOffset = 0;
        slot_desc.nullIndicatorByte = 0;
        slot_desc.nullIndicatorBit = -1;
        slot_desc.colName = "c1";
        slot_desc.slotIdx = 1;
        slot_desc.col_unique_id = 0;

        t_desc_table.slotDescriptors.push_back(slot_desc);
    }
    // c2
    {
        TSlotDescriptor slot_desc;

        slot_desc.id = next_slot_id++;
        slot_desc.parent = 0;
        TTypeDesc type;
        {
            TTypeNode node;
            node.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar_type;
            scalar_type.__set_type(TPrimitiveType::VARCHAR);
            scalar_type.__set_len(32);
            node.__set_scalar_type(scalar_type);
            type.types.push_back(node);
        }
        slot_desc.slotType = type;
        slot_desc.columnPos = 1;
        slot_desc.byteOffset = 4;
        slot_desc.nullIndicatorByte = 0;
        slot_desc.nullIndicatorBit = -1;
        slot_desc.colName = "c2";
        slot_desc.slotIdx = 2;
        slot_desc.col_unique_id = 1;

        t_desc_table.slotDescriptors.push_back(slot_desc);
    }
    // c3
    {
        TSlotDescriptor slot_desc;

        slot_desc.id = next_slot_id++;
        slot_desc.parent = 0;
        TTypeDesc type;
        {
            TTypeNode node;
            node.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar_type;
            scalar_type.__set_type(TPrimitiveType::VARCHAR);
            scalar_type.__set_len(32);
            node.__set_scalar_type(scalar_type);
            type.types.push_back(node);
        }
        slot_desc.slotType = type;
        slot_desc.columnPos = 2;
        slot_desc.byteOffset = 8;
        slot_desc.nullIndicatorByte = 0;
        slot_desc.nullIndicatorBit = -1;
        slot_desc.colName = "c3";
        slot_desc.slotIdx = 3;
        slot_desc.col_unique_id = 2;

        t_desc_table.slotDescriptors.push_back(slot_desc);
    }

    t_desc_table.__isset.slotDescriptors = true;
    {
        // TTupleDescriptor dest
        TTupleDescriptor t_tuple_desc;
        t_tuple_desc.id = 0;
        t_tuple_desc.byteSize = 12;
        t_tuple_desc.numNullBytes = 0;
        t_tuple_desc.tableId = 0;
        t_tuple_desc.__isset.tableId = true;
        t_desc_table.tupleDescriptors.push_back(t_tuple_desc);
    }

    auto st = DescriptorTbl::create(&_obj_pool, t_desc_table, &_desc_tbl);

    _runtime_state.set_desc_tbl(_desc_tbl);
}

void VfileScannerExceptionTest::init() {
    _init_desc_table();

    // Node Id
    _tnode.node_id = 0;
    _tnode.node_type = TPlanNodeType::FILE_SCAN_NODE;
    _tnode.num_children = 0;
    _tnode.limit = -1;
    _tnode.row_tuples.push_back(0);
    _tnode.nullable_tuples.push_back(false);
    _tnode.file_scan_node.tuple_id = 0;
    _tnode.__isset.file_scan_node = true;

    _scan_node = std::make_shared<FileScanOperatorX>(&_obj_pool, _tnode, 0, *_desc_tbl, 1);
    _scan_node->_output_tuple_desc = _runtime_state.desc_tbl().get_tuple_descriptor(_dst_tuple_id);
    WARN_IF_ERROR(_scan_node->init(_tnode, &_runtime_state), "fail to init scan_node");
    WARN_IF_ERROR(_scan_node->prepare(&_runtime_state), "fail to open scan_node");

    auto local_state = FileScanLocalState::create_unique(&_runtime_state, _scan_node.get());
    std::vector<TScanRangeParams> scan_ranges;
    LocalStateInfo info {.parent_profile = &_global_profile,
                         .scan_ranges = scan_ranges,
                         .shared_state = nullptr,
                         .shared_state_map = {},
                         .task_idx = 0};
    WARN_IF_ERROR(local_state->init(&_runtime_state, info), "fail to init local_state");
    _runtime_state.emplace_local_state(_scan_node->operator_id(), std::move(local_state));

    _range_desc.start_offset = 0;
    _range_desc.size = 1000;
    _ranges.push_back(_range_desc);
    _scan_range.ranges = _ranges;
    _scan_range.__isset.params = true;
    _scan_range.params.format_type = TFileFormatType::FORMAT_JNI;
    _kv_cache.reset(new ShardedKVCache(48));

    _cluster_info.reset(new ClusterInfo());
    _env = ExecEnv::GetInstance();
    _env->_cluster_info = _cluster_info.get();
    _env->_cluster_info->master_fe_addr.hostname = "host name";
    _env->_cluster_info->master_fe_addr.port = _backend_id;
    _env->_cluster_info->backend_id = 1001;
    _env->_wal_manager = 0;
}

void VfileScannerExceptionTest::generate_scanner(std::shared_ptr<FileScanner>& scanner) {
    auto split_source = std::make_shared<TestSplitSourceConnectorStub>(_scan_range);
    std::unordered_map<std::string, int> _colname_to_slot_id;
    scanner = std::make_shared<FileScanner>(
            &_runtime_state, &(_runtime_state.get_local_state(0)->cast<FileScanLocalState>()), -1,
            split_source, _profile, _kv_cache.get(), &_colname_to_slot_id);
    scanner->_is_load = false;
    VExprContextSPtrs _conjuncts;
    WARN_IF_ERROR(scanner->init(&_runtime_state, _conjuncts), "fail to prepare scanner");
}

void VfileScannerExceptionTest::prepare_hdfs_csv_range() {
    _range_desc.path = "hdfs://fake-nn:8020/not_found/data.csv";
    _range_desc.start_offset = 0;
    _range_desc.size = 100;
    _range_desc.__set_file_size(100);
    _ranges[0] = _range_desc;
    _scan_range.ranges = _ranges;
    auto& params = _scan_range.params;
    params.format_type = TFileFormatType::FORMAT_CSV_PLAIN;
    params.file_type = TFileType::FILE_HDFS;
    params.hdfs_params.__set_fs_name("hdfs://fake-nn:8020");
    params.__isset.file_attributes = true;
    params.file_attributes.__isset.text_params = true;
    params.file_attributes.text_params.column_separator = ",";
    params.file_attributes.text_params.line_delimiter = "\n";
    params.__isset.column_idxs = true;
    params.column_idxs = {0, 1, 2};
    params.__set_num_of_columns_from_file(3);
    params.__isset.required_slots = true;
    params.required_slots.clear();
    for (int32_t slot_id = 1; slot_id <= 3; ++slot_id) {
        TFileScanSlotInfo slot_info;
        slot_info.__set_slot_id(slot_id);
        slot_info.__set_is_file_slot(true);
        params.required_slots.push_back(slot_info);
    }
}

TEST_F(VfileScannerExceptionTest, failure_case) {
    std::shared_ptr<FileScanner> scanner = nullptr;
    generate_scanner(scanner);
    std::unique_ptr<Block> block(new Block());
    bool eof = false;
    auto st = scanner->get_block(&_runtime_state, block.get(), &eof);
    ASSERT_FALSE(st.ok());
    auto msg = st.to_string();
    auto pos = msg.find("Not supported create reader");
    std::cout << "msg = " << msg << std::endl;
    ASSERT_TRUE(pos != msg.npos);
    WARN_IF_ERROR(scanner->close(&_runtime_state), "fail to close scanner");
}

TEST_F(VfileScannerExceptionTest, process_late_arrival_conjuncts_retain) {
    std::shared_ptr<FileScanner> scanner = nullptr;
    generate_scanner(scanner);

    // Simulate some conjuncts in scanner
    // Let's create a dummy expr context to test the exact function
    doris::TExprNode expr_node;
    expr_node.node_type = TExprNodeType::BOOL_LITERAL;
    expr_node.type = create_type_desc(PrimitiveType::TYPE_BOOLEAN);
    expr_node.num_children = 0;
    expr_node.__isset.bool_literal = true;
    expr_node.bool_literal.value = true;

    doris::TExpr texpr;
    texpr.nodes.push_back(expr_node);

    VExprContextSPtr ctx;
    Status st = VExpr::create_expr_tree(texpr, ctx);
    ASSERT_TRUE(st.ok());
    st = ctx->prepare(&_runtime_state, RowDescriptor());
    ASSERT_TRUE(st.ok());
    st = ctx->open(&_runtime_state);
    ASSERT_TRUE(st.ok());

    scanner->_conjuncts.push_back(ctx);
    ASSERT_EQ(scanner->_conjuncts.size(), 1);
    ASSERT_EQ(scanner->_push_down_conjuncts.size(), 0);

    // Call the function that used to clear conjuncts in branch-4.0
    st = scanner->_process_late_arrival_conjuncts();
    ASSERT_TRUE(st.ok());

    // The key assertion: _conjuncts MUST NOT be cleared after this call!
    // This guarantees that subsequent JNI scanners or other readers will still have fallback filters.
    ASSERT_EQ(scanner->_conjuncts.size(), 1);
    // And push_down_conjuncts should be cloned/assigned successfully
    ASSERT_EQ(scanner->_push_down_conjuncts.size(), 1);

    WARN_IF_ERROR(scanner->close(&_runtime_state), "fail to close scanner");
}

// A lazy-open NOT_FOUND on the first HDFS read must be skipped and counted, not fail the scan.
TEST_F(VfileScannerExceptionTest, read_stage_not_found_skipped_when_enabled) {
    HdfsNotFoundGuard guard;
    const bool old_ignore = config::ignore_not_found_file_in_external_table;
    config::ignore_not_found_file_in_external_table = true;
    Defer restore_ignore {[&]() { config::ignore_not_found_file_in_external_table = old_ignore; }};

    prepare_hdfs_csv_range();
    std::shared_ptr<FileScanner> scanner = nullptr;
    generate_scanner(scanner);

    std::unique_ptr<Block> block(new Block());
    bool eof = false;
    auto st = scanner->get_block(&_runtime_state, block.get(), &eof);
    EXPECT_TRUE(st.ok()) << st;
    EXPECT_TRUE(eof);
    EXPECT_EQ(block->rows(), 0);

    auto* local_state = &(_runtime_state.get_local_state(0)->cast<FileScanLocalState>());
    auto* counter = local_state->scanner_profile()->get_counter("NotFoundFileNum");
    ASSERT_NE(counter, nullptr);
    EXPECT_EQ(counter->value(), 1);

    WARN_IF_ERROR(scanner->close(&_runtime_state), "fail to close scanner");
}

// With the skip config off, a lazy-open NOT_FOUND must surface as an error, not be wrapped.
TEST_F(VfileScannerExceptionTest, read_stage_not_found_errors_when_disabled) {
    HdfsNotFoundGuard guard;
    const bool old_ignore = config::ignore_not_found_file_in_external_table;
    config::ignore_not_found_file_in_external_table = false;
    Defer restore_ignore {[&]() { config::ignore_not_found_file_in_external_table = old_ignore; }};

    prepare_hdfs_csv_range();
    std::shared_ptr<FileScanner> scanner = nullptr;
    generate_scanner(scanner);

    std::unique_ptr<Block> block(new Block());
    bool eof = false;
    auto st = scanner->get_block(&_runtime_state, block.get(), &eof);
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.is<ErrorCode::NOT_FOUND>()) << st;

    WARN_IF_ERROR(scanner->close(&_runtime_state), "fail to close scanner");
}

TEST(HiveReaderPositionMappingTest, PositionMappingUsesColumnIdxsForFileSlots) {
    TQueryOptions query_options;
    query_options.hive_parquet_use_column_names = false;
    RuntimeState runtime_state;
    runtime_state.set_query_options(query_options);
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    params.__set_column_idxs({2, 0});
    format::ProjectedColumnBuildContext context {
            .scan_params = &params,
            .runtime_state = &runtime_state,
    };
    format::hive::HiveReader reader;

    TFileScanSlotInfo id_slot;
    id_slot.__set_is_file_slot(true);
    format::ColumnDefinition id_column {
            .identifier = Field::create_field<TYPE_STRING>("id"),
            .name = "id",
            .type = std::make_shared<DataTypeInt32>(),
    };

    TFileScanSlotInfo name_slot;
    name_slot.__set_is_file_slot(true);
    format::ColumnDefinition name_column {
            .identifier = Field::create_field<TYPE_STRING>("name"),
            .name = "name",
            .type = std::make_shared<DataTypeString>(),
    };

    ASSERT_TRUE(reader.annotate_projected_column(id_slot, &context, &id_column).ok());
    ASSERT_TRUE(id_column.has_identifier_field_id());
    EXPECT_EQ(id_column.get_identifier_position(), 2);
    EXPECT_EQ(context.next_file_column_idx, 1);

    ASSERT_TRUE(reader.annotate_projected_column(name_slot, &context, &name_column).ok());
    ASSERT_TRUE(name_column.has_identifier_field_id());
    EXPECT_EQ(name_column.get_identifier_position(), 0);
    EXPECT_EQ(context.next_file_column_idx, 2);
#ifndef NDEBUG
    reader.validate_projected_columns(context);
#endif
}

TEST(HiveReaderPositionMappingTest, PositionMappingDoesNotConsumePartitionSlots) {
    TQueryOptions query_options;
    query_options.hive_parquet_use_column_names = false;
    RuntimeState runtime_state;
    runtime_state.set_query_options(query_options);
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    params.__set_column_idxs({3});
    format::ProjectedColumnBuildContext context {
            .scan_params = &params,
            .runtime_state = &runtime_state,
    };
    format::hive::HiveReader reader;

    TFileScanSlotInfo partition_slot;
    partition_slot.__set_is_file_slot(false);
    format::ColumnDefinition partition_column {
            .identifier = Field::create_field<TYPE_STRING>("year"),
            .name = "year",
            .type = std::make_shared<DataTypeInt32>(),
    };

    TFileScanSlotInfo value_slot;
    value_slot.__set_is_file_slot(true);
    format::ColumnDefinition value_column {
            .identifier = Field::create_field<TYPE_STRING>("value"),
            .name = "value",
            .type = std::make_shared<DataTypeInt32>(),
    };

    ASSERT_TRUE(reader.annotate_projected_column(partition_slot, &context, &partition_column).ok());
    ASSERT_TRUE(partition_column.has_identifier_name());
    EXPECT_EQ(partition_column.get_identifier_name(), "year");
    EXPECT_EQ(context.next_file_column_idx, 0);

    ASSERT_TRUE(reader.annotate_projected_column(value_slot, &context, &value_column).ok());
    ASSERT_TRUE(value_column.has_identifier_field_id());
    EXPECT_EQ(value_column.get_identifier_position(), 3);
    EXPECT_EQ(context.next_file_column_idx, 1);
#ifndef NDEBUG
    reader.validate_projected_columns(context);
#endif
}

TEST(HiveReaderPositionMappingTest, PositionMappingFailsWhenColumnIdxsMissing) {
    TQueryOptions query_options;
    query_options.hive_parquet_use_column_names = false;
    RuntimeState runtime_state;
    runtime_state.set_query_options(query_options);
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    format::ProjectedColumnBuildContext context {
            .scan_params = &params,
            .runtime_state = &runtime_state,
    };
    format::hive::HiveReader reader;

    TFileScanSlotInfo value_slot;
    value_slot.__set_is_file_slot(true);
    format::ColumnDefinition value_column {
            .identifier = Field::create_field<TYPE_STRING>("value"),
            .name = "value",
            .type = std::make_shared<DataTypeInt32>(),
    };

    auto status = reader.annotate_projected_column(value_slot, &context, &value_column);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(context.next_file_column_idx, 0);
}

} // namespace doris
