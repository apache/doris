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

#include "exec/scan/file_scanner_v2.h"

#include <gen_cpp/PlanNodes_types.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cloud/config.h"
#include "common/config.h"
#include "common/consts.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exec/operator/file_scan_operator.h"
#include "exec/runtime_filter/runtime_filter_definitions.h"
#include "exec/scan/file_scan_io_context.h"
#include "exec/scan/file_scanner.h"
#include "exec/scan/split_source_connector.h"
#include "exprs/create_predicate_function.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vbloom_predicate.h"
#include "exprs/vdirect_in_predicate.h"
#include "exprs/vliteral.h"
#include "exprs/vruntimefilter_wrapper.h"
#include "exprs/vslot_ref.h"
#include "format_v2/expr/cast.h"
#include "format_v2/file_scan_context.h"
#include "io/cache/block_file_cache_profile.h"
#include "runtime/thread_context.h"
#include "runtime/workload_management/io_context.h"
#include "runtime/workload_management/resource_context.h"
#include "storage/id_manager.h"
#include "testutil/desc_tbl_builder.h"
#include "testutil/mock/mock_runtime_state.h"
#include "util/defer_op.h"

namespace doris {
namespace {

constexpr int kIcebergPositionDeleteContent = 1;
constexpr int kIcebergDeletionVectorContent = 3;

TFileRangeDesc range_with_format(std::string table_format, TFileFormatType::type format_type) {
    TFileRangeDesc range;
    range.__set_format_type(format_type);
    if (!table_format.empty()) {
        TTableFormatFileDesc table_desc;
        table_desc.__set_table_format_type(std::move(table_format));
        range.__set_table_format_params(std::move(table_desc));
    }
    return range;
}

TFileRangeDesc iceberg_position_deletes_range(TFileFormatType::type format_type, int content) {
    auto range = range_with_format("iceberg", format_type);
    TIcebergFileDesc iceberg_params;
    iceberg_params.__set_content(content);
    range.table_format_params.__set_iceberg_params(std::move(iceberg_params));
    return range;
}

TFileRangeDesc hudi_range_with_delta_logs() {
    auto range = range_with_format("hudi", TFileFormatType::FORMAT_PARQUET);
    THudiFileDesc hudi_params;
    hudi_params.__set_delta_logs({"delta.log"});
    range.table_format_params.__set_hudi_params(std::move(hudi_params));
    return range;
}

TFileRangeDesc legacy_paimon_jni_range_without_reader_type() {
    auto range = range_with_format("paimon", TFileFormatType::FORMAT_JNI);
    TPaimonFileDesc paimon_params;
    paimon_params.__set_paimon_split("legacy-split");
    paimon_params.__set_paimon_predicate("legacy-predicate");
    range.table_format_params.__set_paimon_params(std::move(paimon_params));
    return range;
}

TEST(FileScannerTest, V1CountPushdownRequiresExplicitCountStarArguments) {
    EXPECT_EQ(TPushAggOp::type::COUNT, FileScanner::TEST_effective_push_down_agg_type(
                                               TPushAggOp::type::COUNT, std::vector<int32_t> {}));

    // A missing field is an old FE plan with unknown COUNT semantics, not COUNT(*).
    EXPECT_EQ(TPushAggOp::type::NONE, FileScanner::TEST_effective_push_down_agg_type(
                                              TPushAggOp::type::COUNT, std::nullopt));
    // V1 cannot evaluate COUNT(col) NULL/CAST semantics before replacing the reader with
    // CountReader, so an explicit argument must use the normal scan path.
    EXPECT_EQ(TPushAggOp::type::NONE, FileScanner::TEST_effective_push_down_agg_type(
                                              TPushAggOp::type::COUNT, std::vector<int32_t> {7}));

    // The COUNT argument field must not affect other storage-layer aggregate operations.
    EXPECT_EQ(TPushAggOp::type::MINMAX, FileScanner::TEST_effective_push_down_agg_type(
                                                TPushAggOp::type::MINMAX, std::nullopt));
}

TEST(FileScannerTest, CountStarPlaceholderIsNotASemanticProjection) {
    EXPECT_TRUE(ScanLocalStateBase::is_count_star_pushdown(TPushAggOp::type::COUNT,
                                                           std::vector<int32_t> {}));
    EXPECT_FALSE(ScanLocalStateBase::is_count_star_pushdown(TPushAggOp::type::COUNT,
                                                            std::vector<int32_t> {7}));
    EXPECT_FALSE(ScanLocalStateBase::is_count_star_pushdown(TPushAggOp::type::COUNT, std::nullopt));
    EXPECT_FALSE(ScanLocalStateBase::is_count_star_pushdown(TPushAggOp::type::MINMAX,
                                                            std::vector<int32_t> {}));
}

TEST(FileScannerV2Test, AdaptiveBatchSizeRunsForAggregateFallbackOnly) {
    EXPECT_TRUE(FileScannerV2::TEST_should_run_adaptive_batch_size(true, false));
    EXPECT_FALSE(FileScannerV2::TEST_should_run_adaptive_batch_size(true, true));
    EXPECT_FALSE(FileScannerV2::TEST_should_run_adaptive_batch_size(false, false));
}

TEST(FileScannerV2Test, AggregateOutputDoesNotTrainAdaptiveBatchSize) {
    const auto saved = config::enable_adaptive_batch_size;
    Defer restore {[&] { config::enable_adaptive_batch_size = saved; }};
    config::enable_adaptive_batch_size = true;
    TQueryOptions options;
    options.__set_batch_size(8192);
    options.__set_preferred_block_size_bytes(1024 * 1024);
    RuntimeState state(options, TQueryGlobals());
    RuntimeProfile profile("aggregate_adaptive");
    auto reader = std::make_unique<format::TableReader>();
    auto* runtime = reader.get();
    FileScannerV2 scanner(&state, &profile, std::move(reader));
    scanner._adaptive_batch_predicted_rows_counter =
            ADD_COUNTER(&profile, "Predicted", TUnit::UNIT);
    scanner._adaptive_batch_actual_bytes_counter = ADD_COUNTER(&profile, "Actual", TUnit::BYTES);
    scanner._adaptive_batch_probe_count_counter = ADD_COUNTER(&profile, "Probes", TUnit::UNIT);
    scanner._current_split.source_progress = std::make_shared<SourceSplitProgress>();
    scanner._init_adaptive_batch_size_state(TFileFormatType::FORMAT_PARQUET);
    ASSERT_NE(scanner._block_size_predictor, nullptr);
    auto type = std::make_shared<DataTypeInt32>();
    auto values = ColumnInt32::create();
    values->insert_value(1);
    values->insert_value(5);
    Block block {{std::move(values), type, "value"}};

    // The reader's execution state, rather than the requested opcode, controls both histories.
    runtime->_current_split_uses_aggregate_pushdown = true;
    EXPECT_FALSE(scanner._should_run_adaptive_batch_size());
    scanner._update_adaptive_batch_size(block);
    EXPECT_FALSE(scanner._block_size_predictor->has_history());
    EXPECT_FALSE(
            scanner._current_split.source_progress->adaptive_batch_bytes_per_row().has_value());

    runtime->_current_split_uses_aggregate_pushdown = false;
    EXPECT_TRUE(scanner._should_run_adaptive_batch_size());
    scanner._update_adaptive_batch_size(block);
    EXPECT_TRUE(scanner._block_size_predictor->has_history());
    EXPECT_TRUE(scanner._current_split.source_progress->adaptive_batch_bytes_per_row().has_value());
    EXPECT_EQ(scanner._adaptive_batch_probe_count_counter->value(), 1);
}

struct RetryableCloseState {
    int close_calls = 0;
};

class RetryableCloseTableReader final : public format::TableReader {
public:
    explicit RetryableCloseTableReader(std::shared_ptr<RetryableCloseState> state)
            : _state(std::move(state)) {}

    Status close() override {
        ++_state->close_calls;
        if (_state->close_calls == 1) {
            return Status::InternalError("injected table reader close failure");
        }
        return Status::OK();
    }

private:
    std::shared_ptr<RetryableCloseState> _state;
};

class CapturingSplitTableReader final : public format::TableReader {
public:
    Status prepare_split(const format::SplitReadOptions& options) override {
        conjunct_count = options.conjuncts.has_value() ? options.conjuncts->size() : 0;
        partition_prune_conjunct_count = options.partition_prune_conjuncts.size();
        return Status::OK();
    }

    size_t conjunct_count = 0;
    size_t partition_prune_conjunct_count = 0;
};

VExprSPtr slot_ref(int slot_id, int column_id, DataTypePtr type, const std::string& name) {
    return VSlotRef::create_shared(slot_id, column_id, -1, std::move(type), name);
}

TExprNode bool_in_pred_node();

class UnsafePartitionPredicate final : public VExpr {
public:
    UnsafePartitionPredicate() : VExpr(std::make_shared<DataTypeUInt8>(), false) {}

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t count,
                               ColumnPtr& result_column) const override {
        auto result = ColumnUInt8::create();
        result->get_data().resize_fill(count, 1);
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }
    bool is_safe_to_execute_on_selected_rows() const override { return false; }

private:
    const std::string _expr_name = "UnsafePartitionPredicate";
};

class UndigestibleRuntimePredicate final : public VExpr {
public:
    UndigestibleRuntimePredicate() : VExpr(std::make_shared<DataTypeUInt8>(), false) {}

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t count,
                               ColumnPtr& result_column) const override {
        result_column = ColumnUInt8::create(count, 1);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }
    uint64_t get_digest(uint64_t) const override { return 0; }

private:
    const std::string _expr_name = "undigestible_runtime_predicate";
};

VExprContextSPtr runtime_filter_context(VExprSPtr impl, int filter_id) {
    const auto node = bool_in_pred_node();
    return VExprContext::create_shared(
            VRuntimeFilterWrapper::create_shared(node, std::move(impl), 0.4, false, filter_id));
}

class CloudFileCacheConfigGuard {
public:
    CloudFileCacheConfigGuard()
            : _cloud_unique_id(config::cloud_unique_id),
              _enable_file_cache(config::enable_file_cache) {}

    ~CloudFileCacheConfigGuard() {
        config::cloud_unique_id = _cloud_unique_id;
        config::enable_file_cache = _enable_file_cache;
    }

private:
    std::string _cloud_unique_id;
    bool _enable_file_cache;
};

TUniqueId make_query_id() {
    TUniqueId query_id;
    query_id.hi = 100;
    query_id.lo = 200;
    return query_id;
}

TNetworkAddress make_fe_addr() {
    TNetworkAddress fe_addr;
    fe_addr.hostname = "127.0.0.1";
    fe_addr.port = 9030;
    return fe_addr;
}

TExprNode bool_in_pred_node() {
    TTypeDesc bool_type;
    TTypeNode bool_node;
    TScalarType bool_scalar_type;
    bool_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    bool_node.__set_type(TTypeNodeType::SCALAR);
    bool_node.__set_scalar_type(bool_scalar_type);
    bool_type.types.push_back(bool_node);

    TExprNode node;
    node.__set_type(bool_type);
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.in_predicate.__set_is_not_in(false);
    node.__set_opcode(TExprOpcode::FILTER_IN);
    node.__set_is_nullable(false);
    return node;
}

VExprContextSPtr int_in_runtime_filter(const std::vector<int32_t>& values, int filter_id) {
    std::shared_ptr<HybridSetBase> filter(create_set(PrimitiveType::TYPE_INT, false));
    for (const auto value : values) {
        filter->insert(&value);
    }
    const auto node = bool_in_pred_node();
    auto impl = VDirectInPredicate::create_shared(node, std::move(filter), true);
    impl->add_child(slot_ref(1, 0, std::make_shared<DataTypeInt32>(), "rf_key"));
    return runtime_filter_context(std::move(impl), filter_id);
}

VExprContextSPtr int_bloom_runtime_filter(const std::vector<int32_t>& values, int filter_id) {
    std::shared_ptr<BloomFilterFuncBase> filter(
            create_bloom_filter(PrimitiveType::TYPE_INT, false));
    RuntimeFilterParams params;
    params.filter_type = RuntimeFilterType::BLOOM_FILTER;
    params.column_return_type = PrimitiveType::TYPE_INT;
    params.bloom_filter_size = 1024;
    filter->init_params(&params);
    EXPECT_TRUE(filter->init_with_fixed_length(1024).ok());
    auto value_column = ColumnInt32::create();
    for (const auto value : values) {
        value_column->insert_value(value);
    }
    ColumnPtr values_column_ptr = std::move(value_column);
    filter->insert_fixed_len(values_column_ptr, 0);

    TExprNode node = bool_in_pred_node();
    node.__set_node_type(TExprNodeType::BLOOM_PRED);
    node.__set_opcode(TExprOpcode::RT_FILTER);
    auto impl = VBloomPredicate::create_shared(node);
    impl->set_filter(std::move(filter));
    impl->add_child(slot_ref(1, 0, std::make_shared<DataTypeInt32>(), "rf_key"));
    return runtime_filter_context(std::move(impl), filter_id);
}

VExprContextSPtr int_minmax_runtime_filter(int32_t upper_bound, int filter_id) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    VExprSPtr impl;
    TExprNode node;
    EXPECT_TRUE(create_vbin_predicate(int_type, TExprOpcode::LE, impl, &node, false).ok());
    impl->add_child(slot_ref(1, 0, int_type, "rf_key"));
    VExprSPtr literal;
    EXPECT_TRUE(create_literal(int_type, &upper_bound, literal).ok());
    impl->add_child(std::move(literal));
    return runtime_filter_context(std::move(impl), filter_id);
}

} // namespace

// Scenario: FileScannerV2::is_supported should honor table format, scan params format, and the
// optional per-range file format override as a single matrix.
TEST(FileScannerV2Test, SupportedFormatMatrix) {
    struct Case {
        std::string table_format;
        TFileFormatType::type params_format;
        std::optional<TFileFormatType::type> range_format;
        bool expected;
    };

    const std::vector<Case> cases {
            {"", TFileFormatType::FORMAT_PARQUET, std::nullopt, true},
            {"tvf", TFileFormatType::FORMAT_PARQUET, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_PARQUET, std::nullopt, true},
            {"iceberg", TFileFormatType::FORMAT_PARQUET, std::nullopt, true},
            {"paimon", TFileFormatType::FORMAT_PARQUET, std::nullopt, true},
            {"hudi", TFileFormatType::FORMAT_PARQUET, std::nullopt, true},
            {"jdbc", TFileFormatType::FORMAT_PARQUET, std::nullopt, false},
            {"", TFileFormatType::FORMAT_JNI, std::nullopt, false},
            {"hive", TFileFormatType::FORMAT_ORC, std::nullopt, true},
            {"transactional_hive", TFileFormatType::FORMAT_ORC, std::nullopt, false},
            {"jdbc", TFileFormatType::FORMAT_JNI, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_JNI, std::nullopt, false},
            {"", TFileFormatType::FORMAT_CSV_PLAIN, std::nullopt, true},
            {"tvf", TFileFormatType::FORMAT_CSV_GZ, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_CSV_BZ2, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_CSV_LZ4FRAME, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_CSV_LZ4BLOCK, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_CSV_LZOP, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_CSV_DEFLATE, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_CSV_SNAPPYBLOCK, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_PROTO, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_TEXT, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_JSON, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_ORC, true},
            {"hive", TFileFormatType::FORMAT_ORC, TFileFormatType::FORMAT_PARQUET, true},
            {"hive", TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_CSV_PLAIN, true},
            {"hive", TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_TEXT, true},
            {"hive", TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_JSON, true},
            {"remote_doris", TFileFormatType::FORMAT_ARROW, std::nullopt, true},
            {"hive", TFileFormatType::FORMAT_ARROW, std::nullopt, false},
            {"", TFileFormatType::FORMAT_ARROW, std::nullopt, false},
            {"", TFileFormatType::FORMAT_WAL, std::nullopt, true},
            {.table_format = "es",
             .params_format = TFileFormatType::FORMAT_ES_HTTP,
             .range_format = std::nullopt,
             .expected = true},
            {"", TFileFormatType::FORMAT_ES_HTTP, std::nullopt, false},
            {"", TFileFormatType::FORMAT_LANCE, std::nullopt, false},
    };

    for (const auto& test_case : cases) {
        TFileScanRangeParams params;
        params.__set_format_type(test_case.params_format);
        auto range = range_with_format(test_case.table_format,
                                       test_case.range_format.value_or(test_case.params_format));
        if (!test_case.range_format.has_value()) {
            range.__isset.format_type = false;
        }
        EXPECT_EQ(FileScannerV2::is_supported(params, range), test_case.expected)
                << "table_format=" << test_case.table_format
                << ", params_format=" << static_cast<int>(test_case.params_format)
                << ", range_has_format=" << test_case.range_format.has_value();
    }

    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    EXPECT_FALSE(FileScannerV2::is_supported(params, hudi_range_with_delta_logs()));
}

// Ready IN/Bloom/MinMax runtime filters all expose their payload through get_digest(). Rebuilding
// the scanner digest must therefore be stable for the same payload and isolated for a different
// payload. An RF without a complete digest remains the zero-digest safety fallback.
TEST(FileScannerV2Test, ConditionCacheDigestIncludesRuntimeFilterPayload) {
    constexpr uint64_t seed = 12345;
    const auto digest = [](uint64_t initial_seed, const VExprContextSPtr& conjunct) {
        return Scanner::TEST_build_condition_cache_digest(initial_seed, {conjunct});
    };

    EXPECT_EQ(digest(seed, int_in_runtime_filter({7, 9}, 1)),
              digest(seed, int_in_runtime_filter({9, 7}, 1)));
    EXPECT_NE(digest(seed, int_in_runtime_filter({7, 9}, 1)),
              digest(seed, int_in_runtime_filter({8, 10}, 1)));

    EXPECT_EQ(digest(seed, int_bloom_runtime_filter({7, 9}, 2)),
              digest(seed, int_bloom_runtime_filter({7, 9}, 2)));
    EXPECT_NE(digest(seed, int_bloom_runtime_filter({7, 9}, 2)),
              digest(seed, int_bloom_runtime_filter({8, 10}, 2)));

    EXPECT_EQ(digest(seed, int_minmax_runtime_filter(9, 3)),
              digest(seed, int_minmax_runtime_filter(9, 3)));
    EXPECT_NE(digest(seed, int_minmax_runtime_filter(9, 3)),
              digest(seed, int_minmax_runtime_filter(10, 3)));

    EXPECT_EQ(digest(seed,
                     runtime_filter_context(std::make_shared<UndigestibleRuntimePredicate>(), 4)),
              0);
}

// Scenario: Iceberg position-delete system table splits use FileScannerV2 for both native delete
// formats and V3 deletion vectors. Avro remains unsupported and is rejected by FE before routing.
TEST(FileScannerV2Test, IcebergPositionDeletesSupportNativeFormats) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);

    const auto parquet_position_delete = iceberg_position_deletes_range(
            TFileFormatType::FORMAT_PARQUET, kIcebergPositionDeleteContent);
    const auto parquet_deletion_vector = iceberg_position_deletes_range(
            TFileFormatType::FORMAT_PARQUET, kIcebergDeletionVectorContent);
    const auto orc_position_delete = iceberg_position_deletes_range(TFileFormatType::FORMAT_ORC,
                                                                    kIcebergPositionDeleteContent);
    const auto avro_position_delete = iceberg_position_deletes_range(TFileFormatType::FORMAT_AVRO,
                                                                     kIcebergPositionDeleteContent);

    EXPECT_TRUE(FileScannerV2::is_supported(params, parquet_position_delete));
    EXPECT_TRUE(FileScannerV2::is_supported(params, parquet_deletion_vector));
    EXPECT_TRUE(FileScannerV2::is_supported(params, orc_position_delete));
    EXPECT_FALSE(FileScannerV2::is_supported(params, avro_position_delete));
}

TEST(FileScannerV2Test, ArrowStreamLoadsSelectV2) {
    TQueryOptions options;
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_ARROW);
    params.__set_file_type(TFileType::FILE_STREAM);
    params.__set_src_tuple_id(0);
    TFileRangeDesc range;
    range.__set_format_type(TFileFormatType::FORMAT_ARROW);
    range.__set_file_type(TFileType::FILE_STREAM);
    range.__set_load_id(TUniqueId());
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(options, true, params));
    EXPECT_TRUE(FileScannerV2::is_supported(params, range));
}

TEST(FileScannerV2Test, FileScanLocalStateSelectsV2ForSupportedQueriesAndLoads) {
    TQueryOptions query_options;
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);

    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));

    query_options.__set_enable_file_scanner_v2(false);
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));

    query_options.__set_enable_file_scanner_v2(true);
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, true, params));

    params.__set_format_type(TFileFormatType::FORMAT_WAL);
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.__set_format_type(TFileFormatType::FORMAT_JNI);
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.__set_format_type(TFileFormatType::FORMAT_LANCE);
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));

    params.__set_format_type(TFileFormatType::FORMAT_ES_HTTP);
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, true, params));
    query_options.__set_enable_file_scanner_v2(false);
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    query_options.__set_enable_file_scanner_v2(true);

    params.__set_format_type(TFileFormatType::FORMAT_ORC);
    TTableFormatFileDesc table_format_params;
    table_format_params.__set_table_format_type("transactional_hive");
    params.__set_table_format_params(table_format_params);
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));

    params.table_format_params.__set_table_format_type("hive");
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));

    query_options.__set_enable_file_scanner_v2(false);
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));

    params.format_type = TFileFormatType::FORMAT_PARQUET;
    params.__set_hive_parquet_time_zone("Asia/Shanghai");
    // An intermediate FE's explicit field 36 also needs a reader that can honor its timezone.
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.__isset.hive_parquet_time_zone = false;
    params.__set_parquet_timestamp_semantics_version(1);
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, true, params));
    // Paimon keeps FORMAT_JNI at scan level even when its ranges are native Parquet files.
    params.format_type = TFileFormatType::FORMAT_JNI;
    params.__set_paimon_predicate("encoded-predicate");
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.__set_history_schema_info({schema::external::TSchema {}});
    // Native ORC has history schemas too; that metadata alone must not override the session.
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.__set_contains_native_parquet(false);
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.__set_contains_native_parquet(true);
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.__set_parquet_timestamp_semantics_version(0);
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.__set_hive_parquet_time_zone("");
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    params.format_type = TFileFormatType::FORMAT_ORC;
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
}

TEST(FileScannerV2Test, IcebergOrcDefaultCannotHideDeferredParquetRanges) {
    TQueryOptions options;
    options.__set_enable_file_scanner_v2(false);
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_ORC);
    params.__set_iceberg_scan_semantics_version(2);
    params.__set_parquet_timestamp_semantics_version(1);
    // Scanner construction precedes remote split delivery; the default says nothing about
    // retained Parquet files after changing write.format.default to ORC.
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(options, false, params));
    // ORC loads select V2 independently of the external-query session option.
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(options, true, params));
    params.__isset.parquet_timestamp_semantics_version = false;
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(options, false, params));
    params.__set_hive_parquet_time_zone("");
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(options, false, params));
    params.__isset.iceberg_scan_semantics_version = false;
    EXPECT_FALSE(FileScanLocalState::TEST_should_use_file_scanner_v2(options, false, params));
}

TEST(FileScannerV2Test, LegacyCountExemptionRequiresMetadataCountOnEveryRange) {
    auto scan_range = [](std::optional<int64_t> row_count) {
        TScanRangeParams params;
        auto& file_range = params.scan_range.ext_scan_range.file_scan_range;
        TFileRangeDesc range;
        if (row_count.has_value()) {
            TTableFormatFileDesc table_format;
            table_format.__set_table_level_row_count(*row_count);
            range.__set_table_format_params(table_format);
        }
        file_range.ranges.push_back(std::move(range));
        return params;
    };

    LocalSplitSourceConnector proven({scan_range(4), scan_range(0)}, 2);
    EXPECT_TRUE(proven.all_ranges_have_table_level_row_count());

    LocalSplitSourceConnector missing({scan_range(4), scan_range(std::nullopt)}, 2);
    EXPECT_FALSE(missing.all_ranges_have_table_level_row_count());

    LocalSplitSourceConnector invalid({scan_range(4), scan_range(-1)}, 2);
    EXPECT_FALSE(invalid.all_ranges_have_table_level_row_count());
}

TScanRangeParams scan_range_with_path(std::string path) {
    TScanRangeParams params;
    TFileRangeDesc range;
    range.__set_path(std::move(path));
    params.scan_range.ext_scan_range.file_scan_range.ranges.push_back(std::move(range));
    return params;
}

class RemoteStyleSplitSourceConnector final : public SplitSourceConnector {
public:
    explicit RemoteStyleSplitSourceConnector(std::vector<TFileRangeDesc> ranges)
            : _ranges(std::move(ranges)) {}

    Status get_next(bool* has_next, TFileRangeDesc* range,
                    const std::atomic_bool* /*scanner_stop*/) override {
        std::lock_guard lock(_lock);
        ++_get_next_calls;
        *has_next = _next < _ranges.size();
        if (*has_next) {
            *range = _ranges[_next++];
        }
        return Status::OK();
    }

    int num_scan_ranges() override { return cast_set<int>(_ranges.size()); }

    TFileScanRangeParams* get_params() override { return &_params; }

    int get_next_calls() const { return _get_next_calls.load(); }

private:
    std::mutex _lock;
    std::vector<TFileRangeDesc> _ranges;
    size_t _next = 0;
    std::atomic<int> _get_next_calls = 0;
    TFileScanRangeParams _params;
};

class BlockingRemoteStyleSplitSourceConnector final : public SplitSourceConnector {
public:
    explicit BlockingRemoteStyleSplitSourceConnector(TFileRangeDesc range)
            : _range(std::move(range)) {}

    Status get_next(bool* has_next, TFileRangeDesc* range,
                    const std::atomic_bool* /*scanner_stop*/) override {
        std::unique_lock lock(_lock);
        if (!_source_returned) {
            _source_returned = true;
            *has_next = true;
            *range = _range;
            return Status::OK();
        }
        _fetch_started = true;
        _fetch_cv.notify_all();
        _fetch_cv.wait(lock, [&]() { return _release_fetch; });
        *has_next = false;
        return Status::OK();
    }

    void wait_for_fetch() {
        std::unique_lock lock(_lock);
        _fetch_cv.wait(lock, [&]() { return _fetch_started; });
    }

    void release_fetch() {
        {
            std::lock_guard lock(_lock);
            _release_fetch = true;
        }
        _fetch_cv.notify_all();
    }

    int num_scan_ranges() override { return 1; }

    TFileScanRangeParams* get_params() override { return &_params; }

private:
    std::mutex _lock;
    std::condition_variable _fetch_cv;
    TFileRangeDesc _range;
    bool _source_returned = false;
    bool _fetch_started = false;
    bool _release_fetch = false;
    TFileScanRangeParams _params;
};

void expect_generated_splits_keep_source_alive(SplitSourceConnector* connector) {
    FileScanSplit source;
    bool has_next = false;
    ASSERT_TRUE(connector->get_next_split(&has_next, &source).ok());
    ASSERT_TRUE(has_next);
    ASSERT_TRUE(source.is_source_split);

    auto waiter = std::async(std::launch::async, [&]() {
        FileScanSplit split;
        bool waiter_has_next = false;
        auto status = connector->get_next_split(&waiter_has_next, &split);
        return std::make_tuple(status, waiter_has_next, std::move(split));
    });
    // Wait for raw EOF while the source split can still publish children.
    {
        std::unique_lock lock(connector->_split_lock);
        EXPECT_TRUE(connector->_split_ready.wait_for(lock, std::chrono::seconds(2),
                                                     [&] { return connector->_source_exhausted; }));
    }
    EXPECT_EQ(waiter.wait_for(std::chrono::seconds(0)), std::future_status::timeout);

    EXPECT_FALSE(connector->exhausted());
    FileScanSplit child;
    child.range = source.range;
    child.range.__set_start_offset(101);
    child.range.__set_size(17);
    ASSERT_TRUE(connector->finish_source_split(source, {child}).ok());

    ASSERT_EQ(waiter.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    auto [status, waiter_has_next, generated] = waiter.get();
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_TRUE(waiter_has_next);
    EXPECT_FALSE(generated.is_source_split);
    EXPECT_EQ(generated.range.start_offset, 101);
    EXPECT_EQ(generated.range.size, 17);

    FileScanSplit end;
    ASSERT_TRUE(connector->get_next_split(&has_next, &end).ok());
    EXPECT_FALSE(has_next);
    EXPECT_TRUE(connector->exhausted());
}

TEST(FileScannerV2Test, LocalSplitSourceWaitsForGeneratedRowGroupSplits) {
    LocalSplitSourceConnector connector({scan_range_with_path("local.parquet")}, 4);
    expect_generated_splits_keep_source_alive(&connector);
}

TEST(FileScannerV2Test, RemoteStyleSplitSourceWaitsForGeneratedRowGroupSplits) {
    TFileRangeDesc range;
    range.__set_path("remote.parquet");
    RemoteStyleSplitSourceConnector connector({range});
    expect_generated_splits_keep_source_alive(&connector);
    EXPECT_EQ(connector.get_next_calls(), 2);
}

TEST(FileScannerV2Test, RemoteFetchDoesNotBlockGeneratedSplitPublication) {
    TFileRangeDesc range;
    range.__set_path("remote.parquet");
    BlockingRemoteStyleSplitSourceConnector connector(std::move(range));
    FileScanSplit source;
    bool has_next = false;
    ASSERT_TRUE(connector.get_next_split(&has_next, &source).ok());
    ASSERT_TRUE(has_next);

    auto remote_fetch = std::async(std::launch::async, [&]() {
        FileScanSplit split;
        bool fetch_has_next = false;
        auto status = connector.get_next_split(&fetch_has_next, &split);
        return std::make_pair(status, fetch_has_next);
    });
    connector.wait_for_fetch();
    auto child_waiter = std::async(std::launch::async, [&]() {
        FileScanSplit split;
        bool child_available = false;
        auto status = connector.get_next_split(&child_available, &split);
        return std::make_tuple(status, child_available, std::move(split));
    });
    EXPECT_EQ(child_waiter.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);

    FileScanSplit child;
    child.range = source.range;
    child.range.__set_start_offset(101);
    auto publish = std::async(std::launch::async,
                              [&]() { return connector.finish_source_split(source, {child}); });
    const bool publish_completed_while_fetch_blocked =
            publish.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
    const bool child_published_while_fetch_blocked =
            child_waiter.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
    connector.release_fetch();

    const auto publish_status = publish.get();
    ASSERT_TRUE(publish_status.ok()) << publish_status;
    ASSERT_TRUE(publish_completed_while_fetch_blocked);
    ASSERT_TRUE(child_published_while_fetch_blocked);
    auto [child_status, child_available, generated] = child_waiter.get();
    ASSERT_TRUE(child_status.ok()) << child_status;
    ASSERT_TRUE(child_available);
    EXPECT_EQ(generated.range.start_offset, 101);
    auto [fetch_status, fetch_has_next] = remote_fetch.get();
    ASSERT_TRUE(fetch_status.ok()) << fetch_status;
    EXPECT_FALSE(fetch_has_next);
}

TEST(FileScannerV2Test, FinalRemoteFetchRechecksChildrenPublishedWhileBlocked) {
    TFileRangeDesc range;
    range.__set_path("remote.parquet");
    BlockingRemoteStyleSplitSourceConnector connector(std::move(range));
    FileScanSplit source;
    bool has_next = false;
    ASSERT_TRUE(connector.get_next_split(&has_next, &source).ok());
    ASSERT_TRUE(has_next);

    auto remote_fetch = std::async(std::launch::async, [&]() {
        FileScanSplit split;
        bool fetch_has_next = false;
        auto status = connector.get_next_split(&fetch_has_next, &split);
        return std::make_tuple(status, fetch_has_next, std::move(split));
    });
    connector.wait_for_fetch();

    FileScanSplit child;
    child.range = source.range;
    child.range.__set_start_offset(101);
    child.range.__set_size(17);
    auto second = child;
    second.range.__set_start_offset(118);
    auto published = connector.finish_source_split(source, {child, second});
    connector.release_fetch();
    ASSERT_TRUE(published.ok());

    ASSERT_EQ(remote_fetch.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    auto [fetch_status, fetch_has_next, generated] = remote_fetch.get();
    ASSERT_TRUE(fetch_status.ok()) << fetch_status;
    ASSERT_TRUE(fetch_has_next);
    EXPECT_EQ(generated.range.start_offset, 101);
    EXPECT_EQ(generated.range.size, 17);

    // Raw EOF is final and no producer remains, but one child is still queued.
    EXPECT_FALSE(connector.exhausted());
    ASSERT_TRUE(connector.get_next_split(&has_next, &generated).ok());
    ASSERT_TRUE(has_next);
    EXPECT_EQ(generated.range.start_offset, 118);
    EXPECT_TRUE(connector.exhausted());

    FileScanSplit end;
    ASSERT_TRUE(connector.get_next_split(&has_next, &end).ok());
    EXPECT_FALSE(has_next);
    EXPECT_TRUE(connector.exhausted());
}

TEST(FileScannerV2Test, RawSourceClearsGeneratedChildEnvelope) {
    LocalSplitSourceConnector connector({scan_range_with_path("next-local.parquet")}, 1);
    FileScanSplit reused;
    auto stale_source_range = std::make_shared<TFileRangeDesc>();
    stale_source_range->__set_path("stale-child.parquet");
    reused.source_range = std::move(stale_source_range);
    reused.start_offset = 101;
    reused.size = 17;
    reused.clear_table_level_row_count = true;
    reused.file_context = std::make_shared<const FileContext>();
    reused.condition_cache_split_context = std::make_shared<ConditionCacheSplitContext>(1);
    reused.format_split_id = 3;

    bool has_next = false;
    ASSERT_TRUE(connector.get_next_split(&has_next, &reused).ok());
    ASSERT_TRUE(has_next);
    EXPECT_TRUE(reused.is_source_split);
    EXPECT_EQ(reused.materialize_range().path, "next-local.parquet");
    EXPECT_EQ(reused.source_range, nullptr);
    EXPECT_EQ(reused.file_context, nullptr);
    EXPECT_EQ(reused.condition_cache_split_context, nullptr);
    EXPECT_EQ(reused.format_split_id, -1);
    ASSERT_TRUE(connector.finish_source_split(reused, {}).ok());
}

TEST(FileScannerV2Test, EosKeepsLastRangeIdentityForFinalAccounting) {
    TFileRangeDesc range;
    range.__set_path("remote.parquet");
    range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    range.__set_file_type(TFileType::FILE_S3);
    auto split_source =
            std::make_shared<RemoteStyleSplitSourceConnector>(std::vector<TFileRangeDesc> {range});

    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    MockRuntimeState state;
    RuntimeProfile profile("last_range_accounting");
    FileScannerV2 scanner(&state, &profile, nullptr);
    scanner._split_source = std::move(split_source);
    scanner._params = &params;
    EXPECT_FALSE(scanner.can_skip_open());

    bool has_next = false;
    ASSERT_TRUE(scanner._get_next_scan_range(&has_next).ok());
    ASSERT_TRUE(has_next);
    ASSERT_TRUE(scanner._split_source->finish_source_split(scanner._current_split, {}).ok());
    ASSERT_TRUE(scanner._get_next_scan_range(&has_next).ok());
    EXPECT_FALSE(has_next);
    EXPECT_TRUE(scanner.can_skip_open());
    EXPECT_TRUE(scanner._current_range.__isset.file_type);
    EXPECT_EQ(scanner._current_range.file_type, TFileType::FILE_S3);
    EXPECT_EQ(scanner._uncached_reader_bytes_storage(scanner._current_range.file_type),
              FileScannerV2::UncachedReaderBytesStorage::REMOTE);

    range.__set_file_type(TFileType::FILE_STREAM);
    scanner._split_source =
            std::make_shared<RemoteStyleSplitSourceConnector>(std::vector<TFileRangeDesc> {range});
    ASSERT_TRUE(scanner._get_next_scan_range(&has_next).ok());
    ASSERT_TRUE(has_next);
    // EOS is observable only after the claimed source is retired; otherwise the connector must
    // keep waiting for that source to publish generated children.
    ASSERT_TRUE(scanner._split_source->finish_source_split(scanner._current_split, {}).ok());
    ASSERT_TRUE(scanner._get_next_scan_range(&has_next).ok());
    EXPECT_FALSE(has_next);
    EXPECT_TRUE(scanner._should_update_load_counters());

    scanner._is_load = true;
    EXPECT_FALSE(scanner.can_skip_open());
}

TEST(FileScannerV2Test, GeneratedChildrenCompleteSourceProgressOnlyOnce) {
    LocalSplitSourceConnector connector({scan_range_with_path("two-groups.parquet")}, 1);
    FileScanSplit source;
    bool has_next = false;
    ASSERT_TRUE(connector.get_next_split(&has_next, &source).ok());
    ASSERT_TRUE(has_next);
    ASSERT_NE(source.source_progress, nullptr);

    FileScanSplit first_child;
    first_child.range = source.range;
    first_child.range.__set_start_offset(0);
    FileScanSplit second_child;
    second_child.range = source.range;
    second_child.range.__set_start_offset(100);
    ASSERT_TRUE(connector.finish_source_split(source, {first_child, second_child}).ok());

    FileScanSplit first;
    ASSERT_TRUE(connector.get_next_split(&has_next, &first).ok());
    ASSERT_TRUE(has_next);
    FileScanSplit second;
    ASSERT_TRUE(connector.get_next_split(&has_next, &second).ok());
    ASSERT_TRUE(has_next);
    ASSERT_NE(first.source_progress, nullptr);
    EXPECT_EQ(first.source_progress, second.source_progress);
    EXPECT_FALSE(first.source_progress->complete_one());
    EXPECT_TRUE(second.source_progress->complete_one());
}

TEST(FileScannerV2Test, GeneratedChildrenShareAdaptiveBatchHistory) {
    SourceSplitProgress source_progress;
    EXPECT_FALSE(source_progress.adaptive_batch_bytes_per_row().has_value());

    EXPECT_TRUE(source_progress.update_adaptive_batch_bytes_per_row(128.0));
    ASSERT_TRUE(source_progress.adaptive_batch_bytes_per_row().has_value());
    EXPECT_DOUBLE_EQ(*source_progress.adaptive_batch_bytes_per_row(), 128.0);

    EXPECT_FALSE(source_progress.update_adaptive_batch_bytes_per_row(256.0));
    ASSERT_TRUE(source_progress.adaptive_batch_bytes_per_row().has_value());
    EXPECT_DOUBLE_EQ(*source_progress.adaptive_batch_bytes_per_row(), 140.8);

    SourceSplitProgress concurrent_progress;
    std::atomic<int> first_samples = 0;
    std::vector<std::thread> publishers;
    for (int index = 0; index < 8; ++index) {
        publishers.emplace_back([&] {
            first_samples += concurrent_progress.update_adaptive_batch_bytes_per_row(64.0);
        });
    }
    for (auto& publisher : publishers) {
        publisher.join();
    }
    EXPECT_EQ(first_samples.load(), 1);
}

TEST(FileScannerV2Test, PhysicalChildrenDoNotChangeFileNumber) {
    RuntimeProfile profile("source_file_counter");
    auto* file_counter = ADD_COUNTER(&profile, "FileNumber", TUnit::UNIT);
    FileScanSplit source;
    source.is_source_split = true;
    FileScannerV2::TEST_update_file_counter(file_counter, source);

    FileScanSplit child;
    child.is_source_split = false;
    FileScannerV2::TEST_update_file_counter(file_counter, child);
    FileScannerV2::TEST_update_file_counter(file_counter, child);

    EXPECT_EQ(file_counter->value(), 1);
}

TEST(FileScannerV2Test, GeneratedChildrenKeepOneGlobalRowIdSourceMapping) {
    auto source_range = std::make_shared<TFileRangeDesc>();
    source_range->__set_path("shared.parquet");
    source_range->__set_start_offset(64);
    source_range->__set_size(1024);

    FileScanSplit first;
    first.source_range = source_range;
    first.start_offset = 128;
    first.size = 256;
    FileScanSplit second;
    second.source_range = source_range;
    second.start_offset = 512;
    second.size = 256;

    EXPECT_NE(first.materialize_range().start_offset, second.materialize_range().start_offset);
    EXPECT_EQ(first.source_identity_range().start_offset, source_range->start_offset);
    EXPECT_EQ(second.source_identity_range().start_offset, source_range->start_offset);

    IdFileMap id_file_map(0);
    const auto first_id = id_file_map.get_file_mapping_id(
            std::make_shared<FileMapping>(7, first.source_identity_range(), false));
    const auto second_id = id_file_map.get_file_mapping_id(
            std::make_shared<FileMapping>(7, second.source_identity_range(), false));
    EXPECT_EQ(first_id, second_id);
}

TFileRangeDesc paimon_rust_jni_range(bool with_schema_json = true) {
    auto range = range_with_format("paimon", TFileFormatType::FORMAT_JNI);
    TPaimonFileDesc paimon_params;
    paimon_params.__set_reader_type(TPaimonReaderType::PAIMON_RUST);
    paimon_params.__set_file_format("parquet");
    paimon_params.__set_paimon_split("serialized-rust-split");
    paimon_params.__set_paimon_table("/paimon/warehouse/db.db/t");
    paimon_params.__set_db_name("db");
    paimon_params.__set_table_name("t");
    if (with_schema_json) {
        paimon_params.__set_paimon_table_schema_json("{}");
    }
    range.table_format_params.__set_paimon_params(std::move(paimon_params));
    return range;
}

TEST(FileScannerV2Test, JniCompatibilityShapesUseV2Scanner) {
    TQueryOptions query_options;
    query_options.__set_enable_file_scanner_v2(true);

    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_JNI);
    EXPECT_TRUE(FileScanLocalState::TEST_should_use_file_scanner_v2(query_options, false, params));
    EXPECT_TRUE(FileScannerV2::is_supported(params, legacy_paimon_jni_range_without_reader_type()));
}

TEST(FileScannerV2Test, PaimonRustSplitUsesV2Scanner) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_JNI);

    // A complete rust split (schema json + serialized split) is supported by V2.
    EXPECT_TRUE(FileScannerV2::is_supported(params, paimon_rust_jni_range()));
    EXPECT_TRUE(FileScannerV2::TEST_validate_scan_range(params, paimon_rust_jni_range()).ok());

    // The schema-json pipeline field is required: a rust split without it cannot open the
    // table and is rejected at validation instead of failing deep inside the reader.
    const auto rust_range_without_schema = paimon_rust_jni_range(/*with_schema_json=*/false);
    EXPECT_FALSE(FileScannerV2::is_supported(params, rust_range_without_schema));
    const auto status = FileScannerV2::TEST_validate_scan_range(params, rust_range_without_schema);
    EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>());

    // Regression guard: PAIMON_CPP splits must remain on the V1 fallback.
    auto cpp_range = range_with_format("paimon", TFileFormatType::FORMAT_JNI);
    {
        TPaimonFileDesc cpp_paimon_params;
        cpp_paimon_params.__set_reader_type(TPaimonReaderType::PAIMON_CPP);
        cpp_paimon_params.__set_file_format("parquet");
        cpp_range.table_format_params.__set_paimon_params(std::move(cpp_paimon_params));
    }
    EXPECT_FALSE(FileScannerV2::is_supported(params, cpp_range));
}

TEST(FileScannerV2Test, IcebergDeleteSplitKeepsInitialScannerCountCap) {
    TQueryOptions query_options;
    query_options.__set_enable_file_scanner_v2(true);
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    TFileRangeDesc range;
    range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    TTableFormatFileDesc table_format;
    table_format.__set_table_format_type("iceberg");
    TIcebergFileDesc iceberg;
    TIcebergDeleteFileDesc delete_file;
    iceberg.__set_delete_files({delete_file});
    table_format.__set_iceberg_params(iceberg);
    range.__set_table_format_params(table_format);

    EXPECT_FALSE(FileScanLocalState::TEST_can_generate_physical_splits(query_options, false, params,
                                                                       range));
    EXPECT_EQ(FileScanLocalState::TEST_adjust_scanner_count(16, 1, false), 1);

    range.table_format_params.iceberg_params.__set_delete_files({});
    EXPECT_TRUE(FileScanLocalState::TEST_can_generate_physical_splits(query_options, false, params,
                                                                      range));
    EXPECT_EQ(FileScanLocalState::TEST_adjust_scanner_count(16, 1, true), 16);

    params.__set_format_type(TFileFormatType::FORMAT_ORC);
    range.__set_format_type(TFileFormatType::FORMAT_ORC);
    EXPECT_TRUE(FileScanLocalState::TEST_can_generate_physical_splits(query_options, false, params,
                                                                      range));
    range.table_format_params.iceberg_params.__set_delete_files({delete_file});
    EXPECT_FALSE(FileScanLocalState::TEST_can_generate_physical_splits(query_options, false, params,
                                                                       range));
}

TEST(FileScannerV2Test, NativePaimonOrcCanGeneratePhysicalSplits) {
    TQueryOptions query_options;
    query_options.__set_enable_file_scanner_v2(true);
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_JNI);
    TFileRangeDesc range;
    range.__set_format_type(TFileFormatType::FORMAT_JNI);
    TTableFormatFileDesc table_format;
    table_format.__set_table_format_type("paimon");
    TPaimonFileDesc paimon;
    paimon.__set_file_format("orc");
    table_format.__set_paimon_params(paimon);
    range.__set_table_format_params(table_format);

    EXPECT_TRUE(FileScanLocalState::TEST_can_generate_physical_splits(query_options, false, params,
                                                                      range));
}

TEST(FileScannerV2Test, FailedTableReaderCloseCanBeRetriedThroughScanner) {
    RuntimeState state;
    RuntimeProfile profile("file_scanner_v2_close_retry");
    auto close_state = std::make_shared<RetryableCloseState>();
    FileScannerV2 scanner(&state, &profile,
                          std::make_unique<RetryableCloseTableReader>(close_state));

    EXPECT_FALSE(scanner.close(&state).ok());
    EXPECT_EQ(close_state->close_calls, 1);
    EXPECT_TRUE(scanner.close(&state).ok());
    EXPECT_EQ(close_state->close_calls, 2);
    EXPECT_TRUE(scanner.close(&state).ok());
    EXPECT_EQ(close_state->close_calls, 2);
}

TEST(FileScannerV2Test, PartitionPruningRemainsEnabledWhenSessionSwitchIsFalse) {
    TQueryOptions query_options;
    query_options.__set_enable_runtime_filter_partition_prune(false);
    RuntimeState state {query_options, TQueryGlobals()};
    ObjectPool pool;
    TDescriptorTable thrift_descriptors;
    TTupleDescriptor tuple_descriptor;
    tuple_descriptor.id = 0;
    tuple_descriptor.byteSize = 0;
    tuple_descriptor.numNullBytes = 0;
    thrift_descriptors.tupleDescriptors.push_back(tuple_descriptor);
    DescriptorTbl* descriptors = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, thrift_descriptors, &descriptors).ok());
    TPlanNode plan_node;
    plan_node.node_id = 0;
    plan_node.node_type = TPlanNodeType::FILE_SCAN_NODE;
    plan_node.num_children = 0;
    plan_node.limit = -1;
    plan_node.row_tuples.push_back(0);
    // RowDescriptor requires one nullability entry for every row tuple on branch-4.1.
    plan_node.nullable_tuples.push_back(false);
    plan_node.file_scan_node.tuple_id = 0;
    plan_node.__isset.file_scan_node = true;
    FileScanOperatorX parent(&pool, plan_node, 0, *descriptors, 1);
    FileScanLocalState local_state(&state, &parent);
    RuntimeProfile profile("file_scanner_v2_partition_prune");
    auto table_reader = std::make_unique<CapturingSplitTableReader>();
    auto* captured = table_reader.get();
    FileScannerV2 scanner(&state, &profile, std::move(table_reader));
    scanner._local_state = &local_state;

    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    scanner._params = &params;
    scanner._slot_id_to_global_index.emplace(7, format::GlobalIndex(0));
    scanner._conjuncts = {VExprContext::create_shared(
            slot_ref(7, 7, std::make_shared<DataTypeInt32>(), "partition_col"))};

    const auto range = range_with_format("hive", TFileFormatType::FORMAT_PARQUET);
    ASSERT_TRUE(scanner._prepare_table_reader_split(range, {}).ok());
    EXPECT_EQ(captured->conjunct_count, 1);
    EXPECT_EQ(captured->partition_prune_conjunct_count, 0);

    ASSERT_TRUE(scanner._prepare_table_reader_split(
                               range, {{"partition_col", Field::create_field<TYPE_INT>(1)}})
                        .ok());
    EXPECT_EQ(captured->conjunct_count, 1);
    EXPECT_EQ(captured->partition_prune_conjunct_count, 1);
}

// Scenario: Once FileScannerV2 is selected, an unsupported range must fail instead of falling back
// to FileScanner.
TEST(FileScannerV2Test, ValidateScanRangeRejectsUnsupportedRange) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);

    const auto supported = range_with_format("hive", TFileFormatType::FORMAT_PARQUET);
    EXPECT_TRUE(FileScannerV2::TEST_validate_scan_range(params, supported).ok());

    const auto unsupported = range_with_format("lakesoul", TFileFormatType::FORMAT_PARQUET);
    const auto status = FileScannerV2::TEST_validate_scan_range(params, unsupported);
    EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
    EXPECT_NE(status.to_string().find("lakesoul"), std::string::npos);
}

// Scenario: external file scan IO contexts are query readers for SELECT so the shared file-cache
// gate can apply the query-level remote scan write limiter.
TEST(FileScannerV2Test, FileScanIoContextPropagatesQueryLimiterForSelect) {
    CloudFileCacheConfigGuard config_guard;
    config::cloud_unique_id = "file_scanner_io_context_ut";
    config::enable_file_cache = true;

    TQueryOptions query_options;
    query_options.__set_query_type(TQueryType::SELECT);
    query_options.__set_file_cache_query_limit_bytes(0);

    const auto query_id = make_query_id();
    const auto fe_addr = make_fe_addr();
    auto query_ctx = MockQueryContext::create(query_id, ExecEnv::GetInstance(), query_options,
                                              fe_addr, true, fe_addr);
    ASSERT_NE(query_ctx->remote_scan_cache_write_limiter(), nullptr);

    MockRuntimeState state;
    state._query_id = query_id;
    state.set_query_options(query_options);
    state._query_ctx_uptr = query_ctx;
    state._query_ctx = query_ctx.get();

    auto io_ctx = create_file_scan_io_context(&state);

    EXPECT_EQ(io_ctx->query_id, &state.query_id());
    EXPECT_EQ(io_ctx->reader_type, ReaderType::READER_QUERY);
    EXPECT_EQ(io_ctx->remote_scan_cache_write_limiter,
              query_ctx->remote_scan_cache_write_limiter());
}

// Scenario: LOAD file scans keep non-query reader semantics even when the byte-limit option exists.
TEST(FileScannerV2Test, FileScanIoContextDoesNotMarkLoadAsQueryReader) {
    TQueryOptions query_options;
    query_options.__set_query_type(TQueryType::LOAD);
    query_options.__set_file_cache_query_limit_bytes(0);

    MockRuntimeState state;
    state._query_id = make_query_id();
    state.set_query_options(query_options);
    state._query_ctx = nullptr;

    auto io_ctx = create_file_scan_io_context(&state);

    EXPECT_EQ(io_ctx->query_id, &state.query_id());
    EXPECT_EQ(io_ctx->reader_type, ReaderType::UNKNOWN);
    EXPECT_EQ(io_ctx->remote_scan_cache_write_limiter, nullptr);
}

// Both scanner generations use this helper, so query options must survive FE/BE version skew.
TEST(FileScannerV2Test, FileScanIoContextUsesExplicitQueryAdaptorOption) {
    MockRuntimeState state;
    state._query_id = make_query_id();
    state._query_ctx = nullptr;
    TQueryOptions options;
    options.__set_query_type(TQueryType::SELECT);
    state.set_query_options(options);
    EXPECT_FALSE(create_file_scan_io_context(&state)->enable_file_cache_io_adaptor);

    options.__set_enable_file_cache_io_adaptor(true);
    state.set_query_options(options);
    auto enabled = create_file_scan_io_context(&state);
    EXPECT_TRUE(enabled->enable_file_cache_io_adaptor);

    options.__set_enable_file_cache_io_adaptor(false);
    state.set_query_options(options);
    EXPECT_FALSE(create_file_scan_io_context(&state)->enable_file_cache_io_adaptor);
    EXPECT_TRUE(enabled->enable_file_cache_io_adaptor);

    options.__set_query_type(TQueryType::LOAD);
    options.__set_enable_file_cache_io_adaptor(true);
    state.set_query_options(options);
    EXPECT_FALSE(create_file_scan_io_context(&state)->enable_file_cache_io_adaptor);
}

// Scenario: FileScannerV2 converts only the file formats implemented by format_v2 readers and
// rejects everything else before TableReader::init sees an unsupported FileFormat.
TEST(FileScannerV2Test, FileFormatConversionMatrix) {
    struct Case {
        TFileFormatType::type input;
        std::optional<format::FileFormat> expected;
    };
    const std::vector<Case> cases {
            {TFileFormatType::FORMAT_PARQUET, format::FileFormat::PARQUET},
            {TFileFormatType::FORMAT_JNI, format::FileFormat::JNI},
            {TFileFormatType::FORMAT_CSV_PLAIN, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_CSV_GZ, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_CSV_BZ2, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_CSV_LZ4FRAME, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_CSV_LZ4BLOCK, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_CSV_LZOP, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_CSV_DEFLATE, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_CSV_SNAPPYBLOCK, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_PROTO, format::FileFormat::CSV},
            {TFileFormatType::FORMAT_TEXT, format::FileFormat::TEXT},
            {TFileFormatType::FORMAT_JSON, format::FileFormat::JSON},
            {TFileFormatType::FORMAT_ARROW, format::FileFormat::ARROW},
            {TFileFormatType::FORMAT_WAL, format::FileFormat::WAL},
            {TFileFormatType::FORMAT_LANCE, format::FileFormat::LANCE},
            {TFileFormatType::FORMAT_ORC, format::FileFormat::ORC},
    };

    for (const auto& test_case : cases) {
        format::FileFormat file_format = format::FileFormat::PARQUET;
        const auto status = FileScannerV2::TEST_to_file_format(test_case.input, &file_format);
        if (test_case.expected.has_value()) {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(file_format, *test_case.expected);
        } else {
            EXPECT_FALSE(status.ok());
        }
    }
}

TEST(FileScannerV2Test, RealtimeCounterDeltasUseReaderBytesAsRemoteWithoutCacheStats) {
    io::FileReaderStats file_reader_stats;
    io::FileCacheStatistics file_cache_statistics;
    int64_t last_read_bytes = 0;
    int64_t last_read_rows = 0;
    int64_t last_bytes_read_from_local = 0;
    int64_t last_bytes_read_from_remote = 0;

    file_reader_stats.read_bytes = 100;
    file_reader_stats.read_rows = 7;
    auto deltas = FileScannerV2::TEST_collect_realtime_counter_deltas(
            file_reader_stats, file_cache_statistics,
            FileScannerV2::UncachedReaderBytesStorage::REMOTE, &last_read_bytes, &last_read_rows,
            &last_bytes_read_from_local, &last_bytes_read_from_remote);
    EXPECT_EQ(7, deltas.scan_rows);
    EXPECT_EQ(100, deltas.scan_bytes);
    EXPECT_EQ(0, deltas.scan_bytes_from_local_storage);
    EXPECT_EQ(100, deltas.scan_bytes_from_remote_storage);

    deltas = FileScannerV2::TEST_collect_realtime_counter_deltas(
            file_reader_stats, file_cache_statistics,
            FileScannerV2::UncachedReaderBytesStorage::REMOTE, &last_read_bytes, &last_read_rows,
            &last_bytes_read_from_local, &last_bytes_read_from_remote);
    EXPECT_EQ(0, deltas.scan_rows);
    EXPECT_EQ(0, deltas.scan_bytes);
    EXPECT_EQ(0, deltas.scan_bytes_from_local_storage);
    EXPECT_EQ(0, deltas.scan_bytes_from_remote_storage);

    file_reader_stats.read_bytes = 160;
    file_reader_stats.read_rows = 9;
    deltas = FileScannerV2::TEST_collect_realtime_counter_deltas(
            file_reader_stats, file_cache_statistics,
            FileScannerV2::UncachedReaderBytesStorage::REMOTE, &last_read_bytes, &last_read_rows,
            &last_bytes_read_from_local, &last_bytes_read_from_remote);
    EXPECT_EQ(2, deltas.scan_rows);
    EXPECT_EQ(60, deltas.scan_bytes);
    EXPECT_EQ(0, deltas.scan_bytes_from_local_storage);
    EXPECT_EQ(60, deltas.scan_bytes_from_remote_storage);
}

TEST(FileScannerV2Test, FileReadBytesProfilePublishesOnlyNewScannerDelta) {
    int64_t reported = 0;
    EXPECT_EQ(FileScannerV2::TEST_cumulative_profile_delta(100, &reported), 100);
    EXPECT_EQ(FileScannerV2::TEST_cumulative_profile_delta(150, &reported), 50);
    EXPECT_EQ(FileScannerV2::TEST_cumulative_profile_delta(150, &reported), 0);
    EXPECT_EQ(reported, 150);
}

TEST(FileScannerV2Test, FileReaderProfilePublishesOnlyNewScannerDeltas) {
    io::FileReaderStats stats;
    int64_t reported_bytes = 0;
    int64_t reported_calls = 0;
    int64_t reported_time = 0;
    stats.read_bytes = 100;
    stats.read_calls = 10;
    stats.read_time_ns = 1000;
    auto deltas = FileScannerV2::TEST_collect_file_reader_profile_deltas(
            stats, &reported_bytes, &reported_calls, &reported_time);
    EXPECT_EQ(deltas.read_bytes, 100);
    EXPECT_EQ(deltas.read_calls, 10);
    EXPECT_EQ(deltas.read_time_ns, 1000);

    stats.read_bytes = 150;
    stats.read_calls = 12;
    stats.read_time_ns = 1400;
    deltas = FileScannerV2::TEST_collect_file_reader_profile_deltas(
            stats, &reported_bytes, &reported_calls, &reported_time);
    EXPECT_EQ(deltas.read_bytes, 50);
    EXPECT_EQ(deltas.read_calls, 2);
    EXPECT_EQ(deltas.read_time_ns, 400);
}

TEST(FileScannerV2Test, SplitPlanningUsesTheSameIgnoredErrorPolicyAsOpen) {
    EXPECT_EQ(FileScannerV2::TEST_classify_ignored_split_status(Status::NotFound("missing"), true,
                                                                false),
              FileScannerV2::IgnoredSplitStatus::NOT_FOUND);
    EXPECT_EQ(FileScannerV2::TEST_classify_ignored_split_status(Status::EndOfFile("empty"), false,
                                                                false),
              FileScannerV2::IgnoredSplitStatus::EMPTY);
    EXPECT_EQ(FileScannerV2::TEST_classify_ignored_split_status(Status::EndOfFile("stopped"), false,
                                                                true),
              FileScannerV2::IgnoredSplitStatus::NONE);
}

TEST(FileScannerV2Test, IcebergDeleteFilesDisablePhysicalSplitRefinement) {
    TFileRangeDesc range;
    EXPECT_TRUE(FileScannerV2::TEST_can_refine_source_split(range));

    TTableFormatFileDesc table_format;
    TIcebergFileDesc iceberg;
    iceberg.__set_delete_files({});
    table_format.__set_iceberg_params(iceberg);
    range.__set_table_format_params(table_format);
    EXPECT_TRUE(FileScannerV2::TEST_can_refine_source_split(range));

    TIcebergDeleteFileDesc delete_file;
    delete_file.__set_path("delete.parquet");
    iceberg.__set_delete_files({delete_file});
    table_format.__set_iceberg_params(iceberg);
    range.__set_table_format_params(table_format);
    EXPECT_FALSE(FileScannerV2::TEST_can_refine_source_split(range));
}

TEST(FileScannerV2Test, PhysicalSplitRefinementRequiresMultipleConstructedScanners) {
    TFileRangeDesc range;
    EXPECT_FALSE(FileScannerV2::TEST_should_refine_source_split(range, 1));
    EXPECT_TRUE(FileScannerV2::TEST_should_refine_source_split(range, 2));

    TIcebergDeleteFileDesc delete_file;
    delete_file.__set_path("delete.parquet");
    TIcebergFileDesc iceberg;
    iceberg.__set_delete_files({delete_file});
    TTableFormatFileDesc table_format;
    table_format.__set_iceberg_params(iceberg);
    range.__set_table_format_params(table_format);
    EXPECT_FALSE(FileScannerV2::TEST_should_refine_source_split(range, 2));
}

TEST(FileScannerV2Test, RealtimeCounterDeltasUseFileCacheDeltasWhenAvailable) {
    io::FileReaderStats file_reader_stats;
    io::FileCacheStatistics file_cache_statistics;
    int64_t last_read_bytes = 0;
    int64_t last_read_rows = 0;
    int64_t last_bytes_read_from_local = 0;
    int64_t last_bytes_read_from_remote = 0;

    file_reader_stats.read_bytes = 100;
    file_reader_stats.read_rows = 7;
    file_cache_statistics.bytes_read_from_local = 30;
    file_cache_statistics.bytes_read_from_remote = 70;
    auto deltas = FileScannerV2::TEST_collect_realtime_counter_deltas(
            file_reader_stats, file_cache_statistics,
            FileScannerV2::UncachedReaderBytesStorage::REMOTE, &last_read_bytes, &last_read_rows,
            &last_bytes_read_from_local, &last_bytes_read_from_remote);
    EXPECT_EQ(7, deltas.scan_rows);
    EXPECT_EQ(100, deltas.scan_bytes);
    EXPECT_EQ(30, deltas.scan_bytes_from_local_storage);
    EXPECT_EQ(70, deltas.scan_bytes_from_remote_storage);

    file_reader_stats.read_bytes = 125;
    file_reader_stats.read_rows = 10;
    file_cache_statistics.bytes_read_from_local = 35;
    file_cache_statistics.bytes_read_from_remote = 90;
    deltas = FileScannerV2::TEST_collect_realtime_counter_deltas(
            file_reader_stats, file_cache_statistics,
            FileScannerV2::UncachedReaderBytesStorage::REMOTE, &last_read_bytes, &last_read_rows,
            &last_bytes_read_from_local, &last_bytes_read_from_remote);
    EXPECT_EQ(3, deltas.scan_rows);
    EXPECT_EQ(25, deltas.scan_bytes);
    EXPECT_EQ(5, deltas.scan_bytes_from_local_storage);
    EXPECT_EQ(20, deltas.scan_bytes_from_remote_storage);
}

TEST(FileScannerV2Test, RealtimeCounterDeltasDoNotChargePeerCacheAsRemoteStorage) {
    io::FileReaderStats file_reader_stats;
    io::FileCacheStatistics file_cache_statistics;
    int64_t last_read_bytes = 0;
    int64_t last_read_rows = 0;
    int64_t last_bytes_read_from_local = 0;
    int64_t last_bytes_read_from_remote = 0;

    file_reader_stats.read_bytes = 100;
    file_reader_stats.read_rows = 7;
    file_cache_statistics.num_peer_io_total = 1;
    file_cache_statistics.bytes_read_from_peer = 100;
    auto deltas = FileScannerV2::TEST_collect_realtime_counter_deltas(
            file_reader_stats, file_cache_statistics,
            FileScannerV2::UncachedReaderBytesStorage::REMOTE, &last_read_bytes, &last_read_rows,
            &last_bytes_read_from_local, &last_bytes_read_from_remote);
    EXPECT_EQ(7, deltas.scan_rows);
    EXPECT_EQ(100, deltas.scan_bytes);
    EXPECT_EQ(0, deltas.scan_bytes_from_local_storage);
    EXPECT_EQ(0, deltas.scan_bytes_from_remote_storage);
}

TEST(FileScannerV2Test, RealtimeCounterDeltasDoNotChargeLocalFileFallbackAsRemoteStorage) {
    io::FileReaderStats file_reader_stats;
    io::FileCacheStatistics file_cache_statistics;
    int64_t last_read_bytes = 0;
    int64_t last_read_rows = 0;
    int64_t last_bytes_read_from_local = 0;
    int64_t last_bytes_read_from_remote = 0;

    file_reader_stats.read_bytes = 100;
    file_reader_stats.read_rows = 7;
    auto deltas = FileScannerV2::TEST_collect_realtime_counter_deltas(
            file_reader_stats, file_cache_statistics,
            FileScannerV2::UncachedReaderBytesStorage::LOCAL, &last_read_bytes, &last_read_rows,
            &last_bytes_read_from_local, &last_bytes_read_from_remote);
    EXPECT_EQ(7, deltas.scan_rows);
    EXPECT_EQ(100, deltas.scan_bytes);
    EXPECT_EQ(100, deltas.scan_bytes_from_local_storage);
    EXPECT_EQ(0, deltas.scan_bytes_from_remote_storage);
}

TEST(FileScannerV2Test, FileCacheStatisticsArePublishedToScannerProfile) {
    CloudFileCacheConfigGuard guard;
    config::enable_file_cache = true;
    MockRuntimeState state;
    ObjectPool pool;
    DescriptorTblBuilder builder(&pool);
    builder.declare_tuple() << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(), "k"};
    auto* descriptors = builder.build();
    state.set_desc_tbl(descriptors);
    TPlanNode plan;
    plan.__set_node_id(0);
    plan.__set_node_type(TPlanNodeType::FILE_SCAN_NODE);
    plan.__set_row_tuples({0});
    plan.__set_nullable_tuples({false});
    plan.file_scan_node.__set_tuple_id(0);
    plan.__isset.file_scan_node = true;
    FileScanOperatorX parent(&pool, plan, 0, *descriptors, 1);
    FileScanLocalState local(&state, &parent);
    local._custom_profile = std::make_unique<RuntimeProfile>("scan");
    ASSERT_TRUE(local._init_profile().ok());
    auto& profile = *local.scanner_profile();
    local._max_scanners = 2;
    auto source = std::make_shared<RemoteStyleSplitSourceConnector>(std::vector<TFileRangeDesc> {});
    source->get_params()->__set_src_tuple_id(-1);
    FileScannerV2 first(&state, &local, -1, source, &profile, nullptr, nullptr);
    FileScannerV2 second(&state, &local, -1, source, &profile, nullptr, nullptr);
    ASSERT_TRUE(first.init(&state, {}).ok());
    ASSERT_TRUE(second.init(&state, {}).ok());
    auto& stats = *first._file_cache_statistics;
    stats.num_local_io_total = 3;
    stats.num_remote_io_total = 5;
    stats.num_peer_io_total = 7;
    stats.bytes_read_from_local = 11;
    second._file_cache_statistics->bytes_read_from_remote = 13;
    second._file_cache_statistics->bytes_read_from_peer = 17;
    stats.bytes_write_into_cache = 5;
    second._file_cache_statistics->bytes_write_into_cache = 14;

    auto options = state.query_options();
    options.__set_enable_file_cache(false);
    state.set_query_options(options);
    first._collect_profile_before_close();
    EXPECT_EQ(nullptr, local._file_cache_profile_reporter);
    options.__set_enable_file_cache(true);
    state.set_query_options(options);
    std::thread worker([&] {
        SCOPED_ATTACH_TASK(&state);
        first._collect_profile_before_close();
    });
    second._collect_profile_before_close();
    worker.join();
    auto* reporter = local._file_cache_profile_reporter.get();
    ASSERT_NE(nullptr, reporter);
    first._collect_profile_before_close();
    second._collect_profile_before_close();
    EXPECT_EQ(reporter, local._file_cache_profile_reporter.get());
    EXPECT_EQ(19, state.get_query_ctx()->resource_ctx()->io_context()->bytes_write_into_cache());

    ASSERT_NE(profile.get_counter("FileCache"), nullptr);
    EXPECT_EQ(profile.get_counter("NumLocalIOTotal")->value(), 3);
    EXPECT_EQ(profile.get_counter("NumRemoteIOTotal")->value(), 5);
    EXPECT_EQ(profile.get_counter("NumPeerIOTotal")->value(), 7);
    EXPECT_EQ(profile.get_counter("BytesScannedFromCache")->value(), 11);
    EXPECT_EQ(profile.get_counter("BytesScannedFromRemote")->value(), 13);
    EXPECT_EQ(profile.get_counter("BytesScannedFromPeer")->value(), 17);
    EXPECT_EQ(profile.get_counter("BytesWriteIntoCache")->value(), 19);
    TRuntimeProfileTree tree;
    profile.to_thrift(&tree, 3);
    ASSERT_FALSE(tree.nodes.empty());
    const auto& children = tree.nodes[0].child_counters_map;
    ASSERT_TRUE(children.contains("FileReader"));
    EXPECT_TRUE(children.at("FileReader").contains("IO"));
    ASSERT_TRUE(children.contains("IO"));
    EXPECT_TRUE(children.at("IO").contains("FileCache"));
}

TEST(FileScannerV2Test, NotFoundIsSkippedOnlyWhenConfigured) {
    const auto not_found = Status::NotFound("missing external file");
    EXPECT_TRUE(FileScannerV2::TEST_should_skip_not_found(not_found, true));
    EXPECT_FALSE(FileScannerV2::TEST_should_skip_not_found(not_found, false));
    EXPECT_FALSE(
            FileScannerV2::TEST_should_skip_not_found(Status::InternalError("read failed"), true));
    EXPECT_FALSE(FileScannerV2::TEST_should_skip_not_found(Status::OK(), true));
}

TEST(FileScannerV2Test, EndOfFileIsSkippedAsEmptySplit) {
    EXPECT_TRUE(FileScannerV2::TEST_should_skip_empty(Status::EndOfFile("empty file"), false));
    // Deletion-vector and Parquet readers also use EOF to unwind an interrupted read. Once either
    // scanner stop flag is visible, the same status is no longer evidence of an empty file.
    EXPECT_FALSE(FileScannerV2::TEST_should_skip_empty(Status::EndOfFile("stop read."), true));
    EXPECT_FALSE(
            FileScannerV2::TEST_should_skip_empty(Status::InternalError("read failed"), false));
    EXPECT_FALSE(FileScannerV2::TEST_should_skip_empty(Status::OK(), false));
}

TEST(FileScannerV2Test, OrcScannerResidualFilterRetainsNextBatchContext) {
    auto status = FileScannerV2::TEST_contextualize_output_filter_status(
            Status::InvalidArgument("synthetic row filter failure"), TFileFormatType::FORMAT_ORC);
    EXPECT_NE(status.to_string().find("nextBatch failed"), std::string::npos) << status;
    EXPECT_NE(status.to_string().find("synthetic row filter failure"), std::string::npos) << status;

    status = FileScannerV2::TEST_contextualize_output_filter_status(
            Status::InvalidArgument("synthetic row filter failure"),
            TFileFormatType::FORMAT_PARQUET);
    EXPECT_EQ(status.to_string().find("nextBatch failed"), std::string::npos) << status;
}

TEST(FileScannerV2Test, RejectMismatchedPartitionValues) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("partition_metadata");
    FileScannerV2 scanner(&state, &profile, nullptr);
    TFileRangeDesc range;
    std::map<std::string, Field> values;
    EXPECT_TRUE(scanner._generate_partition_values(range, &values).ok());
    range.__set_columns_from_path_keys({"a", "b"});
    range.__set_columns_from_path({"7"});
    EXPECT_TRUE(
            scanner._generate_partition_values(range, &values).is<ErrorCode::INVALID_ARGUMENT>());
    range.__set_columns_from_path({"7", "8", "9"});
    EXPECT_TRUE(
            scanner._generate_partition_values(range, &values).is<ErrorCode::INVALID_ARGUMENT>());
    range.__set_columns_from_path({"7", "8"});
    EXPECT_TRUE(scanner._generate_partition_values(range, &values).ok());
    EXPECT_TRUE(values.empty());
}

// Scenario: partition slots are identified from the explicit FE category when present, otherwise
// from the legacy is_file_slot flag. Scanner-generated rowid columns must never be treated as
// partition columns even if FE marks them as non-file slots.
TEST(FileScannerV2Test, PartitionSlotClassificationMatrix) {
    TFileScanSlotInfo legacy_partition;
    legacy_partition.__set_is_file_slot(false);
    EXPECT_TRUE(FileScannerV2::TEST_is_partition_slot(legacy_partition, "dt"));

    TFileScanSlotInfo legacy_file;
    legacy_file.__set_is_file_slot(true);
    EXPECT_FALSE(FileScannerV2::TEST_is_partition_slot(legacy_file, "value"));

    EXPECT_FALSE(
            FileScannerV2::TEST_is_partition_slot(legacy_partition, BeConsts::GLOBAL_ROWID_COL));
    EXPECT_FALSE(
            FileScannerV2::TEST_is_partition_slot(legacy_partition, BeConsts::ICEBERG_ROWID_COL));
}

// Scenario: data-file slots are the complement of partition/default/synthesized columns for
// formats without embedded schema. FE may send either the new category or the old is_file_slot
// flag, and scanner-generated rowid columns must never be passed to a physical file reader.
TEST(FileScannerV2Test, DataFileSlotClassificationMatrix) {
    TFileScanSlotInfo legacy_file;
    legacy_file.__set_is_file_slot(true);
    EXPECT_TRUE(FileScannerV2::TEST_is_data_file_slot(legacy_file, "value"));

    TFileScanSlotInfo legacy_partition;
    legacy_partition.__set_is_file_slot(false);
    EXPECT_FALSE(FileScannerV2::TEST_is_data_file_slot(legacy_partition, "dt"));

    EXPECT_FALSE(FileScannerV2::TEST_is_data_file_slot(legacy_file, BeConsts::GLOBAL_ROWID_COL));
    EXPECT_FALSE(FileScannerV2::TEST_is_data_file_slot(legacy_file, BeConsts::ICEBERG_ROWID_COL));
}

// Scenario: table conjuncts are cloned into global-index space before they are handed to
// TableReader. Explicit slot-id mappings use the required_slots order; missing mappings are an
// error because a scanner slot id is not a table-global ordinal.
TEST(FileScannerV2Test, RewriteSlotRefsToGlobalIndexMatrix) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    {
        auto expr = slot_ref(42, 99, int_type, "value");
        const auto status = FileScannerV2::TEST_rewrite_slot_refs_to_global_index(
                &expr, {{42, format::GlobalIndex(3)}});
        ASSERT_TRUE(status.ok()) << status;
        const auto* rewritten = assert_cast<const VSlotRef*>(expr.get());
        EXPECT_EQ(rewritten->slot_id(), 3);
        EXPECT_EQ(rewritten->column_id(), 3);
        EXPECT_EQ(rewritten->column_name(), "value");
    }
    {
        auto expr = slot_ref(7, 99, int_type, "legacy_value");
        const auto status = FileScannerV2::TEST_rewrite_slot_refs_to_global_index(&expr, {});
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Can not resolve source slot id 7"), std::string::npos);
    }
    {
        auto cast_expr = format::Cast::create_shared(int_type);
        cast_expr->add_child(slot_ref(9, 9, int_type, "nested_value"));
        VExprSPtr expr = cast_expr;
        const auto status = FileScannerV2::TEST_rewrite_slot_refs_to_global_index(
                &expr, {{9, format::GlobalIndex(1)}});
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(expr->get_num_children(), 1);
        const auto* rewritten_child = assert_cast<const VSlotRef*>(expr->children()[0].get());
        EXPECT_EQ(rewritten_child->slot_id(), 1);
        EXPECT_EQ(rewritten_child->column_id(), 1);
        EXPECT_EQ(rewritten_child->column_name(), "nested_value");
    }
    {
        const auto node = bool_in_pred_node();
        auto impl = VDirectInPredicate::create_shared(node, nullptr);
        impl->add_child(slot_ref(11, 11, int_type, "rf_value"));
        VExprSPtr expr = VRuntimeFilterWrapper::create_shared(node, impl, 0.4, false, 7);
        const auto status = FileScannerV2::TEST_rewrite_slot_refs_to_global_index(
                &expr, {{11, format::GlobalIndex(2)}});
        ASSERT_TRUE(status.ok()) << status;

        auto* runtime_filter = assert_cast<VRuntimeFilterWrapper*>(expr.get());
        auto rewritten_impl = runtime_filter->get_impl();
        ASSERT_NE(rewritten_impl, nullptr);
        ASSERT_EQ(rewritten_impl->get_num_children(), 1);
        const auto* rewritten_child =
                assert_cast<const VSlotRef*>(rewritten_impl->children()[0].get());
        EXPECT_EQ(rewritten_child->slot_id(), 2);
        EXPECT_EQ(rewritten_child->column_id(), 2);
        EXPECT_EQ(rewritten_child->column_name(), "rf_value");
    }
}

TEST(FileScannerV2Test, AdaptsBranchRuntimeFilterForMasterTableReader) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto node = bool_in_pred_node();
    auto impl = VDirectInPredicate::create_shared(node, nullptr);
    impl->add_child(slot_ref(11, 2, int_type, "rf_value"));
    VExprSPtr expr = VRuntimeFilterWrapper::create_shared(node, std::move(impl), 0.4, false, 7);

    ASSERT_TRUE(FileScannerV2::TEST_adapt_runtime_filter_for_table_reader(&expr).ok());
    const auto* runtime_filter = dynamic_cast<const RuntimeFilterExpr*>(expr.get());
    ASSERT_NE(runtime_filter, nullptr);
    ASSERT_NE(runtime_filter->get_impl(), nullptr);
    ASSERT_EQ(runtime_filter->get_impl()->get_num_children(), 1);
    const auto* child =
            assert_cast<const VSlotRef*>(runtime_filter->get_impl()->children()[0].get());
    EXPECT_EQ(child->column_id(), 2);
}

TEST(FileScannerTest, PartitionPruningStopsAtUnsafePredicate) {
    const auto bool_type = std::make_shared<DataTypeUInt8>();
    auto unsafe_predicate = std::make_shared<UnsafePartitionPredicate>();
    unsafe_predicate->add_child(slot_ref(1, 0, bool_type, "part"));
    VExprContextSPtrs conjuncts {
            runtime_filter_context(slot_ref(1, 0, bool_type, "part"), 1),
            runtime_filter_context(std::move(unsafe_predicate), 2),
            runtime_filter_context(slot_ref(1, 0, bool_type, "part"), 3),
    };

    RuntimeState state;
    RuntimeProfile profile("file_scanner");
    FileScanner scanner(&state, &profile, nullptr, nullptr, nullptr);
    scanner.TEST_init_runtime_filter_partition_prune_ctxs(conjuncts, {{1, 0}});

    const auto& partition_conjuncts = scanner.TEST_runtime_filter_partition_prune_ctxs();
    ASSERT_EQ(partition_conjuncts.size(), 1);
    EXPECT_EQ(partition_conjuncts[0], conjuncts[0]);
}

TEST(FileScannerV2Test, RemoteSplitSourceStopsLocallyWithoutQueryCancellation) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RemoteSplitSourceConnector source(&state, nullptr, 1, 1, 1);
    std::atomic_bool scanner_stop {true};
    bool has_next = true;
    TFileRangeDesc range;

    ASSERT_FALSE(state.is_cancelled());
    ASSERT_TRUE(source.get_next(&has_next, &range, &scanner_stop).ok());
    EXPECT_FALSE(has_next);
}

class ScriptedRemoteSplitSource final : public RemoteSplitSourceConnector {
public:
    explicit ScriptedRemoteSplitSource(RuntimeState* state, bool supports_close = true)
            : RemoteSplitSourceConnector(state, nullptr, 7, 1, 1, supports_close) {}

    std::function<Status(TFetchSplitBatchResult*, const TFetchSplitBatchRequest&)> fetch;

protected:
    Status _fetch_batch(TFetchSplitBatchResult* result,
                        const TFetchSplitBatchRequest& request) override {
        return fetch(result, request);
    }
};

TEST(FileScannerV2Test, RemoteIncompleteRetriesAndOwnerClosesTheSharedSourceOnce) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ScriptedRemoteSplitSource source(&state);
    int fetched = 0;
    int closed = 0;
    source.fetch = [&](TFetchSplitBatchResult* result, const TFetchSplitBatchRequest& request) {
        if (request.__isset.close_source && request.close_source) {
            ++closed;
            EXPECT_EQ(request.split_source_id, 7);
            EXPECT_GT(request.max_num_splits, 0);
            TStatus thrift_status;
            thrift_status.__set_status_code(TStatusCode::OK);
            result->__set_status(thrift_status);
            return Status::OK();
        }
        if (++fetched == 1) {
            TStatus thrift_status;
            thrift_status.__set_status_code(TStatusCode::INCOMPLETE);
            result->__set_status(thrift_status);
        } else {
            TScanRangeLocations locations;
            locations.scan_range = scan_range_with_path("file.parquet").scan_range;
            locations.scan_range.ext_scan_range.file_scan_range.ranges.push_back(
                    locations.scan_range.ext_scan_range.file_scan_range.ranges.front());
            result->__set_splits({locations});
            TStatus thrift_status;
            thrift_status.__set_status_code(TStatusCode::OK);
            result->__set_status(thrift_status);
        }
        return Status::OK();
    };
    bool has_next = false;
    TFileRangeDesc range;
    ASSERT_TRUE(source.get_next(&has_next, &range).ok());
    EXPECT_TRUE(has_next);
    EXPECT_EQ(fetched, 2);
    EXPECT_EQ(range.path, "file.parquet");
    ASSERT_TRUE(source.close().ok());
    ASSERT_TRUE(source.close().ok());
    EXPECT_EQ(closed, 1);
    ASSERT_TRUE(source.get_next(&has_next, &range).ok());
    EXPECT_FALSE(has_next);
    EXPECT_EQ(fetched, 2);
}

TEST(FileScannerV2Test, OldFrontendDescriptorDoesNotSendAnUnsupportedCloseRequest) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ScriptedRemoteSplitSource source(&state, false);
    source.fetch = [](TFetchSplitBatchResult*, const TFetchSplitBatchRequest&) {
        ADD_FAILURE() << "an old FE did not advertise source closure";
        return Status::InternalError("unexpected close");
    };
    EXPECT_TRUE(source.close().ok());
}

TEST(FileScannerV2Test, OldFrontendTimeoutRemainsAnErrorWithoutRetry) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ScriptedRemoteSplitSource source(&state, false);
    int fetched = 0;
    source.fetch = [&](TFetchSplitBatchResult* result, const TFetchSplitBatchRequest& request) {
        EXPECT_FALSE(request.__isset.close_source);
        if (++fetched > 1) {
            return Status::InternalError("the old FE timeout must not be retried");
        }
        TStatus thrift_status;
        thrift_status.__set_status_code(TStatusCode::INTERNAL_ERROR);
        thrift_status.__set_error_msgs({"Timeout. Max wait time(ms): 1000"});
        result->__set_status(thrift_status);
        return Status::OK();
    };
    bool has_next = true;
    TFileRangeDesc range;
    Status status = source.get_next(&has_next, &range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Timeout. Max wait time(ms): 1000"), std::string::npos);
    EXPECT_FALSE(has_next);
    EXPECT_EQ(fetched, 1);
    EXPECT_TRUE(source.close().ok());
    EXPECT_EQ(fetched, 1);
}

TEST(FileScannerV2Test, OwnerCloseDoesNotWaitForTheFetchLockOrSurfaceALateFetchError) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ScriptedRemoteSplitSource source(&state);
    std::promise<void> entered;
    auto started = entered.get_future();
    std::promise<void> release;
    auto released = release.get_future().share();
    std::atomic_int closed {0};
    source.fetch = [&](TFetchSplitBatchResult* result, const TFetchSplitBatchRequest& request) {
        if (request.__isset.close_source && request.close_source) {
            ++closed;
            TStatus thrift_status;
            thrift_status.__set_status_code(TStatusCode::OK);
            result->__set_status(thrift_status);
            return Status::OK();
        }
        entered.set_value();
        released.wait();
        return Status::IOError("the source closed while this fetch was in flight");
    };
    bool has_next = true;
    TFileRangeDesc range;
    auto fetching =
            std::async(std::launch::async, [&] { return source.get_next(&has_next, &range); });
    EXPECT_EQ(started.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    auto closing = std::async(std::launch::async, [&] { return source.close(); });
    EXPECT_EQ(closing.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    release.set_value();
    EXPECT_TRUE(closing.get().ok());
    EXPECT_EQ(fetching.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_TRUE(fetching.get().ok());
    EXPECT_FALSE(has_next);
    EXPECT_EQ(closed.load(), 1);
}

TEST(FileScannerV2Test, OwnerCloseRetriesAnUnacknowledgedRequest) {
    for (bool lost_reply : {false, true}) {
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ScriptedRemoteSplitSource source(&state);
        int calls = 0;
        int effects = 0;
        bool released = false;
        source.fetch = [&](TFetchSplitBatchResult* result, const TFetchSplitBatchRequest& request) {
            EXPECT_TRUE(request.close_source);
            ++calls;
            if (!lost_reply && calls == 1) {
                return Status::IOError("connection failed before FE received the close");
            }
            if (!released) {
                released = true;
                ++effects;
            }
            if (lost_reply && calls == 1) {
                return Status::IOError("FE closed the source but the reply was lost");
            }
            TStatus thrift_status;
            thrift_status.__set_status_code(TStatusCode::OK);
            result->__set_status(thrift_status);
            return Status::OK();
        };
        EXPECT_TRUE(source.close().ok());
        EXPECT_EQ(calls, 2);
        EXPECT_EQ(effects, 1);
        EXPECT_TRUE(source.close().ok());
        EXPECT_EQ(calls, 2);
    }
}

namespace {

void verify_failed_close_can_recover(bool transport_failure) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ScriptedRemoteSplitSource source(&state);
    bool recovered = false;
    int calls = 0;
    source.fetch = [&](TFetchSplitBatchResult* result, const TFetchSplitBatchRequest& request) {
        EXPECT_TRUE(request.close_source);
        ++calls;
        if (!recovered && transport_failure) {
            return Status::IOError("FE unavailable");
        }
        TStatus thrift_status;
        thrift_status.__set_status_code(recovered ? TStatusCode::OK : TStatusCode::INTERNAL_ERROR);
        result->__set_status(thrift_status);
        return Status::OK();
    };
    EXPECT_FALSE(source.close().ok());
    EXPECT_EQ(calls, 2);
    bool has_next = true;
    TFileRangeDesc range;
    EXPECT_TRUE(source.get_next(&has_next, &range).ok());
    EXPECT_FALSE(has_next);
    recovered = true;
    EXPECT_TRUE(source.close().ok());
    EXPECT_EQ(calls, 3);
    EXPECT_TRUE(source.close().ok());
    EXPECT_EQ(calls, 3);
}

} // namespace

TEST(FileScannerV2Test, FailedOwnerCloseIsBoundedAndCanBeRetriedAfterRecovery) {
    verify_failed_close_can_recover(false);
    verify_failed_close_can_recover(true);
}

} // namespace doris
