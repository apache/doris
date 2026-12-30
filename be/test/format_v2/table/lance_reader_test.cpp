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

#include "format_v2/table/lance_reader.h"

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_decimal.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/array/util.h>
#include <arrow/builder.h>
#include <arrow/c/bridge.h>
#include <arrow/extension/json.h>
#include <arrow/extension/uuid.h>
#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <arrow/util/decimal.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>
#include <lance/lance.h>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <lance/lance.hpp>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/consts.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_varbinary.h"
#include "cpp/sync_point.h"
#include "exec/common/endian.h"
#include "exprs/create_predicate_function.h"
#include "exprs/hybrid_set.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vdirect_in_predicate.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format_v2/lance/lance_arrow_array_normalizer.h"
#include "format_v2/lance/lance_arrow_helper.h"
#include "format_v2/lance/lance_reader_helper.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "storage/utils.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/timezone_utils.h"
#include "util/url_coding.h"

namespace doris::format::lance {
namespace {

using Columns = std::vector<ColumnDefinition>;
using SearchRows = std::vector<std::pair<int64_t, float>>;

// The BE-wide Lance session reads its configs once, when a test first opens a dataset. The
// default data cache gives Foyer's disk tier 100 GiB in 2 MiB blocks: 51200 files that stay open
// for the rest of the doris_be_test process, enough to exhaust stdio file descriptors on macOS.
// Keep the cache on, but small and under the UT temp dir.
class LanceDataCacheEnvironment : public ::testing::Environment {
public:
    void SetUp() override {
        // A global environment: what it sets is part of the baseline every test starts from.
        config::lance_data_cache_path = "./ut_dir/lance_data_cache";
        config::lance_data_cache_disk_capacity_bytes = 64L * 1024 * 1024;
    }
};

[[maybe_unused]] ::testing::Environment* const g_lance_data_cache_env =
        ::testing::AddGlobalTestEnvironment(new LanceDataCacheEnvironment);

class FailingResidualPredicate final : public VExpr {
public:
    FailingResidualPredicate()
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE) {}

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t,
                               ColumnPtr&) const override {
        return Status::InternalError("Lance reader evaluated a scanner residual predicate");
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const std::string _expr_name = "FailingResidualPredicate";
};

struct LanceFixtureInfo {
    int64_t version = 0;
    std::vector<int64_t> fragment_ids;
};

Status get_fixture_info(const std::filesystem::path& dataset_uri, LanceFixtureInfo* info) {
    std::unique_ptr<LanceDataset, decltype(&lance_dataset_close)> dataset(
            lance_dataset_open(dataset_uri.c_str(), nullptr, 0), lance_dataset_close);
    if (dataset == nullptr) {
        return Status::InternalError("Failed to open Lance fixture: {}", dataset_uri.string());
    }

    info->version = static_cast<int64_t>(lance_dataset_version(dataset.get()));
    const auto fragment_count = lance_dataset_fragment_count(dataset.get());
    std::vector<uint64_t> raw_fragment_ids(fragment_count);
    if (lance_dataset_fragment_ids(dataset.get(), raw_fragment_ids.data()) != 0) {
        return Status::InternalError("Failed to list Lance fragments from {}",
                                     dataset_uri.string());
    }
    info->fragment_ids.clear();
    info->fragment_ids.reserve(raw_fragment_ids.size());
    for (const auto fragment_id : raw_fragment_ids) {
        info->fragment_ids.emplace_back(static_cast<int64_t>(fragment_id));
    }
    return Status::OK();
}

TFileRangeDesc make_lance_range(const std::filesystem::path& dataset_uri, int64_t version,
                                std::vector<int64_t> fragment_ids) {
    TFileRangeDesc range;
    range.__set_format_type(TFileFormatType::FORMAT_LANCE);
    TLanceFileDesc lance_params;
    lance_params.__set_dataset_uri(dataset_uri.string());
    lance_params.__set_version(version);
    lance_params.__set_fragment_ids(std::move(fragment_ids));
    TTableFormatFileDesc table_params;
    table_params.__set_table_format_type("lance");
    table_params.__set_lance_params(std::move(lance_params));
    range.__set_table_format_params(std::move(table_params));
    return range;
}

TFileRangeDesc make_latest_lance_range(const std::filesystem::path& dataset_uri) {
    auto range = make_lance_range(dataset_uri, 0, {});
    auto& lance_params = range.table_format_params.lance_params;
    lance_params.fragment_ids.clear();
    lance_params.__isset.fragment_ids = false;
    return range;
}

ColumnDefinition projected_column(std::string name, DataTypePtr type) {
    return {
            .identifier = Field::create_field<TYPE_STRING>(name),
            .name = std::move(name),
            .type = std::move(type),
    };
}

ColumnDefinition projected_column(std::string name, PrimitiveType type, bool nullable) {
    return projected_column(std::move(name),
                            DataTypeFactory::instance().create_data_type(type, nullable));
}

VExprContextSPtr create_int64_runtime_in_conjunct(std::string column_name,
                                                  const std::vector<int64_t>& values,
                                                  int filter_id) {
    std::shared_ptr<HybridSetBase> filter(create_set(TYPE_BIGINT, false));
    for (const auto value : values) {
        filter->insert(&value);
    }
    TExprNode node;
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.in_predicate.__set_is_not_in(false);
    node.__set_opcode(TExprOpcode::FILTER_IN);
    node.__set_is_nullable(false);
    auto predicate = VDirectInPredicate::create_shared(node, std::move(filter), true);
    predicate->add_child(VSlotRef::create_shared(
            0, 0, -1, make_nullable(std::make_shared<DataTypeInt64>()), std::move(column_name)));
    return VExprContext::create_shared(
            RuntimeFilterExpr::create_shared(node, std::move(predicate), 0.0, false, filter_id));
}

template <PrimitiveType PT>
VExprContextSPtr create_typed_runtime_in_conjunct(
        std::string column_name, const typename PrimitiveTypeTraits<PT>::CppType& value,
        DataTypePtr value_type, int filter_id) {
    std::shared_ptr<HybridSetBase> filter(create_set(PT, false));
    filter->insert(&value);
    TExprNode node;
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.in_predicate.__set_is_not_in(false);
    node.__set_opcode(TExprOpcode::FILTER_IN);
    node.__set_is_nullable(false);
    auto predicate = VDirectInPredicate::create_shared(node, std::move(filter), true);
    predicate->add_child(
            VSlotRef::create_shared(0, 0, -1, make_nullable(value_type), std::move(column_name)));
    return VExprContext::create_shared(
            RuntimeFilterExpr::create_shared(node, std::move(predicate), 0.0, false, filter_id));
}

VExprContextSPtr create_string_runtime_in_conjunct(std::string column_name,
                                                   const std::string& value, int filter_id) {
    std::shared_ptr<HybridSetBase> filter(create_set(TYPE_STRING, false));
    const StringRef value_ref(value.data(), value.size());
    filter->insert(&value_ref);
    TExprNode node;
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.in_predicate.__set_is_not_in(false);
    node.__set_opcode(TExprOpcode::FILTER_IN);
    node.__set_is_nullable(false);
    auto predicate = VDirectInPredicate::create_shared(node, std::move(filter), true);
    predicate->add_child(VSlotRef::create_shared(
            0, 0, -1, make_nullable(std::make_shared<DataTypeString>()), std::move(column_name)));
    return VExprContext::create_shared(
            RuntimeFilterExpr::create_shared(node, std::move(predicate), 0.0, false, filter_id));
}

template <PrimitiveType PT>
VExprContextSPtr create_runtime_range_conjunct(
        std::string column_name, TExprOpcode::type opcode,
        const typename PrimitiveTypeTraits<PT>::CppType& value, DataTypePtr value_type,
        int filter_id, bool null_aware = false) {
    const auto nullable_value_type = make_nullable(value_type);
    const auto result_type = make_nullable(std::make_shared<DataTypeUInt8>());
    TFunctionName function_name;
    function_name.__set_function_name(opcode == TExprOpcode::GE ? "ge" : "le");
    TFunction function;
    function.__set_name(function_name);
    function.__set_binary_type(TFunctionBinaryType::BUILTIN);
    function.__set_arg_types({nullable_value_type->to_thrift(), value_type->to_thrift()});
    function.__set_ret_type(result_type->to_thrift());
    function.__set_has_var_args(false);

    TExprNode predicate_node;
    predicate_node.__set_node_type(TExprNodeType::BINARY_PRED);
    predicate_node.__set_opcode(opcode);
    predicate_node.__set_type(result_type->to_thrift());
    predicate_node.__set_fn(function);
    predicate_node.__set_num_children(2);
    predicate_node.__set_is_nullable(true);
    auto predicate = VectorizedFnCall::create_shared(predicate_node);
    predicate->add_child(
            VSlotRef::create_shared(0, 0, -1, nullable_value_type, std::move(column_name)));
    predicate->add_child(VLiteral::create_shared(value_type, Field::create_field<PT>(value)));

    TExprNode wrapper_node;
    wrapper_node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    wrapper_node.__set_is_nullable(false);
    return VExprContext::create_shared(RuntimeFilterExpr::create_shared(
            wrapper_node, std::move(predicate), 0.0, null_aware, filter_id));
}

Status write_lance_record_batch(const std::filesystem::path& dataset_uri,
                                const std::shared_ptr<arrow::RecordBatch>& batch) {
    auto batch_reader = arrow::RecordBatchReader::Make({batch}, batch->schema());
    if (!batch_reader.ok()) {
        return Status::InternalError("create Arrow record batch reader failed: {}",
                                     batch_reader.status().message());
    }
    ArrowArrayStream stream {};
    const auto export_status =
            arrow::ExportRecordBatchReader(std::move(batch_reader).ValueUnsafe(), &stream);
    if (!export_status.ok()) {
        return Status::InternalError("export Arrow record batch reader failed: {}",
                                     export_status.message());
    }
    static_cast<void>(
            ::lance::Dataset::write(dataset_uri.string(), &stream, ::lance::WriteMode::Create));
    return Status::OK();
}

void add_output_columns(Block* block, const Columns& columns) {
    for (const auto& column : columns) {
        block->insert({column.type->create_column(), column.type, column.name});
    }
}

Status init_reader(LanceTableReader* reader, const Columns& projected_columns,
                   RuntimeState* runtime_state, RuntimeProfile* profile,
                   TFileScanRangeParams* scan_params, VExprContextSPtrs conjuncts = {}) {
    return reader->init({
            .projected_columns = projected_columns,
            .conjuncts = std::move(conjuncts),
            .format = FileFormat::LANCE,
            .scan_params = scan_params,
            .io_ctx = nullptr,
            .runtime_state = runtime_state,
            .scanner_profile = profile,
    });
}

Status convert_record_batch_for_test(RuntimeState* runtime_state, const Columns& projected_columns,
                                     const std::shared_ptr<arrow::RecordBatch>& record_batch,
                                     Block* block, size_t* rows) {
    LanceRecordBatchConverter converter;
    RETURN_IF_ERROR(converter.init(runtime_state, projected_columns, SearchKind::NORMAL, {}));
    return converter.append_to_block(*record_batch, block, std::nullopt, rows);
}

Status prepare_range(LanceTableReader* reader, TFileRangeDesc range,
                     std::optional<GlobalRowIdContext> global_rowid_context = std::nullopt) {
    // Assign after value initialization so adding optional split state cannot break this fixture's
    // designated initializer under -Wmissing-designated-field-initializers.
    SplitReadOptions options;
    options.all_runtime_filters_applied = true;
    options.current_range = std::move(range);
    options.current_split_format = FileFormat::LANCE;
    options.global_rowid_context = global_rowid_context;
    return reader->prepare_split(options);
}

Status prepare_fixture(LanceTableReader* reader, const std::filesystem::path& dataset_uri,
                       const LanceFixtureInfo& fixture, std::vector<int64_t> fragment_ids,
                       std::optional<GlobalRowIdContext> global_rowid_context = std::nullopt) {
    return prepare_range(reader,
                         make_lance_range(dataset_uri, fixture.version, std::move(fragment_ids)),
                         global_rowid_context);
}

TFileScanRangeParams make_float32_vector_search_params(
        const std::array<float, 3>& query_values, int64_t top_k, int64_t offset,
        std::optional<std::string> filter = std::nullopt) {
    std::string encoded_values(query_values.size() * sizeof(float), '\0');
    for (size_t i = 0; i < query_values.size(); ++i) {
        LittleEndian::Store32(encoded_values.data() + i * sizeof(float),
                              std::bit_cast<uint32_t>(query_values[i]));
    }

    TSearchVector query_vector;
    query_vector.__set_element_type(TVectorElementType::FLOAT32);
    query_vector.__set_dimension(static_cast<int32_t>(query_values.size()));
    query_vector.__set_values(std::move(encoded_values));

    TVectorSearchParams vector_params;
    vector_params.__set_column("embedding");
    vector_params.__set_query_vector(std::move(query_vector));
    vector_params.__set_top_k(top_k);
    vector_params.__set_offset(offset);
    vector_params.__set_metric(TVectorMetric::L2);

    TExternalSearchQuery query;
    query.__set_vector_search(std::move(vector_params));
    TExternalSearchRequest request;
    request.__set_schema_version(1);
    request.__set_search_query(std::move(query));
    TVectorSearchOptions vector_search_options;
    vector_search_options.__set_use_index(false);
    request.__set_vector_search_options(std::move(vector_search_options));
    if (filter.has_value()) {
        TSearchFilter search_filter;
        search_filter.__set_format(TSearchFilterFormat::SQL);
        search_filter.__set_payload(*filter);
        request.__set_search_filter(std::move(search_filter));
    }

    TLanceScanParams lance_scan_params;
    lance_scan_params.__set_external_search_request(std::move(request));
    TFileScanRangeParams scan_params;
    scan_params.__set_lance_scan_params(std::move(lance_scan_params));
    return scan_params;
}

TFileScanRangeParams make_full_text_search_params(
        std::string query_text, int64_t top_k, int64_t offset,
        TFtsCoverageMode::type coverage_mode = TFtsCoverageMode::STRICT,
        std::optional<std::string> filter = std::nullopt,
        TFtsMatchOperator::type match_operator = TFtsMatchOperator::OR,
        int32_t max_fuzzy_distance = 0) {
    TFullTextSearchParams full_text_params;
    full_text_params.__set_column("body");
    full_text_params.__set_query(std::move(query_text));
    full_text_params.__set_top_k(top_k);
    full_text_params.__set_offset(offset);
    full_text_params.__set_coverage_mode(coverage_mode);
    full_text_params.__set_query_type(TFtsQueryType::MATCH);
    full_text_params.__set_match_operator(match_operator);
    full_text_params.__set_max_fuzzy_distance(max_fuzzy_distance);

    TExternalSearchQuery query;
    query.__set_full_text_search(std::move(full_text_params));
    TExternalSearchRequest request;
    request.__set_schema_version(1);
    request.__set_search_query(std::move(query));
    if (filter.has_value()) {
        TSearchFilter search_filter;
        search_filter.__set_format(TSearchFilterFormat::SQL);
        search_filter.__set_payload(*filter);
        request.__set_search_filter(std::move(search_filter));
    }

    TLanceScanParams lance_scan_params;
    lance_scan_params.__set_external_search_request(std::move(request));
    TFileScanRangeParams scan_params;
    scan_params.__set_lance_scan_params(std::move(lance_scan_params));
    return scan_params;
}

TFileScanRangeParams make_phrase_search_params(
        std::string query_text, int64_t top_k, int64_t offset, int32_t slop,
        TFtsCoverageMode::type coverage_mode = TFtsCoverageMode::STRICT,
        std::optional<std::string> filter = std::nullopt) {
    auto scan_params = make_full_text_search_params(std::move(query_text), top_k, offset,
                                                    coverage_mode, std::move(filter));
    auto& full_text =
            scan_params.lance_scan_params.external_search_request.search_query.full_text_search;
    full_text.__set_query_type(TFtsQueryType::PHRASE);
    full_text.__isset.match_operator = false;
    full_text.__isset.max_fuzzy_distance = false;
    full_text.__set_phrase_slop(slop);
    return scan_params;
}

Status get_index_segment_uuids(const std::filesystem::path& dataset_uri, const char* index_name,
                               std::vector<std::string>* encoded_uuids) {
    std::unique_ptr<LanceDataset, decltype(&lance_dataset_close)> dataset(
            lance_dataset_open(dataset_uri.c_str(), nullptr, 0), lance_dataset_close);
    if (dataset == nullptr) {
        return Status::InternalError("Failed to open Lance fixture: {}", dataset_uri.string());
    }
    const auto segment_count = lance_dataset_index_segment_count(dataset.get(), index_name);
    if (segment_count == 0) {
        return Status::InternalError("Lance fixture index '{}' has no segments", index_name);
    }
    std::vector<uint8_t> raw_uuids(segment_count * 16);
    uint64_t actual_count = 0;
    if (lance_dataset_index_segments(dataset.get(), index_name, raw_uuids.data(), segment_count,
                                     &actual_count) != 0 ||
        actual_count != segment_count) {
        return Status::InternalError("Failed to enumerate Lance fixture index '{}' segments",
                                     index_name);
    }
    encoded_uuids->clear();
    encoded_uuids->reserve(segment_count);
    for (size_t index = 0; index < segment_count; ++index) {
        encoded_uuids->emplace_back(reinterpret_cast<const char*>(raw_uuids.data() + index * 16),
                                    16);
    }
    return Status::OK();
}

// A split over `fragment_ids` searching the segments of `index_name`, as FE plans an indexed split;
// BE searches a vector index only through the segments FE names.
Status make_indexed_lance_range(const std::filesystem::path& dataset_uri,
                                const LanceFixtureInfo& fixture, std::vector<int64_t> fragment_ids,
                                const char* index_name, TFileRangeDesc* output) {
    std::vector<std::string> segment_uuids;
    RETURN_IF_ERROR(get_index_segment_uuids(dataset_uri, index_name, &segment_uuids));
    auto range = make_lance_range(dataset_uri, fixture.version, std::move(fragment_ids));
    range.table_format_params.lance_params.__set_index_segment_uuids(std::move(segment_uuids));
    *output = std::move(range);
    return Status::OK();
}

Status make_full_text_search_range(const std::filesystem::path& dataset_uri,
                                   const LanceFixtureInfo& fixture, const char* index_name,
                                   TFileRangeDesc* output) {
    return make_indexed_lance_range(dataset_uri, fixture, fixture.fragment_ids, index_name, output);
}

TEST(LanceTableReaderVectorSearchTest, RejectsMissingIndexBeforeBuildingRange) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    const auto fixture_status = get_fixture_info(uri, &fixture);
    ASSERT_TRUE(fixture_status.ok()) << fixture_status.to_string();
    TFileRangeDesc range;
    auto status = make_indexed_lance_range(uri, fixture, fixture.fragment_ids, "missing_test_index",
                                           &range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing_test_index"), std::string::npos);
    EXPECT_FALSE(range.__isset.table_format_params);
    status = make_full_text_search_range(uri, fixture, "missing_test_index", &range);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("missing_test_index"), std::string::npos);
    EXPECT_FALSE(range.__isset.table_format_params);
}

TEST(LanceTableReaderVectorSearchTest, RejectsMalformedVectorPayloadBeforeReadingIt) {
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_distance", TYPE_FLOAT, true),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_vector_search_invalid_request");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
    scan_params.lance_scan_params.external_search_request.search_query.vector_search.query_vector
            .__set_dimension(4);

    LanceTableReader reader;
    const auto status = init_reader(&reader, columns, &state, &profile, &scan_params);

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("query vector byte size"), std::string::npos);
}

TEST(LanceTableReaderVectorSearchTest, ValidatesMultiVectorWireShapeBeforeDatasetAccess) {
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    auto valid = make_float32_vector_search_params({1.0F, 0.0F, 0.0F}, 4, 0);
    auto& request = valid.lance_scan_params.external_search_request;
    request.__set_schema_version(1);
    auto& query = request.search_query.vector_search.query_vector;
    query.__set_dimension(3);
    query.__set_num_vectors(1);
    const auto check = [&](TFileScanRangeParams params, bool expected) {
        RuntimeProfile profile("multi_vector_validation");
        LanceTableReader reader;
        EXPECT_EQ(expected, init_reader(&reader, columns, &state, &profile, &params).ok());
    };
    check(valid, true);
    auto excessive_work = valid;
    excessive_work.lance_scan_params.external_search_request.search_query.vector_search.__set_top_k(
            100001);
    check(excessive_work, false);
    excessive_work.lance_scan_params.external_search_request.search_query.vector_search.__set_top_k(
            1);
    excessive_work.lance_scan_params.external_search_request.vector_search_options
            .__set_refine_factor(std::numeric_limits<int32_t>::max());
    check(excessive_work, false);
    for (const int count : {0, -1, 2, std::numeric_limits<int32_t>::max()}) {
        auto invalid = valid;
        invalid.lance_scan_params.external_search_request.search_query.vector_search.query_vector
                .__set_num_vectors(count);
        check(invalid, false);
    }
    auto unsupported_version = valid;
    unsupported_version.lance_scan_params.external_search_request.__set_schema_version(2);
    check(unsupported_version, false);
    auto missing_count = valid;
    missing_count.lance_scan_params.external_search_request.search_query.vector_search.query_vector
            .__isset.num_vectors = false;
    // Without num_vectors, the same payload is an ordinary single-vector request.
    check(missing_count, true);
    auto hamming = valid;
    hamming.lance_scan_params.external_search_request.search_query.vector_search.__set_metric(
            TVectorMetric::HAMMING);
    check(hamming, false);
    for (const auto type : {TVectorElementType::INT8, TVectorElementType::UINT8}) {
        auto integer = valid;
        auto& q = integer.lance_scan_params.external_search_request.search_query.vector_search
                          .query_vector;
        q.__set_element_type(type);
        q.__set_values(std::string(3, '\0'));
        check(integer, false);
    }
}

TEST(LanceTableReaderFullTextSearchTest, ValidatesRequestAndScoreTypeBeforeDatasetAccess) {
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_score", TYPE_FLOAT, true),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile valid_profile("lance_fts_valid_request");
    auto valid_params = make_full_text_search_params("lance", 4, 1);
    LanceTableReader valid_reader;
    ASSERT_TRUE(init_reader(&valid_reader, columns, &state, &valid_profile, &valid_params).ok());

    RuntimeProfile empty_query_profile("lance_fts_empty_query");
    auto empty_query_params = make_full_text_search_params("", 4, 0);
    LanceTableReader empty_query_reader;
    const auto empty_query_status = init_reader(&empty_query_reader, columns, &state,
                                                &empty_query_profile, &empty_query_params);
    EXPECT_FALSE(empty_query_status.ok());
    EXPECT_NE(empty_query_status.to_string().find("non-empty query"), std::string::npos);

    RuntimeProfile coverage_profile("lance_fts_invalid_coverage");
    auto invalid_coverage_params =
            make_full_text_search_params("lance", 4, 0, static_cast<TFtsCoverageMode::type>(99));
    LanceTableReader coverage_reader;
    const auto coverage_status = init_reader(&coverage_reader, columns, &state, &coverage_profile,
                                             &invalid_coverage_params);
    EXPECT_FALSE(coverage_status.ok());
    EXPECT_NE(coverage_status.to_string().find("STRICT or INDEX_ONLY"), std::string::npos);

    const Columns wrong_score_columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_score", TYPE_DOUBLE, true),
    };
    RuntimeProfile score_profile("lance_fts_invalid_score_type");
    auto score_params = make_full_text_search_params("lance", 4, 0);
    LanceTableReader score_reader;
    const auto score_status =
            init_reader(&score_reader, wrong_score_columns, &state, &score_profile, &score_params);
    EXPECT_FALSE(score_status.ok());
    EXPECT_NE(score_status.to_string().find("must have Doris FLOAT type"), std::string::npos);
}

TEST(LanceTableReaderFullTextSearchTest, ValidatesQuerySpecificParameters) {
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_score", TYPE_FLOAT, true),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);

    RuntimeProfile phrase_profile("lance_fts_phrase_request");
    auto phrase_params = make_phrase_search_params("lance search", 4, 0, 1);
    LanceTableReader phrase_reader;
    ASSERT_TRUE(init_reader(&phrase_reader, columns, &state, &phrase_profile, &phrase_params).ok());

    RuntimeProfile fuzzy_profile("lance_fts_fuzzy_request");
    auto fuzzy_params = make_full_text_search_params("lance", 4, 0, TFtsCoverageMode::STRICT,
                                                     std::nullopt, TFtsMatchOperator::OR, 1);
    LanceTableReader fuzzy_reader;
    const auto fuzzy_status =
            init_reader(&fuzzy_reader, columns, &state, &fuzzy_profile, &fuzzy_params);
    EXPECT_FALSE(fuzzy_status.ok());
    EXPECT_NE(fuzzy_status.to_string().find("does not yet support max_fuzzy_distance=1"),
              std::string::npos);

    RuntimeProfile match_slop_profile("lance_fts_match_with_slop");
    auto match_slop_params = make_full_text_search_params("lance", 4, 0);
    match_slop_params.lance_scan_params.external_search_request.search_query.full_text_search
            .__set_phrase_slop(1);
    LanceTableReader match_slop_reader;
    const auto match_slop_status = init_reader(&match_slop_reader, columns, &state,
                                               &match_slop_profile, &match_slop_params);
    EXPECT_FALSE(match_slop_status.ok());
    EXPECT_NE(match_slop_status.to_string().find("MATCH query cannot set phrase_slop"),
              std::string::npos);

    RuntimeProfile negative_slop_profile("lance_fts_negative_phrase_slop");
    auto negative_slop_params = make_phrase_search_params("lance search", 4, 0, -1);
    LanceTableReader negative_slop_reader;
    const auto negative_slop_status = init_reader(&negative_slop_reader, columns, &state,
                                                  &negative_slop_profile, &negative_slop_params);
    EXPECT_FALSE(negative_slop_status.ok());
    EXPECT_NE(negative_slop_status.to_string().find("phrase_slop must be non-negative"),
              std::string::npos);
}

Status read_full_text_search_rows(LanceTableReader* reader, Block* block, SearchRows* rows) {
    rows->clear();
    bool eos = false;
    while (!eos) {
        // A read error does not imply EOF. Stop before decoding the failed batch.
        RETURN_IF_ERROR(reader->get_block(block, &eos));
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block->get_by_position(0).column);
        const auto& scores = assert_cast<const ColumnNullable&>(*block->get_by_position(1).column);
        const auto& score_values = assert_cast<const ColumnFloat32&>(scores.get_nested_column());
        for (size_t row = 0; row < block->rows(); ++row) {
            EXPECT_EQ(0, scores.get_null_map_data()[row]);
            rows->emplace_back(row_ids.get_data()[row], score_values.get_data()[row]);
        }
    }
    return Status::OK();
}

TEST(LanceTableReaderFullTextSearchTest, ReturnsReadFailureWithoutWaitingForEof) {
    LanceTableReader reader;
    Block block;
    SearchRows rows;
    const auto status = read_full_text_search_rows(&reader, &block, &rows);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Lance scanner is not initialized for the current split"),
              std::string::npos);
    EXPECT_TRUE(rows.empty());
}

TEST(LanceTableReaderFullTextSearchTest, SearchesIndexedSnapshotWithOptionalScoreProjection) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/fts_indexed.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    TFileRangeDesc range;
    const auto range_status = make_full_text_search_range(dataset_uri, fixture, "body_fts", &range);
    ASSERT_TRUE(range_status.ok()) << range_status.to_string();

    const Columns scored_columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_score", TYPE_FLOAT, true),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile scored_profile("lance_fts_indexed_fixture");
    auto scored_params = make_full_text_search_params("lance", 4, 0);
    LanceTableReader scored_reader;
    ASSERT_TRUE(init_reader(&scored_reader, scored_columns, &state, &scored_profile, &scored_params)
                        .ok());
    ASSERT_TRUE(prepare_range(&scored_reader, range).ok());
    Block scored_block;
    add_output_columns(&scored_block, scored_columns);
    SearchRows scored_rows;
    const auto scored_rows_status =
            read_full_text_search_rows(&scored_reader, &scored_block, &scored_rows);
    ASSERT_TRUE(scored_rows_status.ok()) << scored_rows_status.to_string();
    ASSERT_EQ(4U, scored_rows.size());
    EXPECT_EQ((std::vector<int64_t> {3, 2, 1, 7}),
              (std::vector<int64_t> {scored_rows[0].first, scored_rows[1].first,
                                     scored_rows[2].first, scored_rows[3].first}));
    for (size_t index = 0; index < scored_rows.size(); ++index) {
        EXPECT_GT(scored_rows[index].second, 0.0F);
        if (index > 0) {
            EXPECT_GT(scored_rows[index - 1].second, scored_rows[index].second);
        }
    }
    EXPECT_TRUE(scored_reader.close().ok());

    // Lance returns _score for ordering even when Doris does not materialize it. The reader must
    // ignore that generated column while still rejecting any unexpected _rowid output.
    const Columns row_id_columns {projected_column("row_id", TYPE_BIGINT, false)};
    RuntimeProfile row_id_profile("lance_fts_without_score_projection_fixture");
    auto row_id_params = make_full_text_search_params("lance", 2, 0);
    LanceTableReader row_id_reader;
    ASSERT_TRUE(init_reader(&row_id_reader, row_id_columns, &state, &row_id_profile, &row_id_params)
                        .ok());
    ASSERT_TRUE(prepare_range(&row_id_reader, range).ok());
    Block row_id_block;
    add_output_columns(&row_id_block, row_id_columns);
    std::vector<int64_t> row_ids;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(row_id_reader.get_block(&row_id_block, &eos).ok());
        if (!eos) {
            const auto& values =
                    assert_cast<const ColumnInt64&>(*row_id_block.get_by_position(0).column);
            row_ids.insert(row_ids.end(), values.get_data().begin(), values.get_data().end());
        }
    }
    EXPECT_EQ((std::vector<int64_t> {3, 2}), row_ids);
    EXPECT_TRUE(row_id_reader.close().ok());
}

TEST(LanceTableReaderFullTextSearchTest, SupportsMatchAndPhraseQueries) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/fts_indexed.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    TFileRangeDesc range;
    const auto range_status = make_full_text_search_range(dataset_uri, fixture, "body_fts", &range);
    ASSERT_TRUE(range_status.ok()) << range_status.to_string();

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_score", TYPE_FLOAT, true),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);

    RuntimeProfile match_and_profile("lance_fts_match_and");
    auto match_and_params = make_full_text_search_params(
            "lance storage", 10, 0, TFtsCoverageMode::STRICT, std::nullopt, TFtsMatchOperator::AND);
    LanceTableReader match_and_reader;
    ASSERT_TRUE(
            init_reader(&match_and_reader, columns, &state, &match_and_profile, &match_and_params)
                    .ok());
    ASSERT_TRUE(prepare_range(&match_and_reader, range).ok());
    Block match_and_block;
    add_output_columns(&match_and_block, columns);
    SearchRows match_and_rows;
    const auto match_and_rows_status =
            read_full_text_search_rows(&match_and_reader, &match_and_block, &match_and_rows);
    ASSERT_TRUE(match_and_rows_status.ok()) << match_and_rows_status.to_string();
    ASSERT_EQ(1U, match_and_rows.size());
    EXPECT_EQ(7, match_and_rows[0].first);
    EXPECT_TRUE(match_and_reader.close().ok());

    RuntimeProfile phrase_profile("lance_fts_phrase_exact");
    auto phrase_params = make_phrase_search_params("lance search", 10, 0, 0);
    LanceTableReader phrase_reader;
    ASSERT_TRUE(init_reader(&phrase_reader, columns, &state, &phrase_profile, &phrase_params).ok());
    ASSERT_TRUE(prepare_range(&phrase_reader, range).ok());
    Block phrase_block;
    add_output_columns(&phrase_block, columns);
    SearchRows phrase_rows;
    const auto phrase_rows_status =
            read_full_text_search_rows(&phrase_reader, &phrase_block, &phrase_rows);
    ASSERT_TRUE(phrase_rows_status.ok()) << phrase_rows_status.to_string();
    std::vector<int64_t> phrase_row_ids;
    phrase_row_ids.reserve(phrase_rows.size());
    for (const auto& [row_id, score] : phrase_rows) {
        EXPECT_GT(score, 0.0F);
        phrase_row_ids.emplace_back(row_id);
    }
    std::sort(phrase_row_ids.begin(), phrase_row_ids.end());
    EXPECT_EQ((std::vector<int64_t> {1, 2, 3}), phrase_row_ids);
    EXPECT_TRUE(phrase_reader.close().ok());

    RuntimeProfile phrase_slop_profile("lance_fts_phrase_slop");
    auto phrase_slop_params = make_phrase_search_params("lance engine", 10, 0, 1);
    LanceTableReader phrase_slop_reader;
    ASSERT_TRUE(init_reader(&phrase_slop_reader, columns, &state, &phrase_slop_profile,
                            &phrase_slop_params)
                        .ok());
    ASSERT_TRUE(prepare_range(&phrase_slop_reader, range).ok());
    Block phrase_slop_block;
    add_output_columns(&phrase_slop_block, columns);
    SearchRows phrase_slop_rows;
    const auto phrase_slop_rows_status =
            read_full_text_search_rows(&phrase_slop_reader, &phrase_slop_block, &phrase_slop_rows);
    ASSERT_TRUE(phrase_slop_rows_status.ok()) << phrase_slop_rows_status.to_string();
    std::vector<int64_t> phrase_slop_row_ids;
    phrase_slop_row_ids.reserve(phrase_slop_rows.size());
    for (const auto& [row_id, score] : phrase_slop_rows) {
        EXPECT_GT(score, 0.0F);
        phrase_slop_row_ids.emplace_back(row_id);
    }
    std::sort(phrase_slop_row_ids.begin(), phrase_slop_row_ids.end());
    EXPECT_EQ((std::vector<int64_t> {1, 2, 3}), phrase_slop_row_ids);
    EXPECT_TRUE(phrase_slop_reader.close().ok());
}

TEST(LanceTableReaderFullTextSearchTest, SearchFilterHonorsPrefilterFlag) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/fts_indexed.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    TFileRangeDesc range;
    const auto range_status = make_full_text_search_range(dataset_uri, fixture, "body_fts", &range);
    ASSERT_TRUE(range_status.ok()) << range_status.to_string();

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_score", TYPE_FLOAT, true),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    // "lance" ranks rows 3, 2, 1, 7. With top_k = 1, the default postfilter keeps only the best
    // match, row 3, and the filter then removes it; prefilter applies the filter first, so the best
    // remaining match, row 2, is returned.
    for (const bool prefilter : {false, true}) {
        SCOPED_TRACE(prefilter ? "prefilter" : "postfilter");
        RuntimeProfile profile("lance_fts_prefilter_flag");
        auto params = make_full_text_search_params("lance", 1, 0, TFtsCoverageMode::STRICT,
                                                   std::string("row_id <= 2"));
        if (prefilter) {
            params.lance_scan_params.external_search_request.__set_prefilter(true);
        }
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
        ASSERT_TRUE(prepare_range(&reader, range).ok());
        Block block;
        add_output_columns(&block, columns);
        SearchRows rows;
        const auto rows_status = read_full_text_search_rows(&reader, &block, &rows);
        ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
        if (prefilter) {
            ASSERT_EQ(1U, rows.size());
            EXPECT_EQ(2, rows[0].first);
        } else {
            EXPECT_TRUE(rows.empty());
        }
        EXPECT_TRUE(reader.close().ok());
    }
}

TEST(LanceTableReaderVectorSearchTest, RejectsMalformedIndexSegmentUuid) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_distance", TYPE_FLOAT, true),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_vector_search_invalid_index_segment_uuid");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    auto range = make_lance_range(dataset_uri, fixture.version, fixture.fragment_ids);
    range.table_format_params.lance_params.__set_index_segment_uuids({"too-short"});

    const auto status = prepare_range(&reader, std::move(range));

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("must contain 16 bytes"), std::string::npos);
    EXPECT_TRUE(reader.close().ok());
}

Status read_vector_search_rows(LanceTableReader* reader, Block* block, SearchRows* rows) {
    rows->clear();
    bool eos = false;
    while (!eos) {
        // A read error does not imply EOF. Stop before decoding the failed batch.
        RETURN_IF_ERROR(reader->get_block(block, &eos));
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block->get_by_position(0).column);
        const auto& distances =
                assert_cast<const ColumnNullable&>(*block->get_by_position(1).column);
        const auto& distance_values =
                assert_cast<const ColumnFloat32&>(distances.get_nested_column());
        for (size_t row = 0; row < block->rows(); ++row) {
            EXPECT_EQ(0, distances.get_null_map_data()[row]);
            rows->emplace_back(row_ids.get_data()[row], distance_values.get_data()[row]);
        }
    }
    return Status::OK();
}

Status decode_lance_row_id(const ColumnString& column, size_t row, GlobalRowLoacationV2* location) {
    const auto encoded = column.get_data_at(row);
    if (encoded.size != sizeof(*location)) { // A malformed ID must not become row 0.
        return Status::Corruption("Invalid Lance global row id size: expected {}, got {}",
                                  sizeof(*location), encoded.size);
    }
    std::memcpy(location, encoded.data, sizeof(*location));
    return Status::OK();
}

TEST(LanceTableReaderVectorSearchTest, RejectsMalformedGlobalRowIdWithoutReturningDefault) {
    auto column = ColumnString::create();
    for (const size_t size :
         {size_t {0}, sizeof(GlobalRowLoacationV2) - 1, sizeof(GlobalRowLoacationV2) + 1}) {
        const std::string encoded(size, '\0');
        column->insert_data(encoded.data(), encoded.size());
        GlobalRowLoacationV2 location(ROW_VERSION::LANCE_DATASET_ROW_ID, 1, 2, 77);
        const auto status = decode_lance_row_id(*column, column->size() - 1, &location);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Invalid Lance global row id size"), std::string::npos);
        EXPECT_EQ(77, location.lance_row_id);
    }
}

TEST(LanceTableReaderVectorSearchTest, ReturnsReadFailureWithoutWaitingForEof) {
    LanceTableReader reader;
    Block block;
    SearchRows rows;
    const auto status = read_vector_search_rows(&reader, &block, &rows);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Lance scanner is not initialized for the current split"),
              std::string::npos);
    EXPECT_TRUE(rows.empty());
}

TEST(LanceTableReaderVectorSearchTest, MultiVectorScoresFiltersOffsetsAndIndexedCoverage) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/multivector.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    ASSERT_EQ(2, fixture.fragment_ids.size());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    TQueryOptions options;
    options.__set_batch_size(1);
    state.set_query_options(options);
    for (const auto type :
         {TVectorElementType::FLOAT16, TVectorElementType::FLOAT32, TVectorElementType::FLOAT64}) {
        const size_t width = type == TVectorElementType::FLOAT16   ? 2
                             : type == TVectorElementType::FLOAT32 ? 4
                                                                   : 8;
        const std::string column = type == TVectorElementType::FLOAT16   ? "vectors16"
                                   : type == TVectorElementType::FLOAT32 ? "vectors32"
                                                                         : "vectors64";
        std::string bytes(4 * width, '\0');
        for (const size_t i : {0U, 3U}) {
            if (width == 2) LittleEndian::Store16(bytes.data() + i * width, 0x3c00);
            if (width == 4)
                LittleEndian::Store32(bytes.data() + i * width, std::bit_cast<uint32_t>(1.0F));
            if (width == 8)
                LittleEndian::Store64(bytes.data() + i * width, std::bit_cast<uint64_t>(1.0));
        }
        for (const bool indexed : {false, true}) {
            for (const bool filtered : {false, true}) {
                SCOPED_TRACE(column + " indexed=" + std::to_string(indexed) +
                             " filtered=" + std::to_string(filtered));
                RuntimeProfile profile("multi_vector_search");
                auto params = make_float32_vector_search_params({0, 0, 0}, 10, 0);
                auto& request = params.lance_scan_params.external_search_request;
                request.__set_schema_version(1);
                request.vector_search_options.__set_use_index(indexed);
                request.vector_search_options.__set_nprobes(1);
                auto& search = request.search_query.vector_search;
                search.__set_column(column);
                search.__set_metric(indexed ? TVectorMetric::COSINE : TVectorMetric::L2);
                auto& q = search.query_vector;
                q.__set_dimension(2);
                q.__set_num_vectors(2);
                q.__set_element_type(type);
                q.__set_values(bytes);
                if (filtered) {
                    TSearchFilter filter;
                    filter.__set_format(TSearchFilterFormat::SQL);
                    filter.__set_payload("row_id >= 2");
                    request.__set_search_filter(filter);
                    request.__set_prefilter(true);
                    search.__set_offset(1);
                    search.__set_top_k(2);
                }
                LanceTableReader reader;
                ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
                // BE searches an index only through the segments FE planned; the index covers
                // fragment 0 and fragment 1 is searched flat in the same split.
                auto range = make_lance_range(uri, fixture.version, fixture.fragment_ids);
                if (indexed) {
                    std::vector<std::string> segments;
                    ASSERT_TRUE(get_index_segment_uuids(uri, (column + "_idx").c_str(), &segments)
                                        .ok());
                    range.table_format_params.lance_params.__set_index_segment_uuids(segments);
                }
                ASSERT_TRUE(prepare_range(&reader, range).ok());
                Block block;
                add_output_columns(&block, columns);
                SearchRows rows;
                const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
                ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
                ASSERT_EQ(filtered ? 2 : 4, rows.size());
                // L2 is sum of per-query nearest squared distances; null/empty rows never rank.
                if (!indexed) {
                    const std::vector<std::pair<int64_t, float>> expected =
                            filtered ? std::vector<std::pair<int64_t, float>> {{2, 6.0F}, {3, 8.0F}}
                                     : std::vector<std::pair<int64_t, float>> {
                                               {1, 0.0F}, {6, 2.0F}, {2, 6.0F}, {3, 8.0F}};
                    EXPECT_EQ(expected, rows);
                } else {
                    std::sort(rows.begin(), rows.end());
                    const std::vector<std::pair<int64_t, float>> expected =
                            filtered ? std::vector<
                                               std::pair<int64_t, float>> {{2, 1.0F},
                                                                           {6,
                                                                            2.0F - std::sqrt(2.0F)}}
                                     : std::vector<std::pair<int64_t, float>> {
                                               {1, 0.0F},
                                               {2, 1.0F},
                                               {3, 0.0F},
                                               {6, 2.0F - std::sqrt(2.0F)}};
                    // Row 6 was appended after index creation and must use the same score scale.
                    for (size_t i = 0; i < rows.size(); ++i) {
                        EXPECT_EQ(expected[i].first, rows[i].first);
                        EXPECT_NEAR(expected[i].second, rows[i].second, 1e-5);
                    }
                }
                EXPECT_TRUE(reader.close().ok());
                if (indexed) {
                    // Warm searches still perform scoring even when every index partition is cached.
                    for (const char* name :
                         {"LanceIndexPartitionLoadTime", "LanceIndexCpuQueueWaitTime",
                          "LanceIndexSearchTime", "LanceIndexQueryPrepareTime",
                          "LanceIndexDistanceTopKTime", "LanceIndexResultMaterializeTime"}) {
                        auto* counter = profile.get_counter(name);
                        ASSERT_NE(nullptr, counter) << name;
                        EXPECT_GT(counter->value(), 0) << name;
                    }
                    // Read metrics after close: lance-c publishes its final execution summary
                    // when the stream is released, including for an early top-k stop.
                    for (const char* name : {"RowIdPrefilterLoads", "RowIdPrefilterInputRows",
                                             "RowIdPrefilterInputBatches", "RowIdPrefilterIds",
                                             "RowIdPrefilterLoadTime", "RowIdPrefilterInputTime",
                                             "RowIdPrefilterBuildTime"}) {
                        auto* counter = profile.get_counter(name);
                        if (filtered) {
                            ASSERT_NE(nullptr, counter) << name;
                            EXPECT_GT(counter->value(), 0) << name;
                        } else if (counter != nullptr) {
                            EXPECT_EQ(counter->value(), 0) << name;
                        }
                    }
                } else {
                    // Flat splits still expose the same metric tree so FE aggregation can merge
                    // later indexed splits even when this task reports no vector-index metrics.
                    auto* counter = profile.get_counter("LanceIndexPartitionLoadTime");
                    ASSERT_NE(nullptr, counter);
                    EXPECT_EQ(0, counter->value());
                }
            }
        }
    }
}

std::vector<float> representative_multi_vector(int id, int subvector) {
    std::vector<float> result(128);
    for (int j = 0; j < 128; ++j) {
        result[j] = ((id * 17 + subvector * 29 + j * 13 + j * j * 7 + id * j * 3) % 1009 - 504) /
                    512.0F;
    }
    return result;
}

TEST(LanceTableReaderVectorSearchTest, MultiVectorSegmentTopKMatchesIndependentGlobalOracle) {
    const auto first = representative_multi_vector(7, 0);
    const auto second = representative_multi_vector(11, 1);
    std::vector<float> query = first;
    query.insert(query.end(), second.begin(), second.end());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (const auto* kind : {"flat", "pq"}) {
        const std::filesystem::path uri = std::string("./be/test/format_v2/table/lance/data/") +
                                          "multivector_ivf_" + kind + ".lance";
        LanceFixtureInfo fixture;
        ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
        ASSERT_EQ(3, fixture.fragment_ids.size());
        std::vector<std::string> segments;
        ASSERT_TRUE(get_index_segment_uuids(uri, "vectors_idx", &segments).ok());
        ASSERT_EQ(2, segments.size());
        for (const bool filtered : {false, true}) {
            std::vector<std::pair<int64_t, float>> oracle;
            for (int id = 1; id <= 768; ++id) {
                if (filtered && id % 5 != 0) continue;
                double score = 0;
                for (const auto& q : {first, second}) {
                    double best = std::numeric_limits<double>::infinity();
                    for (int sub = 0; sub < 1 + id % 4; ++sub) {
                        const auto v = representative_multi_vector(id, sub);
                        double dot = 0, q_norm = 0, v_norm = 0;
                        for (size_t j = 0; j < v.size(); ++j) {
                            dot += static_cast<double>(q[j]) * v[j];
                            q_norm += static_cast<double>(q[j]) * q[j];
                            v_norm += static_cast<double>(v[j]) * v[j];
                        }
                        best = std::min(best, 1.0 - dot / std::sqrt(q_norm * v_norm));
                    }
                    score += best;
                }
                oracle.emplace_back(id, static_cast<float>(score));
            }
            const auto order = [](const auto& a, const auto& b) {
                return std::tie(a.second, a.first) < std::tie(b.second, b.first);
            };
            std::sort(oracle.begin(), oracle.end(), order);
            for (const int batch_size : {1, 64}) {
                TQueryOptions options;
                options.__set_batch_size(batch_size);
                state.set_query_options(options);
                std::vector<std::pair<int64_t, float>> candidates;
                for (int split = 0; split < 3; ++split) {
                    SCOPED_TRACE(std::string(kind) + " split=" + std::to_string(split) +
                                 " filtered=" + std::to_string(filtered) +
                                 " batch=" + std::to_string(batch_size));
                    RuntimeProfile profile("multi_vector_segment_topk");
                    // FE sends top_k + offset to each split, and applies offset only after merging.
                    auto params = make_float32_vector_search_params({0, 0, 0}, 20, 0);
                    auto& request = params.lance_scan_params.external_search_request;
                    request.__set_schema_version(1);
                    request.vector_search_options.__set_use_index(split < 2);
                    request.vector_search_options.__set_nprobes(4);
                    request.vector_search_options.__set_refine_factor(64);
                    auto& search = request.search_query.vector_search;
                    search.__set_column("vectors");
                    search.__set_metric(TVectorMetric::COSINE);
                    search.query_vector.__set_dimension(128);
                    search.query_vector.__set_num_vectors(2);
                    std::string bytes(query.size() * sizeof(float), '\0');
                    for (size_t j = 0; j < query.size(); ++j) {
                        LittleEndian::Store32(bytes.data() + j * sizeof(float),
                                              std::bit_cast<uint32_t>(query[j]));
                    }
                    search.query_vector.__set_values(bytes);
                    if (filtered) {
                        TSearchFilter filter;
                        filter.__set_format(TSearchFilterFormat::SQL);
                        filter.__set_payload("row_id % 5 = 0");
                        request.__set_search_filter(filter);
                        request.__set_prefilter(true);
                    }
                    auto range =
                            make_lance_range(uri, fixture.version, {fixture.fragment_ids[split]});
                    if (split < 2) {
                        range.table_format_params.lance_params.__set_index_segment_uuids(
                                {segments[split]});
                    }
                    LanceTableReader reader;
                    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
                    ASSERT_TRUE(prepare_range(&reader, range).ok());
                    Block block;
                    add_output_columns(&block, columns);
                    SearchRows rows;
                    const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
                    ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
                    ASSERT_EQ(20, rows.size());
                    for (const auto& row : rows) EXPECT_EQ(split, (row.first - 1) % 3);
                    candidates.insert(candidates.end(), rows.begin(), rows.end());
                    EXPECT_TRUE(reader.close().ok());
                }
                std::sort(candidates.begin(), candidates.end(), order);
                std::set<int64_t> unique;
                for (const auto& row : candidates) ASSERT_TRUE(unique.insert(row.first).second);
                for (int offset : {0, 7}) {
                    for (int j = 0; j < 13; ++j) {
                        EXPECT_EQ(oracle[offset + j].first, candidates[offset + j].first);
                        EXPECT_NEAR(oracle[offset + j].second, candidates[offset + j].second, 2e-5);
                    }
                }
            }
        }
    }
}

TEST(LanceTableReaderVectorSearchTest, SplitWithoutIndexSegmentsSearchesFlat) {
    // FE plans a split without index segments as a flat search. Lance must not search it with
    // an index of its own choosing, even one covering the split and with use_index=true.
    const std::filesystem::path uri =
            "./be/test/format_v2/table/lance/data/multivector_ivf_flat.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    ASSERT_EQ(3, fixture.fragment_ids.size());
    std::vector<std::string> segments;
    ASSERT_TRUE(get_index_segment_uuids(uri, "vectors_idx", &segments).ok());
    ASSERT_EQ(2, segments.size());
    const auto query = representative_multi_vector(7, 0);
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    std::map<std::string, std::vector<std::pair<int64_t, float>>> results;
    for (const auto* mode : {"segment", "no_segment_default", "no_segment_use_index"}) {
        SCOPED_TRACE(mode);
        RuntimeProfile profile("lance_segmentless_split");
        auto params = make_float32_vector_search_params({0, 0, 0}, 5, 0);
        auto& request = params.lance_scan_params.external_search_request;
        request.vector_search_options.__isset.use_index = false;
        if (std::string(mode) == "no_segment_use_index") {
            request.vector_search_options.__set_use_index(true);
        }
        request.vector_search_options.__set_nprobes(64);
        auto& search = request.search_query.vector_search;
        search.__set_column("vectors");
        search.__set_metric(TVectorMetric::COSINE);
        search.query_vector.__set_dimension(128);
        search.query_vector.__set_num_vectors(1);
        std::string bytes(query.size() * sizeof(float), '\0');
        for (size_t j = 0; j < query.size(); ++j) {
            LittleEndian::Store32(bytes.data() + j * sizeof(float),
                                  std::bit_cast<uint32_t>(query[j]));
        }
        search.query_vector.__set_values(bytes);
        auto range = make_lance_range(uri, fixture.version, {fixture.fragment_ids[0]});
        if (std::string(mode) == "segment") {
            range.table_format_params.lance_params.__set_index_segment_uuids({segments[0]});
        }
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
        ASSERT_TRUE(prepare_range(&reader, range).ok());
        Block block;
        add_output_columns(&block, columns);
        const auto rows_status = read_vector_search_rows(&reader, &block, &results[mode]);
        ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
        ASSERT_EQ(5, results[mode].size());
        EXPECT_TRUE(reader.close().ok());
        auto* partitions = profile.get_counter("LanceIndexPartitionsSearched");
        ASSERT_NE(nullptr, partitions);
        auto* flat = profile.get_counter("LancePlannedFlatSearchFragmentCount");
        ASSERT_NE(nullptr, flat);
        if (std::string(mode) == "segment") {
            EXPECT_GT(partitions->value(), 0);
            EXPECT_EQ(0, flat->value());
        } else {
            EXPECT_EQ(0, partitions->value());
            EXPECT_EQ(1, flat->value());
        }
    }
    EXPECT_EQ(results["no_segment_default"], results["no_segment_use_index"]);
}

TEST(LanceTableReaderVectorSearchTest, RejectsIndexSegmentsWhenUseIndexIsFalse) {
    // FE plans index segments only when use_index allows them. A split carrying segments under
    // use_index=false is rejected instead of being searched with or without the index.
    const std::filesystem::path uri =
            "./be/test/format_v2/table/lance/data/multivector_ivf_flat.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    std::vector<std::string> segments;
    ASSERT_TRUE(get_index_segment_uuids(uri, "vectors_idx", &segments).ok());
    ASSERT_FALSE(segments.empty());
    const auto query = representative_multi_vector(7, 0);
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (const bool with_segment : {true, false}) {
        SCOPED_TRACE(with_segment ? "with segment" : "without segment");
        RuntimeProfile profile("lance_segment_with_use_index_false");
        auto params = make_float32_vector_search_params({0, 0, 0}, 5, 0);
        auto& request = params.lance_scan_params.external_search_request;
        ASSERT_TRUE(request.vector_search_options.__isset.use_index);
        ASSERT_FALSE(request.vector_search_options.use_index);
        auto& search = request.search_query.vector_search;
        search.__set_column("vectors");
        search.__set_metric(TVectorMetric::COSINE);
        search.query_vector.__set_dimension(128);
        search.query_vector.__set_num_vectors(1);
        std::string bytes(query.size() * sizeof(float), '\0');
        for (size_t j = 0; j < query.size(); ++j) {
            LittleEndian::Store32(bytes.data() + j * sizeof(float),
                                  std::bit_cast<uint32_t>(query[j]));
        }
        search.query_vector.__set_values(bytes);
        auto range = make_lance_range(uri, fixture.version, {fixture.fragment_ids[0]});
        if (with_segment) {
            range.table_format_params.lance_params.__set_index_segment_uuids({segments[0]});
        }
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
        const auto status = prepare_range(&reader, range);
        if (with_segment) {
            EXPECT_FALSE(status.ok());
            EXPECT_NE(
                    status.to_string().find("carries 1 index segments although use_index is false"),
                    std::string::npos)
                    << status.to_string();
        } else {
            ASSERT_TRUE(status.ok()) << status.to_string();
            Block block;
            add_output_columns(&block, columns);
            SearchRows rows;
            const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
            ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
            EXPECT_EQ(5, rows.size());
            auto* flat = profile.get_counter("LancePlannedFlatSearchFragmentCount");
            ASSERT_NE(nullptr, flat);
            EXPECT_EQ(1, flat->value());
        }
        EXPECT_TRUE(reader.close().ok());
    }
}

TEST(LanceTableReaderSnapshotTest, AppliesPlannedFragmentFilterThroughLance) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    ASSERT_FALSE(fixture.fragment_ids.empty());
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    const Columns search_columns {projected_column("row_id", TYPE_BIGINT, false),
                                  projected_column("_distance", TYPE_FLOAT, true)};
    const Columns scan_columns {projected_column("row_id", TYPE_BIGINT, false)};
    for (const bool search : {true, false}) {
        SCOPED_TRACE(search ? "vector search" : "normal scan");
        RuntimeProfile profile("lance_fragment_filter");
        auto scan_params = search ? make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0)
                                  : TFileScanRangeParams {};
        const auto& columns = search ? search_columns : scan_columns;
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
        // The first fragment contains row 1. The pinned SDK skips the unknown ID and
        // still restricts the scan to the requested fragment.
        const auto status =
                prepare_fixture(&reader, dataset_uri, fixture, {fixture.fragment_ids.front(), 999});
        ASSERT_TRUE(status.ok()) << status.to_string();
        Block block;
        add_output_columns(&block, columns);
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_FALSE(eos);
        ASSERT_EQ(1, block.rows());
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        EXPECT_EQ(1, row_ids.get_data()[0]);
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        EXPECT_TRUE(eos);
        EXPECT_TRUE(reader.close().ok());
    }
}

TEST(LanceTableReaderSnapshotTest, RejectsNegativeFragmentIds) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("lance_negative_fragment");
    TFileScanRangeParams params;
    LanceTableReader reader;
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
    const auto status = prepare_fixture(&reader, dataset_uri, fixture, {-1});
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("fragment id must be non-negative"), std::string::npos);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderSnapshotTest, FullTextSearchUsesIndexSegmentsForCoverage) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    const std::filesystem::path fts_uri = "./be/test/format_v2/table/lance/data/fts_indexed.lance";
    LanceFixtureInfo fts_fixture;
    ASSERT_TRUE(get_fixture_info(fts_uri, &fts_fixture).ok());
    RuntimeProfile fts_profile("lance_missing_fragment_fts");
    auto fts_params = make_full_text_search_params("lance", 2, 0);
    const Columns fts_columns {projected_column("row_id", TYPE_BIGINT, false),
                               projected_column("_score", TYPE_FLOAT, true)};
    LanceTableReader fts_reader;
    ASSERT_TRUE(init_reader(&fts_reader, fts_columns, &state, &fts_profile, &fts_params).ok());
    TFileRangeDesc fts_range;
    const auto fts_range_status =
            make_full_text_search_range(fts_uri, fts_fixture, "body_fts", &fts_range);
    ASSERT_TRUE(fts_range_status.ok()) << fts_range_status.to_string();
    // Full-text search runs on the assigned index segment even with this unknown fragment ID.
    fts_range.table_format_params.lance_params.__set_fragment_ids({999});
    const auto fts_status = prepare_range(&fts_reader, fts_range);
    ASSERT_TRUE(fts_status.ok()) << fts_status.to_string();
    Block block;
    add_output_columns(&block, fts_columns);
    SearchRows rows;
    ASSERT_TRUE(read_full_text_search_rows(&fts_reader, &block, &rows).ok());
    ASSERT_EQ(2U, rows.size());
    EXPECT_EQ(3, rows[0].first);
    EXPECT_EQ(2, rows[1].first);
    EXPECT_TRUE(fts_reader.close().ok());
}

TEST(LanceTableReaderSnapshotTest, RejectsSearchSplitsAndRowIdFetchesWithoutFixedVersion) {
    // Version 0 opens the latest version, which is not the snapshot FE planned.
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    for (const int64_t version : {int64_t {0}, int64_t {-1}, int64_t {-2}}) {
        // -2 stands for a version FE never set.
        const bool unset = version == -2;
        RuntimeProfile profile("lance_unpinned_search");
        auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
        auto range = make_lance_range(dataset_uri, version, fixture.fragment_ids);
        if (unset) {
            range.table_format_params.lance_params.__isset.version = false;
        }
        const auto status = prepare_range(&reader, range);
        ASSERT_FALSE(status.ok());
        const std::string expected_error =
                unset         ? "Old FE Lance split has no dataset URI or version"
                : version < 0 ? "Lance scans require a dataset URI and a non-negative version in "
                                "TLanceScanParams"
                              : "Lance search split requires a fixed positive dataset version, "
                                "but got 0";
        EXPECT_NE(status.to_string().find(expected_error), std::string::npos) << status.to_string();
        EXPECT_TRUE(reader.close().ok());
    }

    RuntimeProfile scan_profile("lance_unpinned_row_id_scan");
    TFileScanRangeParams plain_params;
    LanceTableReader plain;
    const Columns row_id_columns {projected_column(
            BeConsts::GLOBAL_ROWID_COL + std::string("plain"), TYPE_STRING, false)};
    ASSERT_TRUE(init_reader(&plain, row_id_columns, &state, &scan_profile, &plain_params).ok());
    const auto scan_status =
            prepare_range(&plain, make_lance_range(dataset_uri, 0, fixture.fragment_ids),
                          GlobalRowIdContext {.backend_id = 1, .file_id = 2});
    ASSERT_FALSE(scan_status.ok());
    EXPECT_NE(scan_status.to_string().find("row-id scan requires a fixed positive dataset version"),
              std::string::npos);
    EXPECT_TRUE(plain.close().ok());

    RuntimeProfile fetch_profile("lance_unpinned_fetch");
    TFileScanRangeParams scan_params;
    const Columns payload_columns {projected_column("row_id", TYPE_BIGINT, false)};
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, payload_columns, &state, &fetch_profile, &scan_params).ok());
    Block block;
    add_output_columns(&block, payload_columns);
    const auto status = reader.read_by_row_ids(
            make_lance_range(dataset_uri, 0, fixture.fragment_ids), {0}, &block);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find(
                      "Lance row-id fetch requires a fixed positive dataset version, but got 0"),
              std::string::npos)
            << status.to_string();
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderSnapshotTest, ProfileShowsTheSnapshotRead) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_snapshot_profile");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    // A query string may carry credentials, so the profile leaves it out.
    auto range = make_lance_range(dataset_uri, fixture.version, fixture.fragment_ids);
    ASSERT_TRUE(prepare_range(&reader, range).ok());
    const auto* version = profile.get_info_string("LanceDatasetVersion");
    ASSERT_NE(nullptr, version);
    EXPECT_EQ(std::to_string(fixture.version), *version);
    const auto* uri = profile.get_info_string("LanceDatasetUri");
    ASSERT_NE(nullptr, uri);
    EXPECT_EQ(dataset_uri.string(), *uri);
    EXPECT_TRUE(reader.close().ok());

    // A scan of version 0 opens the latest version, and the profile shows which one that was.
    RuntimeProfile latest_profile("lance_snapshot_profile_latest");
    TFileScanRangeParams normal_params;
    const Columns normal_columns {projected_column("row_id", TYPE_BIGINT, false)};
    LanceTableReader latest_reader;
    ASSERT_TRUE(init_reader(&latest_reader, normal_columns, &state, &latest_profile, &normal_params)
                        .ok());
    ASSERT_TRUE(prepare_range(&latest_reader, make_latest_lance_range(dataset_uri)).ok());
    const auto* latest_version = latest_profile.get_info_string("LanceDatasetVersion");
    ASSERT_NE(nullptr, latest_version);
    EXPECT_EQ(std::to_string(fixture.version), *latest_version);
    EXPECT_TRUE(latest_reader.close().ok());
}

TEST(LanceTableReaderSnapshotTest, OpenErrorsNameTheVersionWithoutTheQueryString) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_open_error");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    // The query string stands for credentials a URI may carry; Doris's own prefix leaves it out.
    // What lance-c reports after the prefix is its own message.
    auto range = make_lance_range(dataset_uri, 999, fixture.fragment_ids);
    range.table_format_params.lance_params.__set_dataset_uri(dataset_uri.string() +
                                                             "?secret=hidden");
    const auto status = prepare_range(&reader, range);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(
            status.to_string().find("Lance dataset version 999 at " + dataset_uri.string() + ": "),
            std::string::npos)
            << status.to_string();
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderSnapshotTest, OpenErrorsShowTheUriWithoutItsPassword) {
    // A password in the user information may carry a credential and is removed; a user part
    // without a password stays, since Azure URIs name the container there. Lance parses a
    // memory:// URI as a URL and names only the object path in its own error text, so the whole
    // error must be free of the password and the query string. (A file:// URI with user
    // information is not a valid URL; Lance would open it as a relative local path and echo it.)
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    for (const auto& [uri, shown] : std::vector<std::pair<std::string, std::string>> {
                 {"memory://doris:secret@localhost/open_error.lance?token=hidden",
                  "memory://localhost/open_error.lance"},
                 {"memory://container@localhost/open_error.lance?token=hidden",
                  "memory://container@localhost/open_error.lance"}}) {
        SCOPED_TRACE(uri);
        RuntimeProfile profile("lance_open_error_uri");
        auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
        auto range = make_lance_range("open_error.lance", 999, {0});
        range.table_format_params.lance_params.__set_dataset_uri(uri);
        const auto status = prepare_range(&reader, range);
        ASSERT_FALSE(status.ok());
        const std::string message = status.to_string();
        EXPECT_NE(message.find("Lance dataset version 999 at " + shown + ": "), std::string::npos)
                << message;
        EXPECT_EQ(message.find("secret"), std::string::npos) << message;
        EXPECT_EQ(message.find("hidden"), std::string::npos) << message;
        EXPECT_TRUE(reader.close().ok());
    }
}

TEST(LanceTableReaderVectorSearchTest, MultiVectorTopOnePreservesPrecisionAndBatchIndependence) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/multivector.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (const int batch_size : {1, 2, 1024}) {
        TQueryOptions options;
        options.__set_batch_size(batch_size);
        state.set_query_options(options);
        for (const bool indexed : {false, true}) {
            SCOPED_TRACE("batch_size=" + std::to_string(batch_size) +
                         " indexed=" + std::to_string(indexed));
            auto params = make_float32_vector_search_params({0, 0, 0}, 1, 0);
            auto& request = params.lance_scan_params.external_search_request;
            request.__set_schema_version(1);
            request.vector_search_options.__set_use_index(indexed);
            request.vector_search_options.__set_nprobes(1);
            auto& search = request.search_query.vector_search;
            search.__set_column(indexed ? "batch_vectors" : "tiny_vectors");
            search.__set_metric(indexed ? TVectorMetric::COSINE : TVectorMetric::L2);
            auto& query = search.query_vector;
            query.__set_dimension(2);
            query.__set_num_vectors(indexed ? 2 : 1);
            std::string values(indexed ? 16 : 8, '\0');
            if (indexed) {
                LittleEndian::Store32(values.data(), std::bit_cast<uint32_t>(1.0F));
                LittleEndian::Store32(values.data() + 12, std::bit_cast<uint32_t>(1.0F));
            }
            query.__set_values(values);
            RuntimeProfile profile("multi_vector_top_one");
            LanceTableReader reader;
            ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
            auto range = make_lance_range(uri, fixture.version, fixture.fragment_ids);
            if (indexed) {
                const auto range_status = make_indexed_lance_range(
                        uri, fixture, fixture.fragment_ids, "batch_vectors_idx", &range);
                ASSERT_TRUE(range_status.ok()) << range_status.to_string();
            }
            const auto prepare_status = prepare_range(&reader, std::move(range));
            ASSERT_TRUE(prepare_status.ok()) << prepare_status.to_string();
            Block block;
            add_output_columns(&block, columns);
            SearchRows rows;
            const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
            ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
            ASSERT_EQ(1, rows.size());
            EXPECT_EQ(indexed ? 3 : 2, rows[0].first);
            EXPECT_NEAR(indexed ? 2.0F - std::sqrt(2.0F) : 1e-8F, rows[0].second,
                        indexed ? 1e-6F : 1e-13F);
            EXPECT_TRUE(reader.close().ok());
            auto* partitions = profile.get_counter("LanceIndexPartitionsSearched");
            ASSERT_NE(nullptr, partitions);
            EXPECT_EQ(indexed, partitions->value() > 0);
        }
    }
}

TEST(LanceTableReaderVectorSearchTest, MultiVectorCosineMasksUndefinedRows) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/multivector_zero.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (const bool indexed : {false, true}) {
        for (const bool zero_query : {false, true}) {
            auto params = make_float32_vector_search_params({0, 0, 0}, 10, 0);
            auto& request = params.lance_scan_params.external_search_request;
            request.__set_schema_version(1);
            request.vector_search_options.__set_use_index(indexed);
            request.vector_search_options.__set_nprobes(1);
            auto& search = request.search_query.vector_search;
            search.__set_column("vectors");
            search.__set_metric(TVectorMetric::COSINE);
            auto& query = search.query_vector;
            query.__set_dimension(2);
            query.__set_num_vectors(2);
            std::string values(16, '\0');
            if (!zero_query) {
                LittleEndian::Store32(values.data(), std::bit_cast<uint32_t>(1.0F));
            }
            LittleEndian::Store32(values.data() + 12, std::bit_cast<uint32_t>(1.0F));
            query.__set_values(values);
            RuntimeProfile profile("multi_vector_cosine_zero_norm");
            LanceTableReader reader;
            ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
            auto range = make_lance_range(uri, fixture.version, fixture.fragment_ids);
            if (indexed) {
                const auto range_status = make_indexed_lance_range(
                        uri, fixture, fixture.fragment_ids, "vectors_idx", &range);
                ASSERT_TRUE(range_status.ok()) << range_status.to_string();
            }
            const auto prepare_status = prepare_range(&reader, std::move(range));
            ASSERT_TRUE(prepare_status.ok()) << prepare_status.to_string();
            Block block;
            add_output_columns(&block, columns);
            SearchRows rows;
            const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
            ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
            std::sort(rows.begin(), rows.end());
            // Undefined pairs cannot poison valid matches in the same row or other fragments.
            const std::vector<std::pair<int64_t, float>> expected =
                    zero_query ? std::vector<std::pair<int64_t, float>> {}
                               : std::vector<std::pair<int64_t, float>> {{2, 1}, {3, 1}};
            EXPECT_EQ(expected, rows);
            EXPECT_TRUE(reader.close().ok());
            auto* partitions = profile.get_counter("LanceIndexPartitionsSearched");
            ASSERT_NE(nullptr, partitions);
            EXPECT_EQ(indexed, partitions->value() > 0);
        }
    }
}

// FE plans an omitted metric as L2, and this column's only index is cosine, so FE plans every split
// flat. BE must then search flat too, with the same L2 metric in every split, although the request
// allows indexes.
TEST(LanceTableReaderVectorSearchTest, MultiVectorDefaultMetricIsConsistentAcrossFragments) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/multivector.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    std::vector<std::pair<int64_t, float>> all_rows;
    for (const auto fragment : fixture.fragment_ids) {
        auto params = make_float32_vector_search_params({0, 0, 0}, 10, 0);
        auto& request = params.lance_scan_params.external_search_request;
        request.__set_schema_version(1);
        request.vector_search_options.__set_use_index(true);
        auto& search = request.search_query.vector_search;
        search.__set_column("vectors32");
        search.__isset.metric = false;
        auto& query = search.query_vector;
        query.__set_dimension(2);
        query.__set_num_vectors(1);
        std::string values(8, '\0');
        LittleEndian::Store32(values.data(), std::bit_cast<uint32_t>(1.0F));
        query.__set_values(values);
        RuntimeProfile profile("multi_vector_default_metric");
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
        ASSERT_TRUE(prepare_fixture(&reader, uri, fixture, {fragment}).ok());
        Block block;
        add_output_columns(&block, columns);
        SearchRows rows;
        const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
        ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
        all_rows.insert(all_rows.end(), rows.begin(), rows.end());
        EXPECT_TRUE(reader.close().ok());
        auto* partitions = profile.get_counter("LanceIndexPartitionsSearched");
        ASSERT_NE(nullptr, partitions);
        EXPECT_EQ(0, partitions->value());
    }
    std::sort(all_rows.begin(), all_rows.end());
    EXPECT_EQ((std::vector<std::pair<int64_t, float>> {{1, 0}, {2, 1}, {3, 4}, {6, 1}}), all_rows);
}

TEST(LanceTableReaderVectorSearchTest, MultiVectorRejectsActualNullAndNonFiniteElements) {
    const std::filesystem::path uri =
            "./be/test/format_v2/table/lance/data/multivector_invalid_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    const Columns columns {projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (const auto& [bits, type, width] : {std::tuple {16, TVectorElementType::FLOAT16, 2},
                                            std::tuple {32, TVectorElementType::FLOAT32, 4},
                                            std::tuple {64, TVectorElementType::FLOAT64, 8}}) {
        for (const auto* prefix : {"null", "nan", "inf"}) {
            const auto column = std::string(prefix) + std::to_string(bits);
            SCOPED_TRACE(column);
            auto params = make_float32_vector_search_params({0, 0, 0}, 1, 0);
            auto& request = params.lance_scan_params.external_search_request;
            request.__set_schema_version(1);
            auto& search = request.search_query.vector_search;
            search.__set_column(column);
            search.query_vector.__set_dimension(3);
            search.query_vector.__set_element_type(type);
            search.query_vector.__set_num_vectors(1);
            search.query_vector.__set_values(std::string(3 * width, '\0'));
            RuntimeProfile profile("multi_vector_invalid_values");
            LanceTableReader reader;
            ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
            ASSERT_TRUE(prepare_fixture(&reader, uri, fixture, fixture.fragment_ids).ok());
            Block block;
            add_output_columns(&block, columns);
            bool eos = false;
            auto status = reader.get_block(&block, &eos);
            EXPECT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("finite, non-null elements"), std::string::npos)
                    << status.to_string();
            EXPECT_TRUE(reader.close().ok());
        }
    }
}

TEST(LanceTableReaderVectorSearchTest, RejectsInvalidQueryParallelismBeforeOpeningDataset) {
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    RuntimeProfile profile("lance_invalid_query_parallelism");
    auto params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
    params.lance_scan_params.external_search_request.vector_search_options.__set_query_parallelism(
            -2);
    const Columns columns {projected_column("_distance", TYPE_FLOAT, true)};
    LanceTableReader reader;
    const auto status = init_reader(&reader, columns, &state, &profile, &params);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("query_parallelism"));
}

TEST(LanceTableReaderVectorSearchTest, ValidatesDistanceRangeBeforeDatasetAccess) {
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    const Columns columns {projected_column("_distance", TYPE_FLOAT, true)};
    for (int mode = 0; mode < 6; ++mode) {
        SCOPED_TRACE(mode);
        auto params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
        auto& request = params.lance_scan_params.external_search_request;
        auto& vector = request.search_query.vector_search;
        vector.__set_distance_lower_bound(1.0);
        vector.__set_distance_upper_bound(2.0);
        if (mode == 0) vector.__set_distance_upper_bound(std::numeric_limits<double>::infinity());
        if (mode == 1) vector.__set_distance_lower_bound(std::numeric_limits<double>::quiet_NaN());
        if (mode == 2) vector.__set_distance_upper_bound(std::numeric_limits<double>::max());
        if (mode == 3) vector.__set_distance_upper_bound(1.0);
        if (mode == 4) vector.__set_distance_upper_bound(1.00000001);
        if (mode == 5) vector.query_vector.__set_num_vectors(1);
        RuntimeProfile profile("invalid_distance_range");
        LanceTableReader reader;
        const auto status = init_reader(&reader, columns, &state, &profile, &params);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(std::string::npos,
                  status.to_string().find(mode == 5 ? "multi-vector" : "distance"));
    }
}

TEST(LanceTableReaderVectorSearchTest, AppliesDistanceBoundsAndOffset) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (int mode = 0; mode < 5; ++mode) {
        SCOPED_TRACE(mode);
        auto params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 10, mode == 4 ? 1 : 0);
        auto& request = params.lance_scan_params.external_search_request;
        auto& vector = request.search_query.vector_search;
        if (mode != 1) vector.__set_distance_lower_bound(1.0);
        if (mode != 2) vector.__set_distance_upper_bound(mode == 3 ? 1.1 : 8.25);
        RuntimeProfile profile("distance_range");
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
        ASSERT_TRUE(prepare_fixture(&reader, uri, fixture, fixture.fragment_ids).ok());
        Block block;
        add_output_columns(&block, columns);
        SearchRows rows;
        const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
        ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
        if (mode == 4) {
            EXPECT_TRUE(rows.empty());
        } else {
            ASSERT_FALSE(rows.empty());
            EXPECT_EQ(mode == 1 ? 1 : 2, rows[0].first);
            for (const auto& [id, distance] : rows) {
                if (mode != 1) EXPECT_GE(distance, 1.0F);
                if (mode != 2) EXPECT_LT(distance, mode == 3 ? 1.1F : 8.25F);
            }
            if (mode == 0 || mode == 3) EXPECT_EQ(1U, rows.size());
        }
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST(LanceTableReaderVectorSearchTest, DistanceRangeFallbackPreservesExactScores) {
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (const bool dot : {false, true}) {
        const std::filesystem::path uri =
                dot ? "./be/test/format_v2/table/lance/data/distance_range_dot.lance"
                    : "./be/test/format_v2/table/lance/data/distance_range_sq.lance";
        LanceFixtureInfo fixture;
        ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
        for (const bool use_index : {false, true}) {
            for (const bool filtered : {false, true}) {
                SCOPED_TRACE(std::to_string(dot) + "/" + std::to_string(use_index) + "/" +
                             std::to_string(filtered));
                const float max = std::numeric_limits<float>::max();
                auto params = make_float32_vector_search_params(
                        dot ? std::array<float, 3> {-max, 0.0F, 0.0F}
                            : std::array<float, 3> {0.51F, 0.0F, 0.0F},
                        300, 0,
                        filtered ? std::optional<std::string>("row_id >= 0") : std::nullopt);
                auto& request = params.lance_scan_params.external_search_request;
                auto& vector = request.search_query.vector_search;
                vector.__set_distance_lower_bound(dot ? max : 0.0001);
                if (dot) {
                    vector.__set_metric(TVectorMetric::DOT_PRODUCT);
                } else {
                    vector.__set_distance_upper_bound(0.001);
                }
                request.vector_search_options.__set_use_index(use_index);
                request.vector_search_options.__set_refine_factor(1);
                request.vector_search_options.__set_query_parallelism(4);
                // Range fallback splits have no index UUIDs even when use_index was requested.
                // SQ quantization must not drop 0.0004, nor an absent upper bound drop FLT_MAX.
                RuntimeProfile profile("distance_range_fallback");
                LanceTableReader reader;
                ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
                ASSERT_TRUE(prepare_fixture(&reader, uri, fixture, fixture.fragment_ids).ok());
                Block block;
                add_output_columns(&block, columns);
                SearchRows rows;
                const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
                ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
                ASSERT_EQ(1U, rows.size());
                EXPECT_EQ(dot ? 0 : 256, rows[0].first);
                if (dot) {
                    EXPECT_FLOAT_EQ(max, rows[0].second);
                } else {
                    EXPECT_NEAR(0.0004F, rows[0].second, 1e-8F);
                }
                ASSERT_TRUE(reader.close().ok());
            }
        }
    }
}

TEST(LanceTableReaderVectorSearchTest, DistanceRangeCoversIndexedAndAppendedFragments) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/distance_range.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    ASSERT_EQ(2U, fixture.fragment_ids.size());
    std::vector<std::string> segments;
    ASSERT_TRUE(get_index_segment_uuids(uri, "embedding_idx", &segments).ok());
    ASSERT_EQ(1U, segments.size());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (const bool use_index : {false, true}) {
        for (const bool filtered : {false, true}) {
            std::vector<int64_t> ids;
            for (size_t split = 0; split < fixture.fragment_ids.size(); ++split) {
                SCOPED_TRACE(std::to_string(use_index) + "/" + std::to_string(filtered) + "/" +
                             std::to_string(split));
                auto params = make_float32_vector_search_params(
                        {127.0F, 0.0F, 0.0F}, 10, 0,
                        filtered ? std::optional<std::string>("row_id >= 127") : std::nullopt);
                auto& request = params.lance_scan_params.external_search_request;
                request.search_query.vector_search.__set_distance_lower_bound(1.0);
                request.search_query.vector_search.__set_distance_upper_bound(4.0);
                const bool indexed_split = use_index && split == 0;
                request.vector_search_options.__set_use_index(indexed_split);
                request.vector_search_options.__set_nprobes(1);
                auto range = make_lance_range(uri, fixture.version, {fixture.fragment_ids[split]});
                if (indexed_split) {
                    range.table_format_params.lance_params.__set_index_segment_uuids(segments);
                }
                RuntimeProfile profile("mixed_distance_range");
                LanceTableReader reader;
                ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
                ASSERT_TRUE(prepare_range(&reader, range).ok());
                Block block;
                add_output_columns(&block, columns);
                SearchRows rows;
                const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
                ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
                for (const auto& [id, distance] : rows) {
                    ids.push_back(id);
                    EXPECT_FLOAT_EQ(1.0F, distance);
                }
                ASSERT_TRUE(reader.close().ok());
            }
            std::ranges::sort(ids);
            EXPECT_EQ(filtered ? std::vector<int64_t> {128} : std::vector<int64_t>({126, 128}),
                      ids);
        }
    }
}

TEST(LanceTableReaderVectorSearchTest, QueryParallelismPreservesResults) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    for (const int parallelism : {-1, 0, 1, 4}) {
        SCOPED_TRACE(parallelism);
        auto params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 1);
        params.lance_scan_params.external_search_request.vector_search_options
                .__set_query_parallelism(parallelism);
        RuntimeProfile profile("lance_query_parallelism");
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
        ASSERT_TRUE(prepare_fixture(&reader, uri, fixture, fixture.fragment_ids).ok());
        Block block;
        add_output_columns(&block, columns);
        SearchRows rows;
        const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
        ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
        ASSERT_EQ(2U, rows.size());
        EXPECT_EQ(2, rows[0].first);
        EXPECT_EQ(4, rows[1].first);
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST(LanceTableReaderVectorSearchTest, SearchesWholeSnapshotWithOffsetAndDistance) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_distance", TYPE_FLOAT, true),
    };
    TQueryOptions query_options;
    query_options.__set_batch_size(1);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_vector_search_fixture");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 1);
    auto& search_options =
            scan_params.lance_scan_params.external_search_request.vector_search_options;
    search_options.__set_nprobes(4);
    search_options.__set_refine_factor(2);
    search_options.__set_ef(16);

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    SearchRows rows;
    const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
    ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
    ASSERT_EQ(2U, rows.size());
    EXPECT_EQ(2, rows[0].first);
    EXPECT_FLOAT_EQ(1.0F, rows[0].second);
    EXPECT_EQ(4, rows[1].first);
    EXPECT_FLOAT_EQ(8.25F, rows[1].second);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderVectorSearchTest, AppliesSearchFilterBeforeTopKWhenPrefilterEnabled) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_distance", TYPE_FLOAT, true),
    };
    TQueryOptions query_options;
    query_options.__set_batch_size(2);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_vector_search_prefilter_fixture");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 1, 0, "row_id >= 3");
    scan_params.lance_scan_params.external_search_request.__set_prefilter(true);

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    SearchRows rows;
    const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
    ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
    ASSERT_EQ(1U, rows.size());
    EXPECT_EQ(4, rows[0].first);
    EXPECT_FLOAT_EQ(8.25F, rows[0].second);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderVectorSearchTest, SearchFilterDefaultsToPostfilter) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_distance", TYPE_FLOAT, true),
    };
    TQueryOptions query_options;
    query_options.__set_batch_size(2);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_vector_search_postfilter_default_fixture");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 1, 0, "row_id >= 3");
    const auto& request = scan_params.lance_scan_params.external_search_request;
    ASSERT_FALSE(request.__isset.prefilter);

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    SearchRows rows;
    const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
    ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
    // The nearest row has row_id < 3, so filtering the top-1 candidate leaves nothing. With
    // prefilter enabled, the same request returns row 4 (see the test above).
    EXPECT_TRUE(rows.empty());
    EXPECT_TRUE(reader.close().ok());

    for (const char* name :
         {"RowIdPrefilterLoads", "RowIdPrefilterInputRows", "RowIdPrefilterInputBatches",
          "RowIdPrefilterIds", "RowIdPrefilterLoadTime", "RowIdPrefilterInputTime",
          "RowIdPrefilterBuildTime"}) {
        auto* counter = profile.get_counter(name);
        ASSERT_NE(nullptr, counter) << name;
        EXPECT_EQ(0, counter->value()) << name;
    }
}

TEST(LanceTableReaderVectorSearchTest, SearchesMultipleFragmentSplits) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    ASSERT_GT(fixture.fragment_ids.size(), 1U);

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("_distance", TYPE_FLOAT, true),
    };
    TQueryOptions query_options;
    query_options.__set_batch_size(2);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_vector_search_fragment_splits_fixture");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 4, 0);

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    std::vector<int64_t> row_ids;
    for (const auto fragment_id : fixture.fragment_ids) {
        ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, {fragment_id}).ok());
        Block block;
        add_output_columns(&block, columns);
        SearchRows rows;
        const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
        ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
        for (const auto& row : rows) {
            row_ids.emplace_back(row.first);
        }
    }
    std::ranges::sort(row_ids);
    EXPECT_EQ((std::vector<int64_t> {1, 2, 3, 4}), row_ids);
    EXPECT_TRUE(reader.close().ok());
}

static void check_row_id_fetch(TFileScanRangeParams scan_params) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const auto global_rowid_name = BeConsts::GLOBAL_ROWID_COL + std::string("topn_fetch_lance");
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column(global_rowid_name, TYPE_STRING, false),
    };
    TQueryOptions query_options;
    query_options.__set_batch_size(1);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_global_rowid_fixture");
    const GlobalRowIdContext context {.backend_id = 123456789, .file_id = 42};

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    const auto scan_row_ids = [&](std::map<int64_t, uint64_t>* row_ids) -> Status {
        row_ids->clear();
        RETURN_IF_ERROR(
                prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids, context));
        Block block;
        add_output_columns(&block, columns);
        bool eos = false;
        while (!eos) {
            RETURN_IF_ERROR(reader.get_block(&block, &eos));
            if (eos) {
                continue;
            }
            const auto& logical_row_ids =
                    assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
            const auto& global_row_ids =
                    assert_cast<const ColumnString&>(*block.get_by_position(1).column);
            for (size_t row = 0; row < block.rows(); ++row) {
                GlobalRowLoacationV2 location(ROW_VERSION::LANCE_DATASET_ROW_ID, 0, 0, 0);
                RETURN_IF_ERROR(decode_lance_row_id(global_row_ids, row, &location));
                EXPECT_EQ(static_cast<uint8_t>(ROW_VERSION::LANCE_DATASET_ROW_ID),
                          location.version);
                EXPECT_EQ(context.backend_id, location.backend_id);
                EXPECT_EQ(context.file_id, location.lance_file_id);
                row_ids->emplace(logical_row_ids.get_data()[row], location.lance_row_id);
            }
        }
        return Status::OK();
    };

    std::map<int64_t, uint64_t> first_scan;
    std::map<int64_t, uint64_t> second_scan;
    const auto first_status = scan_row_ids(&first_scan);
    ASSERT_TRUE(first_status.ok()) << first_status.to_string();
    const auto second_status = scan_row_ids(&second_scan);
    ASSERT_TRUE(second_status.ok()) << second_status.to_string();
    ASSERT_EQ(4U, first_scan.size());
    ASSERT_EQ(first_scan, second_scan);
    EXPECT_TRUE(reader.close().ok());

    ASSERT_TRUE(first_scan.contains(2));
    ASSERT_TRUE(first_scan.contains(4));
    const std::vector<uint64_t> fetch_row_ids {first_scan.at(4), first_scan.at(2),
                                               first_scan.at(4)};
    const Columns payload_columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("label", TYPE_STRING, true),
    };
    RuntimeProfile fetch_profile("lance_rowid_fetch_fixture");
    LanceTableReader payload_reader;
    ASSERT_TRUE(init_reader(&payload_reader, payload_columns, &state, &fetch_profile, &scan_params)
                        .ok());
    Block payload_block;
    add_output_columns(&payload_block, payload_columns);
    ASSERT_TRUE(payload_reader
                        .read_by_row_ids(make_lance_range(dataset_uri, fixture.version,
                                                          fixture.fragment_ids),
                                         fetch_row_ids, &payload_block)
                        .ok());

    ASSERT_EQ(3U, payload_block.rows());
    const auto& logical_row_ids =
            assert_cast<const ColumnInt64&>(*payload_block.get_by_position(0).column);
    const auto& labels =
            assert_cast<const ColumnNullable&>(*payload_block.get_by_position(1).column);
    const auto& label_values = assert_cast<const ColumnString&>(labels.get_nested_column());
    EXPECT_EQ((std::vector<int64_t> {4, 2, 4}),
              std::vector<int64_t>(logical_row_ids.get_data().begin(),
                                   logical_row_ids.get_data().end()));
    ASSERT_EQ(3U, labels.size());
    EXPECT_EQ(0, labels.get_null_map_data()[0]);
    EXPECT_EQ(0, labels.get_null_map_data()[1]);
    EXPECT_EQ(0, labels.get_null_map_data()[2]);
    EXPECT_EQ("extra", label_values.get_data_at(0).to_string());
    EXPECT_EQ("unit-x", label_values.get_data_at(1).to_string());
    EXPECT_EQ("extra", label_values.get_data_at(2).to_string());
    ASSERT_NE(nullptr, fetch_profile.get_counter("LanceRowIdFetchRows"));
    EXPECT_EQ(3, fetch_profile.get_counter("LanceRowIdFetchRows")->value());
    ASSERT_NE(nullptr, fetch_profile.get_counter("LanceRowIdFetchCalls"));
    EXPECT_EQ(1, fetch_profile.get_counter("LanceRowIdFetchCalls")->value());
    Block second_block;
    add_output_columns(&second_block, payload_columns);
    ASSERT_TRUE(payload_reader
                        .read_by_row_ids(make_lance_range(dataset_uri, fixture.version,
                                                          fixture.fragment_ids),
                                         fetch_row_ids, &second_block)
                        .ok());
    EXPECT_EQ(6, fetch_profile.get_counter("LanceRowIdFetchRows")->value());
    EXPECT_EQ(2, fetch_profile.get_counter("LanceRowIdFetchCalls")->value());
    ASSERT_TRUE(payload_reader
                        .read_by_row_ids(make_lance_range(dataset_uri, fixture.version,
                                                          fixture.fragment_ids),
                                         {}, &second_block)
                        .ok());
    EXPECT_EQ(2, fetch_profile.get_counter("LanceRowIdFetchCalls")->value());
    EXPECT_TRUE(payload_reader.close().ok());
}

TEST(LanceTableReaderVectorSearchTest, ReturnsStableGlobalRowIdsAndFetchesPayload) {
    check_row_id_fetch(make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 4, 0));
}

TEST(LanceTableReaderSnapshotTest, PlainScanReturnsStableGlobalRowIdsAndFetchesPayload) {
    check_row_id_fetch(TFileScanRangeParams {});
}

TEST(LanceTableReaderVectorSearchTest, ReadsOnlyGlobalRowIdVirtualColumn) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const auto global_rowid_name = BeConsts::GLOBAL_ROWID_COL + std::string("topn_fetch_lance");
    const Columns columns {projected_column(global_rowid_name, TYPE_STRING, false)};
    TQueryOptions query_options;
    query_options.__set_batch_size(2);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_vector_search_only_global_rowid_fixture");
    auto scan_params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
    const GlobalRowIdContext context {.backend_id = 13579, .file_id = 24};

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids, context).ok());

    Block block;
    add_output_columns(&block, columns);
    std::set<uint64_t> native_row_ids;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& global_row_ids =
                assert_cast<const ColumnString&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            GlobalRowLoacationV2 location(ROW_VERSION::LANCE_DATASET_ROW_ID, 0, 0, 0);
            const auto decode_status = decode_lance_row_id(global_row_ids, row, &location);
            ASSERT_TRUE(decode_status.ok()) << decode_status.to_string();
            EXPECT_EQ(static_cast<uint8_t>(ROW_VERSION::LANCE_DATASET_ROW_ID), location.version);
            EXPECT_EQ(context.backend_id, location.backend_id);
            EXPECT_EQ(context.file_id, location.lance_file_id);
            native_row_ids.emplace(location.lance_row_id);
        }
    }
    EXPECT_EQ(2U, native_row_ids.size());
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderFilterTest, CombinesStaticSubstraitFilterWithRuntimeFilter) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {projected_column("label", TYPE_STRING, true)};
    TQueryOptions query_options;
    query_options.__set_batch_size(4);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_filter_pushdown_fixture");
    TFileScanRangeParams scan_params;
    // Generated by the FE LancePredicateConverter for row_id >= 3 against this
    // fixture's complete Arrow schema. Keeping the FE-produced envelope here
    // verifies Java Substrait -> thrift binary -> lance-c interoperability.
    const std::string substrait_filter_base64 =
            "Ch4IARIaL2Z1bmN0aW9uc19jb21wYXJpc29uLnlhbWwSERoPCAEaC2d0ZTphbnlfYW55GisKHBoaGgQKAhACIg"
            "oa"
            "CBIGCgISACIAIgYaBAoCOAMaC2ZpbHRlcl9tYXNrIrkGCgZyb3dfaWQKCmJvb2xfdmFsdWUKDXRpbnlpbnRfdm"
            "Fs"
            "dWUKDnNtYWxsaW50X3ZhbHVlCglpbnRfdmFsdWUKDGJpZ2ludF92YWx1ZQoLZmxvYXRfdmFsdWUKDGRvdWJsZV"
            "92"
            "YWx1ZQoLZGVjaW1hbF8xXzAKC2RlY2ltYWxfOV8yCgxkZWNpbWFsXzEwXzAKDGRlY2ltYWxfMThfNAoMZGVjaW"
            "1h"
            "bF8xOV8wCg1kZWNpbWFsXzM4XzEwCiRfX3VubGlrZWx5X25hbWVfcGxhY2Vob2xkZXJfZG9yaXNfMTQKJF9fdW"
            "5s"
            "aWtlbHlfbmFtZV9wbGFjZWhvbGRlcl9kb3Jpc18xNQoKdGV4dF92YWx1ZQokX191bmxpa2VseV9uYW1lX3BsYW"
            "Nl"
            "aG9sZGVyX2RvcmlzXzE3CiRfX3VubGlrZWx5X25hbWVfcGxhY2Vob2xkZXJfZG9yaXNfMTgKJF9fdW5saWtlbH"
            "lf"
            "bmFtZV9wbGFjZWhvbGRlcl9kb3Jpc18xOQokX191bmxpa2VseV9uYW1lX3BsYWNlaG9sZGVyX2RvcmlzXzIwCi"
            "Rf"
            "X3VubGlrZWx5X25hbWVfcGxhY2Vob2xkZXJfZG9yaXNfMjEKJF9fdW5saWtlbHlfbmFtZV9wbGFjZWhvbGRlcl"
            "9k"
            "b3Jpc18yMgokX191bmxpa2VseV9uYW1lX3BsYWNlaG9sZGVyX2RvcmlzXzIzCiRfX3VubGlrZWx5X25hbWVfcG"
            "xh"
            "Y2Vob2xkZXJfZG9yaXNfMjQKBWxhYmVsCiRfX3VubGlrZWx5X25hbWVfcGxhY2Vob2xkZXJfZG9yaXNfMjYSxw"
            "EK"
            "BDoCEAIKBAoCEAEKBBICEAEKBBoCEAEKBCoCEAEKBDoCEAEKBFICEAEKBFoCEAEKB8IBBBABIAEKCcIBBggCEA"
            "kg"
            "AQoHwgEEEAogAQoJwgEGCAQQEiABCgfCAQQQEyABCgnCAQYIChAmIAEKBfIBAhgBCgXyAQIYAQoEYgIQAQoF8g"
            "EC"
            "GAEKBfIBAhgBCgXyAQIYAQoF8gECGAEKBfIBAhgBCgXyAQIYAQoF8gECGAEKBfIBAhgBCgRiAhABCgXyAQIYAR"
            "gC"
            "Og8QRioLZG9yaXMtbGFuY2U=";
    std::string substrait_filter;
    ASSERT_TRUE(base64_decode(substrait_filter_base64, &substrait_filter));
    TLanceScanParams lance_scan_params;
    lance_scan_params.__set_lance_substrait_filter(std::move(substrait_filter));
    scan_params.__set_lance_scan_params(std::move(lance_scan_params));

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());
    ASSERT_TRUE(reader.TEST_conjuncts_empty());

    Block block;
    add_output_columns(&block, columns);
    std::vector<std::string> labels;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& values = assert_cast<const ColumnString&>(nullable.get_nested_column());
        for (size_t row = 0; row < block.rows(); ++row) {
            ASSERT_EQ(0, nullable.get_null_map_data()[row]);
            labels.emplace_back(values.get_data_at(row).to_string());
        }
    }
    std::ranges::sort(labels);
    EXPECT_EQ((std::vector<std::string> {"extra", "mixed"}), labels);
    EXPECT_TRUE(reader.close().ok());

    // The static Substrait prefilter and a later runtime filter must both remain active. Static
    // row_id >= 3 yields {3, 4}; runtime row_id IN (2, 4) yields {2, 4}; their intersection is {4}.
    std::string combined_substrait_filter;
    ASSERT_TRUE(base64_decode(substrait_filter_base64, &combined_substrait_filter));
    TLanceScanParams combined_lance_scan_params;
    combined_lance_scan_params.__set_lance_substrait_filter(std::move(combined_substrait_filter));
    TFileScanRangeParams combined_scan_params;
    combined_scan_params.__set_lance_scan_params(std::move(combined_lance_scan_params));
    const Columns row_id_columns {projected_column("row_id", TYPE_BIGINT, false)};
    RuntimeProfile combined_profile("lance_substrait_and_runtime_filter_fixture");
    const auto combined_runtime_filter = create_int64_runtime_in_conjunct("row_id", {2, 4}, 42);

    LanceTableReader combined_reader;
    ASSERT_TRUE(init_reader(&combined_reader, row_id_columns, &state, &combined_profile,
                            &combined_scan_params, {combined_runtime_filter})
                        .ok());
    ASSERT_TRUE(prepare_fixture(&combined_reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block combined_block;
    add_output_columns(&combined_block, row_id_columns);
    std::vector<int64_t> combined_row_ids;
    eos = false;
    while (!eos) {
        ASSERT_TRUE(combined_reader.get_block(&combined_block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids =
                assert_cast<const ColumnInt64&>(*combined_block.get_by_position(0).column);
        combined_row_ids.insert(combined_row_ids.end(), row_ids.get_data().begin(),
                                row_ids.get_data().end());
    }
    EXPECT_EQ((std::vector<int64_t> {4}), combined_row_ids);
    EXPECT_TRUE(combined_reader.close().ok());
}

TEST(LanceTableReaderScalarSegmentTest, FiltersIndexedAndUncoveredDomainsWithoutLosingRows) {
    for (const bool auto_selection : {false, true}) {
        test::set_config(config::enable_lance_scalar_index_auto_selection, auto_selection);
        const auto unique_suffix = std::chrono::steady_clock::now().time_since_epoch().count();
        for (const auto index_type : {LANCE_SCALAR_BTREE, LANCE_SCALAR_BITMAP}) {
            SCOPED_TRACE(index_type == LANCE_SCALAR_BTREE ? "BTREE" : "BITMAP");
            const doris::test::ScopedTempDirectory scoped_dataset_uri("lance_reader_test");
            const auto dataset_uri =
                    scoped_dataset_uri.path() /
                    ("doris_lance_scalar_segment_" + std::to_string(unique_suffix) + "_" +
                     std::to_string(index_type) + ".lance");
            Defer cleanup {[&] {
                std::error_code error;
                std::filesystem::remove_all(dataset_uri, error);
            }};
            const auto schema = arrow::schema({arrow::field("row_id", arrow::int64(), false)});
            for (int64_t first_id : {1, 3}) {
                arrow::Int64Builder values;
                ASSERT_TRUE(values.AppendValues({first_id, first_id + 1}).ok());
                auto array = values.Finish();
                ASSERT_TRUE(array.ok());
                auto batch = arrow::RecordBatch::Make(schema, 2, {std::move(array).ValueUnsafe()});
                auto batches = arrow::RecordBatchReader::Make({batch}, schema);
                ASSERT_TRUE(batches.ok());
                ArrowArrayStream stream {};
                ASSERT_TRUE(
                        arrow::ExportRecordBatchReader(std::move(batches).ValueUnsafe(), &stream)
                                .ok());
                auto dataset = ::lance::Dataset::write(
                        dataset_uri.string(), &stream,
                        first_id == 1 ? ::lance::WriteMode::Create : ::lance::WriteMode::Append);
                if (first_id == 1) {
                    // The second append remains uncovered by this index segment.
                    dataset.create_scalar_index("row_id", index_type, "row_id_idx");
                }
            }
            LanceFixtureInfo fixture;
            ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
            ASSERT_EQ(2, fixture.fragment_ids.size());
            std::vector<std::string> segments;
            ASSERT_TRUE(get_index_segment_uuids(dataset_uri, "row_id_idx", &segments).ok());
            ASSERT_EQ(1, segments.size());

            const auto read_domain = [&](const std::vector<int64_t>& fragments, bool use_segment,
                                         const std::vector<int64_t>& expected) {
                SCOPED_TRACE(::testing::PrintToString(fragments));
                SCOPED_TRACE(use_segment ? "selected segment" : "scalar index disabled");
                TQueryGlobals globals;
                RuntimeState state(TQueryOptions(), globals);
                RuntimeProfile profile("lance_scalar_segment");
                TFileScanRangeParams scan_params;
                const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
                LanceTableReader reader;
                auto filter = create_int64_runtime_in_conjunct("row_id", {2, 4}, 41);
                ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params, {filter})
                                    .ok());
                auto range = make_lance_range(dataset_uri, fixture.version, fragments);
                if (use_segment) {
                    range.table_format_params.lance_params.__set_index_segment_uuids(segments);
                } else {
                    range.table_format_params.lance_params.__set_use_scalar_index(false);
                }
                ASSERT_TRUE(prepare_range(&reader, std::move(range)).ok());
                Block block;
                add_output_columns(&block, columns);
                std::vector<int64_t> actual;
                bool eos = false;
                while (!eos) {
                    auto status = reader.get_block(&block, &eos);
                    ASSERT_TRUE(status.ok()) << status.to_string();
                    if (!eos) {
                        const auto& ids =
                                assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
                        actual.insert(actual.end(), ids.get_data().begin(), ids.get_data().end());
                    }
                }
                std::ranges::sort(actual);
                EXPECT_EQ(expected, actual);
                EXPECT_TRUE(reader.close().ok());
                auto* candidates = profile.get_counter("LanceScalarIndexAutoCandidates");
                ASSERT_NE(nullptr, candidates);
                const bool estimable = auto_selection && use_segment &&
                                       index_type == LANCE_SCALAR_BTREE && fragments.size() == 1;
                EXPECT_EQ(estimable ? 1 : 0, candidates->value());
            };
            read_domain({fixture.fragment_ids[0]}, true, {2});
            read_domain({fixture.fragment_ids[1]}, false, {4});
            // A segment which cannot cover the whole task must filter the entire explicit domain.
            read_domain(fixture.fragment_ids, true, {2, 4});
            // Disabling the index must produce the same rows in each read domain.
            read_domain({fixture.fragment_ids[0]}, false, {2});
            read_domain(fixture.fragment_ids, false, {2, 4});
        }
    }
}

TEST(LanceTableReaderScalarSegmentTest, RejectsInvalidSegmentAssignments) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    const auto check_invalid = [&](TLanceFileDesc params, const std::string& message) {
        TQueryGlobals globals;
        RuntimeState state(TQueryOptions(), globals);
        RuntimeProfile profile("lance_invalid_scalar_segment");
        TFileScanRangeParams scan_params;
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, {projected_column("row_id", TYPE_BIGINT, false)}, &state,
                                &profile, &scan_params)
                            .ok());
        auto range = make_lance_range(dataset_uri, fixture.version, fixture.fragment_ids);
        range.table_format_params.__set_lance_params(std::move(params));
        auto status = prepare_range(&reader, std::move(range));
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find(message), std::string::npos) << status.to_string();
        EXPECT_TRUE(reader.close().ok());
    };
    auto params = make_lance_range(dataset_uri, fixture.version, fixture.fragment_ids)
                          .table_format_params.lance_params;
    params.__set_index_segment_uuids({"too-short"});
    check_invalid(params, "16 bytes");
    params.__set_index_segment_uuids({std::string(16, 'a'), std::string(16, 'b')});
    check_invalid(params, "only one scalar index segment");
    params.__set_index_segment_uuids({std::string(16, 'a')});
    params.__set_fragment_ids({});
    check_invalid(params, "nonempty fragment ids");
    params.__set_fragment_ids(fixture.fragment_ids);
    params.__set_version(0);
    check_invalid(params, "fixed version");
    params.__set_version(fixture.version);
    params.__set_use_scalar_index(false);
    check_invalid(params, "use_scalar_index=false");
}

TEST(LanceTableReaderFilterTest, PushesRuntimeInFilterIntoLanceScanner) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryOptions query_options;
    query_options.__set_batch_size(4);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_runtime_filter_pushdown_fixture");
    TFileScanRangeParams scan_params;
    const auto runtime_filter = create_int64_runtime_in_conjunct("row_id", {2, 4}, 41);

    LanceTableReader reader;
    ASSERT_TRUE(
            init_reader(&reader, columns, &state, &profile, &scan_params, {runtime_filter}).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    std::vector<int64_t> actual_row_ids;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        actual_row_ids.insert(actual_row_ids.end(), row_ids.get_data().begin(),
                              row_ids.get_data().end());
    }
    std::ranges::sort(actual_row_ids);
    EXPECT_EQ((std::vector<int64_t> {2, 4}), actual_row_ids);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderFilterTest, SkipsNullAwareRuntimeRangeBeforeLanceScanner) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_null_aware_runtime_filter_fixture");
    TFileScanRangeParams scan_params;
    const VExprContextSPtrs runtime_filters {
            create_runtime_range_conjunct<TYPE_BIGINT>("bigint_value", TExprOpcode::GE,
                                                       std::numeric_limits<int64_t>::lowest(),
                                                       std::make_shared<DataTypeInt64>(), 43, true),
            create_runtime_range_conjunct<TYPE_BIGINT>("bigint_value", TExprOpcode::LE,
                                                       std::numeric_limits<int64_t>::max(),
                                                       std::make_shared<DataTypeInt64>(), 43, true),
    };

    LanceTableReader reader;
    ASSERT_TRUE(
            init_reader(&reader, columns, &state, &profile, &scan_params, runtime_filters).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    std::vector<int64_t> row_ids;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (!eos) {
            const auto& values = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
            row_ids.insert(row_ids.end(), values.get_data().begin(), values.get_data().end());
        }
    }
    std::ranges::sort(row_ids);
    EXPECT_EQ((std::vector<int64_t> {1, 2, 3, 4}), row_ids);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderFilterTest, SkipsUnsafeStringRuntimeFiltersBeforeLanceCStringBoundary) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_unsafe_string_runtime_filter_fixture");
    TFileScanRangeParams scan_params;
    const VExprContextSPtrs runtime_filters {
            create_string_runtime_in_conjunct("text_value", std::string("a\0b", 3), 44),
            create_string_runtime_in_conjunct("text_value", std::string(1, static_cast<char>(0xff)),
                                              45),
    };

    LanceTableReader reader;
    ASSERT_TRUE(
            init_reader(&reader, columns, &state, &profile, &scan_params, runtime_filters).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (!eos) {
            rows += block.rows();
        }
    }
    EXPECT_EQ(4U, rows);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderFilterTest, SkipsTimestampNanoRuntimeFilterBeforeMaterialization) {
    const auto unique_suffix = std::chrono::steady_clock::now().time_since_epoch().count();
    const doris::test::ScopedTempDirectory scoped_dataset_uri("lance_reader_test");
    const auto dataset_uri = scoped_dataset_uri.path() / ("doris_lance_timestamp_nano_rf_" +
                                                          std::to_string(unique_suffix) + ".lance");
    Defer cleanup {[&] {
        std::error_code error;
        std::filesystem::remove_all(dataset_uri, error);
    }};

    arrow::Int64Builder row_id_builder;
    ASSERT_TRUE(row_id_builder.Append(1).ok());
    std::shared_ptr<arrow::Array> row_ids;
    ASSERT_TRUE(row_id_builder.Finish(&row_ids).ok());
    const auto timestamp_type = arrow::timestamp(arrow::TimeUnit::NANO);
    arrow::TimestampBuilder timestamp_builder(timestamp_type, arrow::default_memory_pool());
    ASSERT_TRUE(timestamp_builder.Append(123456789).ok());
    std::shared_ptr<arrow::Array> timestamps;
    ASSERT_TRUE(timestamp_builder.Finish(&timestamps).ok());
    const auto schema = arrow::schema({arrow::field("row_id", arrow::int64()),
                                       arrow::field("timestamp_value", timestamp_type)});
    ASSERT_TRUE(write_lance_record_batch(dataset_uri,
                                         arrow::RecordBatch::Make(schema, 1, {row_ids, timestamps}))
                        .ok());

    DateV2Value<DateTimeV2ValueType> bound;
    bound.unchecked_set_time(1970, 1, 1, 0, 0, 0, 123456);
    const auto runtime_filter = create_runtime_range_conjunct<TYPE_DATETIMEV2>(
            "timestamp_value", TExprOpcode::LE, bound, std::make_shared<DataTypeDateTimeV2>(6), 46);
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("timestamp_value",
                             make_nullable(std::make_shared<DataTypeDateTimeV2>(6))),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_timestamp_nano_runtime_filter_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(
            init_reader(&reader, columns, &state, &profile, &scan_params, {runtime_filter}).ok());
    ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());

    Block block;
    add_output_columns(&block, columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(1U, block.rows());
    const auto& values = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
    EXPECT_EQ(1, values.get_data()[0]);
    const auto& timestamp = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    // The physical value has .123456789, while Doris materialization truncates it to .123456.
    // Therefore the residual <= .123456 accepts this row and the pre-materialization SQL must not
    // remove it.
    EXPECT_EQ("1970-01-01 00:00:00.123456", columns[1].type->to_string(timestamp, 0));
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderFilterTest, PreservesNegativeNaNUnderFloatingMinRuntimeFilter) {
    const auto unique_suffix = std::chrono::steady_clock::now().time_since_epoch().count();
    const doris::test::ScopedTempDirectory scoped_dataset_uri("lance_reader_test");
    const auto dataset_uri = scoped_dataset_uri.path() / ("doris_lance_negative_nan_rf_" +
                                                          std::to_string(unique_suffix) + ".lance");
    Defer cleanup {[&] {
        std::error_code error;
        std::filesystem::remove_all(dataset_uri, error);
    }};

    // Rows 1..5 hold 0.5, 1, 2, +NaN, and a negative NaN in both columns.
    const auto negative_nan_f32 = std::bit_cast<float>(uint32_t {0xffc00000});
    const auto negative_nan_f64 = std::bit_cast<double>(uint64_t {0xfff8000000000000});
    ASSERT_TRUE(std::isnan(negative_nan_f32) && std::signbit(negative_nan_f32));
    ASSERT_TRUE(std::isnan(negative_nan_f64) && std::signbit(negative_nan_f64));
    arrow::Int64Builder row_id_builder;
    ASSERT_TRUE(row_id_builder.AppendValues({1, 2, 3, 4, 5}).ok());
    std::shared_ptr<arrow::Array> row_ids;
    ASSERT_TRUE(row_id_builder.Finish(&row_ids).ok());
    arrow::FloatBuilder f32_builder;
    ASSERT_TRUE(f32_builder
                        .AppendValues({0.5F, 1.0F, 2.0F, std::numeric_limits<float>::quiet_NaN(),
                                       negative_nan_f32})
                        .ok());
    std::shared_ptr<arrow::Array> f32_values;
    ASSERT_TRUE(f32_builder.Finish(&f32_values).ok());
    arrow::DoubleBuilder f64_builder;
    ASSERT_TRUE(f64_builder
                        .AppendValues({0.5, 1.0, 2.0, std::numeric_limits<double>::quiet_NaN(),
                                       negative_nan_f64})
                        .ok());
    std::shared_ptr<arrow::Array> f64_values;
    ASSERT_TRUE(f64_builder.Finish(&f64_values).ok());
    const auto schema = arrow::schema({arrow::field("row_id", arrow::int64()),
                                       arrow::field("f32", arrow::float32()),
                                       arrow::field("f64", arrow::float64())});
    ASSERT_TRUE(write_lance_record_batch(
                        dataset_uri,
                        arrow::RecordBatch::Make(schema, 5, {row_ids, f32_values, f64_values}))
                        .ok());

    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    for (const bool use_double : {false, true}) {
        SCOPED_TRACE(use_double ? "f64" : "f32");
        const auto runtime_filter = use_double ? create_runtime_range_conjunct<TYPE_DOUBLE>(
                                                         "f64", TExprOpcode::GE, 1.0,
                                                         std::make_shared<DataTypeFloat64>(), 52)
                                               : create_runtime_range_conjunct<TYPE_FLOAT>(
                                                         "f32", TExprOpcode::GE, 1.0F,
                                                         std::make_shared<DataTypeFloat32>(), 51);
        TQueryGlobals query_globals;
        RuntimeState state(TQueryOptions(), query_globals);
        RuntimeProfile profile("lance_negative_nan_runtime_filter_fixture");
        TFileScanRangeParams scan_params;
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params, {runtime_filter})
                            .ok());
        ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());

        Block block;
        add_output_columns(&block, columns);
        std::vector<int64_t> returned_row_ids;
        bool eos = false;
        while (!eos) {
            ASSERT_TRUE(reader.get_block(&block, &eos).ok());
            if (!eos) {
                const auto& values =
                        assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
                returned_row_ids.insert(returned_row_ids.end(), values.get_data().begin(),
                                        values.get_data().end());
            }
        }
        EXPECT_TRUE(reader.close().ok());
        const auto* skipped_ids = profile.get_info_string("LanceRuntimeFilterSkippedIds");
        ASSERT_NE(nullptr, skipped_ids);
        EXPECT_EQ(use_double ? "52" : "51", *skipped_ids);
        // Doris keeps rows 2..5 for `x >= 1`, both NaNs included. A pushed `x >= 1` let Lance drop
        // row 5, which sorts below every finite value in totalOrder. Row 1 may come back too: the
        // Doris residual removes it.
        std::ranges::sort(returned_row_ids);
        for (const int64_t row_id : {2, 3, 4, 5}) {
            EXPECT_TRUE(std::ranges::binary_search(returned_row_ids, row_id)) << row_id;
        }
    }
}

TEST(LanceTableReaderFilterTest, SkipsPhysicalNumericTypesUnsupportedByPinnedPlanner) {
    const auto unique_suffix = std::chrono::steady_clock::now().time_since_epoch().count();
    const doris::test::ScopedTempDirectory scoped_dataset_uri("lance_reader_test");
    const auto dataset_uri = scoped_dataset_uri.path() / ("doris_lance_unsupported_numeric_rf_" +
                                                          std::to_string(unique_suffix) + ".lance");
    Defer cleanup {[&] {
        std::error_code error;
        std::filesystem::remove_all(dataset_uri, error);
    }};

    arrow::Int64Builder row_id_builder;
    ASSERT_TRUE(row_id_builder.Append(1).ok());
    std::shared_ptr<arrow::Array> row_ids;
    ASSERT_TRUE(row_id_builder.Finish(&row_ids).ok());
    arrow::HalfFloatBuilder half_float_builder;
    ASSERT_TRUE(half_float_builder.Append(0x3E00).ok());
    std::shared_ptr<arrow::Array> half_floats;
    ASSERT_TRUE(half_float_builder.Finish(&half_floats).ok());
    const auto scaled_decimal_type = arrow::decimal128(9, 2);
    arrow::Decimal128Builder scaled_decimal_builder(scaled_decimal_type,
                                                    arrow::default_memory_pool());
    ASSERT_TRUE(scaled_decimal_builder.Append(arrow::Decimal128(12345)).ok());
    std::shared_ptr<arrow::Array> scaled_decimals;
    ASSERT_TRUE(scaled_decimal_builder.Finish(&scaled_decimals).ok());
    const auto wide_decimal_type = arrow::decimal128(38, 0);
    arrow::Decimal128Builder wide_decimal_builder(wide_decimal_type, arrow::default_memory_pool());
    const uint64_t wide_value = static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 1;
    ASSERT_TRUE(wide_decimal_builder.Append(arrow::Decimal128(0, wide_value)).ok());
    std::shared_ptr<arrow::Array> wide_decimals;
    ASSERT_TRUE(wide_decimal_builder.Finish(&wide_decimals).ok());
    arrow::UInt64Builder uint64_builder;
    ASSERT_TRUE(uint64_builder.Append(wide_value).ok());
    std::shared_ptr<arrow::Array> uint64_values;
    ASSERT_TRUE(uint64_builder.Finish(&uint64_values).ok());
    const auto schema = arrow::schema({
            arrow::field("row_id", arrow::int64()),
            arrow::field("half_float", arrow::float16()),
            arrow::field("scaled_decimal", scaled_decimal_type),
            arrow::field("wide_decimal", wide_decimal_type),
            arrow::field("wide_uint64", arrow::uint64()),
    });
    ASSERT_TRUE(
            write_lance_record_batch(
                    dataset_uri, arrow::RecordBatch::Make(schema, 1,
                                                          {row_ids, half_floats, scaled_decimals,
                                                           wide_decimals, uint64_values}))
                    .ok());

    const auto doris_wide_value = static_cast<Int128>(wide_value);
    const VExprContextSPtrs runtime_filters {
            create_typed_runtime_in_conjunct<TYPE_FLOAT>("half_float", 1.5F,
                                                         std::make_shared<DataTypeFloat32>(), 47),
            create_typed_runtime_in_conjunct<TYPE_DECIMAL32>(
                    "scaled_decimal", Decimal32(12345), std::make_shared<DataTypeDecimal32>(9, 2),
                    48),
            create_typed_runtime_in_conjunct<TYPE_DECIMAL128I>(
                    "wide_decimal", Decimal128V3(doris_wide_value),
                    std::make_shared<DataTypeDecimal128>(38, 0), 49),
            create_typed_runtime_in_conjunct<TYPE_LARGEINT>("wide_uint64", doris_wide_value,
                                                            std::make_shared<DataTypeInt128>(), 50),
    };
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_unsupported_numeric_runtime_filter_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(
            init_reader(&reader, columns, &state, &profile, &scan_params, runtime_filters).ok());
    ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());

    Block block;
    add_output_columns(&block, columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(1U, block.rows());
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderFilterTest, KeepsInt64MinRuntimeFiltersOutOfLanceScanner) {
    const auto unique_suffix = std::chrono::steady_clock::now().time_since_epoch().count();
    const doris::test::ScopedTempDirectory scoped_dataset_uri("lance_reader_test");
    const auto dataset_uri = scoped_dataset_uri.path() / ("doris_lance_int64_min_rf_" +
                                                          std::to_string(unique_suffix) + ".lance");
    Defer cleanup {[&] {
        std::error_code error;
        std::filesystem::remove_all(dataset_uri, error);
    }};

    constexpr int64_t min_value = std::numeric_limits<int64_t>::min();
    arrow::Int64Builder row_id_builder;
    ASSERT_TRUE(row_id_builder.Append(1).ok());
    ASSERT_TRUE(row_id_builder.Append(2).ok());
    std::shared_ptr<arrow::Array> row_ids;
    ASSERT_TRUE(row_id_builder.Finish(&row_ids).ok());
    arrow::Int64Builder bigint_builder;
    ASSERT_TRUE(bigint_builder.Append(min_value).ok());
    ASSERT_TRUE(bigint_builder.Append(0).ok());
    std::shared_ptr<arrow::Array> bigints;
    ASSERT_TRUE(bigint_builder.Finish(&bigints).ok());
    const auto decimal_type = arrow::decimal128(38, 0);
    arrow::Decimal128Builder decimal_builder(decimal_type, arrow::default_memory_pool());
    ASSERT_TRUE(decimal_builder.Append(arrow::Decimal128(min_value)).ok());
    ASSERT_TRUE(decimal_builder.Append(arrow::Decimal128(0)).ok());
    std::shared_ptr<arrow::Array> decimals;
    ASSERT_TRUE(decimal_builder.Finish(&decimals).ok());
    const auto schema = arrow::schema({
            arrow::field("row_id", arrow::int64()),
            arrow::field("bigint_value", arrow::int64()),
            arrow::field("decimal_value", decimal_type),
    });
    ASSERT_TRUE(
            write_lance_record_batch(
                    dataset_uri, arrow::RecordBatch::Make(schema, 2, {row_ids, bigints, decimals}))
                    .ok());

    // Pushed to Lance, `-9223372036854775808` fails planning in the first lance_scanner_next():
    // its magnitude overflows i64 and becomes a Float64 the planner cannot coerce back.
    const VExprContextSPtrs runtime_filters {
            create_int64_runtime_in_conjunct("bigint_value", {min_value}, 53),
            create_runtime_range_conjunct<TYPE_BIGINT>("bigint_value", TExprOpcode::LE, min_value,
                                                       std::make_shared<DataTypeInt64>(), 54),
            create_typed_runtime_in_conjunct<TYPE_DECIMAL128I>(
                    "decimal_value", Decimal128V3(static_cast<Int128>(min_value)),
                    std::make_shared<DataTypeDecimal128>(38, 0), 55),
    };
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_int64_min_runtime_filter_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(
            init_reader(&reader, columns, &state, &profile, &scan_params, runtime_filters).ok());
    ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());

    Block block;
    add_output_columns(&block, columns);
    std::vector<int64_t> returned_row_ids;
    bool eos = false;
    while (!eos) {
        const auto status = reader.get_block(&block, &eos);
        ASSERT_TRUE(status.ok()) << status;
        if (!eos) {
            const auto& values = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
            returned_row_ids.insert(returned_row_ids.end(), values.get_data().begin(),
                                    values.get_data().end());
        }
    }
    EXPECT_TRUE(reader.close().ok());
    const auto* skipped_ids = profile.get_info_string("LanceRuntimeFilterSkippedIds");
    ASSERT_NE(nullptr, skipped_ids);
    EXPECT_EQ("53,54,55", *skipped_ids);
    // Row 1 matches all three filters. Row 2 may come back too: the Doris residual removes it.
    EXPECT_TRUE(std::ranges::find(returned_row_ids, 1) != returned_row_ids.end());
}

TEST(LanceTableReaderFilterTest, LeavesResidualPredicatesToScanner) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryOptions query_options;
    query_options.__set_batch_size(4);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_scanner_residual_fixture");
    TFileScanRangeParams scan_params;
    auto residual = VExprContext::create_shared(std::make_shared<FailingResidualPredicate>());

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params, {residual}).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());
    ASSERT_FALSE(reader.TEST_conjuncts_empty());

    Block block;
    add_output_columns(&block, columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_GT(block.rows(), 0);
    EXPECT_TRUE(reader.close().ok());
}

void expect_filtered_row_ids(const char* profile_name, const std::string& substrait_filter_base64,
                             const std::vector<int64_t>& expected_row_ids) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());

    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryOptions query_options;
    query_options.__set_batch_size(4);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile(profile_name);
    TFileScanRangeParams scan_params;
    std::string substrait_filter;
    ASSERT_TRUE(base64_decode(substrait_filter_base64, &substrait_filter));
    TLanceScanParams lance_scan_params;
    lance_scan_params.__set_lance_substrait_filter(std::move(substrait_filter));
    scan_params.__set_lance_scan_params(std::move(lance_scan_params));

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());
    ASSERT_TRUE(reader.TEST_conjuncts_empty());

    Block block;
    add_output_columns(&block, columns);
    std::vector<int64_t> actual_row_ids;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& values = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        actual_row_ids.insert(actual_row_ids.end(), values.get_data().begin(),
                              values.get_data().end());
    }
    auto sorted_expected_row_ids = expected_row_ids;
    std::ranges::sort(actual_row_ids);
    std::ranges::sort(sorted_expected_row_ids);
    EXPECT_EQ(sorted_expected_row_ids, actual_row_ids);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderFilterTest, PushesDecimalFilterFromFeSubstrait) {
    // Generated by the FE LancePredicateConverter for decimal_9_2 >= 0.00
    // against this fixture's complete Arrow schema.
    const std::string substrait_filter_base64 =
            "Ch4IARIaL2Z1bmN0aW9uc19jb21wYXJpc29uLnlhbWwSERoPCAEaC2d0ZTphbnlfYW55GkQKNRozGgQKAhACIg"
            "waChIICgQS"
            "AggJIgAiHRobChnCARYKEAAAAAAAAAAAAAAAAAAAAAAQCRgCGgtmaWx0ZXJfbWFzayKfBgoGcm93X2lkCgpib2"
            "9sX3ZhbHVl"
            "Cg10aW55aW50X3ZhbHVlCg5zbWFsbGludF92YWx1ZQoJaW50X3ZhbHVlCgxiaWdpbnRfdmFsdWUKC2Zsb2F0X3"
            "ZhbHVlCgxk"
            "b3VibGVfdmFsdWUKC2RlY2ltYWxfMV8wCgtkZWNpbWFsXzlfMgoMZGVjaW1hbF8xMF8wCgxkZWNpbWFsXzE4Xz"
            "QKDGRlY2lt"
            "YWxfMTlfMAoNZGVjaW1hbF8zOF8xMAokX191bmxpa2VseV9uYW1lX3BsYWNlaG9sZGVyX2RvcmlzXzE0CiRfX3"
            "VubGlrZWx5"
            "X25hbWVfcGxhY2Vob2xkZXJfZG9yaXNfMTUKCnRleHRfdmFsdWUKJF9fdW5saWtlbHlfbmFtZV9wbGFjZWhvbG"
            "Rlcl9kb3Jp"
            "c18xNwoKZGF0ZV92YWx1ZQokX191bmxpa2VseV9uYW1lX3BsYWNlaG9sZGVyX2RvcmlzXzE5CiRfX3VubGlrZW"
            "x5X25hbWVf"
            "cGxhY2Vob2xkZXJfZG9yaXNfMjAKJF9fdW5saWtlbHlfbmFtZV9wbGFjZWhvbGRlcl9kb3Jpc18yMQokX191bm"
            "xpa2VseV9u"
            "YW1lX3BsYWNlaG9sZGVyX2RvcmlzXzIyCiRfX3VubGlrZWx5X25hbWVfcGxhY2Vob2xkZXJfZG9yaXNfMjMKJF"
            "9fdW5saWtl"
            "bHlfbmFtZV9wbGFjZWhvbGRlcl9kb3Jpc18yNAoFbGFiZWwKJF9fdW5saWtlbHlfbmFtZV9wbGFjZWhvbGRlcl"
            "9kb3Jpc18y"
            "NhLHAQoEOgIQAgoECgIQAQoEEgIQAQoEGgIQAQoEKgIQAQoEOgIQAQoEUgIQAQoEWgIQAQoHwgEEEAEgAQoJwg"
            "EGCAIQCSAB"
            "CgfCAQQQCiABCgnCAQYIBBASIAEKB8IBBBATIAEKCcIBBggKECYgAQoF8gECGAEKBfIBAhgBCgRiAhABCgXyAQ"
            "IYAQoFggEC"
            "EAEKBfIBAhgBCgXyAQIYAQoF8gECGAEKBfIBAhgBCgXyAQIYAQoF8gECGAEKBGICEAEKBfIBAhgBGAI6DxBGKg"
            "tkb3Jpcy1s"
            "YW5jZQ==";
    expect_filtered_row_ids("lance_decimal_filter_fixture", substrait_filter_base64, {2, 4});
}

TEST(LanceTableReaderFilterTest, PushesDateFilterFromFeSubstrait) {
    // Generated by the FE LancePredicateConverter for
    // date_value >= DATE '1970-01-01' against this fixture's complete Arrow schema.
    const std::string substrait_filter_base64 =
            "Ch4IARIaL2Z1bmN0aW9uc19jb21wYXJpc29uLnlhbWwSERoPCAEaC2d0ZTphbnlfYW55Gi4KHxodGgQKAhACIg"
            "waChIICgQS"
            "AggSIgAiBxoFCgOAAQAaC2ZpbHRlcl9tYXNrIp8GCgZyb3dfaWQKCmJvb2xfdmFsdWUKDXRpbnlpbnRfdmFsdW"
            "UKDnNtYWxs"
            "aW50X3ZhbHVlCglpbnRfdmFsdWUKDGJpZ2ludF92YWx1ZQoLZmxvYXRfdmFsdWUKDGRvdWJsZV92YWx1ZQoLZG"
            "VjaW1hbF8x"
            "XzAKC2RlY2ltYWxfOV8yCgxkZWNpbWFsXzEwXzAKDGRlY2ltYWxfMThfNAoMZGVjaW1hbF8xOV8wCg1kZWNpbW"
            "FsXzM4XzEw"
            "CiRfX3VubGlrZWx5X25hbWVfcGxhY2Vob2xkZXJfZG9yaXNfMTQKJF9fdW5saWtlbHlfbmFtZV9wbGFjZWhvbG"
            "Rlcl9kb3Jp"
            "c18xNQoKdGV4dF92YWx1ZQokX191bmxpa2VseV9uYW1lX3BsYWNlaG9sZGVyX2RvcmlzXzE3CgpkYXRlX3ZhbH"
            "VlCiRfX3Vu"
            "bGlrZWx5X25hbWVfcGxhY2Vob2xkZXJfZG9yaXNfMTkKJF9fdW5saWtlbHlfbmFtZV9wbGFjZWhvbGRlcl9kb3"
            "Jpc18yMAok"
            "X191bmxpa2VseV9uYW1lX3BsYWNlaG9sZGVyX2RvcmlzXzIxCiRfX3VubGlrZWx5X25hbWVfcGxhY2Vob2xkZX"
            "JfZG9yaXNf"
            "MjIKJF9fdW5saWtlbHlfbmFtZV9wbGFjZWhvbGRlcl9kb3Jpc18yMwokX191bmxpa2VseV9uYW1lX3BsYWNlaG"
            "9sZGVyX2Rv"
            "cmlzXzI0CgVsYWJlbAokX191bmxpa2VseV9uYW1lX3BsYWNlaG9sZGVyX2RvcmlzXzI2EscBCgQ6AhACCgQKAh"
            "ABCgQSAhAB"
            "CgQaAhABCgQqAhABCgQ6AhABCgRSAhABCgRaAhABCgfCAQQQASABCgnCAQYIAhAJIAEKB8IBBBAKIAEKCcIBBg"
            "gEEBIgAQoH"
            "wgEEEBMgAQoJwgEGCAoQJiABCgXyAQIYAQoF8gECGAEKBGICEAEKBfIBAhgBCgWCAQIQAQoF8gECGAEKBfIBAh"
            "gBCgXyAQIY"
            "AQoF8gECGAEKBfIBAhgBCgXyAQIYAQoEYgIQAQoF8gECGAEYAjoPEEYqC2RvcmlzLWxhbmNl";
    expect_filtered_row_ids("lance_date_filter_fixture", substrait_filter_base64, {2, 3});
}

DataTypePtr nullable_type(PrimitiveType type, int precision = 0, int scale = 0) {
    return DataTypeFactory::instance().create_data_type(type, true, precision, scale);
}

// Creates an Arrow Duration array with one value and one null.
std::shared_ptr<arrow::Array> make_duration_array(arrow::TimeUnit::type unit, int64_t value) {
    arrow::DurationBuilder builder(arrow::duration(unit), arrow::default_memory_pool());
    EXPECT_TRUE(builder.Append(value).ok());
    EXPECT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::DurationArray> array;
    EXPECT_TRUE(builder.Finish(&array).ok());
    return array;
}

// Creates a Lance BFloat16 array with one vector and one null.
std::shared_ptr<arrow::Array> make_bfloat16_vector_array() {
    auto values = std::make_shared<arrow::FixedSizeBinaryBuilder>(arrow::fixed_size_binary(2));
    arrow::FixedSizeListBuilder builder(arrow::default_memory_pool(), values, 2);
    EXPECT_TRUE(builder.Append().ok());
    const std::array<uint8_t, 2> one {0x80, 0x3F};
    const std::array<uint8_t, 2> two {0x00, 0x40};
    EXPECT_TRUE(values->Append(one.data()).ok());
    EXPECT_TRUE(values->Append(two.data()).ok());
    EXPECT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::FixedSizeListArray> array;
    EXPECT_TRUE(builder.Finish(&array).ok());
    return array;
}

// Creates a scalar Lance BFloat16 array from raw 16-bit values.
std::shared_ptr<arrow::FixedSizeBinaryArray> make_bfloat16_array(
        const std::vector<std::optional<uint16_t>>& values) {
    arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(2));
    for (const auto& value : values) {
        if (!value.has_value()) {
            EXPECT_TRUE(builder.AppendNull().ok());
            continue;
        }
        std::array<uint8_t, sizeof(uint16_t)> bytes {};
        LittleEndian::Store16(bytes.data(), *value);
        EXPECT_TRUE(builder.Append(bytes.data()).ok());
    }
    std::shared_ptr<arrow::FixedSizeBinaryArray> array;
    EXPECT_TRUE(builder.Finish(&array).ok());
    return array;
}

// Creates an Arrow Decimal256 array; std::nullopt appends NULL. Each value is written with exactly
// `scale` fraction digits, so Decimal256::FromString() returns the unscaled integer that the
// array stores: "-0.01" becomes -1 in a decimal256(18, 2) array.
std::shared_ptr<arrow::Array> make_decimal256_array(
        int32_t precision, int32_t scale, const std::vector<std::optional<std::string>>& values) {
    arrow::Decimal256Builder builder(arrow::decimal256(precision, scale));
    for (const auto& value : values) {
        if (!value.has_value()) {
            EXPECT_TRUE(builder.AppendNull().ok());
            continue;
        }
        const auto decimal = arrow::Decimal256::FromString(*value);
        EXPECT_TRUE(decimal.ok()) << *value << ": " << decimal.status().ToString();
        EXPECT_TRUE(decimal.ok() && builder.Append(*decimal).ok()) << *value;
    }
    std::shared_ptr<arrow::Array> array;
    EXPECT_TRUE(builder.Finish(&array).ok());
    return array;
}

std::pair<size_t, size_t> array_range(const ColumnArray& array, size_t row) {
    const auto& offsets = array.get_offsets();
    return {row == 0 ? 0 : static_cast<size_t>(offsets[row - 1]),
            static_cast<size_t>(offsets[row])};
}

std::pair<size_t, size_t> map_range(const ColumnMap& map, size_t row) {
    const auto& offsets = map.get_offsets();
    return {row == 0 ? 0 : static_cast<size_t>(offsets[row - 1]),
            static_cast<size_t>(offsets[row])};
}

// The scalar leaf of a column nested through ARRAY elements, MAP values and first STRUCT fields.
const ColumnNullable& nested_leaf(const IColumn& column) {
    const auto& nullable = assert_cast<const ColumnNullable&>(column);
    const auto& nested = nullable.get_nested_column();
    if (const auto* array = check_and_get_column<ColumnArray>(nested)) {
        return nested_leaf(array->get_data());
    }
    if (const auto* map = check_and_get_column<ColumnMap>(nested)) {
        return nested_leaf(map->get_values());
    }
    if (const auto* tuple = check_and_get_column<ColumnStruct>(nested)) {
        return nested_leaf(tuple->get_column(0));
    }
    return nullable;
}

// The Arrow type of the same leaf: the element of a list, the item of a map, the first struct
// field.
std::shared_ptr<arrow::DataType> nested_leaf_type(const std::shared_ptr<arrow::DataType>& type) {
    if (type->id() == arrow::Type::MAP) {
        return nested_leaf_type(std::static_pointer_cast<arrow::MapType>(type)->item_type());
    }
    if (type->num_fields() == 0) {
        return type;
    }
    return nested_leaf_type(type->field(0)->type());
}

// Creates an Arrow string array without checking UTF-8, so a test can store invalid bytes.
std::shared_ptr<arrow::Array> make_string_array(const std::vector<std::string>& values) {
    arrow::StringBuilder builder;
    EXPECT_TRUE(builder.AppendValues(values).ok());
    std::shared_ptr<arrow::Array> array;
    EXPECT_TRUE(builder.Finish(&array).ok());
    return array;
}

// Wraps `child` into four LIST or FIXED_SIZE_LIST<1> rows of which row 2 is NULL, row i owning
// child slot i, and returns the slice of rows [1, 4): rows 1, NULL, 3 that need a compacted copy.
std::shared_ptr<arrow::Array> sliced_rows_over(const std::shared_ptr<arrow::DataType>& type,
                                               const std::shared_ptr<arrow::Array>& child) {
    std::vector<std::shared_ptr<arrow::Buffer>> buffers {
            arrow::Buffer::FromVector(std::vector<uint8_t> {0x0B})};
    if (type->id() == arrow::Type::LIST) {
        buffers.emplace_back(arrow::Buffer::FromVector(std::vector<int32_t> {0, 1, 2, 3, 4}));
    }
    return arrow::MakeArray(arrow::ArrayData::Make(type, 4, buffers, {child->data()}, 1))
            ->Slice(1, 3);
}

// 10^38 with two fraction digits: unscaled 10^40 has 41 digits, one more than decimal256(40, 2)
// holds.
constexpr const char* WIDE_DECIMAL_OUT_OF_PRECISION = "100000000000000000000000000000000000000.00";

// Wraps three Booleans, offset included, into three-row STRUCT<b>, LIST, MAP<STRING, BOOLEAN>,
// STRUCT<s: STRUCT<b>> and STRUCT<l: LIST> arrays. Each starts at offset 0 and references exactly
// its child; the list and map rows hold the values {0, 1}, {} and {2}.
arrow::ArrayVector make_tight_nested_boolean_arrays(const std::shared_ptr<arrow::Array>& booleans) {
    arrow::Int32Builder offsets_builder;
    EXPECT_TRUE(offsets_builder.AppendValues({0, 2, 2, 3}).ok());
    std::shared_ptr<arrow::Int32Array> offsets;
    EXPECT_TRUE(offsets_builder.Finish(&offsets).ok());
    arrow::StringBuilder keys_builder;
    EXPECT_TRUE(keys_builder.AppendValues({"k0", "k1", "k2"}).ok());
    std::shared_ptr<arrow::StringArray> keys;
    EXPECT_TRUE(keys_builder.Finish(&keys).ok());

    const auto structs = arrow::StructArray::Make({booleans}, {arrow::field("b", arrow::boolean())})
                                 .ValueOrDie();
    const auto lists =
            arrow::ListArray::FromArrays(arrow::list(arrow::field("item", arrow::boolean())),
                                         *offsets, *booleans)
                    .ValueOrDie();
    const auto maps = arrow::MapArray::FromArrays(arrow::map(arrow::utf8(), arrow::boolean()),
                                                  offsets, keys, booleans)
                              .ValueOrDie();
    return {structs, lists, maps,
            arrow::StructArray::Make({structs}, {arrow::field("s", structs->type())}).ValueOrDie(),
            arrow::StructArray::Make({lists}, {arrow::field("l", lists->type())}).ValueOrDie()};
}

} // namespace

TEST(LanceTableReaderSchemaTest, FetchesSchemaWithoutFragmentIdsOrScanInitialization) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";

    // A local TVF schema request opens the latest dataset snapshot but returns only its schema.
    auto range = make_latest_lance_range(dataset_uri);

    TFileScanRangeParams scan_params;
    std::vector<std::string> column_names;
    std::vector<DataTypePtr> column_types;
    LanceTableReader reader;
    ASSERT_TRUE(reader.fetch_schema(range, scan_params, &column_names, &column_types).ok());
    ASSERT_EQ(column_names.size(), column_types.size());

    const auto row_id = std::find(column_names.begin(), column_names.end(), "row_id");
    ASSERT_NE(column_names.end(), row_id);
    const auto row_id_idx = static_cast<size_t>(std::distance(column_names.begin(), row_id));
    ASSERT_NE(nullptr, column_types[row_id_idx]);
    EXPECT_EQ(TYPE_BIGINT, column_types[row_id_idx]->get_primitive_type());

    const auto embedding = std::find(column_names.begin(), column_names.end(), "embedding");
    ASSERT_NE(column_names.end(), embedding);
    const auto embedding_idx = static_cast<size_t>(std::distance(column_names.begin(), embedding));
    ASSERT_NE(nullptr, column_types[embedding_idx]);
    EXPECT_EQ(TYPE_ARRAY, column_types[embedding_idx]->get_primitive_type());

    const auto binary_value = std::find(column_names.begin(), column_names.end(), "binary_value");
    ASSERT_NE(column_names.end(), binary_value);
    const auto binary_idx = static_cast<size_t>(std::distance(column_names.begin(), binary_value));
    ASSERT_NE(nullptr, column_types[binary_idx]);
    const auto binary_type = remove_nullable(column_types[binary_idx]);
    ASSERT_EQ(TYPE_VARBINARY, binary_type->get_primitive_type());
    EXPECT_EQ(std::numeric_limits<int32_t>::max(),
              assert_cast<const DataTypeVarbinary&>(*binary_type).len());
}

// Verifies the additional mappings and preserves unknown extensions as unsupported.
TEST(LanceTableReaderSchemaTest, CanonicalUuidIsDistinctFromOrdinaryFixedBinary) {
    auto metadata = arrow::key_value_metadata({"ARROW:extension:name"}, {"arrow.uuid"});
    auto uuid = arrow::field("u", arrow::fixed_size_binary(16))->WithMetadata(metadata);
    auto schema = arrow::schema(
            {uuid, arrow::field("registered", arrow::extension::uuid()),
             arrow::field("a", arrow::list(uuid)), arrow::field("s", arrow::struct_({uuid})),
             arrow::field("raw", arrow::fixed_size_binary(16)),
             arrow::field("bad_width", arrow::fixed_size_binary(15))->WithMetadata(metadata),
             arrow::field("bad_storage", arrow::binary())->WithMetadata(metadata)});
    std::vector<std::string> names;
    std::vector<DataTypePtr> types;
    ASSERT_TRUE(convert_arrow_schema_to_doris(schema, &names, &types).ok());
    ASSERT_EQ(7, types.size());
    EXPECT_EQ(TYPE_UUID, types[0]->get_primitive_type());
    EXPECT_EQ(TYPE_UUID, types[1]->get_primitive_type());
    EXPECT_EQ("Array(Nullable(UUID))", remove_nullable(types[2])->get_name());
    EXPECT_EQ(TYPE_STRUCT, types[3]->get_primitive_type());
    EXPECT_EQ(TYPE_VARBINARY, types[4]->get_primitive_type());
    EXPECT_EQ(INVALID_TYPE, types[5]->get_primitive_type());
    EXPECT_EQ(INVALID_TYPE, types[6]->get_primitive_type());
}

TEST(LanceTableReaderSchemaTest, MapsAdditionalTypesAndPreservesUnknownExtensions) {
    const auto unknown_extension_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"doris.test.extension"});
    const auto json_extension_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"arrow.json"});
    const auto bfloat16_extension_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto bfloat16_item = arrow::field("item", arrow::fixed_size_binary(2))
                                       ->WithMetadata(bfloat16_extension_metadata);
    const auto arrow_schema = arrow::schema({
            arrow::field("row_id", arrow::int64()),
            arrow::field("null_value", arrow::null()),
            arrow::field("duration", arrow::duration(arrow::TimeUnit::MILLI)),
            arrow::field("json", arrow::utf8())->WithMetadata(json_extension_metadata),
            arrow::field("bfloat16_vector", arrow::fixed_size_list(bfloat16_item, 4)),
            arrow::field("dictionary", arrow::dictionary(arrow::int16(), arrow::utf8())),
            arrow::field("unknown_extension", arrow::utf8())
                    ->WithMetadata(unknown_extension_metadata),
            arrow::field("name", arrow::utf8()),
    });

    std::vector<std::string> column_names;
    std::vector<DataTypePtr> column_types;
    ASSERT_TRUE(convert_arrow_schema_to_doris(arrow_schema, &column_names, &column_types).ok());

    ASSERT_EQ((std::vector<std::string> {"row_id", "null_value", "duration", "json",
                                         "bfloat16_vector", "dictionary", "unknown_extension",
                                         "name"}),
              column_names);
    ASSERT_EQ(column_names.size(), column_types.size());
    for (const auto& column_type : column_types) {
        ASSERT_NE(nullptr, column_type);
    }
    EXPECT_EQ(TYPE_BIGINT, column_types[0]->get_primitive_type());
    EXPECT_TRUE(column_types[1]->is_null_literal());
    EXPECT_EQ(TYPE_BIGINT, column_types[2]->get_primitive_type());
    EXPECT_EQ(TYPE_JSONB, column_types[3]->get_primitive_type());
    ASSERT_EQ(TYPE_ARRAY, column_types[4]->get_primitive_type());
    const auto& bfloat16_array =
            assert_cast<const DataTypeArray&>(*remove_nullable(column_types[4]));
    EXPECT_EQ(TYPE_FLOAT, bfloat16_array.get_nested_type()->get_primitive_type());
    EXPECT_EQ(INVALID_TYPE, column_types[5]->get_primitive_type());
    EXPECT_EQ(INVALID_TYPE, column_types[6]->get_primitive_type());
    EXPECT_EQ(TYPE_STRING, column_types[7]->get_primitive_type());
}

// Verifies malformed storage for known extensions remains unsupported.
TEST(LanceTableReaderSchemaTest, RejectsMalformedKnownExtensionStorage) {
    const auto json_extension_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"arrow.json"});
    const auto bfloat16_extension_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto arrow_schema = arrow::schema({
            arrow::field("json", arrow::binary())->WithMetadata(json_extension_metadata),
            arrow::field("bfloat16", arrow::fixed_size_binary(4))
                    ->WithMetadata(bfloat16_extension_metadata),
    });

    std::vector<std::string> column_names;
    std::vector<DataTypePtr> column_types;
    ASSERT_TRUE(convert_arrow_schema_to_doris(arrow_schema, &column_names, &column_types).ok());
    ASSERT_EQ(2, column_types.size());
    for (const auto& column_type : column_types) {
        ASSERT_NE(nullptr, column_type);
        EXPECT_EQ(INVALID_TYPE, column_type->get_primitive_type());
    }
}

// Verifies values, nullability, and precision when reading the additional types.
TEST(LanceTableReaderTypeTest, PreservesOutputOrderAcrossArrowSchemaChanges) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    const Columns columns {projected_column("id", TYPE_BIGINT, false),
                           projected_column("price", TYPE_BIGINT, false)};
    LanceRecordBatchConverter converter;
    ASSERT_TRUE(converter.init(&state, columns, SearchKind::NORMAL, {}).ok());
    Block block;
    add_output_columns(&block, columns);
    const auto id = arrow::field("id", arrow::int64());
    const auto price = arrow::field("price", arrow::int64());
    arrow::Int64Builder values;
    ASSERT_TRUE(values.AppendValues({7, 42}).ok());
    const auto input = values.Finish().ValueOrDie();
    const auto append_batch = [&](const arrow::FieldVector& fields) {
        auto batch = arrow::RecordBatch::Make(arrow::schema(fields), 1,
                                              {input->Slice(0, 1), input->Slice(1, 1)});
        size_t rows = 0;
        return converter.append_to_block(*batch, &block, std::nullopt, &rows);
    };
    ASSERT_TRUE(append_batch({id, price}).ok());
    const auto duplicate = append_batch({price, price});
    EXPECT_NE(duplicate.to_string().find("duplicate column 'price'"), std::string::npos);
    const auto unknown = append_batch({id, arrow::field("other", arrow::int64())});
    EXPECT_NE(unknown.to_string().find("unknown column 'other'"), std::string::npos);
    ASSERT_TRUE(append_batch({price, id}).ok());
    ASSERT_EQ(2, block.rows());
    const auto& ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
    const auto& prices = assert_cast<const ColumnInt64&>(*block.get_by_position(1).column);
    EXPECT_EQ(7, ids.get_data()[0]);
    EXPECT_EQ(42, prices.get_data()[0]);
    EXPECT_EQ(42, ids.get_data()[1]);
    EXPECT_EQ(7, prices.get_data()[1]);
}

TEST(LanceTableReaderTypeTest, ReadsAdditionalArrowAndLanceTypes) {
    const auto json_extension_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"arrow.json"});
    const auto bfloat16_extension_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto bfloat16_item = arrow::field("item", arrow::fixed_size_binary(2))
                                       ->WithMetadata(bfloat16_extension_metadata);
    const auto schema = arrow::schema({
            arrow::field("null_value", arrow::null()),
            arrow::field("duration_s", arrow::duration(arrow::TimeUnit::SECOND)),
            arrow::field("duration_ms", arrow::duration(arrow::TimeUnit::MILLI)),
            arrow::field("duration_us", arrow::duration(arrow::TimeUnit::MICRO)),
            arrow::field("duration_ns", arrow::duration(arrow::TimeUnit::NANO)),
            arrow::field("json_value", arrow::utf8())->WithMetadata(json_extension_metadata),
            arrow::field("bfloat16_vector", arrow::fixed_size_list(bfloat16_item, 2)),
    });

    arrow::StringBuilder json_builder;
    ASSERT_TRUE(json_builder.Append(R"({"engine":"doris"})").ok());
    ASSERT_TRUE(json_builder.AppendNull().ok());
    std::shared_ptr<arrow::StringArray> json_array;
    ASSERT_TRUE(json_builder.Finish(&json_array).ok());

    const auto record_batch =
            arrow::RecordBatch::Make(schema, 2,
                                     {
                                             std::make_shared<arrow::NullArray>(2),
                                             make_duration_array(arrow::TimeUnit::SECOND, 1),
                                             make_duration_array(arrow::TimeUnit::MILLI, 1000),
                                             make_duration_array(arrow::TimeUnit::MICRO, 1000000),
                                             make_duration_array(arrow::TimeUnit::NANO, 1000000000),
                                             json_array,
                                             make_bfloat16_vector_array(),
                                     });

    const auto bfloat16_array_type =
            make_nullable(std::make_shared<DataTypeArray>(nullable_type(TYPE_FLOAT)));
    const Columns columns {
            projected_column("null_value", nullable_type(TYPE_NULL)),
            projected_column("duration_s", TYPE_BIGINT, true),
            projected_column("duration_ms", TYPE_BIGINT, true),
            projected_column("duration_us", TYPE_BIGINT, true),
            projected_column("duration_ns", TYPE_BIGINT, true),
            projected_column("json_value", TYPE_JSONB, true),
            projected_column("bfloat16_vector", bfloat16_array_type),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_additional_types");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());

    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    ASSERT_TRUE(convert_record_batch_for_test(&state, columns, record_batch, &block, &rows).ok());
    ASSERT_EQ(2, rows);

    const auto& null_values = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    EXPECT_EQ((ColumnUInt8::Container {1, 1}), null_values.get_null_map_data());

    const std::array<int64_t, 4> expected_durations {1, 1000, 1000000, 1000000000};
    for (size_t column_idx = 0; column_idx < expected_durations.size(); ++column_idx) {
        const auto& duration =
                assert_cast<const ColumnNullable&>(*block.get_by_position(column_idx + 1).column);
        const auto& values = assert_cast<const ColumnInt64&>(duration.get_nested_column());
        EXPECT_EQ(0, duration.get_null_map_data()[0]);
        EXPECT_EQ(1, duration.get_null_map_data()[1]);
        EXPECT_EQ(expected_durations[column_idx], values.get_data()[0]);
    }

    const auto& json_values = assert_cast<const ColumnNullable&>(*block.get_by_position(5).column);
    EXPECT_EQ(0, json_values.get_null_map_data()[0]);
    EXPECT_EQ(1, json_values.get_null_map_data()[1]);
    EXPECT_EQ(R"({"engine":"doris"})", columns[5].type->to_string(json_values, 0));

    const auto& vectors = assert_cast<const ColumnNullable&>(*block.get_by_position(6).column);
    EXPECT_EQ(0, vectors.get_null_map_data()[0]);
    EXPECT_EQ(1, vectors.get_null_map_data()[1]);
    const auto& vector_values = assert_cast<const ColumnArray&>(vectors.get_nested_column());
    EXPECT_EQ((ColumnArray::Offsets64 {2, 4}), vector_values.get_offsets());
    const auto& bfloat16_values = assert_cast<const ColumnNullable&>(vector_values.get_data());
    const auto& floats = assert_cast<const ColumnFloat32&>(bfloat16_values.get_nested_column());
    EXPECT_FLOAT_EQ(1.0F, floats.get_data()[0]);
    EXPECT_FLOAT_EQ(2.0F, floats.get_data()[1]);
    EXPECT_TRUE(reader.close().ok());
}

// Verifies sliced scalar arrays are compacted before Doris reads rows from offset zero.
TEST(LanceTableReaderTypeTest, ReadsSlicedDurationAndJsonValues) {
    const auto json_extension_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"arrow.json"});
    const auto duration_type = arrow::duration(arrow::TimeUnit::MILLI);
    const auto schema = arrow::schema({
            arrow::field("duration", duration_type),
            arrow::field("json_value", arrow::utf8())->WithMetadata(json_extension_metadata),
    });

    arrow::DurationBuilder duration_builder(duration_type, arrow::default_memory_pool());
    ASSERT_TRUE(duration_builder.Append(111).ok());
    ASSERT_TRUE(duration_builder.Append(222).ok());
    ASSERT_TRUE(duration_builder.AppendNull().ok());
    ASSERT_TRUE(duration_builder.Append(444).ok());
    std::shared_ptr<arrow::DurationArray> durations;
    ASSERT_TRUE(duration_builder.Finish(&durations).ok());

    arrow::StringBuilder json_builder;
    ASSERT_TRUE(json_builder.Append(R"({"sentinel":true})").ok());
    ASSERT_TRUE(json_builder.Append(R"({"row":1})").ok());
    ASSERT_TRUE(json_builder.Append(R"({"row":2})").ok());
    ASSERT_TRUE(json_builder.Append(R"({"tail":true})").ok());
    std::shared_ptr<arrow::StringArray> json_values;
    ASSERT_TRUE(json_builder.Finish(&json_values).ok());

    const auto record_batch =
            arrow::RecordBatch::Make(schema, 2, {durations->Slice(1, 2), json_values->Slice(1, 2)});
    const Columns columns {
            projected_column("duration", TYPE_BIGINT, true),
            projected_column("json_value", TYPE_JSONB, true),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_sliced_scalars");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());

    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    ASSERT_TRUE(convert_record_batch_for_test(&state, columns, record_batch, &block, &rows).ok());
    ASSERT_EQ(2, rows);

    const auto& duration = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& duration_values = assert_cast<const ColumnInt64&>(duration.get_nested_column());
    EXPECT_EQ((ColumnUInt8::Container {0, 1}), duration.get_null_map_data());
    EXPECT_EQ(222, duration_values.get_data()[0]);

    const auto& json = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    EXPECT_EQ((ColumnUInt8::Container {0, 0}), json.get_null_map_data());
    EXPECT_EQ(R"({"row":1})", columns[1].type->to_string(json, 0));
    EXPECT_EQ(R"({"row":2})", columns[1].type->to_string(json, 1));
    EXPECT_TRUE(reader.close().ok());
}

// UUID storage and validity offsets must survive both extension unwrapping and slicing.
TEST(LanceTableReaderTypeTest, ReadsSlicedCanonicalUuidAndNestedNulls) {
    const std::string low("\x00\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff", 16);
    const std::string high("\xfe\xdc\xba\x98\x76\x54\x32\x10\x81\x23\x45\x67\x89\xab\xcd\xef", 16);
    for (bool registered : {false, true}) {
        arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(16));
        ASSERT_TRUE(builder.Append(std::string(16, '\0')).ok());
        ASSERT_TRUE(builder.Append(low).ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.Append(high).ok());
        ASSERT_TRUE(builder.Append(std::string(16, '\xff')).ok());
        std::shared_ptr<arrow::Array> values;
        ASSERT_TRUE(builder.Finish(&values).ok());
        if (registered) {
            values = arrow::ExtensionType::WrapArray(arrow::extension::uuid(), values);
        }
        auto field = arrow::field("u", values->type())
                             ->WithMetadata(arrow::key_value_metadata({"ARROW:extension:name"},
                                                                      {"arrow.uuid"}));
        arrow::Int32Builder offsets_builder;
        ASSERT_TRUE(offsets_builder.AppendValues({0, 1, 2, 3, 4, 5}).ok());
        std::shared_ptr<arrow::Array> offsets;
        ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
        auto lists = arrow::ListArray::FromArrays(arrow::list(field), *offsets, *values);
        ASSERT_TRUE(lists.ok());
        auto batch = arrow::RecordBatch::Make(
                arrow::schema({field, arrow::field("a", arrow::list(field))}), 3,
                {values->Slice(1, 3), lists.ValueUnsafe()->Slice(1, 3)});
        auto uuid = nullable_type(TYPE_UUID);
        const Columns columns {
                projected_column("u", uuid),
                projected_column("a", make_nullable(std::make_shared<DataTypeArray>(uuid)))};
        TQueryGlobals globals;
        RuntimeState state(TQueryOptions(), globals);
        RuntimeProfile profile("sliced_uuid");
        TFileScanRangeParams params;
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
        Block block;
        add_output_columns(&block, columns);
        size_t rows = 0;
        ASSERT_TRUE(convert_record_batch_for_test(&state, columns, batch, &block, &rows).ok());
        ASSERT_EQ(3, rows);
        const auto& scalar = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        EXPECT_EQ("00112233-4455-6677-8899-aabbccddeeff", uuid->to_string(scalar, 0));
        EXPECT_TRUE(scalar.is_null_at(1));
        EXPECT_EQ("fedcba98-7654-3210-8123-456789abcdef", uuid->to_string(scalar, 2));
        const auto& array = assert_cast<const ColumnArray&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                        .get_nested_column());
        EXPECT_EQ((ColumnArray::Offsets64 {1, 2, 3}), array.get_offsets());
        EXPECT_TRUE(assert_cast<const ColumnNullable&>(array.get_data()).is_null_at(1));
        EXPECT_EQ("fedcba98-7654-3210-8123-456789abcdef", uuid->to_string(array.get_data(), 2));
        ASSERT_TRUE(reader.close().ok());
    }
}

// Verifies sliced nested registered JSON arrays are unwrapped before parent compaction.
TEST(LanceTableReaderTypeTest, ReadsRegisteredJsonNestedInSlicedList) {
    const auto json_type = arrow::extension::json();
    const auto item_field = arrow::field("item", json_type);
    const auto list_type = arrow::list(item_field);

    arrow::StringBuilder json_builder;
    ASSERT_TRUE(json_builder.Append(R"({"sentinel":true})").ok());
    ASSERT_TRUE(json_builder.Append(R"({"row":1})").ok());
    ASSERT_TRUE(json_builder.Append(R"({"row":2})").ok());
    ASSERT_TRUE(json_builder.Append(R"({"tail":true})").ok());
    std::shared_ptr<arrow::StringArray> json_storage;
    ASSERT_TRUE(json_builder.Finish(&json_storage).ok());
    const auto json_values = arrow::ExtensionType::WrapArray(json_type, json_storage);

    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 1, 3, 4}).ok());
    std::shared_ptr<arrow::Int32Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    auto list_result = arrow::ListArray::FromArrays(list_type, *offsets, *json_values);
    ASSERT_TRUE(list_result.ok()) << list_result.status().ToString();
    const auto input = std::move(list_result).ValueUnsafe()->Slice(1, 1);

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(arrow::field("values", list_type),
                                                             input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto normalized_list = std::dynamic_pointer_cast<arrow::ListArray>(normalized);
    ASSERT_NE(nullptr, normalized_list);
    EXPECT_EQ(0, normalized_list->offset());
    ASSERT_EQ(2, normalized_list->values()->length());
    const auto normalized_json =
            std::dynamic_pointer_cast<arrow::StringArray>(normalized_list->values());
    ASSERT_NE(nullptr, normalized_json);
    EXPECT_EQ(R"({"row":1})", normalized_json->GetString(0));
    EXPECT_EQ(R"({"row":2})", normalized_json->GetString(1));

    const auto schema = arrow::schema({arrow::field("values", list_type)});
    const auto record_batch = arrow::RecordBatch::Make(schema, 1, {input});
    const auto doris_list_type =
            make_nullable(std::make_shared<DataTypeArray>(nullable_type(TYPE_JSONB)));
    const Columns columns {projected_column("values", doris_list_type)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_sliced_nested_json");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());

    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    ASSERT_TRUE(convert_record_batch_for_test(&state, columns, record_batch, &block, &rows).ok());
    ASSERT_EQ(1, rows);

    const auto& nullable_list =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& list = assert_cast<const ColumnArray&>(nullable_list.get_nested_column());
    EXPECT_EQ((ColumnArray::Offsets64 {2}), list.get_offsets());
    const auto& items = assert_cast<const ColumnNullable&>(list.get_data());
    const auto json_item_type = nullable_type(TYPE_JSONB);
    EXPECT_EQ(R"({"row":1})", json_item_type->to_string(items, 0));
    EXPECT_EQ(R"({"row":2})", json_item_type->to_string(items, 1));
    EXPECT_TRUE(reader.close().ok());
}

// Verifies BFloat16 special values retain their exact Float32 bit patterns.
TEST(LanceTableReaderTypeTest, ConvertsBFloat16SpecialValuesExactly) {
    const auto metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto field = arrow::field("value", arrow::fixed_size_binary(2))->WithMetadata(metadata);
    const std::vector<std::optional<uint16_t>> input_bits {0x0000, 0x8000, 0x3F80, 0xBF80,
                                                           0x7F80, 0xFF80, 0x7FC1, std::nullopt};
    const std::array<uint32_t, 7> expected_bits {0x00000000, 0x80000000, 0x3F800000, 0xBF800000,
                                                 0x7F800000, 0xFF800000, 0x7FC10000};

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(field, make_bfloat16_array(input_bits),
                                                             &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto floats = std::dynamic_pointer_cast<arrow::FloatArray>(normalized);
    ASSERT_NE(nullptr, floats);
    ASSERT_EQ(input_bits.size(), static_cast<size_t>(floats->length()));
    for (size_t index = 0; index < expected_bits.size(); ++index) {
        ASSERT_FALSE(floats->IsNull(index));
        EXPECT_EQ(expected_bits[index], std::bit_cast<uint32_t>(floats->Value(index)));
    }
    EXPECT_TRUE(floats->IsNull(expected_bits.size()));
}

// Verifies normalization honors the supplied pool when widening and compacting arrays.
TEST(LanceTableReaderTypeTest, HonorsNormalizationMemoryPoolLimit) {
    arrow::ProxyMemoryPool proxy_pool(arrow::default_memory_pool());
    arrow::CappedMemoryPool capped_pool(&proxy_pool, 0);
    std::shared_ptr<arrow::Array> normalized;

    const auto bfloat16_metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto bfloat16_field =
            arrow::field("value", arrow::fixed_size_binary(2))->WithMetadata(bfloat16_metadata);
    const auto bfloat16_status = normalize_lance_arrow_array_for_test(
            bfloat16_field, make_bfloat16_array({0x3F80}), &normalized, &capped_pool);
    EXPECT_FALSE(bfloat16_status.ok());
    EXPECT_NE(std::string::npos,
              bfloat16_status.to_string().find("reserve Lance BFloat16 output failed"));

    const auto duration_type = arrow::duration(arrow::TimeUnit::MILLI);
    arrow::DurationBuilder duration_builder(duration_type, arrow::default_memory_pool());
    ASSERT_TRUE(duration_builder.AppendValues({100, 200}).ok());
    std::shared_ptr<arrow::DurationArray> durations;
    ASSERT_TRUE(duration_builder.Finish(&durations).ok());
    const auto duration_status =
            normalize_lance_arrow_array_for_test(arrow::field("duration", duration_type),
                                                 durations->Slice(1, 1), &normalized, &capped_pool);
    EXPECT_FALSE(duration_status.ok());
    EXPECT_NE(std::string::npos,
              duration_status.to_string().find("reserve sliced Lance array builder failed"));
}

// Verifies nested BFloat16 fields are converted without rebuilding unaffected sibling data.
TEST(LanceTableReaderTypeTest, ConvertsBFloat16NestedInStruct) {
    const auto metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto value_field =
            arrow::field("value", arrow::fixed_size_binary(2))->WithMetadata(metadata);
    const auto id_field = arrow::field("id", arrow::int32());
    const auto bfloat16_values = make_bfloat16_array(
            {std::optional<uint16_t> {0x3F80}, std::optional<uint16_t> {0xC020}});
    arrow::Int32Builder id_builder;
    ASSERT_TRUE(id_builder.AppendValues({7, 8}).ok());
    std::shared_ptr<arrow::Int32Array> ids;
    ASSERT_TRUE(id_builder.Finish(&ids).ok());
    auto struct_result = arrow::StructArray::Make({bfloat16_values, ids}, {value_field, id_field});
    ASSERT_TRUE(struct_result.ok()) << struct_result.status().ToString();
    const auto input = std::move(struct_result).ValueUnsafe();
    const auto field = arrow::field("record", input->type());

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(field, input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(input.get(), normalized.get());
    const auto normalized_struct = std::dynamic_pointer_cast<arrow::StructArray>(normalized);
    ASSERT_NE(nullptr, normalized_struct);
    const auto floats = std::dynamic_pointer_cast<arrow::FloatArray>(normalized_struct->field(0));
    ASSERT_NE(nullptr, floats);
    EXPECT_FLOAT_EQ(1.0F, floats->Value(0));
    EXPECT_FLOAT_EQ(-2.5F, floats->Value(1));
    EXPECT_EQ(ids->data().get(), normalized_struct->field(1)->data().get());
}

// Verifies sliced List normalization converts only values visible through parent offsets.
TEST(LanceTableReaderTypeTest, NormalizesVisibleBFloat16ValuesInSlicedList) {
    const auto metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto item_field =
            arrow::field("item", arrow::fixed_size_binary(2))->WithMetadata(metadata);
    const auto values = make_bfloat16_array({0x3F80, 0x4000, 0x4040, 0x4080, 0x40A0, 0x40C0});
    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2, 5, 6}).ok());
    std::shared_ptr<arrow::Int32Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    auto list_result = arrow::ListArray::FromArrays(arrow::list(item_field), *offsets, *values);
    ASSERT_TRUE(list_result.ok()) << list_result.status().ToString();
    const auto input = std::move(list_result).ValueUnsafe()->Slice(1, 1);

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(
            arrow::field("values", arrow::list(item_field)), input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto list = std::dynamic_pointer_cast<arrow::ListArray>(normalized);
    ASSERT_NE(nullptr, list);
    EXPECT_EQ(0, list->offset());
    ASSERT_EQ(1, list->length());
    EXPECT_EQ(0, list->value_offset(0));
    EXPECT_EQ(3, list->value_offset(1));
    const auto floats = std::dynamic_pointer_cast<arrow::FloatArray>(list->values());
    ASSERT_NE(nullptr, floats);
    ASSERT_EQ(3, floats->length());
    EXPECT_FLOAT_EQ(3.0F, floats->Value(0));
    EXPECT_FLOAT_EQ(4.0F, floats->Value(1));
    EXPECT_FLOAT_EQ(5.0F, floats->Value(2));
}

// Verifies sliced LargeList normalization rebases 64-bit offsets and trims child values.
TEST(LanceTableReaderTypeTest, NormalizesVisibleBFloat16ValuesInSlicedLargeList) {
    const auto metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto item_field =
            arrow::field("item", arrow::fixed_size_binary(2))->WithMetadata(metadata);
    const auto values = make_bfloat16_array({0x3F80, 0x4000, 0x4040, 0x4080, 0x40A0, 0x40C0});
    arrow::Int64Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 1, 3, 6}).ok());
    std::shared_ptr<arrow::Int64Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    auto list_result =
            arrow::LargeListArray::FromArrays(arrow::large_list(item_field), *offsets, *values);
    ASSERT_TRUE(list_result.ok()) << list_result.status().ToString();
    const auto input = std::move(list_result).ValueUnsafe()->Slice(1, 1);

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(
            arrow::field("values", arrow::large_list(item_field)), input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto list = std::dynamic_pointer_cast<arrow::LargeListArray>(normalized);
    ASSERT_NE(nullptr, list);
    EXPECT_EQ(0, list->offset());
    ASSERT_EQ(1, list->length());
    EXPECT_EQ(0, list->value_offset(0));
    EXPECT_EQ(2, list->value_offset(1));
    const auto floats = std::dynamic_pointer_cast<arrow::FloatArray>(list->values());
    ASSERT_NE(nullptr, floats);
    ASSERT_EQ(2, floats->length());
    EXPECT_FLOAT_EQ(2.0F, floats->Value(0));
    EXPECT_FLOAT_EQ(3.0F, floats->Value(1));
}

// Verifies sliced FixedSizeList normalization trims values using the fixed child width.
TEST(LanceTableReaderTypeTest, NormalizesVisibleBFloat16ValuesInSlicedFixedSizeList) {
    const auto metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto item_field =
            arrow::field("item", arrow::fixed_size_binary(2))->WithMetadata(metadata);
    const auto values =
            make_bfloat16_array({0x3F80, 0x4000, 0x4040, 0x4080, 0x40A0, 0x40C0, 0x40E0, 0x4100});
    auto list_result = arrow::FixedSizeListArray::FromArrays(values, 2);
    ASSERT_TRUE(list_result.ok()) << list_result.status().ToString();
    const auto input = std::move(list_result).ValueUnsafe()->Slice(2, 1);

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(
            arrow::field("values", arrow::fixed_size_list(item_field, 2)), input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto list = std::dynamic_pointer_cast<arrow::FixedSizeListArray>(normalized);
    ASSERT_NE(nullptr, list);
    EXPECT_EQ(0, list->offset());
    ASSERT_EQ(1, list->length());
    const auto floats = std::dynamic_pointer_cast<arrow::FloatArray>(list->values());
    ASSERT_NE(nullptr, floats);
    ASSERT_EQ(2, floats->length());
    EXPECT_FLOAT_EQ(5.0F, floats->Value(0));
    EXPECT_FLOAT_EQ(6.0F, floats->Value(1));
}

// Verifies sliced Map normalization trims entries while preserving visible keys and values.
TEST(LanceTableReaderTypeTest, NormalizesVisibleBFloat16ValuesInSlicedMap) {
    const auto metadata =
            arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.bfloat16"});
    const auto item_field =
            arrow::field("value", arrow::fixed_size_binary(2))->WithMetadata(metadata);
    const auto values = make_bfloat16_array({0x3F80, 0x4000, 0x4040, 0x4080, 0x40A0, 0x40C0});
    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 2, 5, 6}).ok());
    std::shared_ptr<arrow::Int32Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    arrow::StringBuilder keys_builder;
    ASSERT_TRUE(keys_builder.AppendValues({"k0", "k1", "k2", "k3", "k4", "k5"}).ok());
    std::shared_ptr<arrow::StringArray> keys;
    ASSERT_TRUE(keys_builder.Finish(&keys).ok());
    const auto map_type = arrow::map(arrow::utf8(), item_field);
    auto map_result = arrow::MapArray::FromArrays(map_type, offsets, keys, values);
    ASSERT_TRUE(map_result.ok()) << map_result.status().ToString();
    const auto input = std::move(map_result).ValueUnsafe()->Slice(1, 1);

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(arrow::field("values", map_type),
                                                             input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto map = std::dynamic_pointer_cast<arrow::MapArray>(normalized);
    ASSERT_NE(nullptr, map);
    EXPECT_EQ(0, map->offset());
    ASSERT_EQ(1, map->length());
    EXPECT_EQ(0, map->value_offset(0));
    EXPECT_EQ(3, map->value_offset(1));
    const auto normalized_keys = std::dynamic_pointer_cast<arrow::StringArray>(map->keys());
    ASSERT_NE(nullptr, normalized_keys);
    ASSERT_EQ(3, normalized_keys->length());
    EXPECT_EQ("k2", normalized_keys->GetString(0));
    EXPECT_EQ("k3", normalized_keys->GetString(1));
    EXPECT_EQ("k4", normalized_keys->GetString(2));
    const auto floats = std::dynamic_pointer_cast<arrow::FloatArray>(map->items());
    ASSERT_NE(nullptr, floats);
    ASSERT_EQ(3, floats->length());
    EXPECT_FLOAT_EQ(3.0F, floats->Value(0));
    EXPECT_FLOAT_EQ(4.0F, floats->Value(1));
    EXPECT_FLOAT_EQ(5.0F, floats->Value(2));

    const auto schema = arrow::schema({arrow::field("values", map_type)});
    const auto record_batch = arrow::RecordBatch::Make(schema, 1, {input});
    const auto doris_map_type = make_nullable(
            std::make_shared<DataTypeMap>(nullable_type(TYPE_STRING), nullable_type(TYPE_FLOAT)));
    const Columns columns {projected_column("values", doris_map_type)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_sliced_map");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());

    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    ASSERT_TRUE(convert_record_batch_for_test(&state, columns, record_batch, &block, &rows).ok());
    ASSERT_EQ(1, rows);

    const auto& nullable_map = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& materialized_map = assert_cast<const ColumnMap&>(nullable_map.get_nested_column());
    EXPECT_EQ((ColumnArray::Offsets64 {3}), materialized_map.get_offsets());
    const auto& materialized_keys = assert_cast<const ColumnNullable&>(materialized_map.get_keys());
    const auto& key_values =
            assert_cast<const ColumnString&>(materialized_keys.get_nested_column());
    const auto& materialized_items =
            assert_cast<const ColumnNullable&>(materialized_map.get_values());
    const auto& item_values =
            assert_cast<const ColumnFloat32&>(materialized_items.get_nested_column());
    ASSERT_EQ(3, key_values.size());
    ASSERT_EQ(3, item_values.size());
    EXPECT_EQ("k2", key_values.get_data_at(0).to_string());
    EXPECT_EQ("k3", key_values.get_data_at(1).to_string());
    EXPECT_EQ("k4", key_values.get_data_at(2).to_string());
    EXPECT_FLOAT_EQ(3.0F, item_values.get_data()[0]);
    EXPECT_FLOAT_EQ(4.0F, item_values.get_data()[1]);
    EXPECT_FLOAT_EQ(5.0F, item_values.get_data()[2]);
    EXPECT_TRUE(reader.close().ok());
}

// Verifies the Lance JSON extension reads LargeBinary values and nulls through JSON SerDe.
TEST(LanceTableReaderTypeTest, ReadsLanceJsonLargeBinaryValues) {
    const auto metadata = arrow::KeyValueMetadata::Make({"ARROW:extension:name"}, {"lance.json"});
    const auto schema = arrow::schema(
            {arrow::field("json_value", arrow::large_binary())->WithMetadata(metadata)});
    arrow::LargeBinaryBuilder builder;
    ASSERT_TRUE(builder.Append(R"({"format":"lance","value":42})").ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::LargeBinaryArray> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    const auto record_batch = arrow::RecordBatch::Make(schema, 2, {values});

    const Columns columns {projected_column("json_value", TYPE_JSONB, true)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_json_large_binary");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());

    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    ASSERT_TRUE(convert_record_batch_for_test(&state, columns, record_batch, &block, &rows).ok());
    ASSERT_EQ(2, rows);
    const auto& json_values = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    EXPECT_EQ((ColumnUInt8::Container {0, 1}), json_values.get_null_map_data());
    EXPECT_EQ(R"({"format":"lance","value":42})", columns[0].type->to_string(json_values, 0));
    EXPECT_TRUE(reader.close().ok());
}

// Verifies Duration values preserve signed 64-bit boundaries and nullability.
TEST(LanceTableReaderTypeTest, ReadsDurationBoundaryValues) {
    const auto duration_type = arrow::duration(arrow::TimeUnit::NANO);
    const auto schema = arrow::schema({arrow::field("duration", duration_type)});
    arrow::DurationBuilder builder(duration_type, arrow::default_memory_pool());
    const std::array<int64_t, 4> expected {std::numeric_limits<int64_t>::min(), -1, 0,
                                           std::numeric_limits<int64_t>::max()};
    ASSERT_TRUE(builder.AppendValues(expected.data(), expected.size()).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    std::shared_ptr<arrow::DurationArray> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    const auto record_batch = arrow::RecordBatch::Make(schema, 5, {values});

    const Columns columns {projected_column("duration", TYPE_BIGINT, true)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_duration_boundaries");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());

    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    ASSERT_TRUE(convert_record_batch_for_test(&state, columns, record_batch, &block, &rows).ok());
    ASSERT_EQ(5, rows);
    const auto& durations = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& duration_values = assert_cast<const ColumnInt64&>(durations.get_nested_column());
    EXPECT_EQ((ColumnUInt8::Container {0, 0, 0, 0, 1}), durations.get_null_map_data());
    for (size_t index = 0; index < expected.size(); ++index) {
        EXPECT_EQ(expected[index], duration_values.get_data()[index]);
    }
    EXPECT_TRUE(reader.close().ok());
}

// Verifies Date32 days after 9999-12-31 fail instead of reading as a non-null 0000-00-00, also
// when ARRAY, STRUCT, and MAP leaves reach the DATE SerDe through their element SerDes.
TEST(LanceTableReaderTypeTest, RejectsDate32OutsideDorisDateRange) {
    // 1970-01-01 + 2932897 days is 10000-01-01.
    arrow::Date32Builder date_builder;
    ASSERT_TRUE(date_builder.Append(2932897).ok());
    std::shared_ptr<arrow::Array> dates;
    ASSERT_TRUE(date_builder.Finish(&dates).ok());
    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 1}).ok());
    std::shared_ptr<arrow::Int32Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    arrow::StringBuilder keys_builder;
    ASSERT_TRUE(keys_builder.Append("k").ok());
    std::shared_ptr<arrow::StringArray> keys;
    ASSERT_TRUE(keys_builder.Finish(&keys).ok());

    auto list_result = arrow::ListArray::FromArrays(
            arrow::list(arrow::field("item", arrow::date32())), *offsets, *dates);
    ASSERT_TRUE(list_result.ok()) << list_result.status().ToString();
    auto struct_result = arrow::StructArray::Make({dates}, {arrow::field("d", arrow::date32())});
    ASSERT_TRUE(struct_result.ok()) << struct_result.status().ToString();
    auto map_result = arrow::MapArray::FromArrays(arrow::map(arrow::utf8(), arrow::date32()),
                                                  offsets, keys, dates);
    ASSERT_TRUE(map_result.ok()) << map_result.status().ToString();

    const auto date_type = nullable_type(TYPE_DATEV2);
    const std::vector<std::pair<std::shared_ptr<arrow::Array>, DataTypePtr>> cases {
            {dates, date_type},
            {std::move(list_result).ValueUnsafe(),
             make_nullable(std::make_shared<DataTypeArray>(date_type))},
            {std::move(struct_result).ValueUnsafe(),
             make_nullable(std::make_shared<DataTypeStruct>(DataTypes {date_type}, Strings {"d"}))},
            {std::move(map_result).ValueUnsafe(),
             make_nullable(std::make_shared<DataTypeMap>(nullable_type(TYPE_STRING), date_type))},
    };
    for (const auto& [array, doris_type] : cases) {
        SCOPED_TRACE(array->type()->ToString());
        const auto schema = arrow::schema({arrow::field("value", array->type())});
        const auto record_batch = arrow::RecordBatch::Make(schema, 1, {array});
        const Columns columns {projected_column("value", doris_type)};
        TQueryGlobals query_globals;
        RuntimeState state(TQueryOptions(), query_globals);
        Block block;
        add_output_columns(&block, columns);
        size_t rows = 0;
        const auto status =
                convert_record_batch_for_test(&state, columns, record_batch, &block, &rows);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(std::string::npos,
                  status.to_string().find("Arrow Date32 value is outside the Doris DATE range"))
                << status.to_string();
    }
}

// Verifies the last Doris DATE reads exactly and the payload under a NULL slot is not decoded.
TEST(LanceTableReaderTypeTest, ReadsLastDorisDateAndIgnoresNullDate32Payload) {
    arrow::Date32Builder builder;
    ASSERT_TRUE(builder.AppendValues({2932896, 2932897}).ok());
    std::shared_ptr<arrow::Array> payload;
    ASSERT_TRUE(builder.Finish(&payload).ok());
    // Validity bitmap 0b01: row 0 holds 9999-12-31, row 1 is NULL over 10000-01-01.
    auto data = payload->data()->Copy();
    data->buffers[0] = arrow::Buffer::FromVector(std::vector<uint8_t> {0x01});
    data->SetNullCount(1);
    const auto schema = arrow::schema({arrow::field("value", arrow::date32())});
    const auto record_batch = arrow::RecordBatch::Make(schema, 2, {arrow::MakeArray(data)});

    const auto date_type = nullable_type(TYPE_DATEV2);
    const Columns columns {projected_column("value", date_type)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    const auto status = convert_record_batch_for_test(&state, columns, record_batch, &block, &rows);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(2, rows);
    const auto& values = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    EXPECT_EQ((ColumnUInt8::Container {0, 1}), values.get_null_map_data());
    EXPECT_EQ("9999-12-31", date_type->to_string(values, 0));
}

// Verifies days hidden under NULL fixed-size-list, list, struct and map rows are not decoded.
// Arrow leaves those child values unspecified, so 10000-01-01 under a NULL parent must neither
// fail the batch nor reach the result, also when the NULL list row holds a STRUCT child.
TEST(LanceTableReaderTypeTest, IgnoresDate32PayloadHiddenByNullParents) {
    arrow::Date32Builder date_builder;
    // 1970-01-01, 10000-01-01 (outside the Doris DATE range), 1970-01-02.
    ASSERT_TRUE(date_builder.AppendValues({0, 2932897, 1}).ok());
    std::shared_ptr<arrow::Array> dates;
    ASSERT_TRUE(date_builder.Finish(&dates).ok());
    arrow::StringBuilder keys_builder;
    ASSERT_TRUE(keys_builder.AppendValues({"a", "b", "c"}).ok());
    std::shared_ptr<arrow::Array> keys;
    ASSERT_TRUE(keys_builder.Finish(&keys).ok());
    auto entries = arrow::StructArray::Make(
            {keys, dates},
            {arrow::field("key", arrow::utf8(), false), arrow::field("value", arrow::date32())});
    ASSERT_TRUE(entries.ok()) << entries.status().ToString();
    auto struct_rows = arrow::StructArray::Make({dates}, {arrow::field("d", arrow::date32())});
    ASSERT_TRUE(struct_rows.ok()) << struct_rows.status().ToString();
    // Validity 0b101: rows 0 and 2 are valid, row 1 is NULL and owns the child at index 1.
    const auto parent_validity = arrow::Buffer::FromVector(std::vector<uint8_t> {0x05});
    const auto offsets = arrow::Buffer::FromVector(std::vector<int32_t> {0, 1, 2, 3});

    const auto date_type = nullable_type(TYPE_DATEV2);
    const auto struct_type =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {date_type}, Strings {"d"}));
    const std::vector<std::pair<std::shared_ptr<arrow::ArrayData>, DataTypePtr>> cases {
            {arrow::ArrayData::Make(
                     arrow::fixed_size_list(arrow::field("item", arrow::date32()), 1), 3,
                     {parent_validity}, {dates->data()}, 1),
             make_nullable(std::make_shared<DataTypeArray>(date_type))},
            {arrow::ArrayData::Make(arrow::list(arrow::field("item", arrow::date32())), 3,
                                    {parent_validity, offsets}, {dates->data()}, 1),
             make_nullable(std::make_shared<DataTypeArray>(date_type))},
            {arrow::ArrayData::Make(arrow::struct_({arrow::field("d", arrow::date32())}), 3,
                                    {parent_validity}, {dates->data()}, 1),
             struct_type},
            {arrow::ArrayData::Make(arrow::map(arrow::utf8(), arrow::date32()), 3,
                                    {parent_validity, offsets}, {(*entries)->data()}, 1),
             make_nullable(std::make_shared<DataTypeMap>(nullable_type(TYPE_STRING), date_type))},
            {arrow::ArrayData::Make(arrow::list(arrow::field("item", (*struct_rows)->type())), 3,
                                    {parent_validity, offsets}, {(*struct_rows)->data()}, 1),
             make_nullable(std::make_shared<DataTypeArray>(struct_type))},
    };
    for (const auto& [data, doris_type] : cases) {
        const auto array = arrow::MakeArray(data);
        SCOPED_TRACE(array->type()->ToString());
        const auto validate_status = array->ValidateFull();
        ASSERT_TRUE(validate_status.ok()) << validate_status.ToString();
        const auto schema = arrow::schema({arrow::field("value", array->type())});
        const auto record_batch = arrow::RecordBatch::Make(schema, 3, {array});
        const Columns columns {projected_column("value", doris_type)};
        TQueryGlobals query_globals;
        RuntimeState state(TQueryOptions(), query_globals);
        Block block;
        add_output_columns(&block, columns);
        size_t rows = 0;
        const auto status =
                convert_record_batch_for_test(&state, columns, record_batch, &block, &rows);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_EQ(3, rows);
        const auto& values = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        EXPECT_EQ((ColumnUInt8::Container {0, 1, 0}), values.get_null_map_data());
        // The DATE leaf under ARRAY, STRUCT and MAP, whose rows 0 and 2 are the visible dates.
        const auto& leaf = nested_leaf(values);
        ASSERT_EQ(3, leaf.size());
        EXPECT_EQ("1970-01-01", date_type->to_string(leaf, 0));
        EXPECT_EQ("1970-01-02", date_type->to_string(leaf, 2));
    }
}

TEST(LanceTableReaderTypeTest, RejectsListRangesOutsideChildValues) {
    const auto values = arrow::MakeArrayOfNull(arrow::int32(), 1).ValueOrDie();
    const auto check_range = [](const std::shared_ptr<arrow::Array>& array,
                                std::string_view expected_error) {
        std::shared_ptr<arrow::Array> normalized;
        const auto status = normalize_lance_arrow_array_for_test(
                arrow::field("items", array->type()), array, &normalized);
        EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
        EXPECT_NE(std::string::npos, status.to_string().find(expected_error)) << status;
        EXPECT_EQ(nullptr, normalized);
    };

    // Each list claims two elements but the child contains only one.
    check_range(std::make_shared<arrow::ListArray>(
                        arrow::list(values->type()), 1,
                        arrow::Buffer::FromVector(std::vector<int32_t> {0, 2}), values),
                "invalid sliced Lance offsets [0, 2) for child length 1");
    check_range(std::make_shared<arrow::LargeListArray>(
                        arrow::large_list(values->type()), 1,
                        arrow::Buffer::FromVector(std::vector<int64_t> {0, 2}), values),
                "invalid sliced Lance offsets [0, 2) for child length 1");
    check_range(std::make_shared<arrow::FixedSizeListArray>(
                        arrow::fixed_size_list(values->type(), 2), 1, values),
                "invalid sliced Lance fixed-size list range [0, 2) for child length 1");
}

// Verifies ordinary nested columns bypass Arrow reconstruction when no BFloat16 exists.
TEST(LanceTableReaderTypeTest, KeepsOrdinaryNestedArrayUnchangedDuringNormalization) {
    const auto nested_type = arrow::struct_({
            arrow::field("items",
                         arrow::list(arrow::field(
                                 "item", arrow::struct_({arrow::field("value", arrow::int64())})))),
            arrow::field("metadata", arrow::struct_({arrow::field("name", arrow::utf8()),
                                                     arrow::field("enabled", arrow::boolean())})),
    });
    const auto field = arrow::field("ordinary_nested", nested_type);
    auto array_result = arrow::MakeArrayOfNull(nested_type, 3);
    ASSERT_TRUE(array_result.ok()) << array_result.status().ToString();
    const auto array = std::move(array_result).ValueUnsafe();

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(field, array, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(array.get(), normalized.get());
}

// Verifies nested arrays with tight offsets of their own are compacted when a descendant starts at
// an offset, which the Doris SerDes reject under Arrow input validation. Lance's legacy decoder
// returns this layout for a batch that starts mid-byte in a Boolean bitmap: rows 3..5 of
// STRUCT<b: BOOLEAN> are a zero-offset struct over Booleans at offset 3.
DORIS_TEST_CONFIG(LanceTableReaderTypeTest, CompactsOffsetDescendantsOfTightNestedArrays) {
    config::enable_arrow_input_validation = true;
}

TEST(LanceTableReaderTypeTest, CompactsOffsetDescendantsOfTightNestedArrays) {
    arrow::BooleanBuilder builder;
    ASSERT_TRUE(
            builder.AppendValues(std::vector<bool> {true, false, true, false, true, false}).ok());
    std::shared_ptr<arrow::Array> booleans;
    ASSERT_TRUE(builder.Finish(&booleans).ok());
    // false, true, false at bit offset 3.
    const auto inputs = make_tight_nested_boolean_arrays(booleans->Slice(3));
    ASSERT_EQ(0, inputs[0]->offset());
    ASSERT_EQ(3, inputs[0]->data()->child_data[0]->offset);
    ASSERT_EQ(0, inputs[1]->offset());
    ASSERT_EQ(3, inputs[1]->data()->child_data[0]->offset);

    const auto bool_type = nullable_type(TYPE_BOOLEAN);
    const auto struct_type =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {bool_type}, Strings {"b"}));
    const auto list_type = make_nullable(std::make_shared<DataTypeArray>(bool_type));
    const Columns columns {
            projected_column("struct_value", struct_type),
            projected_column("list_value", list_type),
            projected_column("map_value", make_nullable(std::make_shared<DataTypeMap>(
                                                  nullable_type(TYPE_STRING), bool_type))),
            projected_column("nested_struct_value",
                             make_nullable(std::make_shared<DataTypeStruct>(DataTypes {struct_type},
                                                                            Strings {"s"}))),
            projected_column("struct_list_value", make_nullable(std::make_shared<DataTypeStruct>(
                                                          DataTypes {list_type}, Strings {"l"}))),
    };
    arrow::FieldVector fields;
    for (size_t i = 0; i < columns.size(); ++i) {
        fields.emplace_back(arrow::field(columns[i].name, inputs[i]->type()));
    }
    const auto record_batch = arrow::RecordBatch::Make(arrow::schema(fields), 3, inputs);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    const auto status = convert_record_batch_for_test(&state, columns, record_batch, &block, &rows);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(3, rows);

    const auto non_null = [](const IColumn& column) -> const IColumn& {
        return assert_cast<const ColumnNullable&>(column).get_nested_column();
    };
    const auto booleans_of = [&](const IColumn& column) -> const ColumnUInt8::Container& {
        return assert_cast<const ColumnUInt8&>(non_null(column)).get_data();
    };
    const ColumnUInt8::Container expected {0, 1, 0};
    const ColumnArray::Offsets64 expected_offsets {2, 2, 3};
    const auto& structs =
            assert_cast<const ColumnStruct&>(non_null(*block.get_by_position(0).column));
    EXPECT_EQ(expected, booleans_of(structs.get_column(0)));
    const auto& lists = assert_cast<const ColumnArray&>(non_null(*block.get_by_position(1).column));
    EXPECT_EQ(expected_offsets, lists.get_offsets());
    EXPECT_EQ(expected, booleans_of(lists.get_data()));
    const auto& maps = assert_cast<const ColumnMap&>(non_null(*block.get_by_position(2).column));
    EXPECT_EQ(expected_offsets, maps.get_offsets());
    EXPECT_EQ("k2", nullable_type(TYPE_STRING)->to_string(maps.get_keys(), 2));
    EXPECT_EQ(expected, booleans_of(maps.get_values()));
    const auto& nested_structs = assert_cast<const ColumnStruct&>(
            non_null(assert_cast<const ColumnStruct&>(non_null(*block.get_by_position(3).column))
                             .get_column(0)));
    EXPECT_EQ(expected, booleans_of(nested_structs.get_column(0)));
    const auto& struct_lists = assert_cast<const ColumnArray&>(
            non_null(assert_cast<const ColumnStruct&>(non_null(*block.get_by_position(4).column))
                             .get_column(0)));
    EXPECT_EQ(expected_offsets, struct_lists.get_offsets());
    EXPECT_EQ(expected, booleans_of(struct_lists.get_data()));
}

// Verifies nested arrays that start at offset 0 at every level keep the zero-copy path.
TEST(LanceTableReaderTypeTest, KeepsCompactNestedArraysUnchangedDuringNormalization) {
    arrow::BooleanBuilder builder;
    ASSERT_TRUE(builder.AppendValues(std::vector<bool> {false, true, false}).ok());
    std::shared_ptr<arrow::Array> booleans;
    ASSERT_TRUE(builder.Finish(&booleans).ok());
    for (const auto& input : make_tight_nested_boolean_arrays(booleans)) {
        SCOPED_TRACE(input->type()->ToString());
        std::shared_ptr<arrow::Array> normalized;
        const auto status = normalize_lance_arrow_array_for_test(
                arrow::field("value", input->type()), input, &normalized);
        ASSERT_TRUE(status.ok()) << status.to_string();
        EXPECT_EQ(input.get(), normalized.get());
    }
}

// Verifies a Decimal256 field whose precision fits Decimal128 is narrowed with unchanged values,
// because Doris types it DECIMAL32/64/128I and those SerDes read only Decimal128Array.
TEST(LanceTableReaderTypeTest, NarrowsDecimal256WithDecimal128PrecisionDuringNormalization) {
    const auto input = make_decimal256_array(
            18, 2, {"9999999999999999.99", "-9999999999999999.99", std::nullopt});
    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(
            arrow::field("amount", arrow::decimal256(18, 2)), input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(normalized->type()->Equals(arrow::decimal128(18, 2)))
            << normalized->type()->ToString();
    const auto decimals = std::dynamic_pointer_cast<arrow::Decimal128Array>(normalized);
    ASSERT_NE(nullptr, decimals);
    ASSERT_EQ(3, decimals->length());
    EXPECT_EQ("9999999999999999.99", decimals->FormatValue(0));
    EXPECT_EQ("-9999999999999999.99", decimals->FormatValue(1));
    EXPECT_TRUE(decimals->IsNull(2));
}

// Verifies a Decimal256 field above Decimal128 precision keeps its array for DECIMAL256.
TEST(LanceTableReaderTypeTest, KeepsWideDecimal256UnchangedDuringNormalization) {
    const auto input = make_decimal256_array(
            39, 4, {"99999999999999999999999999999999999.9999", std::nullopt});
    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(
            arrow::field("wide_amount", arrow::decimal256(39, 4)), input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(input.get(), normalized.get());
}

// Verifies narrowed Decimal256 values reach DECIMAL32, DECIMAL64, and DECIMAL128I unchanged.
TEST(LanceTableReaderTypeTest, ConvertsDecimal256WithDecimal128PrecisionToDorisDecimals) {
    struct DecimalCase {
        const char* name;
        PrimitiveType doris_type;
        int precision;
        int scale;
        std::array<const char*, 2> values;
    };
    const std::array<DecimalCase, 3> cases {{
            {"decimal_9_2", TYPE_DECIMAL32, 9, 2, {"9999999.99", "-9999999.99"}},
            {"decimal_18_2", TYPE_DECIMAL64, 18, 2, {"9999999999999999.99", "-0.01"}},
            {"decimal_38_10",
             TYPE_DECIMAL128I,
             38,
             10,
             {"9999999999999999999999999999.9999999999",
              "-9999999999999999999999999999.9999999999"}},
    }};
    arrow::FieldVector fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    Columns columns;
    for (const auto& decimal_case : cases) {
        fields.emplace_back(arrow::field(
                decimal_case.name, arrow::decimal256(decimal_case.precision, decimal_case.scale)));
        arrays.emplace_back(make_decimal256_array(
                decimal_case.precision, decimal_case.scale,
                {decimal_case.values[0], decimal_case.values[1], std::nullopt}));
        columns.emplace_back(projected_column(
                decimal_case.name, nullable_type(decimal_case.doris_type, decimal_case.precision,
                                                 decimal_case.scale)));
    }
    const auto record_batch = arrow::RecordBatch::Make(arrow::schema(fields), 3, arrays);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    const auto status = convert_record_batch_for_test(&state, columns, record_batch, &block, &rows);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(3, rows);
    for (size_t column = 0; column < cases.size(); ++column) {
        SCOPED_TRACE(cases[column].name);
        const auto& decimals =
                assert_cast<const ColumnNullable&>(*block.get_by_position(column).column);
        EXPECT_EQ((ColumnUInt8::Container {0, 0, 1}), decimals.get_null_map_data());
        EXPECT_EQ(std::string(cases[column].values[0]),
                  columns[column].type->to_string(decimals, 0));
        EXPECT_EQ(std::string(cases[column].values[1]),
                  columns[column].type->to_string(decimals, 1));
    }
}

// Verifies Decimal256 leaves are narrowed inside sliced List, Map, and Struct arrays. The parent
// type is rebuilt around the narrowed child before compaction keeps only the visible values.
TEST(LanceTableReaderTypeTest, NarrowsDecimal256LeavesInSlicedNestedArrays) {
    const auto decimal_type = arrow::decimal256(18, 2);
    const auto values = make_decimal256_array(18, 2, {"1.00", "2.50", "-3.75", "4.00"});
    arrow::Int32Builder offsets_builder;
    ASSERT_TRUE(offsets_builder.AppendValues({0, 1, 3, 4}).ok());
    std::shared_ptr<arrow::Int32Array> offsets;
    ASSERT_TRUE(offsets_builder.Finish(&offsets).ok());
    arrow::StringBuilder keys_builder;
    ASSERT_TRUE(keys_builder.AppendValues({"k0", "k1", "k2", "k3"}).ok());
    std::shared_ptr<arrow::StringArray> keys;
    ASSERT_TRUE(keys_builder.Finish(&keys).ok());
    arrow::Int32Builder ids_builder;
    ASSERT_TRUE(ids_builder.AppendValues({10, 11, 12, 13}).ok());
    std::shared_ptr<arrow::Int32Array> ids;
    ASSERT_TRUE(ids_builder.Finish(&ids).ok());

    // Offsets {0, 1, 3, 4}: list and map row 1 cover the child values 2.50 and -3.75. Struct row 2
    // holds -3.75 and id 12.
    const auto list_type = arrow::list(arrow::field("item", decimal_type));
    auto list_result = arrow::ListArray::FromArrays(list_type, *offsets, *values);
    ASSERT_TRUE(list_result.ok()) << list_result.status().ToString();
    const auto map_type = arrow::map(arrow::utf8(), decimal_type);
    auto map_result = arrow::MapArray::FromArrays(map_type, offsets, keys, values);
    ASSERT_TRUE(map_result.ok()) << map_result.status().ToString();
    auto struct_result = arrow::StructArray::Make(
            {values, ids},
            {arrow::field("amount", decimal_type), arrow::field("id", arrow::int32())});
    ASSERT_TRUE(struct_result.ok()) << struct_result.status().ToString();
    const auto list_input = std::move(list_result).ValueUnsafe()->Slice(1, 1);
    const auto map_input = std::move(map_result).ValueUnsafe()->Slice(1, 1);
    const auto struct_input = std::move(struct_result).ValueUnsafe()->Slice(2, 1);

    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(arrow::field("values", list_type),
                                                             list_input, &normalized);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto normalized_list = std::dynamic_pointer_cast<arrow::ListArray>(normalized);
    ASSERT_NE(nullptr, normalized_list);
    EXPECT_EQ(0, normalized_list->offset());
    EXPECT_TRUE(normalized_list->value_type()->Equals(arrow::decimal128(18, 2)))
            << normalized_list->value_type()->ToString();
    EXPECT_EQ(2, normalized_list->values()->length());

    const auto schema = arrow::schema({
            arrow::field("list_value", list_type),
            arrow::field("map_value", map_type),
            arrow::field("struct_value", struct_input->type()),
    });
    const auto record_batch =
            arrow::RecordBatch::Make(schema, 1, {list_input, map_input, struct_input});
    const auto decimal_doris_type = nullable_type(TYPE_DECIMAL64, 18, 2);
    const Columns columns {
            projected_column("list_value",
                             make_nullable(std::make_shared<DataTypeArray>(decimal_doris_type))),
            projected_column("map_value", make_nullable(std::make_shared<DataTypeMap>(
                                                  nullable_type(TYPE_STRING), decimal_doris_type))),
            projected_column("struct_value",
                             make_nullable(std::make_shared<DataTypeStruct>(
                                     DataTypes {decimal_doris_type, nullable_type(TYPE_INT)},
                                     Strings {"amount", "id"}))),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    Block block;
    add_output_columns(&block, columns);
    size_t rows = 0;
    const auto convert_status =
            convert_record_batch_for_test(&state, columns, record_batch, &block, &rows);
    ASSERT_TRUE(convert_status.ok()) << convert_status.to_string();
    ASSERT_EQ(1, rows);

    const auto& list_column = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    EXPECT_EQ((ColumnArray::Offsets64 {2}), list_column.get_offsets());
    EXPECT_EQ("2.50", decimal_doris_type->to_string(list_column.get_data(), 0));
    EXPECT_EQ("-3.75", decimal_doris_type->to_string(list_column.get_data(), 1));

    const auto& map_column = assert_cast<const ColumnMap&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                    .get_nested_column());
    EXPECT_EQ((ColumnArray::Offsets64 {2}), map_column.get_offsets());
    EXPECT_EQ("k1", nullable_type(TYPE_STRING)->to_string(map_column.get_keys(), 0));
    EXPECT_EQ("k2", nullable_type(TYPE_STRING)->to_string(map_column.get_keys(), 1));
    EXPECT_EQ("2.50", decimal_doris_type->to_string(map_column.get_values(), 0));
    EXPECT_EQ("-3.75", decimal_doris_type->to_string(map_column.get_values(), 1));

    const auto& struct_column = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(2).column)
                    .get_nested_column());
    EXPECT_EQ("-3.75", decimal_doris_type->to_string(struct_column.get_column(0), 0));
    EXPECT_EQ("12", nullable_type(TYPE_INT)->to_string(struct_column.get_column(1), 0));
}

// Verifies a value outside the declared precision fails with the field name instead of being
// truncated: unscaled 10^18 does not fit decimal(18, 2), nor 10^38 decimal(38, 0). The nested
// case masks the NULL row 1 of a FIXED_SIZE_LIST, yet 10^18 in the visible row 2 must still fail;
// a mask that also hid visible slots would let it through.
TEST(LanceTableReaderTypeTest, RejectsDecimal256ValuesOutsideDeclaredPrecision) {
    const std::array<std::tuple<const char*, int32_t, int32_t, const char*>, 2> cases {{
            {"amount", 18, 2, "10000000000000000.00"},
            {"wide_amount", 38, 0, "100000000000000000000000000000000000000"},
    }};
    for (const auto& [name, precision, scale, value] : cases) {
        SCOPED_TRACE(name);
        std::shared_ptr<arrow::Array> normalized;
        const auto status = normalize_lance_arrow_array_for_test(
                arrow::field(name, arrow::decimal256(precision, scale)),
                make_decimal256_array(precision, scale, {value}), &normalized);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(std::string::npos, status.to_string().find(std::string("field '") + name + "'"))
                << status.to_string();
        EXPECT_NE(std::string::npos, status.to_string().find("does not fit in precision"))
                << status.to_string();
    }

    // Rows [0.01], NULL over 0.02, [10000000000000000.00].
    const auto list = arrow::MakeArray(arrow::ArrayData::Make(
            arrow::fixed_size_list(arrow::field("item", arrow::decimal256(18, 2)), 1), 3,
            {arrow::Buffer::FromVector(std::vector<uint8_t> {0x05})},
            {make_decimal256_array(18, 2, {"0.01", "0.02", "10000000000000000.00"})->data()}, 1));
    std::shared_ptr<arrow::Array> normalized;
    const auto status = normalize_lance_arrow_array_for_test(arrow::field("amounts", list->type()),
                                                             list, &normalized);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("field 'item'")) << status.to_string();
    EXPECT_NE(std::string::npos, status.to_string().find("does not fit in precision"))
            << status.to_string();
}

// Verifies Decimal256 values that no visible row shows, under NULL fixed-size-list, list, struct
// and map rows or under a list row that a slice leaves out, are not checked against the precision
// when the leaf is narrowed to Decimal128. Arrow leaves the child values of a NULL row
// unspecified, so unscaled 10^18 there must neither fail the batch nor reach the result, also
// when the NULL list row holds a STRUCT child. Without the mask in the normalizer, every case
// fails with "does not fit in precision 18".
TEST(LanceTableReaderTypeTest, NarrowsDecimal256PayloadsHiddenByNullParents) {
    const auto decimal_type = arrow::decimal256(18, 2);
    // 0.01, 10000000000000000.00 (unscaled 10^18, outside precision 18), 0.02.
    const auto decimals = make_decimal256_array(18, 2, {"0.01", "10000000000000000.00", "0.02"});
    arrow::StringBuilder keys_builder;
    ASSERT_TRUE(keys_builder.AppendValues({"a", "b", "c"}).ok());
    std::shared_ptr<arrow::Array> keys;
    ASSERT_TRUE(keys_builder.Finish(&keys).ok());
    auto entries = arrow::StructArray::Make(
            {keys, decimals},
            {arrow::field("key", arrow::utf8(), false), arrow::field("value", decimal_type)});
    ASSERT_TRUE(entries.ok()) << entries.status().ToString();
    auto struct_rows = arrow::StructArray::Make({decimals}, {arrow::field("d", decimal_type)});
    ASSERT_TRUE(struct_rows.ok()) << struct_rows.status().ToString();
    // Validity 0b101: rows 0 and 2 are valid, row 1 is NULL and owns the child at index 1.
    const auto parent_validity = arrow::Buffer::FromVector(std::vector<uint8_t> {0x05});
    const auto offsets = arrow::Buffer::FromVector(std::vector<int32_t> {0, 1, 2, 3});
    // The rows [10000000000000000.00], [0.01], [0.02], sliced to the last two below.
    const auto sliced_decimals =
            make_decimal256_array(18, 2, {"10000000000000000.00", "0.01", "0.02"});

    const auto decimal_doris_type = nullable_type(TYPE_DECIMAL64, 18, 2);
    const auto array_type = make_nullable(std::make_shared<DataTypeArray>(decimal_doris_type));
    const auto struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {decimal_doris_type}, Strings {"d"}));
    struct HiddenDecimalCase {
        const char* name;
        std::shared_ptr<arrow::Array> array;
        DataTypePtr doris_type;
        std::vector<uint8_t> null_map;
        // The decimal leaf of the column; the slot of a NULL row is read as NULL.
        std::vector<std::optional<std::string>> leaf;
    };
    const std::vector<std::optional<std::string>> leaf_under_null_row {"0.01", std::nullopt,
                                                                       "0.02"};
    const std::vector<HiddenDecimalCase> cases {
            {"fixed_size_list",
             arrow::MakeArray(arrow::ArrayData::Make(
                     arrow::fixed_size_list(arrow::field("item", decimal_type), 1), 3,
                     {parent_validity}, {decimals->data()}, 1)),
             array_type,
             {0, 1, 0},
             leaf_under_null_row},
            {"list",
             arrow::MakeArray(
                     arrow::ArrayData::Make(arrow::list(arrow::field("item", decimal_type)), 3,
                                            {parent_validity, offsets}, {decimals->data()}, 1)),
             array_type,
             {0, 1, 0},
             leaf_under_null_row},
            {"struct",
             arrow::MakeArray(
                     arrow::ArrayData::Make(arrow::struct_({arrow::field("d", decimal_type)}), 3,
                                            {parent_validity}, {decimals->data()}, 1)),
             struct_type,
             {0, 1, 0},
             leaf_under_null_row},
            {"map",
             arrow::MakeArray(arrow::ArrayData::Make(arrow::map(arrow::utf8(), decimal_type), 3,
                                                     {parent_validity, offsets},
                                                     {(*entries)->data()}, 1)),
             make_nullable(
                     std::make_shared<DataTypeMap>(nullable_type(TYPE_STRING), decimal_doris_type)),
             {0, 1, 0},
             leaf_under_null_row},
            {"list of structs",
             arrow::MakeArray(arrow::ArrayData::Make(
                     arrow::list(arrow::field("item", (*struct_rows)->type())), 3,
                     {parent_validity, offsets}, {(*struct_rows)->data()}, 1)),
             make_nullable(std::make_shared<DataTypeArray>(struct_type)),
             {0, 1, 0},
             leaf_under_null_row},
            {"sliced list",
             arrow::MakeArray(
                     arrow::ArrayData::Make(arrow::list(arrow::field("item", decimal_type)), 3,
                                            {nullptr, offsets}, {sliced_decimals->data()}, 0))
                     ->Slice(1, 2),
             array_type,
             {0, 0},
             {"0.01", "0.02"}},
    };
    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        const auto& array = test_case.array;
        // Full validation checks every Decimal256 value against the precision, the hidden 10^18
        // included, so only the structure is validated here.
        const auto validate_status = array->Validate();
        ASSERT_TRUE(validate_status.ok()) << validate_status.ToString();
        std::shared_ptr<arrow::Array> normalized;
        const auto normalize_status = normalize_lance_arrow_array_for_test(
                arrow::field("value", array->type()), array, &normalized);
        ASSERT_TRUE(normalize_status.ok()) << normalize_status.to_string();
        EXPECT_TRUE(nested_leaf_type(normalized->type())->Equals(arrow::decimal128(18, 2)))
                << normalized->type()->ToString();

        const auto schema = arrow::schema({arrow::field("value", array->type())});
        const auto record_batch = arrow::RecordBatch::Make(schema, array->length(), {array});
        const Columns columns {projected_column("value", test_case.doris_type)};
        TQueryGlobals query_globals;
        RuntimeState state(TQueryOptions(), query_globals);
        Block block;
        add_output_columns(&block, columns);
        size_t rows = 0;
        const auto status =
                convert_record_batch_for_test(&state, columns, record_batch, &block, &rows);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_EQ(static_cast<size_t>(array->length()), rows);
        const auto& values = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& null_map = values.get_null_map_data();
        EXPECT_EQ(test_case.null_map, std::vector<uint8_t>(null_map.begin(), null_map.end()));
        const auto& leaf = nested_leaf(values);
        ASSERT_EQ(test_case.leaf.size(), leaf.size());
        for (size_t index = 0; index < leaf.size(); ++index) {
            const auto& expected = test_case.leaf[index];
            EXPECT_EQ(!expected.has_value(), leaf.is_null_at(index)) << index;
            if (expected.has_value()) {
                EXPECT_EQ(*expected, decimal_doris_type->to_string(leaf, index)) << index;
            }
        }
    }
}

// Verifies a nested array that needs a compacted copy reads its visible rows although slots that
// no visible row reaches hold values that full validation rejects: strings that are not UTF-8
// under a NULL fixed-size-list row, decimal256(40, 2) values outside the precision under a NULL
// list row, and strings beside a narrowed Decimal256 field under a NULL list row. The row that
// the slice leaves out holds such a value too. Without the mask in compact_array(), every
// case fails with "validate sliced Lance array failed"; a mask that stopped at the direct
// children would leave the string field of the structs unmasked and fail the last case.
TEST(LanceTableReaderTypeTest, CompactsArraysWithInvalidPayloadsHiddenByNullParents) {
    const auto strings = make_string_array({"\xfe", "a", "\xff", "c"});
    const auto wide_decimals = make_decimal256_array(
            40, 2, {WIDE_DECIMAL_OUT_OF_PRECISION, "0.01", WIDE_DECIMAL_OUT_OF_PRECISION, "0.02"});
    // The normalizer masks these hidden 10^18 values itself before narrowing to Decimal128.
    const auto narrowed_decimals = make_decimal256_array(
            18, 2, {"10000000000000000.00", "0.01", "10000000000000000.00", "0.02"});
    auto structs = arrow::StructArray::Make(
            {strings, narrowed_decimals},
            {arrow::field("s", arrow::utf8()), arrow::field("d", arrow::decimal256(18, 2))});
    ASSERT_TRUE(structs.ok()) << structs.status().ToString();

    const auto string_type = nullable_type(TYPE_STRING);
    const auto wide_decimal_type = nullable_type(TYPE_DECIMAL256, 40, 2);
    struct HiddenPayloadCase {
        const char* name;
        std::shared_ptr<arrow::Array> array;
        DataTypePtr doris_type;
        DataTypePtr leaf_type;
        // The leaf of the column. A NULL list row keeps no slots in the copy, while the slot of
        // a NULL fixed-size-list row is read as NULL.
        std::vector<std::optional<std::string>> leaf;
    };
    const std::vector<HiddenPayloadCase> cases {
            {"fixed_size_list of strings",
             sliced_rows_over(arrow::fixed_size_list(arrow::field("item", arrow::utf8()), 1),
                              strings),
             make_nullable(std::make_shared<DataTypeArray>(string_type)),
             string_type,
             {"a", std::nullopt, "c"}},
            {"list of wide decimals",
             sliced_rows_over(arrow::list(arrow::field("item", arrow::decimal256(40, 2))),
                              wide_decimals),
             make_nullable(std::make_shared<DataTypeArray>(wide_decimal_type)),
             wide_decimal_type,
             {"0.01", "0.02"}},
            {"list of structs",
             sliced_rows_over(arrow::list(arrow::field("item", (*structs)->type())), *structs),
             make_nullable(
                     std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeStruct>(
                             DataTypes {string_type, nullable_type(TYPE_DECIMAL64, 18, 2)},
                             Strings {"s", "d"})))),
             string_type,
             {"a", "c"}},
    };
    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        const auto& array = test_case.array;
        // Full validation of the input fails on the hidden values by design.
        const auto validate_status = array->Validate();
        ASSERT_TRUE(validate_status.ok()) << validate_status.ToString();
        const auto schema = arrow::schema({arrow::field("value", array->type())});
        const auto record_batch = arrow::RecordBatch::Make(schema, array->length(), {array});
        const Columns columns {projected_column("value", test_case.doris_type)};
        TQueryGlobals query_globals;
        RuntimeState state(TQueryOptions(), query_globals);
        Block block;
        add_output_columns(&block, columns);
        size_t rows = 0;
        const auto status =
                convert_record_batch_for_test(&state, columns, record_batch, &block, &rows);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_EQ(3, rows);
        const auto& values = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        EXPECT_EQ((ColumnUInt8::Container {0, 1, 0}), values.get_null_map_data());
        const auto& leaf = nested_leaf(values);
        ASSERT_EQ(test_case.leaf.size(), leaf.size());
        for (size_t index = 0; index < leaf.size(); ++index) {
            const auto& expected = test_case.leaf[index];
            EXPECT_EQ(!expected.has_value(), leaf.is_null_at(index)) << index;
            if (expected.has_value()) {
                EXPECT_EQ(*expected, test_case.leaf_type->to_string(leaf, index)) << index;
            }
        }
    }
}

// Verifies the mask before a compacted copy hides only what no visible row reaches: the same
// shapes with the invalid string or the out-of-precision decimal in visible row 1 still fail
// full validation. A mask that also hid visible slots would let these values through.
TEST(LanceTableReaderTypeTest, RejectsVisibleInvalidPayloadsInCompactedArrays) {
    const auto strings = make_string_array({"z", "\xff", "b", "c"});
    auto structs = arrow::StructArray::Make(
            {strings, make_decimal256_array(18, 2, {"0.00", "0.01", "0.00", "0.02"})},
            {arrow::field("s", arrow::utf8()), arrow::field("d", arrow::decimal256(18, 2))});
    ASSERT_TRUE(structs.ok()) << structs.status().ToString();
    const std::vector<std::pair<std::shared_ptr<arrow::Array>, const char*>> cases {
            {sliced_rows_over(arrow::fixed_size_list(arrow::field("item", arrow::utf8()), 1),
                              strings),
             "Invalid UTF8 sequence"},
            {sliced_rows_over(
                     arrow::list(arrow::field("item", arrow::decimal256(40, 2))),
                     make_decimal256_array(
                             40, 2, {"0.00", WIDE_DECIMAL_OUT_OF_PRECISION, "0.00", "0.02"})),
             "does not fit in precision"},
            {sliced_rows_over(arrow::list(arrow::field("item", (*structs)->type())), *structs),
             "Invalid UTF8 sequence"},
    };
    for (const auto& [array, message] : cases) {
        SCOPED_TRACE(array->type()->ToString());
        std::shared_ptr<arrow::Array> normalized;
        const auto status = normalize_lance_arrow_array_for_test(
                arrow::field("value", array->type()), array, &normalized);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(std::string::npos, status.to_string().find("validate sliced Lance array failed"))
                << status.to_string();
        EXPECT_NE(std::string::npos, status.to_string().find(message)) << status.to_string();
    }
}

// Verifies Lance keeps the 256-bit carrier of decimal256(18, 2) on disk, and the reader returns
// it as the DECIMAL64 column that the precision selects.
TEST(LanceTableReaderTypeTest, ReadsDecimal256WithDecimal128PrecisionFromLanceDataset) {
    const auto unique_suffix = std::chrono::steady_clock::now().time_since_epoch().count();
    const doris::test::ScopedTempDirectory scoped_dataset_uri("lance_reader_test");
    const auto dataset_uri = scoped_dataset_uri.path() / ("doris_lance_narrow_decimal256_" +
                                                          std::to_string(unique_suffix) + ".lance");
    Defer cleanup {[&] {
        std::error_code error;
        std::filesystem::remove_all(dataset_uri, error);
    }};

    arrow::Int64Builder row_id_builder;
    ASSERT_TRUE(row_id_builder.AppendValues({1, 2, 3}).ok());
    std::shared_ptr<arrow::Array> row_ids;
    ASSERT_TRUE(row_id_builder.Finish(&row_ids).ok());
    const auto amounts =
            make_decimal256_array(18, 2, {"9999999999999999.99", "-0.01", std::nullopt});
    const auto schema = arrow::schema({arrow::field("row_id", arrow::int64()),
                                       arrow::field("amount", arrow::decimal256(18, 2))});
    ASSERT_TRUE(write_lance_record_batch(dataset_uri,
                                         arrow::RecordBatch::Make(schema, 3, {row_ids, amounts}))
                        .ok());

    std::unique_ptr<LanceDataset, decltype(&lance_dataset_close)> dataset(
            lance_dataset_open(dataset_uri.c_str(), nullptr, 0), lance_dataset_close);
    ASSERT_NE(nullptr, dataset);
    std::shared_ptr<arrow::Schema> stored_schema;
    ASSERT_TRUE(import_lance_dataset_schema(dataset.get(), &stored_schema).ok());
    const auto stored_amount = stored_schema->GetFieldByName("amount");
    ASSERT_NE(nullptr, stored_amount);
    EXPECT_EQ(arrow::Type::DECIMAL256, stored_amount->type()->id());

    TFileScanRangeParams scan_params;
    std::vector<std::string> column_names;
    std::vector<DataTypePtr> column_types;
    LanceTableReader schema_reader;
    ASSERT_TRUE(schema_reader
                        .fetch_schema(make_latest_lance_range(dataset_uri), scan_params,
                                      &column_names, &column_types)
                        .ok());
    ASSERT_EQ((std::vector<std::string> {"row_id", "amount"}), column_names);
    ASSERT_EQ(2, column_types.size());
    EXPECT_EQ(TYPE_DECIMAL64, remove_nullable(column_types[1])->get_primitive_type());

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("amount", column_types[1]),
    };
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_narrow_decimal256");
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());

    Block block;
    add_output_columns(&block, columns);
    const std::map<int64_t, std::optional<std::string>> expected {
            {1, "9999999999999999.99"}, {2, "-0.01"}, {3, std::nullopt}};
    std::set<int64_t> seen_row_ids;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& block_row_ids =
                assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        const auto& block_amounts =
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto row_id = block_row_ids.get_data()[row];
            ASSERT_TRUE(expected.contains(row_id)) << row_id;
            EXPECT_TRUE(seen_row_ids.emplace(row_id).second) << row_id;
            const auto& expected_amount = expected.at(row_id);
            EXPECT_EQ(!expected_amount.has_value(), block_amounts.is_null_at(row)) << row_id;
            if (expected_amount.has_value()) {
                EXPECT_EQ(*expected_amount, columns[1].type->to_string(block_amounts, row));
            }
        }
    }
    EXPECT_EQ(3U, seen_row_ids.size());
    EXPECT_TRUE(reader.close().ok());
}

// Verifies the additional types through the full scan path.
TEST(LanceTableReaderTypeTest, ReadsAdditionalTypesFromCompatibilityFixture) {
    const std::filesystem::path dataset_uri =
            "./docker/thirdparties/docker-compose/iceberg/scripts/preinstalled_data/lance/"
            "all_types.lance";
    const auto bfloat16_array_type =
            make_nullable(std::make_shared<DataTypeArray>(nullable_type(TYPE_FLOAT)));
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("null_col", nullable_type(TYPE_NULL)),
            projected_column("duration_s_col", TYPE_BIGINT, true),
            projected_column("duration_ms_col", TYPE_BIGINT, true),
            projected_column("duration_us_col", TYPE_BIGINT, true),
            projected_column("duration_ns_col", TYPE_BIGINT, true),
            projected_column("json_col", TYPE_JSONB, true),
            projected_column("bfloat16_vector_col", bfloat16_array_type),
    };
    TQueryOptions query_options;
    query_options.__set_batch_size(4);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_additional_types_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());

    Block block;
    add_output_columns(&block, columns);
    bool found = false;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto& null_values =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
            EXPECT_EQ(1, null_values.get_null_map_data()[row]);
            if (row_ids.get_data()[row] != 1) {
                continue;
            }
            found = true;
            const std::array<int64_t, 4> expected_durations {1, 1000, 1000000, 1000000000};
            for (size_t duration_idx = 0; duration_idx < expected_durations.size();
                 ++duration_idx) {
                const auto& duration = assert_cast<const ColumnNullable&>(
                        *block.get_by_position(duration_idx + 2).column);
                const auto& values = assert_cast<const ColumnInt64&>(duration.get_nested_column());
                EXPECT_EQ(0, duration.get_null_map_data()[row]);
                EXPECT_EQ(expected_durations[duration_idx], values.get_data()[row]);
            }

            const auto& json_values =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(6).column);
            EXPECT_EQ(R"({"engine":"doris","format":"lance"})",
                      columns[6].type->to_string(json_values, row));

            const auto& vectors =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(7).column);
            const auto& vector_values =
                    assert_cast<const ColumnArray&>(vectors.get_nested_column());
            const auto [begin, end] = array_range(vector_values, row);
            ASSERT_EQ(4, end - begin);
            const auto& nullable_values =
                    assert_cast<const ColumnNullable&>(vector_values.get_data());
            const auto& floats =
                    assert_cast<const ColumnFloat32&>(nullable_values.get_nested_column());
            for (size_t index = 0; index < 4; ++index) {
                EXPECT_FLOAT_EQ(static_cast<float>(index + 1), floats.get_data()[begin + index]);
            }
        }
    }
    EXPECT_TRUE(found);
    EXPECT_TRUE(reader.close().ok());
}

// Verifies zero-field structs, top-level or nested, map to the unsupported-column sentinel.
TEST(LanceTableReaderSchemaTest, MapsZeroFieldStructsAsUnsupported) {
    const auto empty_struct = arrow::struct_(arrow::FieldVector {});
    const auto arrow_schema = arrow::schema({
            arrow::field("id", arrow::int64()),
            arrow::field("empty", empty_struct),
            arrow::field("struct_child", arrow::struct_({arrow::field("a", arrow::int32()),
                                                         arrow::field("e", empty_struct)})),
            arrow::field("list_item", arrow::list(arrow::field("item", empty_struct))),
            arrow::field("map_value", arrow::map(arrow::utf8(), empty_struct)),
            arrow::field("non_empty", arrow::struct_({arrow::field("a", arrow::int32())})),
    });

    std::vector<std::string> column_names;
    std::vector<DataTypePtr> column_types;
    ASSERT_TRUE(convert_arrow_schema_to_doris(arrow_schema, &column_names, &column_types).ok());

    ASSERT_EQ((std::vector<std::string> {"id", "empty", "struct_child", "list_item", "map_value",
                                         "non_empty"}),
              column_names);
    ASSERT_EQ(6, column_types.size());
    for (const auto& column_type : column_types) {
        ASSERT_NE(nullptr, column_type);
    }
    EXPECT_EQ(TYPE_BIGINT, column_types[0]->get_primitive_type());
    for (size_t index = 1; index < 5; ++index) {
        EXPECT_EQ(INVALID_TYPE, column_types[index]->get_primitive_type()) << column_names[index];
    }
    EXPECT_EQ(TYPE_STRUCT, column_types[5]->get_primitive_type());
}

// Verifies a written zero-field struct is fetched as unsupported and does not block its siblings.
TEST(LanceTableReaderSchemaTest, FetchesZeroFieldStructAsUnsupportedAndScansSiblings) {
    const auto unique_suffix = std::chrono::steady_clock::now().time_since_epoch().count();
    const doris::test::ScopedTempDirectory scoped_dataset_uri("lance_reader_test");
    const auto dataset_uri = scoped_dataset_uri.path() / ("doris_lance_zero_field_struct_" +
                                                          std::to_string(unique_suffix) + ".lance");
    Defer cleanup {[&] {
        std::error_code error;
        std::filesystem::remove_all(dataset_uri, error);
    }};

    const auto empty_struct = arrow::struct_(arrow::FieldVector {});
    const auto arrow_schema = arrow::schema(
            {arrow::field("id", arrow::int64()), arrow::field("empty", empty_struct)});
    arrow::Int64Builder id_builder;
    ASSERT_TRUE(id_builder.AppendValues({1, 2}).ok());
    std::shared_ptr<arrow::Array> ids;
    ASSERT_TRUE(id_builder.Finish(&ids).ok());
    const auto empty = std::make_shared<arrow::StructArray>(empty_struct, 2, arrow::ArrayVector {});
    const auto batch = arrow::RecordBatch::Make(arrow_schema, 2, {ids, empty});
    auto batch_reader = arrow::RecordBatchReader::Make({batch}, arrow_schema);
    ASSERT_TRUE(batch_reader.ok()) << batch_reader.status().ToString();

    ArrowArrayStream stream {};
    const auto export_status =
            arrow::ExportRecordBatchReader(std::move(batch_reader).ValueUnsafe(), &stream);
    ASSERT_TRUE(export_status.ok()) << export_status.ToString();
    static_cast<void>(
            ::lance::Dataset::write(dataset_uri.string(), &stream, ::lance::WriteMode::Create));

    TFileScanRangeParams scan_params;
    std::vector<std::string> column_names;
    std::vector<DataTypePtr> column_types;
    LanceTableReader schema_reader;
    const auto status = schema_reader.fetch_schema(make_latest_lance_range(dataset_uri),
                                                   scan_params, &column_names, &column_types);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ((std::vector<std::string> {"id", "empty"}), column_names);
    ASSERT_EQ(2, column_types.size());
    ASSERT_NE(nullptr, column_types[0]);
    ASSERT_NE(nullptr, column_types[1]);
    EXPECT_EQ(TYPE_BIGINT, column_types[0]->get_primitive_type());
    EXPECT_EQ(INVALID_TYPE, column_types[1]->get_primitive_type());

    const Columns columns {projected_column("id", TYPE_BIGINT, true)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_zero_field_struct_sibling");
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());

    std::vector<int64_t> values;
    bool eos = false;
    while (!eos) {
        Block block;
        add_output_columns(&block, columns);
        const auto read_status = reader.get_block(&block, &eos);
        ASSERT_TRUE(read_status.ok()) << read_status.to_string();
        if (block.rows() == 0) {
            continue;
        }
        const auto& nullable_ids =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& id_values = assert_cast<const ColumnInt64&>(nullable_ids.get_nested_column());
        for (size_t row = 0; row < block.rows(); ++row) {
            ASSERT_FALSE(nullable_ids.is_null_at(row));
            values.push_back(id_values.get_data()[row]);
        }
    }
    std::sort(values.begin(), values.end());
    EXPECT_EQ((std::vector<int64_t> {1, 2}), values);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderSchemaTest, FetchesNegativeScaleDecimalAsUnsupported) {
    const auto unique_suffix = std::chrono::steady_clock::now().time_since_epoch().count();
    const doris::test::ScopedTempDirectory scoped_dataset_uri("lance_reader_test");
    const auto dataset_uri = scoped_dataset_uri.path() / ("doris_lance_negative_decimal_scale_" +
                                                          std::to_string(unique_suffix) + ".lance");
    Defer cleanup {[&] {
        std::error_code error;
        std::filesystem::remove_all(dataset_uri, error);
    }};

    const auto decimal_type = arrow::decimal128(10, -2);
    const auto arrow_schema = arrow::schema({arrow::field("negative_scale_decimal", decimal_type)});
    auto array = arrow::MakeArrayOfNull(decimal_type, 1);
    ASSERT_TRUE(array.ok()) << array.status().ToString();
    const auto batch = arrow::RecordBatch::Make(arrow_schema, 1, {std::move(array).ValueUnsafe()});
    auto batch_reader = arrow::RecordBatchReader::Make({batch}, arrow_schema);
    ASSERT_TRUE(batch_reader.ok()) << batch_reader.status().ToString();

    ArrowArrayStream stream {};
    const auto export_status =
            arrow::ExportRecordBatchReader(std::move(batch_reader).ValueUnsafe(), &stream);
    ASSERT_TRUE(export_status.ok()) << export_status.ToString();
    static_cast<void>(
            ::lance::Dataset::write(dataset_uri.string(), &stream, ::lance::WriteMode::Create));

    TFileScanRangeParams scan_params;
    std::vector<std::string> column_names;
    std::vector<DataTypePtr> column_types;
    LanceTableReader reader;
    const auto status = reader.fetch_schema(make_latest_lance_range(dataset_uri), scan_params,
                                            &column_names, &column_types);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ((std::vector<std::string> {"negative_scale_decimal"}), column_names);
    ASSERT_EQ(1, column_types.size());
    ASSERT_NE(nullptr, column_types[0]);
    EXPECT_EQ(INVALID_TYPE, column_types[0]->get_primitive_type());
}

TEST(LanceTableReaderScanTest, StopDiscardsPartiallyFilledBlock) {
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("lance_stop");
    TFileScanRangeParams params;
    auto io_ctx = std::make_shared<io::IOContext>();
    LanceTableReader reader;
    ASSERT_TRUE(reader.init({.projected_columns = columns,
                             .conjuncts = {},
                             .format = FileFormat::LANCE,
                             .scan_params = &params,
                             .io_ctx = io_ctx,
                             .runtime_state = &state,
                             .scanner_profile = &profile})
                        .ok());
    // This snapshot has four rows, so the reader will ask for another batch.
    reader.set_batch_size(8);
    const auto range =
            make_latest_lance_range("./be/test/format_v2/table/lance/data/all_types.lance");
    ASSERT_TRUE(prepare_range(&reader, range).ok());
    Block block;
    add_output_columns(&block, columns);
    bool eos = false;
    {
        auto* sync = SyncPoint::get_instance();
        SyncPoint::CallbackGuard guard;
        sync->set_call_back(
                "LanceTableReader::after_batch",
                [&](auto&&) {
                    if (block.rows() > 0) {
                        io_ctx->should_stop = true;
                    }
                },
                &guard);
        sync->enable_processing();
        Defer disable([&] { sync->disable_processing(); });
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        EXPECT_TRUE(io_ctx->should_stop);
        EXPECT_TRUE(eos);
        EXPECT_EQ(0, block.rows());
    }

    io_ctx->should_stop = false;
    ASSERT_TRUE(prepare_range(&reader, range).ok());
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(4, block.rows());
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(0, block.rows());
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderScanTest, KeepsOriginalSnapshotAfterAbortedAndMismatchedSplits) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("lance_reuse_snapshot");
    TFileScanRangeParams params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
    reader.set_batch_size(8);

    // Old FEs send the snapshot on each range. Aborting the scanner keeps the dataset open.
    const auto original = make_lance_range(dataset_uri, fixture.version, fixture.fragment_ids);
    ASSERT_TRUE(prepare_range(&reader, original).ok());
    ASSERT_TRUE(reader.abort_split().ok());
    const auto different = make_lance_range(dataset_uri, fixture.version + 1, fixture.fragment_ids);
    const auto status = prepare_range(&reader, different);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("cannot mix dataset"), std::string::npos);
    EXPECT_FALSE(params.__isset.lance_scan_params);

    ASSERT_TRUE(prepare_range(&reader, original).ok());
    Block block;
    add_output_columns(&block, columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(4, block.rows());
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderScanTest, ReadsLatestSnapshotWithoutFragmentIds) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryOptions query_options;
    query_options.__set_batch_size(2);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_latest_all_fragments_fixture");
    TFileScanRangeParams scan_params;

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());

    Block block;
    add_output_columns(&block, columns);
    std::array<bool, 5> seen_rows {};
    size_t total_rows = 0;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto row_id = row_ids.get_data()[row];
            ASSERT_GE(row_id, 1);
            ASSERT_LE(row_id, 4);
            EXPECT_FALSE(seen_rows[row_id]);
            seen_rows[row_id] = true;
        }
        total_rows += block.rows();
    }
    EXPECT_EQ(4U, total_rows);
    EXPECT_TRUE(seen_rows[1]);
    EXPECT_TRUE(seen_rows[2]);
    EXPECT_TRUE(seen_rows[3]);
    EXPECT_TRUE(seen_rows[4]);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderScanTest, RejectsStorageOptionWithEmbeddedNul) {
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_storage_option_embedded_nul");

    // lance-c reads these as C strings, so a NUL truncates the option here while the FE goes on
    // using the whole thing, leaving the two halves opening the dataset with different
    // configuration. Dropping it instead of failing would only move that divergence.
    TFileScanRangeParams scan_params;
    TLanceScanParams lance_scan_params;
    lance_scan_params.__set_lance_storage_options(
            {{std::string("aws_region\0ignored", 18), "us-east-1"}});
    scan_params.__set_lance_scan_params(std::move(lance_scan_params));

    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());

    const auto status = prepare_range(&reader, make_latest_lance_range(dataset_uri));

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("contains a NUL"), std::string::npos);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderTypeTest, ReadsNumericTypesFromAllTypesFixture) {
    // The committed fixture contains four rows covering values, nulls, and boundary cases.
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    ASSERT_FALSE(fixture.fragment_ids.empty());

    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("bool_value", TYPE_BOOLEAN, true),
            projected_column("tinyint_value", TYPE_TINYINT, true),
            projected_column("smallint_value", TYPE_SMALLINT, true),
            projected_column("int_value", TYPE_INT, true),
            projected_column("bigint_value", TYPE_BIGINT, true),
            projected_column("float_value", TYPE_FLOAT, true),
            projected_column("double_value", TYPE_DOUBLE, true),
    };
    TQueryOptions query_options;
    query_options.__set_batch_size(3);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_numeric_types_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());

    Block block;
    add_output_columns(&block, columns);
    std::array<bool, 5> seen_rows {};
    const auto read_split = [&](std::vector<int64_t> fragment_ids) {
        ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, std::move(fragment_ids)).ok());
        bool eos = false;
        while (!eos) {
            ASSERT_TRUE(reader.get_block(&block, &eos).ok());
            if (eos) {
                continue;
            }
            const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
            const auto& bools =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
            const auto& tinyints =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& smallints =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
            const auto& ints = assert_cast<const ColumnNullable&>(*block.get_by_position(4).column);
            const auto& bigints =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(5).column);
            const auto& floats =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(6).column);
            const auto& doubles =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(7).column);
            const auto& bool_values = assert_cast<const ColumnUInt8&>(bools.get_nested_column());
            const auto& tinyint_values =
                    assert_cast<const ColumnInt8&>(tinyints.get_nested_column());
            const auto& smallint_values =
                    assert_cast<const ColumnInt16&>(smallints.get_nested_column());
            const auto& int_values = assert_cast<const ColumnInt32&>(ints.get_nested_column());
            const auto& bigint_values =
                    assert_cast<const ColumnInt64&>(bigints.get_nested_column());
            const auto& float_values =
                    assert_cast<const ColumnFloat32&>(floats.get_nested_column());
            const auto& double_values =
                    assert_cast<const ColumnFloat64&>(doubles.get_nested_column());
            for (size_t row = 0; row < block.rows(); ++row) {
                const auto row_id = row_ids.get_data()[row];
                ASSERT_GE(row_id, 1);
                ASSERT_LE(row_id, 4);
                EXPECT_FALSE(seen_rows[row_id]);
                seen_rows[row_id] = true;
                if (row_id == 3) {
                    EXPECT_EQ(1, bools.get_null_map_data()[row]);
                    EXPECT_EQ(1, tinyints.get_null_map_data()[row]);
                    EXPECT_EQ(1, smallints.get_null_map_data()[row]);
                    EXPECT_EQ(1, ints.get_null_map_data()[row]);
                    EXPECT_EQ(1, bigints.get_null_map_data()[row]);
                    EXPECT_EQ(1, floats.get_null_map_data()[row]);
                    EXPECT_EQ(1, doubles.get_null_map_data()[row]);
                } else {
                    EXPECT_EQ(0, bools.get_null_map_data()[row]);
                    EXPECT_EQ(0, tinyints.get_null_map_data()[row]);
                    EXPECT_EQ(0, smallints.get_null_map_data()[row]);
                    EXPECT_EQ(0, ints.get_null_map_data()[row]);
                    EXPECT_EQ(0, bigints.get_null_map_data()[row]);
                    EXPECT_EQ(0, floats.get_null_map_data()[row]);
                    EXPECT_EQ(0, doubles.get_null_map_data()[row]);
                    if (row_id == 1) {
                        EXPECT_EQ(1, bool_values.get_data()[row]);
                        EXPECT_EQ(-128, tinyint_values.get_data()[row]);
                        EXPECT_EQ(-32768, smallint_values.get_data()[row]);
                        EXPECT_EQ(-2147483648, int_values.get_data()[row]);
                        EXPECT_EQ(-9223372036854775807LL, bigint_values.get_data()[row]);
                        EXPECT_FLOAT_EQ(-1.25F, float_values.get_data()[row]);
                        EXPECT_DOUBLE_EQ(-1.25, double_values.get_data()[row]);
                    } else if (row_id == 2) {
                        EXPECT_EQ(0, bool_values.get_data()[row]);
                        EXPECT_EQ(127, tinyint_values.get_data()[row]);
                        EXPECT_EQ(32767, smallint_values.get_data()[row]);
                        EXPECT_EQ(2147483647, int_values.get_data()[row]);
                        EXPECT_EQ(9223372036854775807LL, bigint_values.get_data()[row]);
                        EXPECT_FLOAT_EQ(3.5F, float_values.get_data()[row]);
                        EXPECT_DOUBLE_EQ(3.5, double_values.get_data()[row]);
                    } else {
                        EXPECT_EQ(0, bool_values.get_data()[row]);
                        EXPECT_EQ(0, tinyint_values.get_data()[row]);
                        EXPECT_EQ(0, smallint_values.get_data()[row]);
                        EXPECT_EQ(0, int_values.get_data()[row]);
                        EXPECT_EQ(0, bigint_values.get_data()[row]);
                        EXPECT_FLOAT_EQ(0.0F, float_values.get_data()[row]);
                        EXPECT_DOUBLE_EQ(0.0, double_values.get_data()[row]);
                    }
                }
            }
        }
    };
    for (const auto fragment_id : fixture.fragment_ids) {
        read_split({fragment_id});
    }
    EXPECT_TRUE(seen_rows[1]);
    EXPECT_TRUE(seen_rows[2]);
    EXPECT_TRUE(seen_rows[3]);
    EXPECT_TRUE(seen_rows[4]);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderTypeTest, ReadsDecimalTypesFromAllTypesFixture) {
    // The committed fixture contains four rows covering values, nulls, and boundary cases.
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    ASSERT_FALSE(fixture.fragment_ids.empty());

    const std::array<std::tuple<const char*, PrimitiveType, int, int>, 8> decimal_specs {{
            {"decimal_1_0", TYPE_DECIMAL32, 1, 0},
            {"decimal_9_2", TYPE_DECIMAL32, 9, 2},
            {"decimal_10_0", TYPE_DECIMAL64, 10, 0},
            {"decimal_18_4", TYPE_DECIMAL64, 18, 4},
            {"decimal_19_0", TYPE_DECIMAL128I, 19, 0},
            {"decimal_38_10", TYPE_DECIMAL128I, 38, 10},
            {"decimal_39_4", TYPE_DECIMAL256, 39, 4},
            {"decimal_76_38", TYPE_DECIMAL256, 76, 38},
    }};
    Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    for (const auto& [name, type, precision, scale] : decimal_specs) {
        columns.emplace_back(projected_column(name, nullable_type(type, precision, scale)));
    }

    TQueryOptions query_options;
    query_options.__set_batch_size(4);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_decimal_types_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    const std::array<std::array<const char*, 3>, 8> expected_values {{
            {{"-9", "9", "0"}},
            {{"-9999999.99", "9999999.99", "0.00"}},
            {{"-9999999999", "9999999999", "0"}},
            {{"-99999999999999.9999", "99999999999999.9999", "0.0000"}},
            {{"-9999999999999999999", "9999999999999999999", "0"}},
            {{"-9999999999999999999999999999.9999999999", "9999999999999999999999999999.9999999999",
              "0.0000000000"}},
            {{"-99999999999999999999999999999999999.9999",
              "99999999999999999999999999999999999.9999", "0.0000"}},
            {{"-99999999999999999999999999999999999999.99999999999999999999999999999999999999",
              "99999999999999999999999999999999999999.99999999999999999999999999999999999999",
              "0.00000000000000000000000000000000000000"}},
    }};
    std::array<bool, 5> seen_rows {};
    size_t total_rows = 0;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto row_id = row_ids.get_data()[row];
            ASSERT_GE(row_id, 1);
            ASSERT_LE(row_id, 4);
            EXPECT_FALSE(seen_rows[row_id]);
            seen_rows[row_id] = true;
            for (size_t column = 0; column < decimal_specs.size(); ++column) {
                const auto& decimal_column = assert_cast<const ColumnNullable&>(
                        *block.get_by_position(column + 1).column);
                if (row_id == 3) {
                    EXPECT_EQ(1, decimal_column.get_null_map_data()[row]);
                } else {
                    EXPECT_EQ(0, decimal_column.get_null_map_data()[row]);
                    const auto expected_index = row_id == 1 ? 0 : row_id == 2 ? 1 : 2;
                    EXPECT_EQ(expected_values[column][expected_index],
                              columns[column + 1].type->to_string(decimal_column, row));
                }
            }
        }
        total_rows += block.rows();
    }
    EXPECT_EQ(4U, total_rows);
    EXPECT_TRUE(seen_rows[1]);
    EXPECT_TRUE(seen_rows[2]);
    EXPECT_TRUE(seen_rows[3]);
    EXPECT_TRUE(seen_rows[4]);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderTypeTest, ReadsStringAndBinaryTypesFromAllTypesFixture) {
    // The committed fixture contains four rows covering values, nulls, and boundary cases.
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    ASSERT_FALSE(fixture.fragment_ids.empty());
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("text_value", TYPE_STRING, true),
            projected_column("binary_value", TYPE_VARBINARY, true),
    };

    TQueryOptions query_options;
    query_options.__set_batch_size(4);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_string_binary_types_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    std::array<bool, 5> seen_rows {};
    size_t total_rows = 0;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        const auto& texts = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& binaries = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto row_id = row_ids.get_data()[row];
            ASSERT_GE(row_id, 1);
            ASSERT_LE(row_id, 4);
            EXPECT_FALSE(seen_rows[row_id]);
            seen_rows[row_id] = true;
            if (row_id == 3) {
                EXPECT_EQ(1, texts.get_null_map_data()[row]);
                EXPECT_EQ(1, binaries.get_null_map_data()[row]);
                continue;
            }
            EXPECT_EQ(0, texts.get_null_map_data()[row]);
            EXPECT_EQ(0, binaries.get_null_map_data()[row]);
            const auto text = texts.get_nested_column().get_data_at(row).to_string();
            const auto binary = binaries.get_nested_column().get_data_at(row).to_string();
            if (row_id == 1) {
                EXPECT_EQ("", text);
                EXPECT_EQ("", binary);
            } else if (row_id == 2) {
                EXPECT_EQ("Doris 与 Lance ��", text);
                EXPECT_EQ(std::string("\x00\x01\xFF\x7F", 4), binary);
            } else {
                EXPECT_EQ(
                        "a moderately long text value used to exercise variable-length Arrow "
                        "buffers",
                        text);
                EXPECT_EQ("lance", binary);
            }
        }
        total_rows += block.rows();
    }
    EXPECT_EQ(4U, total_rows);
    EXPECT_TRUE(seen_rows[1]);
    EXPECT_TRUE(seen_rows[2]);
    EXPECT_TRUE(seen_rows[3]);
    EXPECT_TRUE(seen_rows[4]);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderTypeTest, ReadsComplexTypesFromAllTypesFixture) {
    // The committed fixture contains four rows covering values, nulls, and boundary cases.
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    ASSERT_FALSE(fixture.fragment_ids.empty());

    const auto int_type = nullable_type(TYPE_INT);
    const auto string_type = nullable_type(TYPE_STRING);
    const auto int_array = make_nullable(std::make_shared<DataTypeArray>(int_type));
    const auto attributes = make_nullable(std::make_shared<DataTypeMap>(string_type, int_type));
    const auto profile = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {string_type, int_type}, Strings {"city", "level"}));
    const auto visit = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {string_type, int_type}, Strings {"page", "duration_seconds"}));
    const auto visits = make_nullable(std::make_shared<DataTypeArray>(visit));
    const auto scores = make_nullable(std::make_shared<DataTypeMap>(
            string_type, make_nullable(std::make_shared<DataTypeArray>(int_type))));
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("int_array", int_array),
            projected_column("attributes", attributes),
            projected_column("profile", profile),
            projected_column("visits", visits),
            projected_column("scores_by_source", scores),
    };

    TQueryOptions query_options;
    query_options.__set_batch_size(3);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile_stats("lance_complex_types_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile_stats, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    std::array<bool, 5> seen_rows {};
    size_t total_rows = 0;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        const auto& int_arrays_column =
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& attributes_column =
                assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& profiles = assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
        const auto& visits_column =
                assert_cast<const ColumnNullable&>(*block.get_by_position(4).column);
        const auto& scores_column =
                assert_cast<const ColumnNullable&>(*block.get_by_position(5).column);
        const auto& int_arrays =
                assert_cast<const ColumnArray&>(int_arrays_column.get_nested_column());
        const auto& int_array_items = assert_cast<const ColumnNullable&>(int_arrays.get_data());
        const auto& int_array_values =
                assert_cast<const ColumnInt32&>(int_array_items.get_nested_column());
        const auto& attribute_map =
                assert_cast<const ColumnMap&>(attributes_column.get_nested_column());
        const auto& attribute_keys = assert_cast<const ColumnNullable&>(attribute_map.get_keys());
        const auto& attribute_key_values =
                assert_cast<const ColumnString&>(attribute_keys.get_nested_column());
        const auto& attribute_items =
                assert_cast<const ColumnNullable&>(attribute_map.get_values());
        const auto& attribute_item_values =
                assert_cast<const ColumnInt32&>(attribute_items.get_nested_column());
        const auto& profile_struct = assert_cast<const ColumnStruct&>(profiles.get_nested_column());
        const auto& profile_cities =
                assert_cast<const ColumnNullable&>(profile_struct.get_column(0));
        const auto& profile_city_values =
                assert_cast<const ColumnString&>(profile_cities.get_nested_column());
        const auto& profile_levels =
                assert_cast<const ColumnNullable&>(profile_struct.get_column(1));
        const auto& profile_level_values =
                assert_cast<const ColumnInt32&>(profile_levels.get_nested_column());
        const auto& visits = assert_cast<const ColumnArray&>(visits_column.get_nested_column());
        const auto& visit_items = assert_cast<const ColumnNullable&>(visits.get_data());
        const auto& visit_struct =
                assert_cast<const ColumnStruct&>(visit_items.get_nested_column());
        const auto& visit_pages = assert_cast<const ColumnNullable&>(visit_struct.get_column(0));
        const auto& visit_page_values =
                assert_cast<const ColumnString&>(visit_pages.get_nested_column());
        const auto& visit_durations =
                assert_cast<const ColumnNullable&>(visit_struct.get_column(1));
        const auto& visit_duration_values =
                assert_cast<const ColumnInt32&>(visit_durations.get_nested_column());
        const auto& score_map = assert_cast<const ColumnMap&>(scores_column.get_nested_column());
        const auto& score_keys = assert_cast<const ColumnNullable&>(score_map.get_keys());
        const auto& score_key_values =
                assert_cast<const ColumnString&>(score_keys.get_nested_column());
        const auto& score_items = assert_cast<const ColumnNullable&>(score_map.get_values());
        const auto& score_arrays = assert_cast<const ColumnArray&>(score_items.get_nested_column());
        const auto& score_array_items = assert_cast<const ColumnNullable&>(score_arrays.get_data());
        const auto& score_array_values =
                assert_cast<const ColumnInt32&>(score_array_items.get_nested_column());
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto row_id = row_ids.get_data()[row];
            ASSERT_GE(row_id, 1);
            ASSERT_LE(row_id, 4);
            EXPECT_FALSE(seen_rows[row_id]);
            seen_rows[row_id] = true;
            if (row_id == 1) {
                EXPECT_EQ(0, int_arrays_column.get_null_map_data()[row]);
                const auto [int_begin, int_end] = array_range(int_arrays, row);
                ASSERT_EQ(3U, int_end - int_begin);
                EXPECT_EQ(0, int_array_items.get_null_map_data()[int_begin]);
                EXPECT_EQ(1, int_array_values.get_data()[int_begin]);
                EXPECT_EQ(1, int_array_items.get_null_map_data()[int_begin + 1]);
                EXPECT_EQ(0, int_array_items.get_null_map_data()[int_begin + 2]);
                EXPECT_EQ(3, int_array_values.get_data()[int_begin + 2]);

                EXPECT_EQ(0, attributes_column.get_null_map_data()[row]);
                const auto [attribute_begin, attribute_end] = map_range(attribute_map, row);
                ASSERT_EQ(2U, attribute_end - attribute_begin);
                EXPECT_EQ("views", attribute_key_values.get_data_at(attribute_begin).to_string());
                EXPECT_EQ(10, attribute_item_values.get_data()[attribute_begin]);
                EXPECT_EQ("likes",
                          attribute_key_values.get_data_at(attribute_begin + 1).to_string());
                EXPECT_EQ(2, attribute_item_values.get_data()[attribute_begin + 1]);

                EXPECT_EQ(0, profiles.get_null_map_data()[row]);
                EXPECT_EQ(0, profile_cities.get_null_map_data()[row]);
                EXPECT_EQ("Beijing", profile_city_values.get_data_at(row).to_string());
                EXPECT_EQ(0, profile_levels.get_null_map_data()[row]);
                EXPECT_EQ(7, profile_level_values.get_data()[row]);

                EXPECT_EQ(0, visits_column.get_null_map_data()[row]);
                const auto [visit_begin, visit_end] = array_range(visits, row);
                ASSERT_EQ(2U, visit_end - visit_begin);
                EXPECT_EQ(0, visit_items.get_null_map_data()[visit_begin]);
                EXPECT_EQ("home", visit_page_values.get_data_at(visit_begin).to_string());
                EXPECT_EQ(0, visit_durations.get_null_map_data()[visit_begin]);
                EXPECT_EQ(5, visit_duration_values.get_data()[visit_begin]);
                EXPECT_EQ(0, visit_items.get_null_map_data()[visit_begin + 1]);
                EXPECT_EQ("search", visit_page_values.get_data_at(visit_begin + 1).to_string());
                EXPECT_EQ(1, visit_durations.get_null_map_data()[visit_begin + 1]);

                EXPECT_EQ(0, scores_column.get_null_map_data()[row]);
                const auto [score_begin, score_end] = map_range(score_map, row);
                ASSERT_EQ(2U, score_end - score_begin);
                EXPECT_EQ("organic", score_key_values.get_data_at(score_begin).to_string());
                const auto [organic_begin, organic_end] = array_range(score_arrays, score_begin);
                ASSERT_EQ(2U, organic_end - organic_begin);
                EXPECT_EQ(1, score_array_values.get_data()[organic_begin]);
                EXPECT_EQ(2, score_array_values.get_data()[organic_begin + 1]);
                EXPECT_EQ("ad", score_key_values.get_data_at(score_begin + 1).to_string());
                const auto [ad_begin, ad_end] = array_range(score_arrays, score_begin + 1);
                ASSERT_EQ(1U, ad_end - ad_begin);
                EXPECT_EQ(3, score_array_values.get_data()[ad_begin]);
            } else if (row_id == 2) {
                EXPECT_EQ(0, int_arrays_column.get_null_map_data()[row]);
                const auto [int_begin, int_end] = array_range(int_arrays, row);
                EXPECT_EQ(int_begin, int_end);

                EXPECT_EQ(0, attributes_column.get_null_map_data()[row]);
                const auto [attribute_begin, attribute_end] = map_range(attribute_map, row);
                EXPECT_EQ(attribute_begin, attribute_end);

                EXPECT_EQ(0, profiles.get_null_map_data()[row]);
                EXPECT_EQ(0, profile_cities.get_null_map_data()[row]);
                EXPECT_EQ("", profile_city_values.get_data_at(row).to_string());
                EXPECT_EQ(0, profile_levels.get_null_map_data()[row]);
                EXPECT_EQ(0, profile_level_values.get_data()[row]);

                EXPECT_EQ(0, visits_column.get_null_map_data()[row]);
                const auto [visit_begin, visit_end] = array_range(visits, row);
                EXPECT_EQ(visit_begin, visit_end);

                EXPECT_EQ(0, scores_column.get_null_map_data()[row]);
                const auto [score_begin, score_end] = map_range(score_map, row);
                EXPECT_EQ(score_begin, score_end);
            } else {
                EXPECT_EQ(1, int_arrays_column.get_null_map_data()[row]);
                EXPECT_EQ(1, attributes_column.get_null_map_data()[row]);
                EXPECT_EQ(1, profiles.get_null_map_data()[row]);
                EXPECT_EQ(1, visits_column.get_null_map_data()[row]);
                EXPECT_EQ(1, scores_column.get_null_map_data()[row]);
            }
        }
        total_rows += block.rows();
    }
    EXPECT_EQ(4U, total_rows);
    EXPECT_TRUE(seen_rows[1]);
    EXPECT_TRUE(seen_rows[2]);
    EXPECT_TRUE(seen_rows[3]);
    EXPECT_TRUE(seen_rows[4]);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderTypeTest, ReadsVectorTypesFromAllTypesFixture) {
    // The committed fixture contains four rows covering values, nulls, and boundary cases.
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    ASSERT_FALSE(fixture.fragment_ids.empty());

    const auto embedding =
            make_nullable(std::make_shared<DataTypeArray>(nullable_type(TYPE_FLOAT)));
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("label", TYPE_STRING, true),
            projected_column("embedding", embedding),
    };
    TQueryOptions query_options;
    query_options.__set_batch_size(3);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_vector_types_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    std::array<bool, 5> seen_rows {};
    size_t total_rows = 0;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        const auto& labels = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& label_values = assert_cast<const ColumnString&>(labels.get_nested_column());
        const auto& embeddings =
                assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& embedding_arrays =
                assert_cast<const ColumnArray&>(embeddings.get_nested_column());
        const auto& embedding_items =
                assert_cast<const ColumnNullable&>(embedding_arrays.get_data());
        const auto& embedding_values =
                assert_cast<const ColumnFloat32&>(embedding_items.get_nested_column());
        const auto expect_embedding = [&](size_t row, const std::string& label,
                                          const std::array<float, 3>& expected) {
            EXPECT_EQ(0, labels.get_null_map_data()[row]);
            EXPECT_EQ(label, label_values.get_data_at(row).to_string());
            EXPECT_EQ(0, embeddings.get_null_map_data()[row]);
            const auto [begin, end] = array_range(embedding_arrays, row);
            ASSERT_EQ(3U, end - begin);
            for (size_t i = 0; i < expected.size(); ++i) {
                EXPECT_EQ(0, embedding_items.get_null_map_data()[begin + i]);
                EXPECT_FLOAT_EQ(expected[i], embedding_values.get_data()[begin + i]);
            }
        };
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto row_id = row_ids.get_data()[row];
            ASSERT_GE(row_id, 1);
            ASSERT_LE(row_id, 4);
            EXPECT_FALSE(seen_rows[row_id]);
            seen_rows[row_id] = true;
            if (row_id == 1) {
                expect_embedding(row, "origin", {0.0F, 0.0F, 0.0F});
            } else if (row_id == 2) {
                expect_embedding(row, "unit-x", {1.0F, 0.0F, 0.0F});
            } else if (row_id == 3) {
                expect_embedding(row, "mixed", {-1.5F, 0.25F, 3.75F});
            } else {
                expect_embedding(row, "extra", {2.0F, -2.0F, 0.5F});
            }
        }
        total_rows += block.rows();
    }
    EXPECT_EQ(4U, total_rows);
    EXPECT_TRUE(seen_rows[1]);
    EXPECT_TRUE(seen_rows[2]);
    EXPECT_TRUE(seen_rows[3]);
    EXPECT_TRUE(seen_rows[4]);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderTypeTest, ReadsTemporalTypesFromAllTypesFixture) {
    // The committed fixture contains four rows covering values, nulls, and boundary cases.
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(dataset_uri, &fixture).ok());
    ASSERT_FALSE(fixture.fragment_ids.empty());
    const Columns columns {
            projected_column("row_id", TYPE_BIGINT, false),
            projected_column("date_value", TYPE_DATEV2, true),
            projected_column("timestamp_value", nullable_type(TYPE_DATETIMEV2, 0, 6)),
    };

    // Spark generated this fixture with spark.sql.session.timeZone=Asia/Shanghai (+08:00).
    TimezoneUtils::load_offsets_to_cache();
    TQueryOptions query_options;
    query_options.__set_batch_size(4);
    TQueryGlobals query_globals;
    query_globals.__set_time_zone("+08:00");
    RuntimeState state(TQueryOptions(), query_globals);
    state.set_query_options(query_options);
    RuntimeProfile profile("lance_temporal_types_fixture");
    TFileScanRangeParams scan_params;
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_fixture(&reader, dataset_uri, fixture, fixture.fragment_ids).ok());

    Block block;
    add_output_columns(&block, columns);
    std::array<bool, 5> seen_rows {};
    size_t total_rows = 0;
    bool eos = false;
    while (!eos) {
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        if (eos) {
            continue;
        }
        const auto& row_ids = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        const auto& dates = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& timestamps =
                assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            const auto row_id = row_ids.get_data()[row];
            ASSERT_GE(row_id, 1);
            ASSERT_LE(row_id, 4);
            EXPECT_FALSE(seen_rows[row_id]);
            seen_rows[row_id] = true;
            if (row_id == 1) {
                EXPECT_EQ("1969-12-31", columns[1].type->to_string(dates, row));
                EXPECT_EQ("1969-12-31 23:59:59.123456",
                          columns[2].type->to_string(timestamps, row));
            } else if (row_id == 2) {
                EXPECT_EQ("1970-01-01", columns[1].type->to_string(dates, row));
                EXPECT_EQ("1970-01-01 08:00:00.000001",
                          columns[2].type->to_string(timestamps, row));
            } else if (row_id == 3) {
                EXPECT_EQ("2024-02-29", columns[1].type->to_string(dates, row));
                EXPECT_EQ("2024-02-29 12:34:56.654321",
                          columns[2].type->to_string(timestamps, row));
            } else {
                EXPECT_EQ(1, dates.get_null_map_data()[row]);
                EXPECT_EQ(1, timestamps.get_null_map_data()[row]);
            }
        }
        total_rows += block.rows();
    }
    EXPECT_EQ(4U, total_rows);
    EXPECT_TRUE(seen_rows[1]);
    EXPECT_TRUE(seen_rows[2]);
    EXPECT_TRUE(seen_rows[3]);
    EXPECT_TRUE(seen_rows[4]);
    EXPECT_TRUE(reader.close().ok());
}

TEST(LanceTableReaderSnapshotTest, ProfileReportsObservedSessionCacheMisses) {
    LanceSessionManager::CacheStatistics before;
    ASSERT_TRUE(LanceSessionManager::instance().get_cache_statistics(&before).ok());
    const std::filesystem::path dataset_uri =
            "./be/test/format_v2/table/lance/data/all_types.lance";
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    RuntimeProfile profile("lance_session_cache_profile");
    TFileScanRangeParams scan_params;
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};
    LanceTableReader reader;
    ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &scan_params).ok());
    ASSERT_TRUE(prepare_range(&reader, make_latest_lance_range(dataset_uri)).ok());
    TRuntimeProfileTree saved;
    profile.to_thrift(&saved);
    ASSERT_EQ("true", saved.nodes[0].info_strings.at("LanceSessionCacheStatsAvailable"));
    LanceSessionManager::CacheStatistics after;
    ASSERT_TRUE(LanceSessionManager::instance().get_cache_statistics(&after).ok());
    for (const char* name : {"LanceSessionIndexCacheMisses", "LanceSessionMetadataCacheMisses"}) {
        auto* counter = profile.get_counter(name);
        ASSERT_NE(counter, nullptr) << name;
        EXPECT_GE(counter->value(), 0) << name;
    }
    EXPECT_EQ(profile.get_counter("LanceSessionIndexCacheMisses")->value(),
              after.index_cache_misses - before.index_cache_misses);
    EXPECT_EQ(profile.get_counter("LanceSessionMetadataCacheMisses")->value(),
              after.metadata_cache_misses - before.metadata_cache_misses);
    const auto* scope = profile.get_info_string("LanceSessionCacheStatsScope");
    ASSERT_NE(scope, nullptr);
    EXPECT_NE(scope->find("concurrent"), std::string::npos);
    const auto* available = profile.get_info_string("LanceSessionCacheStatsAvailable");
    ASSERT_NE(available, nullptr);
    EXPECT_EQ(*available, "true");
    auto* misses = profile.get_counter("LanceSessionMetadataCacheMisses");
    const auto before_close = misses->value();
    ASSERT_TRUE(reader.close().ok());
    EXPECT_EQ(misses->value(), before_close);
}

TEST(LanceTableReaderSnapshotTest, DataCacheCountersAccumulateAcrossSharedProfileReaders) {
    // Use file-object-store:// so liblance_c engages Foyer data cache without a socket server.
    const std::string normalized_path =
            std::filesystem::absolute("./be/test/format_v2/table/lance/data/all_types.lance")
                    .generic_string();
    const std::string dataset_uri =
            std::string("file-object-store://") +
            ((normalized_path.empty() || normalized_path.front() != '/') ? "/" : "") +
            normalized_path;
    TFileRangeDesc range;
    range.__set_path(dataset_uri);
    range.__set_table_format_params(TTableFormatFileDesc());
    range.table_format_params.__set_table_format_type("lance");
    TLanceFileDesc lance_params;
    lance_params.__set_dataset_uri(dataset_uri);
    lance_params.__set_version(0);
    range.table_format_params.__set_lance_params(lance_params);
    TQueryGlobals query_globals;
    RuntimeState state(TQueryOptions(), query_globals);
    TFileScanRangeParams scan_params;
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false)};

    // Case 1: an idle second reader closing on the same profile must preserve the exact counts
    // recorded by the first reader, and repeated close must contribute nothing.
    {
        RuntimeProfile profile("lance_data_cache_idle_shared_profile");
        LanceTableReader first_reader;
        const auto init1 = init_reader(&first_reader, columns, &state, &profile, &scan_params);
        ASSERT_TRUE(init1.ok()) << init1.to_string();
        const auto prep1 = prepare_range(&first_reader, range);
        ASSERT_TRUE(prep1.ok()) << prep1.to_string();
        Block block;
        add_output_columns(&block, columns);
        bool eos = false;
        while (!eos) {
            const auto st = first_reader.get_block(&block, &eos);
            ASSERT_TRUE(st.ok()) << st.to_string();
        }
        LanceDataCacheStatistics first_stats {};
        ASSERT_NE(first_reader._dataset, nullptr);
        ASSERT_EQ(0, lance_dataset_get_data_cache_statistics(first_reader._dataset.get(),
                                                             &first_stats));
        ASSERT_GT(first_stats.bytes_read_from_cache + first_stats.bytes_read_from_remote, 0);
        ASSERT_TRUE(first_reader.close().ok());

        auto* cache_counter = profile.get_counter("LanceDataCacheBytesReadFromCache");
        auto* remote_counter = profile.get_counter("LanceDataCacheBytesReadFromRemote");
        ASSERT_NE(cache_counter, nullptr);
        ASSERT_NE(remote_counter, nullptr);
        EXPECT_EQ(cache_counter->value(), static_cast<int64_t>(first_stats.bytes_read_from_cache));
        EXPECT_EQ(remote_counter->value(),
                  static_cast<int64_t>(first_stats.bytes_read_from_remote));

        LanceTableReader idle_reader;
        const auto init2 = init_reader(&idle_reader, columns, &state, &profile, &scan_params);
        ASSERT_TRUE(init2.ok()) << init2.to_string();
        const auto prep2 = prepare_range(&idle_reader, range);
        ASSERT_TRUE(prep2.ok()) << prep2.to_string();
        LanceDataCacheStatistics idle_stats {};
        ASSERT_NE(idle_reader._dataset, nullptr);
        ASSERT_EQ(0,
                  lance_dataset_get_data_cache_statistics(idle_reader._dataset.get(), &idle_stats));
        ASSERT_TRUE(idle_reader.close().ok());

        const int64_t expected_cache = static_cast<int64_t>(first_stats.bytes_read_from_cache +
                                                            idle_stats.bytes_read_from_cache);
        const int64_t expected_remote = static_cast<int64_t>(first_stats.bytes_read_from_remote +
                                                             idle_stats.bytes_read_from_remote);
        EXPECT_EQ(cache_counter->value(), expected_cache);
        EXPECT_EQ(remote_counter->value(), expected_remote);

        ASSERT_TRUE(first_reader.close().ok());
        ASSERT_TRUE(idle_reader.close().ok());
        EXPECT_EQ(cache_counter->value(), expected_cache);
        EXPECT_EQ(remote_counter->value(), expected_remote);
    }

    // Case 2: two readers that both scan on the same profile must produce the exact sum of their
    // individual per-handle snapshots for both cache and remote counters, and repeated close must
    // not double count.
    {
        RuntimeProfile profile("lance_data_cache_scanning_shared_profile");
        LanceTableReader first_reader;
        const auto init1 = init_reader(&first_reader, columns, &state, &profile, &scan_params);
        ASSERT_TRUE(init1.ok()) << init1.to_string();
        const auto prep1 = prepare_range(&first_reader, range);
        ASSERT_TRUE(prep1.ok()) << prep1.to_string();
        Block block1;
        add_output_columns(&block1, columns);
        bool eos1 = false;
        while (!eos1) {
            const auto st = first_reader.get_block(&block1, &eos1);
            ASSERT_TRUE(st.ok()) << st.to_string();
        }
        LanceDataCacheStatistics first_stats {};
        ASSERT_NE(first_reader._dataset, nullptr);
        ASSERT_EQ(0, lance_dataset_get_data_cache_statistics(first_reader._dataset.get(),
                                                             &first_stats));
        ASSERT_GT(first_stats.bytes_read_from_cache + first_stats.bytes_read_from_remote, 0);
        ASSERT_TRUE(first_reader.close().ok());

        LanceTableReader second_reader;
        const auto init2 = init_reader(&second_reader, columns, &state, &profile, &scan_params);
        ASSERT_TRUE(init2.ok()) << init2.to_string();
        const auto prep2 = prepare_range(&second_reader, range);
        ASSERT_TRUE(prep2.ok()) << prep2.to_string();
        Block block2;
        add_output_columns(&block2, columns);
        bool eos2 = false;
        while (!eos2) {
            const auto st = second_reader.get_block(&block2, &eos2);
            ASSERT_TRUE(st.ok()) << st.to_string();
        }
        LanceDataCacheStatistics second_stats {};
        ASSERT_NE(second_reader._dataset, nullptr);
        ASSERT_EQ(0, lance_dataset_get_data_cache_statistics(second_reader._dataset.get(),
                                                             &second_stats));
        ASSERT_GT(second_stats.bytes_read_from_cache + second_stats.bytes_read_from_remote, 0);
        ASSERT_TRUE(second_reader.close().ok());

        auto* cache_counter = profile.get_counter("LanceDataCacheBytesReadFromCache");
        auto* remote_counter = profile.get_counter("LanceDataCacheBytesReadFromRemote");
        ASSERT_NE(cache_counter, nullptr);
        ASSERT_NE(remote_counter, nullptr);
        const int64_t expected_cache = static_cast<int64_t>(first_stats.bytes_read_from_cache +
                                                            second_stats.bytes_read_from_cache);
        const int64_t expected_remote = static_cast<int64_t>(first_stats.bytes_read_from_remote +
                                                             second_stats.bytes_read_from_remote);
        EXPECT_EQ(cache_counter->value(), expected_cache);
        EXPECT_EQ(remote_counter->value(), expected_remote);

        ASSERT_TRUE(first_reader.close().ok());
        ASSERT_TRUE(second_reader.close().ok());
        EXPECT_EQ(cache_counter->value(), expected_cache);
        EXPECT_EQ(remote_counter->value(), expected_remote);
    }
}

TEST(LanceTableReaderVectorSearchTest, ValidatesApproxModeBeforeOpeningDataset) {
    TQueryGlobals globals;
    RuntimeState state(TQueryOptions(), globals);
    const Columns columns {projected_column("_distance", TYPE_FLOAT, true)};
    for (const int value : {0, 1, 2, 3}) {
        SCOPED_TRACE(value);
        RuntimeProfile profile("lance_approx_mode_validation");
        auto params = make_float32_vector_search_params({0.0F, 0.0F, 0.0F}, 2, 0);
        params.lance_scan_params.external_search_request.vector_search_options.__set_approx_mode(
                static_cast<TVectorApproxMode::type>(value));
        LanceTableReader reader;
        const auto status = init_reader(&reader, columns, &state, &profile, &params);
        const bool valid = value >= 0 && value <= 2;
        EXPECT_EQ(valid, status.ok()) << status.to_string();
        if (!valid) {
            EXPECT_NE(std::string::npos, status.to_string().find("approx_mode"));
        }
    }
}

TEST(LanceTableReaderVectorSearchTest, ApproxModesExecuteTheNativeScanner) {
    const std::filesystem::path uri = "./be/test/format_v2/table/lance/data/all_types.lance";
    LanceFixtureInfo fixture;
    ASSERT_TRUE(get_fixture_info(uri, &fixture).ok());
    const Columns columns {projected_column("row_id", TYPE_BIGINT, false),
                           projected_column("_distance", TYPE_FLOAT, true)};
    std::vector<std::pair<int64_t, float>> baseline;
    for (int mode : {-1, static_cast<int>(TVectorApproxMode::FAST),
                     static_cast<int>(TVectorApproxMode::NORMAL),
                     static_cast<int>(TVectorApproxMode::ACCURATE)}) {
        TQueryGlobals globals;
        RuntimeState state(TQueryOptions(), globals);
        RuntimeProfile profile("lance_approx_mode_scan");
        auto params = make_float32_vector_search_params({0, 0, 0}, 2, 0);
        if (mode >= 0) {
            params.lance_scan_params.external_search_request.vector_search_options
                    .__set_approx_mode(static_cast<TVectorApproxMode::type>(mode));
        }
        LanceTableReader reader;
        ASSERT_TRUE(init_reader(&reader, columns, &state, &profile, &params).ok());
        ASSERT_TRUE(
                prepare_range(&reader, make_lance_range(uri, fixture.version, fixture.fragment_ids))
                        .ok());
        Block block;
        add_output_columns(&block, columns);
        SearchRows rows;
        const auto rows_status = read_vector_search_rows(&reader, &block, &rows);
        ASSERT_TRUE(rows_status.ok()) << rows_status.to_string();
        ASSERT_EQ(2, rows.size());
        // Approximation tunes ANN traversal, so a flat split must retain its exact candidates in every mode.
        if (mode < 0) {
            baseline = rows;
        } else {
            EXPECT_EQ(baseline, rows);
        }
        ASSERT_TRUE(reader.close().ok());
    }
}

} // namespace doris::format::lance
