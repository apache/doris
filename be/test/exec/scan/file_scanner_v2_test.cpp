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

#include <bvar/variable.h>
#include <fmt/format.h>
#include <gen_cpp/PlanNodes_types.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <avro/Compiler.hh>
#include <avro/DataFile.hh>
#include <avro/Generic.hh>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <typeinfo>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cloud/config.h"
#include "common/config.h"
#include "common/consts.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type/data_type_variant.h"
#include "cpp/sync_point.h"
#include "exec/operator/file_scan_operator.h"
#include "exec/runtime_filter/runtime_filter_definitions.h"
#include "exec/scan/file_scan_io_context.h"
#include "exec/scan/file_scan_range_utils.h"
#include "exec/scan/split_source_connector.h"
#include "exprs/create_predicate_function.h"
#include "exprs/function/parse/variant_string_parse.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vbloom_predicate.h"
#include "exprs/vdirect_in_predicate.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format/format_common.h"
#include "format/table/iceberg_scan_semantics.h"
#include "format_v2/expr/cast.h"
#include "format_v2/file_scan_context.h"
#include "format_v2/predicate_snapshot.h"
#include "format_v2/table/fluss_hybrid_reader.h"
#include "format_v2/table/hive_reader.h"
#include "format_v2/table/iceberg_reader.h"
#include "format_v2/table/load_reader.h"
#include "format_v2/table/paimon_reader.h"
#include "io/fs/file_reader.h"
#include "io/fs/local_file_system.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "storage/id_manager.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/timezone_utils.h"

namespace doris {
namespace {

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

TEST(FileScannerV2Test, EncryptionNeverFallsThroughToPlainReadersOrCounts) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    EXPECT_TRUE(validate_file_scan_support(params).ok());
    for (int content : {0, 1, 2, 3}) {
        auto range = range_with_format("iceberg", TFileFormatType::FORMAT_PARQUET);
        TFileEncryptionInfo info;
        info.__set_version(1);
        info.__set_key(std::string(16, 'k'));
        info.__set_aad_prefix("");
        TIcebergFileDesc iceberg;
        if (content == 0) {
            iceberg.__set_encryption_info(info);
        } else {
            TIcebergDeleteFileDesc file;
            file.__set_content(content);
            file.__set_encryption_info(info);
            iceberg.__set_delete_files({file});
        }
        range.table_format_params.__set_iceberg_params(iceberg);
        EXPECT_NE(validate_file_scan_support(params, &range).to_string().find("READ_UNAVAILABLE"),
                  std::string::npos);
        params.__set_table_format_params(range.table_format_params);
        EXPECT_FALSE(validate_file_scan_support(params).ok());
        params.__isset.table_format_params = false;
    }
}

TEST(FileScannerV2Test, EncryptionWireFormatUsesNativeParquetReader) {
    format::FileFormat file_format = format::FileFormat::ORC;
    // A distinct wire value makes an older reader reject encryption instead of ignoring optional keys.
    auto status = FileScannerV2::TEST_to_file_format(static_cast<TFileFormatType::type>(22),
                                                     &file_format);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(format::FileFormat::PARQUET, file_format);
}

TEST(FileScannerV2Test, EncryptedAvroDispatchKeepsOcfRanges) {
    format::FileFormat format = format::FileFormat::PARQUET;
    ASSERT_TRUE(FileScannerV2::TEST_to_file_format(TFileFormatType::FORMAT_AVRO_ENCRYPTED, &format)
                        .ok());
    EXPECT_EQ(format, format::FileFormat::AVRO);
    EXPECT_TRUE(is_file_encryption_format(TFileFormatType::FORMAT_AVRO_ENCRYPTED));
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_AVRO_ENCRYPTED);
    const auto range = range_with_format("iceberg", TFileFormatType::FORMAT_AVRO_ENCRYPTED);
    EXPECT_FALSE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
}

TEST(FileScannerV2Test, CountStarPlaceholderIsNotASemanticProjection) {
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

DORIS_TEST_CONFIG(FileScannerV2Test, AggregateOutputDoesNotTrainAdaptiveBatchSize) {
    config::enable_adaptive_batch_size = true;
}

TEST(FileScannerV2Test, AggregateOutputDoesNotTrainAdaptiveBatchSize) {
    TQueryOptions options;
    options.__set_batch_size(8192);
    options.__set_preferred_block_size_bytes(1024 * 1024);
    RuntimeState state(options, TQueryGlobals());
    RuntimeProfile profile("aggregate_adaptive");
    auto reader = std::make_unique<format::NativeTableReader>();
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

class AvroLoadSourceTest : public testing::Test {
protected:
    static constexpr std::array<const char*, 3> LOAD_COLUMN_NAMES {"instant", "payload", "raw"};

    static TExprNode load_conversion_node(const DataTypePtr& type, const std::string& parser = {}) {
        TExprNode node;
        node.__set_type(type->to_thrift());
        node.__set_is_nullable(true);
        node.__set_num_children(1);
        if (!parser.empty() || remove_nullable(type)->get_primitive_type() == TYPE_VARIANT) {
            // FE parses VARCHAR sources as JSON for VARIANT; an ordinary CAST has different semantics.
            TFunction function;
            TFunctionName name;
            name.__set_function_name(parser.empty() ? "try_parse_to_variant" : parser);
            function.__set_name(name);
            function.__set_binary_type(TFunctionBinaryType::BUILTIN);
            function.__set_arg_types(
                    {make_nullable(std::make_shared<DataTypeString>())->to_thrift()});
            function.__set_ret_type(type->to_thrift());
            function.__set_has_var_args(false);
            node.__set_node_type(TExprNodeType::FUNCTION_CALL);
            node.__set_fn(function);
        } else {
            node.__set_node_type(TExprNodeType::CAST_EXPR);
        }
        return node;
    }

    Status configure_load(TFileScanRangeParams* params,
                          std::unique_ptr<format::ITableReader>* reader,
                          const DataTypes& destination_types = {}) {
        TDescriptorTable descriptors;
        for (int tuple_id = 0; tuple_id < 2; ++tuple_id) {
            TTupleDescriptor tuple;
            tuple.__set_id(tuple_id);
            tuple.__set_byteSize(0);
            tuple.__set_numNullBytes(1);
            descriptors.tupleDescriptors.push_back(tuple);
            const int slots = tuple_id == 1 && !destination_types.empty()
                                      ? cast_set<int>(destination_types.size())
                                      : 2;
            for (int i = 0; i < slots; ++i) {
                TSlotDescriptor slot;
                slot.__set_id(tuple_id * 2 + i);
                slot.__set_parent(tuple_id);
                const auto type = tuple_id == 1 && !destination_types.empty()
                                          ? destination_types[i]
                                          : make_nullable(std::make_shared<DataTypeString>());
                slot.__set_slotType(type->to_thrift());
                slot.__set_columnPos(i);
                slot.__set_slotIdx(i);
                slot.__set_byteOffset(0);
                slot.__set_nullIndicatorByte(0);
                slot.__set_nullIndicatorBit(i);
                slot.__set_isMaterialized(true);
                slot.__set_colName(LOAD_COLUMN_NAMES[i]);
                descriptors.slotDescriptors.push_back(slot);
                if (tuple_id == 0) {
                    TFileScanSlotInfo required;
                    required.__set_slot_id(i);
                    required.__set_is_file_slot(true);
                    params->required_slots.push_back(required);
                    TSlotRef ref;
                    ref.__set_slot_id(i);
                    ref.__set_tuple_id(0);
                    TExprNode node;
                    node.__set_node_type(TExprNodeType::SLOT_REF);
                    node.__set_type(slot.slotType);
                    node.__set_num_children(0);
                    node.__set_is_nullable(true);
                    node.__set_slot_ref(ref);
                    TExpr expr;
                    expr.__set_nodes({node});
                    if (!destination_types.empty()) {
                        expr.nodes.insert(expr.nodes.begin(),
                                          load_conversion_node(destination_types[i]));
                    }
                    params->expr_of_dest_slot.emplace(i + 2, std::move(expr));
                    params->dest_sid_to_src_sid_without_trans.emplace(i + 2, i);
                }
            }
        }
        DescriptorTbl* table = nullptr;
        RETURN_IF_ERROR(DescriptorTbl::create(&pool, descriptors, &table));
        state.set_desc_tbl(table);
        params->__set_num_of_columns_from_file(2);
        *reader = std::make_unique<format::LoadTableReader>(table->get_tuple_descriptor(0),
                                                            table->get_tuple_descriptor(1));
        return Status::OK();
    }

    static void expect_string_map(
            const Field& value, const std::vector<std::pair<std::string, std::string>>& expected) {
        const auto& map = value.get<TYPE_MAP>();
        ASSERT_EQ(map.size(), 2);
        const auto& keys = map[0].get<TYPE_ARRAY>();
        const auto& mapped = map[1].get<TYPE_ARRAY>();
        ASSERT_EQ(keys.size(), expected.size());
        ASSERT_EQ(mapped.size(), expected.size());
        for (size_t i = 0; i < expected.size(); ++i) {
            EXPECT_EQ(keys[i].get<TYPE_STRING>(), expected[i].first);
            EXPECT_EQ(mapped[i].get<TYPE_STRING>(), expected[i].second);
        }
    }

    static void expect_nested_binary_load(const Block& output, bool varbinary,
                                          const std::string& bytes, const std::string& text) {
        ASSERT_EQ(output.rows(), 1);
        for (size_t column = 0; column < 2; ++column) {
            const auto fields = (*output.get_by_position(column).column)[0].get<TYPE_STRUCT>();
            ASSERT_EQ(fields.size(), 2);
            if (varbinary) {
                const auto& value = fields[0].get<TYPE_VARBINARY>();
                EXPECT_EQ(std::string(value.data(), value.size()), bytes);
            } else {
                EXPECT_EQ(fields[0].get<TYPE_STRING>(), bytes);
            }
            const auto parts = fields[1].get<TYPE_ARRAY>();
            ASSERT_EQ(parts.size(), 1);
            EXPECT_EQ(parts[0].get<TYPE_STRING>(), text);
        }
    }

    static void expect_nullable_string_array(
            const Field& value, const std::vector<std::optional<std::string>>& expected) {
        ASSERT_FALSE(value.is_null());
        const auto& array = value.get<TYPE_ARRAY>();
        ASSERT_EQ(array.size(), expected.size());
        for (size_t row = 0; row < expected.size(); ++row) {
            if (!expected[row].has_value()) {
                EXPECT_TRUE(array[row].is_null());
                continue;
            }
            ASSERT_FALSE(array[row].is_null());
            EXPECT_EQ(array[row].get<TYPE_STRING>(), *expected[row]);
        }
    }

    static void expect_shared_array_load(const Block& output, int raw_position,
                                         const std::vector<std::optional<std::string>>& expected) {
        ASSERT_EQ(output.rows(), 1);
        const std::string transport =
                R"(["a\",\"b", "a\\b", "\'quoted\'", "", "null", "NULL", null])";
        const auto raw = output.get_by_position(raw_position).column->get_data_at(0);
        EXPECT_EQ(raw.size, transport.size());
        EXPECT_EQ(raw.to_string(), transport);
        for (int column = 0; column < 3; ++column) {
            if (column != raw_position) {
                ASSERT_NO_FATAL_FAILURE(expect_nullable_string_array(
                        (*output.get_by_position(column).column)[0], expected));
            }
        }
    }

    Status read_array_load(const std::vector<std::string>& values, bool repeat_source,
                           Block* output, const DataTypePtr& destination_type = nullptr,
                           bool strict = true, const std::string& json_parser = {},
                           bool try_cast = false, bool outer_cast = false) {
        const auto path = (temp.path() / "strings.avro").string();
        const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
          "fields":[{"name":"instant","type":{"type":"array","items":"string"}},
            {"name":"payload","type":"string"}]})");
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
            ::avro::GenericDatum datum(schema);
            auto& record = datum.value<::avro::GenericRecord>();
            auto& array = record.fieldAt(0).value<::avro::GenericArray>().value();
            for (const auto& value : values) {
                ::avro::GenericDatum item(value);
                array.push_back(std::move(item));
            }
            record.fieldAt(1).value<std::string>() = R"(scalar\"value)";
            writer.write(datum);
            writer.close();
        }
        const auto array_type = make_nullable(
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>())));
        const auto selected_type = destination_type != nullptr ? destination_type : array_type;
        const DataTypes types {
                selected_type,
                repeat_source ? selected_type : make_nullable(std::make_shared<DataTypeString>())};
        return read_load_destinations(path, types,
                                      {.repeat_source = repeat_source,
                                       .strict = strict,
                                       .json_parser = json_parser,
                                       .try_cast = try_cast,
                                       .outer_cast = outer_cast},
                                      output);
    }

    struct LoadDestinationOptions {
        bool repeat_source = false;
        bool varbinary = false;
        bool strict = true;
        int raw_source_position = -1;
        bool erase_direct_mapping = false;
        std::string json_parser {};
        bool fe_null_defaults = false;
        bool nested_variant_type = false;
        bool nested_array_cast = false;
        bool parser_fallback = false;
        bool try_cast = false;
        bool outer_cast = false;
        bool filter_on_payload = false;
        std::string next_file {};
    };

    static void share_load_source(TFileScanRangeParams* params, const DataTypes& types,
                                  int raw_position) {
        auto source = params->expr_of_dest_slot.at(2);
        source.nodes.erase(source.nodes.begin());
        for (size_t i = 0; i < types.size(); ++i) {
            auto expr = source;
            if (cast_set<int>(i) != raw_position) {
                expr.nodes.insert(expr.nodes.begin(), load_conversion_node(types[i]));
            }
            params->expr_of_dest_slot[cast_set<int>(i) + 2] = std::move(expr);
            params->dest_sid_to_src_sid_without_trans[cast_set<int>(i) + 2] = 0;
        }
    }

    Status read_load_file(const std::string& path, const DataTypePtr& complex_type,
                          bool repeat_source, Block* output, bool varbinary = false) {
        const DataTypes destination_types {
                complex_type,
                repeat_source ? complex_type : make_nullable(std::make_shared<DataTypeString>())};
        return read_load_destinations(path, destination_types,
                                      {.repeat_source = repeat_source, .varbinary = varbinary},
                                      output);
    }

    Status read_load_destinations(const std::string& path, const DataTypes& destination_types,
                                  const LoadDestinationOptions& options, Block* output,
                                  Block* second_output = nullptr) {
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_LOCAL);
        params.__set_format_type(TFileFormatType::FORMAT_AVRO);
        params.__set_enable_mapping_timestamp_tz(true);
        params.__set_enable_mapping_varbinary(options.varbinary);
        params.__set_strict_mode(options.strict);
        std::unique_ptr<format::ITableReader> table;
        RETURN_IF_ERROR(configure_load(&params, &table, destination_types));
        if (!options.json_parser.empty()) {
            params.expr_of_dest_slot.at(2).nodes[0] =
                    load_conversion_node(destination_types[0], options.json_parser);
        }
        if (options.fe_null_defaults) {
            // FE emits a nonempty typed NULL fallback even when the file contains the field.
            TExprNode node;
            node.__set_node_type(TExprNodeType::NULL_LITERAL);
            node.__set_type(make_nullable(std::make_shared<DataTypeString>())->to_thrift());
            node.__set_is_nullable(true);
            node.__set_num_children(0);
            TExpr fallback;
            fallback.__set_nodes({node});
            params.default_value_of_src_slot.emplace(0, std::move(fallback));
        }
        // The same physical boolean feeds a direct parser and a parser below VARIANT_TYPE.
        if (options.nested_variant_type) {
            auto& direct = params.expr_of_dest_slot.at(2);
            direct.nodes[0] = load_conversion_node(destination_types[0], "parse_to_variant");
            auto& nested = params.expr_of_dest_slot.at(3);
            nested = direct;
            auto outer = load_conversion_node(destination_types[1], "variant_type");
            outer.fn.__set_arg_types({destination_types[0]->to_thrift()});
            nested.nodes.insert(nested.nodes.begin(), outer);
            params.dest_sid_to_src_sid_without_trans.clear();
        }
        if (options.parser_fallback) {
            auto& expression = params.expr_of_dest_slot.at(2);
            expression.nodes[0].__set_num_children(2);
            expression.nodes[0].fn.arg_types.push_back(destination_types[0]->to_thrift());
            TExprNode fallback;
            fallback.__set_node_type(TExprNodeType::JSON_LITERAL);
            fallback.__set_type(destination_types[0]->to_thrift());
            fallback.__set_is_nullable(false);
            fallback.__set_num_children(0);
            TJsonLiteral literal;
            literal.__set_value("{}");
            fallback.__set_json_literal(literal);
            expression.nodes.push_back(std::move(fallback));
        }
        if (options.filter_on_payload) {
            // Save the payload slot before all destinations are rebound to the record.
            auto filter = params.expr_of_dest_slot.at(3);
            filter.nodes[0] =
                    load_conversion_node(make_nullable(std::make_shared<DataTypeUInt8>()));
            params.__set_pre_filter_exprs_list({filter});
        }
        if (options.raw_source_position >= 0) {
            share_load_source(&params, destination_types, options.raw_source_position);
        } else if (options.repeat_source) {
            // Multiple destination expressions share the FE's same immutable VARCHAR source.
            params.expr_of_dest_slot[3] = params.expr_of_dest_slot.at(2);
            params.dest_sid_to_src_sid_without_trans[3] = 0;
        }
        if (options.try_cast) {
            auto& node = params.expr_of_dest_slot.at(2).nodes[0];
            node.__set_node_type(TExprNodeType::TRY_CAST_EXPR);
            node.__set_is_cast_nullable(true);
            node.__set_opcode(TExprOpcode::TRY_CAST);
        }
        if (options.nested_array_cast) {
            auto& expression = params.expr_of_dest_slot.at(2);
            auto pop = load_conversion_node(destination_types[0], "array_popback");
            pop.fn.__set_arg_types({destination_types[0]->to_thrift()});
            expression.nodes.insert(expression.nodes.begin(), pop);
            auto filter = expression;
            auto present =
                    load_conversion_node(std::make_shared<DataTypeUInt8>(), "is_not_null_pred");
            present.__set_is_nullable(false);
            present.fn.__set_arg_types({destination_types[0]->to_thrift()});
            filter.nodes.insert(filter.nodes.begin(), present);
            params.__set_pre_filter_exprs_list({filter});
        }
        if (options.outer_cast) {
            auto& expression = params.expr_of_dest_slot.at(2);
            if (remove_nullable(destination_types[0])->get_primitive_type() == TYPE_VARIANT) {
                // FE's explicit parser returns a generic VARIANT before the sink applies column properties.
                const auto parsed_type =
                        make_nullable(std::make_shared<DataTypeVariant>())->to_thrift();
                expression.nodes[0].__set_type(parsed_type);
                expression.nodes[0].fn.__set_ret_type(parsed_type);
            }
            TExprNode cast;
            cast.__set_node_type(TExprNodeType::CAST_EXPR);
            cast.__set_type(destination_types[0]->to_thrift());
            cast.__set_is_nullable(true);
            cast.__set_num_children(1);
            expression.nodes.insert(expression.nodes.begin(), std::move(cast));
        }
        if (options.erase_direct_mapping) {
            params.dest_sid_to_src_sid_without_trans.clear();
        }
        FileScannerV2 scanner(&state, &profile, std::move(table));
        scanner._params = &params;
        scanner._is_load = true;
        scanner._io_ctx = std::make_shared<io::IOContext>();
        for (size_t i = 0; i < destination_types.size(); ++i) {
            format::ColumnDefinition column;
            column.name = LOAD_COLUMN_NAMES[i];
            column.identifier = Field::create_field<TYPE_STRING>(column.name);
            column.type = destination_types[i];
            scanner._projected_columns.push_back(column);
            output->insert({column.type->create_column(), column.type, column.name});
        }
        auto range = range_with_format("", TFileFormatType::FORMAT_AVRO);
        range.__set_file_type(TFileType::FILE_LOCAL);
        range.__set_path(path);
        range.__set_start_offset(0);
        range.__set_size(-1);
        range.__set_file_size(std::filesystem::file_size(path));
        RETURN_IF_ERROR(scanner._init_table_reader(range));
        format::SplitReadOptions split;
        split.current_range = range;
        split.current_split_format = format::FileFormat::AVRO;
        if (second_output != nullptr && options.next_file.empty()) {
            scanner._table_reader->set_batch_size(1);
        }
        RETURN_IF_ERROR(scanner._table_reader->prepare_split(split));
        bool eof = false;
        RETURN_IF_ERROR(scanner._table_reader->get_block(output, &eof));
        if (second_output != nullptr) {
            if (!options.next_file.empty()) {
                split.current_range.__set_path(options.next_file);
                split.current_range.__set_file_size(std::filesystem::file_size(options.next_file));
                RETURN_IF_ERROR(scanner._table_reader->prepare_split(split));
                eof = false;
            }
            *second_output = output->clone_empty();
            RETURN_IF_ERROR(scanner._table_reader->get_block(second_output, &eof));
        }
        return Status::OK();
    }

    void check_widened_record(const std::string& path, bool widen_to_double, bool added) {
        DataTypes types {make_nullable(std::make_shared<DataTypeString>()),
                         widen_to_double ? make_nullable(std::make_shared<DataTypeFloat64>())
                                         : make_nullable(std::make_shared<DataTypeInt64>())};
        Strings names {"blob", "n"};
        if (added) {
            types.push_back(make_nullable(std::make_shared<DataTypeString>()));
            names.emplace_back("added");
        }
        const auto type = make_nullable(std::make_shared<DataTypeStruct>(types, names));
        Block output;
        const auto status = read_load_file(path, type, false, &output, true);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        ASSERT_FALSE(output.get_by_position(0).column->is_null_at(0));
        const auto fields = (*output.get_by_position(0).column)[0].get<TYPE_STRUCT>();
        ASSERT_EQ(fields.size(), names.size());
        EXPECT_EQ(fields[0].get<TYPE_STRING>(), std::string("\xab\0", 2));
        if (widen_to_double) {
            EXPECT_EQ(fields[1].get<TYPE_DOUBLE>(), std::numeric_limits<int32_t>::max());
        } else {
            EXPECT_EQ(fields[1].get<TYPE_BIGINT>(), std::numeric_limits<int32_t>::max());
        }
        if (added) {
            EXPECT_TRUE(fields[2].is_null());
        }
    }

    static void check_cast_array(const Block& output, size_t i, const std::string& expected_bytes) {
        const auto& column = output.get_by_position(i).column;
        ASSERT_FALSE(column->is_null_at(0));
        const auto elements = (*column)[0].get<TYPE_ARRAY>();
        ASSERT_EQ(elements.size(), i == 0 ? 1 : 2);
        for (const auto& element : elements) {
            const auto& fields = element.get<TYPE_STRUCT>();
            EXPECT_EQ(fields[1].get<TYPE_STRING>(), expected_bytes);
            if (i == 0) {
                EXPECT_EQ(fields[0].get<TYPE_DECIMAL64>(), Decimal64(42));
            } else {
                EXPECT_EQ(fields[0].get<TYPE_STRING>(), "42");
            }
        }
    }

    void check_try_cast_binary_view(const std::string& path, const DataTypePtr& type, bool strict,
                                    bool outer_cast) {
        Block output;
        Block null_output;
        const auto status = read_load_destinations(
                path, {type, make_nullable(std::make_shared<DataTypeString>())},
                {.varbinary = true, .strict = strict, .try_cast = true, .outer_cast = outer_cast},
                &output, &null_output);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        ASSERT_FALSE(output.get_by_position(0).column->is_null_at(0));
        if (remove_nullable(type)->get_primitive_type() == TYPE_ARRAY) {
            ASSERT_NO_FATAL_FAILURE(expect_nullable_string_array(
                    (*output.get_by_position(0).column)[0], {std::string("\xab\0", 2), ""}));
        } else {
            EXPECT_EQ(type->to_string(*output.get_by_position(0).column, 0), R"(["0xAB00","0x"])");
        }
        ASSERT_EQ(null_output.rows(), 1);
        EXPECT_TRUE(null_output.get_by_position(0).column->is_null_at(0));
    }

    void check_explicit_variant_parser(bool strict, bool outer_cast) {
        const auto variant = make_nullable(std::make_shared<DataTypeVariant>(2048));
        Block output;
        const auto status =
                read_array_load({"O'Reilly", std::string("a\0\n\"b", 5)}, false, &output, variant,
                                strict, "parse_to_variant", false, outer_cast);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        ASSERT_FALSE(output.get_by_position(0).column->is_null_at(0));
        EXPECT_EQ(variant->to_string(*output.get_by_position(0).column, 0),
                  R"(["O'Reilly","a\u0000\n\"b"])");
    }

    void check_complex_source_null_default(const std::string& path, const DataTypePtr& type,
                                           bool strict) {
        Block present;
        Block explicit_null;
        const auto status = read_load_destinations(
                path, {type, make_nullable(std::make_shared<DataTypeString>())},
                {.strict = strict, .fe_null_defaults = true}, &present, &explicit_null);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(present.rows(), 1);
        ASSERT_FALSE(present.get_by_position(0).column->is_null_at(0));
        EXPECT_EQ(type->to_string(*present.get_by_position(0).column, 0), R"(["O'Reilly"])");
        ASSERT_EQ(explicit_null.rows(), 1);
        EXPECT_TRUE(explicit_null.get_by_position(0).column->is_null_at(0));
    }

    void check_jsonb_array_load(const std::string& parser) {
        Block output;
        const auto type = make_nullable(std::make_shared<DataTypeJsonb>());
        const auto status = read_array_load({"O'Reilly"}, false, &output, type, false, parser);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        const auto& result = output.get_by_position(0);
        ASSERT_FALSE(result.column->is_null_at(0));
        EXPECT_EQ(result.type->to_string(*result.column, 0), R"(["O'Reilly"])");
    }

    Status read_source(const std::string& zone, const std::vector<int64_t>& micros,
                       bool load_source, Block* output) {
        state.set_timezone(zone);
        const auto path = (temp.path() / "timestamps.avro").string();
        const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
          "fields":[{"name":"instant","type":{"type":"long","logicalType":"timestamp-micros"}},
          {"name":"payload","type":{"type":"record","name":"p","fields":[
            {"name":"instant","type":{"type":"long","logicalType":"timestamp-micros"}}]}}]})");
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
            for (const auto value : micros) {
                ::avro::GenericDatum datum(schema);
                auto& record = datum.value<::avro::GenericRecord>();
                record.fieldAt(0).value<int64_t>() = value;
                record.fieldAt(1).value<::avro::GenericRecord>().fieldAt(0).value<int64_t>() =
                        value;
                writer.write(datum);
            }
            writer.close();
        }
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_LOCAL);
        params.__set_format_type(TFileFormatType::FORMAT_AVRO);
        params.__set_enable_mapping_timestamp_tz(true);
        std::unique_ptr<format::ITableReader> table = std::make_unique<format::NativeTableReader>();
        if (load_source) {
            RETURN_IF_ERROR(configure_load(&params, &table));
        }
        FileScannerV2 scanner(&state, &profile, std::move(table));
        scanner._params = &params;
        scanner._is_load = load_source;
        scanner._io_ctx = std::make_shared<io::IOContext>();
        for (const auto* name : {"instant", "payload"}) {
            format::ColumnDefinition column;
            column.name = name;
            column.identifier = Field::create_field<TYPE_STRING>(name);
            column.type = make_nullable(std::make_shared<DataTypeString>());
            scanner._projected_columns.push_back(column);
            output->insert({column.type->create_column(), column.type, name});
        }
        auto range = range_with_format("", TFileFormatType::FORMAT_AVRO);
        range.__set_file_type(TFileType::FILE_LOCAL);
        range.__set_path(path);
        range.__set_start_offset(0);
        range.__set_size(-1);
        range.__set_file_size(std::filesystem::file_size(path));
        RETURN_IF_ERROR(scanner._init_table_reader(range));
        format::SplitReadOptions split;
        split.current_range = range;
        split.current_split_format = format::FileFormat::AVRO;
        RETURN_IF_ERROR(scanner._table_reader->prepare_split(split));
        bool eof = false;
        return scanner._table_reader->get_block(output, &eof);
    }

    Status cast_source(const Block& source, size_t index, DataTypePtr target, ColumnPtr* output) {
        const auto& input = source.get_by_position(index);
        Block block {{input}};
        auto expr = format::Cast::create_shared(make_nullable(target));
        expr->add_child(VSlotRef::create_shared(0, 0, -1, input.type, input.name));
        auto context = VExprContext::create_shared(expr);
        RETURN_IF_ERROR(context->prepare(&state, RowDescriptor()));
        RETURN_IF_ERROR(context->open(&state));
        Defer close([&] { context->close(); });
        int result = -1;
        RETURN_IF_ERROR(context->execute(&block, &result));
        *output = block.get_by_position(result).column;
        return Status::OK();
    }

    void expect_zoned_destinations(const Block& source, const std::vector<std::string>& expected) {
        ColumnPtr instant;
        ASSERT_TRUE(
                cast_source(source, 0, std::make_shared<DataTypeTimeStampTz>(6), &instant).ok());
        ColumnPtr nested;
        ASSERT_TRUE(
                cast_source(
                        source, 1,
                        std::make_shared<DataTypeStruct>(
                                DataTypes {make_nullable(std::make_shared<DataTypeTimeStampTz>(6))},
                                Strings {"instant"}),
                        &nested)
                        .ok());
        for (size_t row = 0; row < 2; ++row) {
            ASSERT_FALSE(instant->is_null_at(row));
            EXPECT_EQ((*instant)[row].get<TYPE_TIMESTAMPTZ>().to_string(cctz::utc_time_zone(), 6),
                      expected[row]);
            ASSERT_FALSE(nested->is_null_at(row));
            EXPECT_EQ((*nested)[row].get<TYPE_STRUCT>()[0].get<TYPE_TIMESTAMPTZ>().to_string(
                              cctz::utc_time_zone(), 6),
                      expected[row]);
        }
    }

    test::ScopedTempDirectory temp {"avro_load_source"};
    ObjectPool pool;
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile {"avro_load_source"};
};

TEST_F(AvroLoadSourceTest, ZonedDestinationsRetainBothInstantsAcrossTheDstFold) {
    Block source;
    ASSERT_TRUE(
            read_source("America/New_York", {1730611800000000LL, 1730615400000000LL}, true, &source)
                    .ok());
    ASSERT_EQ(source.rows(), 2);
    const std::vector<std::string> expected {"2024-11-03 05:30:00.000000+00:00",
                                             "2024-11-03 06:30:00.000000+00:00"};
    for (size_t row = 0; row < 2; ++row) {
        EXPECT_EQ((*source.get_by_position(0).column)[row].get<TYPE_STRING>(), expected[row]);
        EXPECT_NE((*source.get_by_position(1).column)[row].get<TYPE_STRING>().find(expected[row]),
                  std::string::npos);
    }
    expect_zoned_destinations(source, expected);
}

TEST_F(AvroLoadSourceTest, NestedStringElementsRemainExactThroughStrictLoadDestinations) {
    Block output;
    const std::string value = R"(a","b)";
    const auto status = read_array_load({value}, false, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    const auto array = (*output.get_by_position(0).column)[0].get<TYPE_ARRAY>();
    ASSERT_EQ(array.size(), 1);
    EXPECT_EQ(array[0].get<TYPE_STRING>(), value);
    EXPECT_EQ(output.get_by_position(1).column->get_data_at(0).to_string(), R"(scalar\"value)");
}

TEST_F(AvroLoadSourceTest, VariantDestinationPreservesApostrophesThroughTheRealLoadParser) {
    Block output;
    const auto type = make_nullable(std::make_shared<DataTypeVariant>());
    const auto status = read_array_load({"O'Reilly"}, false, &output, type, false);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    const auto& result = output.get_by_position(0).column;
    ASSERT_FALSE(result->is_null_at(0));
    const auto& variant = assert_cast<const ColumnVariantV2&>(*remove_nullable(result));
    struct StringWriter {
        void write(const char* data, size_t size) { value.append(data, size); }
        std::string value;
    } writer;
    to_json(variant.get_value_ref(0), writer, VariantJsonFormatOptions {});
    EXPECT_EQ(writer.value, R"(["O'Reilly"])");
}

TEST_F(AvroLoadSourceTest, NestedBinaryIsLosslessJsonThroughVariantLoad) {
    for (const bool fixed : {false, true}) {
        for (const bool strict : {false, true}) {
            const auto path = (temp.path() / "binary_json.avro").string();
            const auto shape = ::avro::compileJsonSchemaFromString(
                    std::string(R"({"type":"record","name":"r","fields":[{"name":"instant",
                      "type":{"type":"array","items":)") +
                    (fixed ? R"({"type":"fixed","name":"token","size":2})" : R"("bytes")") +
                    R"(}},{"name":"payload","type":"string"}]})");
            {
                ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), shape);
                ::avro::GenericDatum datum(shape);
                auto& items = datum.value<::avro::GenericRecord>()
                                      .fieldAt(0)
                                      .value<::avro::GenericArray>()
                                      .value();
                ::avro::GenericDatum value(shape.root()->leafAt(0)->leafAt(0));
                if (fixed) {
                    value.value<::avro::GenericFixed>().value() = {0xab, 0x00};
                } else {
                    value.value<std::vector<uint8_t>>() = {0xab, 0x00};
                }
                items.push_back(std::move(value));
                writer.write(datum);
                writer.close();
            }
            Block output;
            const auto variant = make_nullable(std::make_shared<DataTypeVariant>());
            const auto status = read_load_destinations(
                    path, {variant, make_nullable(std::make_shared<DataTypeString>())},
                    {.varbinary = true, .strict = strict}, &output);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(output.rows(), 1);
            const auto& result = output.get_by_position(0).column;
            ASSERT_FALSE(result->is_null_at(0)) << "fixed=" << fixed << " strict=" << strict;
            const auto& parsed = assert_cast<const ColumnVariantV2&>(*remove_nullable(result));
            struct StringWriter {
                void write(const char* data, size_t size) { value.append(data, size); }
                std::string value;
            } actual;
            to_json(parsed.get_value_ref(0), actual, VariantJsonFormatOptions {});
            EXPECT_EQ(actual.value, R"(["0xAB00"])");
        }
    }
}

TEST_F(AvroLoadSourceTest, JsonTypedAndRawAliasesPreserveBothBatchesInEitherOrder) {
    const auto path = (temp.path() / "shared_json.avro").string();
    const auto shape = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"array","items":"string"}},
        {"name":"payload","type":"string"}]})");
    const std::vector<std::string> values {"O'Reilly", std::string("a\0\n\"b", 5)};
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), shape);
        for (const auto& value : values) {
            ::avro::GenericDatum datum(shape);
            datum.value<::avro::GenericRecord>()
                    .fieldAt(0)
                    .value<::avro::GenericArray>()
                    .value()
                    .emplace_back(value);
            writer.write(datum);
        }
        writer.close();
    }
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    const auto array = make_nullable(std::make_shared<DataTypeArray>(text));
    const auto variant = make_nullable(std::make_shared<DataTypeVariant>());
    const std::vector<std::string> expected_json {R"(["O'Reilly"])", R"(["a\u0000\n\"b"])"};
    const std::vector<std::string> expected_raw {R"(["O\'Reilly"])",
                                                 std::string("[\"a\0\n\\\"b\"]", 10)};
    for (const bool strict : {false, true}) {
        for (const bool raw_first : {false, true}) {
            const DataTypes types =
                    raw_first ? DataTypes {text, variant, array} : DataTypes {array, variant, text};
            const int raw = raw_first ? 0 : 2;
            const size_t typed = raw_first ? 2 : 0;
            Block first;
            Block second;
            const auto status = read_load_destinations(
                    path, types,
                    {.strict = strict, .raw_source_position = raw, .erase_direct_mapping = true},
                    &first, &second);
            ASSERT_TRUE(status.ok()) << status;
            // Reading the next physical batch must not mutate a retained typed or raw alias.
            for (size_t row = 0; row < values.size(); ++row) {
                const auto& output = row == 0 ? first : second;
                ASSERT_EQ(output.rows(), 1);
                ASSERT_NO_FATAL_FAILURE(expect_nullable_string_array(
                        (*output.get_by_position(typed).column)[0], {values[row]}));
                ASSERT_FALSE(output.get_by_position(1).column->is_null_at(0));
                const auto& parsed = assert_cast<const ColumnVariantV2&>(
                        *remove_nullable(output.get_by_position(1).column));
                struct Writer {
                    void write(const char* data, size_t size) { value.append(data, size); }
                    std::string value;
                } actual;
                to_json(parsed.get_value_ref(0), actual, VariantJsonFormatOptions {});
                EXPECT_EQ(actual.value, expected_json[row]);
                EXPECT_EQ(output.get_by_position(raw).column->get_data_at(0).to_string(),
                          expected_raw[row]);
            }
        }
    }
}

TEST_F(AvroLoadSourceTest, JsonbDestinationCastPreservesNestedStrings) {
    ASSERT_NO_FATAL_FAILURE(check_jsonb_array_load(""));
}

TEST_F(AvroLoadSourceTest, ExplicitStrictVariantParserUsesJsonView) {
    for (const bool strict : {false, true}) {
        for (const bool outer_cast : {false, true}) {
            ASSERT_NO_FATAL_FAILURE(check_explicit_variant_parser(strict, outer_cast));
        }
    }
}

TEST_F(AvroLoadSourceTest, TryCastPreservesNestedBinaryAndJsonViews) {
    const auto path = (temp.path() / "try_cast.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":["null",{"type":"array","items":"bytes"}]},
        {"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        for (const bool null_value : {false, true}) {
            ::avro::GenericDatum datum(schema);
            auto& source = datum.value<::avro::GenericRecord>().fieldAt(0);
            source.selectBranch(null_value ? 0 : 1);
            if (!null_value) {
                auto& values = source.value<::avro::GenericArray>().value();
                values.emplace_back(std::vector<uint8_t> {0xab, 0});
                values.emplace_back(std::vector<uint8_t> {});
            }
            writer.write(datum);
        }
        writer.close();
    }
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    const auto array = make_nullable(std::make_shared<DataTypeArray>(text));
    const auto json = make_nullable(std::make_shared<DataTypeJsonb>());
    for (const bool strict : {false, true}) {
        for (const auto& type : DataTypes {array, json}) {
            for (const bool outer_cast : {false, true}) {
                ASSERT_NO_FATAL_FAILURE(check_try_cast_binary_view(path, type, strict, outer_cast));
            }
        }
    }
}

TEST_F(AvroLoadSourceTest, TryCastJsonUsesJsonViewForNestedStrings) {
    const auto json = make_nullable(std::make_shared<DataTypeJsonb>());
    for (const bool strict : {false, true}) {
        Block output;
        const auto status = read_array_load({"O'Reilly"}, false, &output, json, strict, {}, true);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        ASSERT_FALSE(output.get_by_position(0).column->is_null_at(0));
        EXPECT_EQ(json->to_string(*output.get_by_position(0).column, 0), R"(["O'Reilly"])");
    }
}

TEST_F(AvroLoadSourceTest, JsonbErrorToNullParserPreservesNestedStrings) {
    ASSERT_NO_FATAL_FAILURE(check_jsonb_array_load("jsonb_parse_error_to_null"));
}

TEST_F(AvroLoadSourceTest, JsonbErrorToValueParserDoesNotReplaceTheArrayWithAnEmptyObject) {
    ASSERT_NO_FATAL_FAILURE(check_jsonb_array_load("jsonb_parse_error_to_value"));
}

TEST_F(AvroLoadSourceTest, PresentNullableComplexSourceIgnoresFeNullFallbackForViewSelection) {
    const auto path = (temp.path() / "defaults.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":["null",{"type":"array","items":"string"}]},
        {"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        for (const bool null_value : {false, true}) {
            ::avro::GenericDatum datum(schema);
            auto& array = datum.value<::avro::GenericRecord>().fieldAt(0);
            array.selectBranch(null_value ? 0 : 1);
            if (!null_value) {
                array.value<::avro::GenericArray>().value().emplace_back(std::string("O'Reilly"));
            }
            writer.write(datum);
        }
        writer.close();
    }
    for (const bool strict : {false, true}) {
        for (const auto& type :
             DataTypes {make_nullable(std::make_shared<DataTypeVariant>()),
                        make_nullable(std::make_shared<DataTypeArray>(
                                make_nullable(std::make_shared<DataTypeString>())))}) {
            ASSERT_NO_FATAL_FAILURE(check_complex_source_null_default(path, type, strict));
        }
    }
}

TEST_F(AvroLoadSourceTest, JsonViewPreservesBooleanAndNonfiniteNumericLeaves) {
    for (const std::string item_type : {"boolean", "float", "double"}) {
        const auto path = (temp.path() / (item_type + ".avro")).string();
        const auto schema = ::avro::compileJsonSchemaFromString(
                R"({"type":"record","name":"r","fields":[{"name":"instant","type":{"type":"array","items":")" +
                item_type + R"("}},{"name":"payload","type":"string"}]})");
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
            ::avro::GenericDatum datum(schema);
            auto& values = datum.value<::avro::GenericRecord>()
                                   .fieldAt(0)
                                   .value<::avro::GenericArray>()
                                   .value();
            if (item_type == "boolean") {
                values.emplace_back(true);
                values.emplace_back(false);
            } else {
                for (const double value : {1.5, std::numeric_limits<double>::quiet_NaN(),
                                           std::numeric_limits<double>::infinity(),
                                           -std::numeric_limits<double>::infinity()}) {
                    if (item_type == "float") {
                        values.emplace_back(static_cast<float>(value));
                    } else {
                        values.emplace_back(value);
                    }
                }
            }
            writer.write(datum);
            writer.close();
        }
        for (const auto& type : DataTypes {make_nullable(std::make_shared<DataTypeVariant>()),
                                           make_nullable(std::make_shared<DataTypeJsonb>())}) {
            Block output;
            const auto status = read_load_destinations(
                    path, {type, make_nullable(std::make_shared<DataTypeString>())},
                    {.strict = false}, &output);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(output.rows(), 1);
            ASSERT_FALSE(output.get_by_position(0).column->is_null_at(0)) << item_type;
            EXPECT_EQ(type->to_string(*output.get_by_position(0).column, 0),
                      item_type == "boolean" ? "[true,false]"
                                             : R"([1.5,"NaN","Infinity","-Infinity"])");
        }
    }
}

TEST_F(AvroLoadSourceTest, JsonParserRetainsItsSecondArgumentWhenTheSourceIsRebound) {
    const auto path = (temp.path() / "fallback.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"array","items":"string"}},
        {"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        datum.value<::avro::GenericRecord>()
                .fieldAt(0)
                .value<::avro::GenericArray>()
                .value()
                .emplace_back(std::string("O'Reilly"));
        writer.write(datum);
        writer.close();
    }
    const auto type = make_nullable(std::make_shared<DataTypeJsonb>());
    for (const bool outer_cast : {false, true}) {
        Block output;
        const auto status = read_load_destinations(
                path, {type, make_nullable(std::make_shared<DataTypeString>())},
                {.strict = false,
                 .json_parser = "json_parse_error_to_value",
                 .parser_fallback = true,
                 .outer_cast = outer_cast},
                &output);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        ASSERT_FALSE(output.get_by_position(0).column->is_null_at(0));
        EXPECT_EQ(type->to_string(*output.get_by_position(0).column, 0), R"(["O'Reilly"])");
    }
}

TEST_F(AvroLoadSourceTest, ScalarBinaryAndBooleanUseJsonValues) {
    const auto path = (temp.path() / "scalars.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":["null","bytes"]},{"name":"payload","type":"boolean"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& record = datum.value<::avro::GenericRecord>();
        record.fieldAt(0).selectBranch(1);
        record.fieldAt(0).value<std::vector<uint8_t>>() = {0xab, 0};
        record.fieldAt(1).value<bool>() = true;
        writer.write(datum);
        record.fieldAt(0).value<std::vector<uint8_t>>().clear();
        record.fieldAt(1).value<bool>() = false;
        writer.write(datum);
        record.fieldAt(0).selectBranch(0);
        writer.write(datum);
        writer.close();
    }
    const auto variant = make_nullable(std::make_shared<DataTypeVariant>());
    for (const bool strict : {false, true}) {
        Block output;
        const auto status = read_load_destinations(
                path, {variant, variant}, {.strict = strict, .fe_null_defaults = true}, &output);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 3);
        const auto& bytes = output.get_by_position(0).column;
        const auto& flag = output.get_by_position(1).column;
        EXPECT_EQ(variant->to_string(*bytes, 0), "0xAB00");
        EXPECT_EQ(variant->to_string(*bytes, 1), "0x");
        EXPECT_TRUE(bytes->is_null_at(2));
        EXPECT_EQ(variant->to_string(*flag, 0), "true");
        EXPECT_EQ(variant->to_string(*flag, 1), "false");
    }
}

TEST_F(AvroLoadSourceTest, ReorderedStructRetainsBytesAndIndependentAliases) {
    const auto path = (temp.path() / "reorder.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":["null",{"type":"record","name":"p","fields":[
        {"name":"blob","type":"bytes"},{"name":"n","type":"int"}]}]},
        {"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& field = datum.value<::avro::GenericRecord>().fieldAt(0);
        field.selectBranch(1);
        auto& record = field.value<::avro::GenericRecord>();
        record.fieldAt(0).value<std::vector<uint8_t>>() = {0xab, 0};
        record.fieldAt(1).value<int32_t>() = 42;
        writer.write(datum);
        field.selectBranch(0);
        writer.write(datum);
        writer.close();
    }
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    const auto number = make_nullable(std::make_shared<DataTypeInt64>());
    const auto reordered = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {number, text}, Strings {"n", "blob"}));
    const auto original = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {text, number}, Strings {"blob", "n"}));
    Block output;
    const auto status = read_load_destinations(path, {reordered, original, text},
                                               {.raw_source_position = 2}, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 2);
    for (size_t i = 0; i < 2; ++i) {
        const auto& column = output.get_by_position(i).column;
        ASSERT_FALSE(column->is_null_at(0));
        const auto fields = (*column)[0].get<TYPE_STRUCT>();
        EXPECT_EQ(fields[i].get<TYPE_BIGINT>(), 42);
        EXPECT_EQ(fields[1 - i].get<TYPE_STRING>(), std::string("\xab\0", 2));
        EXPECT_TRUE(column->is_null_at(1));
    }
    EXPECT_EQ(output.get_by_position(2).column->get_data_at(0).to_string(),
              R"({"blob":0xAB00, "n":42})");
}

TEST_F(AvroLoadSourceTest, WidenedMapKeepsLastValueWithoutChangingRawAlias) {
    const auto path = (temp.path() / "widen_map.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"map","values":"int"}},
                {"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& entries =
                datum.value<::avro::GenericRecord>().fieldAt(0).value<::avro::GenericMap>().value();
        entries.emplace_back("k", ::avro::GenericDatum(int32_t {1}));
        entries.emplace_back("k", ::avro::GenericDatum(int32_t {2}));
        writer.write(datum);
        writer.close();
    }
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    const auto map = make_nullable(
            std::make_shared<DataTypeMap>(text, make_nullable(std::make_shared<DataTypeInt64>())));
    Block output;
    const auto status =
            read_load_destinations(path, {map, text}, {.raw_source_position = 1}, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    const auto entries = (*output.get_by_position(0).column)[0].get<TYPE_MAP>();
    ASSERT_EQ(entries[1].get<TYPE_ARRAY>().size(), 1);
    EXPECT_EQ(entries[1].get<TYPE_ARRAY>()[0].get<TYPE_BIGINT>(), 2);
    EXPECT_EQ(output.get_by_position(1).column->get_data_at(0).to_string(), R"({"k":1, "k":2})");
}

TEST_F(AvroLoadSourceTest, ReorderedStructKeepsLastMapValueWithoutChangingRawAlias) {
    const auto path = (temp.path() / "reorder_map.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"record","name":"p","fields":[
        {"name":"m","type":{"type":"map","values":"int"}},{"name":"blob","type":"bytes"}]}},
        {"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& record =
                datum.value<::avro::GenericRecord>().fieldAt(0).value<::avro::GenericRecord>();
        auto& entries = record.fieldAt(0).value<::avro::GenericMap>().value();
        entries.emplace_back("k", ::avro::GenericDatum(int32_t {1}));
        entries.emplace_back("k", ::avro::GenericDatum(int32_t {2}));
        record.fieldAt(1).value<std::vector<uint8_t>>() = {0xab, 0};
        writer.write(datum);
        writer.close();
    }
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    const auto map = make_nullable(
            std::make_shared<DataTypeMap>(text, make_nullable(std::make_shared<DataTypeInt32>())));
    const auto type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {text, map}, Strings {"blob", "m"}));
    Block output;
    const auto status =
            read_load_destinations(path, {type, text}, {.raw_source_position = 1}, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    const auto fields = (*output.get_by_position(0).column)[0].get<TYPE_STRUCT>();
    EXPECT_EQ(fields[0].get<TYPE_STRING>(), std::string("\xab\0", 2));
    const auto entries = fields[1].get<TYPE_MAP>();
    ASSERT_EQ(entries[0].get<TYPE_ARRAY>().size(), 1);
    EXPECT_EQ(entries[0].get<TYPE_ARRAY>()[0].get<TYPE_STRING>(), "k");
    EXPECT_EQ(entries[1].get<TYPE_ARRAY>()[0].get<TYPE_INT>(), 2);
    EXPECT_EQ(output.get_by_position(1).column->get_data_at(0).to_string(),
              R"({"m":{"k":1, "k":2}, "blob":0xAB00})");
}

void check_typed_duplicate_key(const Block& block, size_t i, int expected) {
    const auto fields = (*block.get_by_position(i).column)[0].get<TYPE_STRUCT>();
    EXPECT_EQ(fields[1 - i].get<TYPE_INT>(), expected);
    const auto array = fields[i].get<TYPE_ARRAY>();
    ASSERT_EQ(array.size(), 1);
    const auto map = array[0].get<TYPE_MAP>();
    ASSERT_EQ(map[0].get<TYPE_ARRAY>().size(), 1);
    EXPECT_EQ(map[0].get<TYPE_ARRAY>()[0].get<TYPE_STRING>(), "k");
    ASSERT_EQ(map[1].get<TYPE_ARRAY>().size(), 1);
    EXPECT_EQ(map[1].get<TYPE_ARRAY>()[0].get<TYPE_INT>(), expected);
}

void check_duplicate_key_views(const Block& block, int expected) {
    ASSERT_EQ(block.rows(), 1);
    for (size_t i = 0; i < 2; ++i) {
        check_typed_duplicate_key(block, i, expected);
    }
    EXPECT_EQ(block.get_by_position(2).column->get_data_at(0).to_string(),
              fmt::format(R"({{"items":[{{"k":0, "k":{}}}], "n":{}}})", expected, expected));
}

TEST_F(AvroLoadSourceTest, NestedDuplicateKeysStayIndependentAcrossBatchesAndFilteredSplits) {
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"record","name":"p","fields":[
        {"name":"items","type":{"type":"array","items":{"type":"map","values":"int"}}},
        {"name":"n","type":"int"}]}},{"name":"payload","type":"string"}]})");
    const auto first = (temp.path() / "first.avro").string();
    const auto second = (temp.path() / "second.avro").string();
    int32_t value = 0;
    for (const auto& path : {first, second}) {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        for (const auto* keep : {"0", "1"}) {
            ::avro::GenericDatum datum(schema);
            auto& row = datum.value<::avro::GenericRecord>();
            row.fieldAt(1).value<std::string>() = keep;
            auto& record = row.fieldAt(0).value<::avro::GenericRecord>();
            record.fieldAt(1).value<int32_t>() = ++value;
            auto& items = record.fieldAt(0).value<::avro::GenericArray>().value();
            items.emplace_back(schema.root()->leafAt(0)->leafAt(0)->leafAt(0));
            auto& map = items.back().value<::avro::GenericMap>().value();
            map.emplace_back("k", ::avro::GenericDatum(int32_t {0}));
            map.emplace_back("k", ::avro::GenericDatum(value));
            writer.write(datum);
        }
        writer.close();
    }

    const auto text = make_nullable(std::make_shared<DataTypeString>());
    const auto number = make_nullable(std::make_shared<DataTypeInt32>());
    const auto items = make_nullable(std::make_shared<DataTypeArray>(
            make_nullable(std::make_shared<DataTypeMap>(text, number))));
    const auto original = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {items, number}, Strings {"items", "n"}));
    const auto reordered = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {number, items}, Strings {"n", "items"}));
    for (bool filtered : {false, true}) {
        SCOPED_TRACE(filtered);
        Block blocks[2];
        const auto status = read_load_destinations(first, {original, reordered, text},
                                                   {.raw_source_position = 2,
                                                    .filter_on_payload = filtered,
                                                    .next_file = filtered ? second : ""},
                                                   &blocks[0], &blocks[1]);
        ASSERT_TRUE(status.ok()) << status;
        // Check the retained first block after reusing the reader for a batch or a new file.
        int expected = filtered ? 2 : 1;
        for (const auto& block : blocks) {
            check_duplicate_key_views(block, expected);
            expected += filtered ? 2 : 1;
        }
    }
}

TEST_F(AvroLoadSourceTest, ReorderStructUnderArrayAndMapPreservesOffsets) {
    const auto path = (temp.path() / "containers.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"array","items":{"type":"map","values":
        {"type":"record","name":"p","fields":[{"name":"blob","type":"bytes"},
        {"name":"n","type":"int"}]}}}},{"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& array = datum.value<::avro::GenericRecord>()
                              .fieldAt(0)
                              .value<::avro::GenericArray>()
                              .value();
        writer.write(datum);
        const auto& map_schema = schema.root()->leafAt(0)->leafAt(0);
        array.emplace_back(map_schema);
        array.emplace_back(map_schema);
        auto& map = array.back().value<::avro::GenericMap>().value();
        map.emplace_back("key", ::avro::GenericDatum(map_schema->leafAt(1)));
        auto& record = map.back().second.value<::avro::GenericRecord>();
        record.fieldAt(0).value<std::vector<uint8_t>>() = {0xab, 0};
        record.fieldAt(1).value<int32_t>() = 42;
        writer.write(datum);
        writer.close();
    }
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    const auto record = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {make_nullable(std::make_shared<DataTypeInt32>()), text},
            Strings {"n", "blob"}));
    const auto map = make_nullable(std::make_shared<DataTypeMap>(text, record));
    const auto type = make_nullable(std::make_shared<DataTypeArray>(map));
    Block output;
    const auto status = read_load_file(path, type, false, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 2);
    const auto& column = *output.get_by_position(0).column;
    EXPECT_TRUE(column[0].get<TYPE_ARRAY>().empty());
    const auto array = column[1].get<TYPE_ARRAY>();
    ASSERT_EQ(array.size(), 2);
    EXPECT_TRUE(array[0].get<TYPE_MAP>()[0].get<TYPE_ARRAY>().empty());
    const auto entries = array[1].get<TYPE_MAP>();
    ASSERT_EQ(entries[0].get<TYPE_ARRAY>().size(), 1);
    EXPECT_EQ(entries[0].get<TYPE_ARRAY>()[0].get<TYPE_STRING>(), "key");
    const auto fields = entries[1].get<TYPE_ARRAY>()[0].get<TYPE_STRUCT>();
    EXPECT_EQ(fields[0].get<TYPE_INT>(), 42);
    EXPECT_EQ(fields[1].get<TYPE_STRING>(), std::string("\xab\0", 2));
}

TEST_F(AvroLoadSourceTest, SafeWideningOfASiblingRetainsNestedBinaryBytes) {
    const auto path = (temp.path() / "widen.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"record","name":"p","fields":[
        {"name":"blob","type":"bytes"},{"name":"n","type":"int"}]}},
        {"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& record =
                datum.value<::avro::GenericRecord>().fieldAt(0).value<::avro::GenericRecord>();
        record.fieldAt(0).value<std::vector<uint8_t>>() = {0xab, 0};
        record.fieldAt(1).value<int32_t>() = std::numeric_limits<int32_t>::max();
        writer.write(datum);
        writer.close();
    }
    for (bool widen_to_double : {false, true}) {
        for (bool added : {false, true}) {
            SCOPED_TRACE(widen_to_double);
            SCOPED_TRACE(added);
            ASSERT_NO_FATAL_FAILURE(check_widened_record(path, widen_to_double, added));
        }
    }
}

TEST_F(AvroLoadSourceTest, TextCastPreservesNestedBytesWithoutChangingRawAlias) {
    const auto path = (temp.path() / "complex_cast.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"array","items":{"type":"record","name":"p","fields":[
        {"name":"blob","type":"bytes"},{"name":"n","type":"int"}]}}},
        {"name":"payload","type":"string"}]})");
    const std::vector<uint8_t> bytes {0xab, 0, 34, 39, 92, 44, 125};
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& array = datum.value<::avro::GenericRecord>()
                              .fieldAt(0)
                              .value<::avro::GenericArray>()
                              .value();
        ::avro::GenericDatum element(schema.root()->leafAt(0)->leafAt(0));
        auto& record = element.value<::avro::GenericRecord>();
        record.fieldAt(0).value<std::vector<uint8_t>>() = bytes;
        record.fieldAt(1).value<int32_t>() = 42;
        array.push_back(element);
        array.push_back(element);
        writer.write(datum);
        writer.close();
    }
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    const auto decimal = make_nullable(std::make_shared<DataTypeDecimal64>(10, 0));
    const auto array_of = [&](const DataTypePtr& number) {
        return make_nullable(
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeStruct>(
                        DataTypes {number, text}, Strings {"n", "blob"}))));
    };
    for (bool strict : {false, true}) {
        Block output;
        const auto status = read_load_destinations(path, {array_of(decimal), array_of(text), text},
                                                   {.varbinary = true,
                                                    .strict = strict,
                                                    .raw_source_position = 2,
                                                    .nested_array_cast = true,
                                                    .try_cast = true},
                                                   &output);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        const std::string expected_bytes(bytes.begin(), bytes.end());
        for (size_t i = 0; i < 2; ++i) {
            ASSERT_NO_FATAL_FAILURE(check_cast_array(output, i, expected_bytes));
        }
        EXPECT_NE(output.get_by_position(2).column->get_data_at(0).to_string().find(
                          "0xAB0022275C2C7D"),
                  std::string::npos);
    }
}

TEST_F(AvroLoadSourceTest, ScalarDateAndNonFiniteValuesUseJsonSpelling) {
    const auto path = (temp.path() / "scalars.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
        "fields":[{"name":"instant","type":{"type":"int","logicalType":"date"}},
                  {"name":"payload","type":"double"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& record = datum.value<::avro::GenericRecord>();
        record.fieldAt(0).value<int32_t>() = 0;
        for (double d :
             {1.5, std::numeric_limits<double>::quiet_NaN(),
              std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity()}) {
            record.fieldAt(1).value<double>() = d;
            writer.write(datum);
        }
        writer.close();
    }
    const auto variant = make_nullable(std::make_shared<DataTypeVariant>());
    for (const bool strict : {false, true}) {
        SCOPED_TRACE(strict);
        Block output;
        const auto status = read_load_destinations(
                path, {variant, variant}, {.strict = strict, .fe_null_defaults = true}, &output);
        ASSERT_TRUE(status.ok()) << status;
        const std::vector<std::string> expected {"1.5", "NaN", "Infinity", "-Infinity"};
        ASSERT_EQ(output.rows(), expected.size());
        for (size_t i = 0; i < output.rows(); ++i) {
            SCOPED_TRACE(i);
            const auto& day = output.get_by_position(0).column;
            const auto& d = output.get_by_position(1).column;
            ASSERT_FALSE(day->is_null_at(i));
            ASSERT_FALSE(d->is_null_at(i));
            EXPECT_EQ(variant->to_string(*day, i), "1970-01-01");
            EXPECT_EQ(variant->to_string(*d, i), expected[i]);
        }
    }
}

TEST_F(AvroLoadSourceTest, NestedVariantParserRetainsBooleanType) {
    const auto path = (temp.path() / "bool.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
        "fields":[{"name":"instant","type":"boolean"},{"name":"payload","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& record = datum.value<::avro::GenericRecord>();
        for (bool b : {true, false}) {
            record.fieldAt(0).value<bool>() = b;
            writer.write(datum);
        }
        writer.close();
    }
    const auto variant = make_nullable(std::make_shared<DataTypeVariant>());
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    Block output;
    const auto status =
            read_load_destinations(path, {variant, text}, {.nested_variant_type = true}, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 2);
    for (size_t i = 0; i < 2; ++i) {
        EXPECT_EQ(variant->to_string(*output.get_by_position(0).column, i),
                  i == 0 ? "true" : "false");
        EXPECT_EQ(text->to_string(*output.get_by_position(1).column, i), "bool");
    }
}

TEST_F(AvroLoadSourceTest, ProlepticDatesMatchDorisCalendarBoundaries) {
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
        "fields":[{"name":"instant","type":{"type":"int","logicalType":"date"}},
                  {"name":"payload","type":"string"}]})");
    const auto text = make_nullable(std::make_shared<DataTypeString>());
    for (auto [day, expected] :
         std::vector<std::pair<int32_t, std::string>> {{-719528, "0000-01-01"},
                                                       {-719527, "0000-01-02"},
                                                       {-719470, "0000-02-28"},
                                                       {-719469, ""},
                                                       {-719468, "0000-03-01"},
                                                       {0, "1970-01-01"},
                                                       {2932896, "9999-12-31"}}) {
        SCOPED_TRACE(day);
        const auto path = (temp.path() / (std::to_string(day) + ".avro")).string();
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
            ::avro::GenericDatum datum(schema);
            auto& record = datum.value<::avro::GenericRecord>();
            record.fieldAt(0).value<int32_t>() = day;
            writer.write(datum);
            writer.close();
        }
        Block output;
        const auto status = read_load_file(path, text, false, &output);
        if (expected.empty()) {
            EXPECT_FALSE(status.ok());
        } else {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(output.rows(), 1);
            EXPECT_EQ(text->to_string(*output.get_by_position(0).column, 0), expected);
        }
    }
}

TEST_F(AvroLoadSourceTest, TimestampAndUuidAreVariantStrings) {
    state.set_timezone("UTC");
    const auto path = (temp.path() / "uuid.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
        "fields":[{"name":"instant","type":{"type":"long","logicalType":"timestamp-micros"}},
                  {"name":"payload","type":{"type":"string","logicalType":"uuid"}}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& record = datum.value<::avro::GenericRecord>();
        record.fieldAt(0).value<int64_t>() = 0;
        record.fieldAt(1).value<std::string>() = "00112233-4455-4677-8899-aabbccddeeff";
        writer.write(datum);
        writer.close();
    }
    const auto variant = make_nullable(std::make_shared<DataTypeVariant>());
    Block output;
    const auto status = read_load_destinations(
            path, {variant, variant}, {.strict = false, .fe_null_defaults = true}, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ(variant->to_string(*output.get_by_position(0).column, 0),
              "1970-01-01 00:00:00.000000+00:00");
    EXPECT_EQ(variant->to_string(*output.get_by_position(1).column, 0),
              "00112233-4455-4677-8899-aabbccddeeff");
}

TEST_F(AvroLoadSourceTest, LosslessAvroNumericWideningsPreserveSiblingBytes) {
    for (const std::string source_type : {"int", "long", "float"}) {
        const auto path = (temp.path() / (source_type + "_widen.avro")).string();
        const auto schema = ::avro::compileJsonSchemaFromString(
                R"({"type":"record","name":"r","fields":[{"name":"instant","type":{"type":"record","name":"p","fields":[{"name":"blob","type":"bytes"},{"name":"n","type":")" +
                source_type + R"("}]}},{"name":"payload","type":"string"}]})");
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
            ::avro::GenericDatum datum(schema);
            auto& record =
                    datum.value<::avro::GenericRecord>().fieldAt(0).value<::avro::GenericRecord>();
            record.fieldAt(0).value<std::vector<uint8_t>>() = {0xab, 0};
            if (source_type == "int") {
                record.fieldAt(1).value<int32_t>() = std::numeric_limits<int32_t>::min();
            } else if (source_type == "long") {
                record.fieldAt(1).value<int64_t>() = std::numeric_limits<int64_t>::min();
            } else {
                record.fieldAt(1).value<float>() = 1.5F;
            }
            writer.write(datum);
            writer.close();
        }
        const DataTypePtr numeric = source_type == "float"
                                            ? DataTypePtr(std::make_shared<DataTypeFloat64>())
                                            : DataTypePtr(std::make_shared<DataTypeInt128>());
        const auto type = make_nullable(std::make_shared<DataTypeStruct>(
                DataTypes {make_nullable(std::make_shared<DataTypeString>()),
                           make_nullable(numeric)},
                Strings {"blob", "n"}));
        Block output;
        const auto status = read_load_file(path, type, false, &output, true);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        const auto fields = (*output.get_by_position(0).column)[0].get<TYPE_STRUCT>();
        EXPECT_EQ(fields[0].get<TYPE_STRING>(), std::string("\xab\0", 2));
        if (source_type == "float") {
            EXPECT_EQ(fields[1].get<TYPE_DOUBLE>(), 1.5);
        } else {
            EXPECT_EQ(fields[1].get<TYPE_LARGEINT>(),
                      source_type == "int"
                              ? static_cast<Int128>(std::numeric_limits<int32_t>::min())
                              : static_cast<Int128>(std::numeric_limits<int64_t>::min()));
        }
    }
}

TEST_F(AvroLoadSourceTest, RepeatedDestinationCastsDoNotMutateTheSharedSource) {
    Block output;
    const std::vector<std::string> values {
            R"(a\b)", R"(a","b)", "'quoted'", "",  "NULL",         "\n\r\t", std::string("a\0b", 3),
            "中文",   "\\",       "\"",       "'", " { [ ] } , : "};
    const auto status = read_array_load(values, true, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    for (size_t column = 0; column < 2; ++column) {
        const auto array = (*output.get_by_position(column).column)[0].get<TYPE_ARRAY>();
        ASSERT_EQ(array.size(), values.size());
        for (size_t i = 0; i < values.size(); ++i) {
            EXPECT_EQ(array[i].get<TYPE_STRING>(), values[i]);
        }
    }
}

TEST_F(AvroLoadSourceTest, EscapedMapKeysRemainDistinctThroughRepeatedStrictLoadCasts) {
    const auto path = (temp.path() / "map.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"map","values":"string"}},
        {"name":"payload","type":"string"}]})");
    const std::vector<std::pair<std::string, std::string>> values {{R"(a\b)", R"(a","b)"},
                                                                   {"ab", "'quoted'"},
                                                                   {"", std::string("a\0b", 3)},
                                                                   {"'", "\n\t"},
                                                                   {"中文", "NULL"}};
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& map =
                datum.value<::avro::GenericRecord>().fieldAt(0).value<::avro::GenericMap>().value();
        for (const auto& [key, value] : values) {
            map.emplace_back(key, ::avro::GenericDatum(value));
        }
        writer.write(datum);
        writer.close();
    }
    // SQL MAP casts use nullable key storage even though Avro's wire keys cannot be NULL.
    const auto map_type = make_nullable(
            std::make_shared<DataTypeMap>(make_nullable(std::make_shared<DataTypeString>()),
                                          make_nullable(std::make_shared<DataTypeString>())));
    Block output;
    const auto status = read_load_file(path, map_type, true, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    for (size_t column = 0; column < 2; ++column) {
        ASSERT_NO_FATAL_FAILURE(
                expect_string_map((*output.get_by_position(column).column)[0], values));
    }
}

TEST_F(AvroLoadSourceTest, NestedStructBytesAndArraysSurviveStringAndVarbinaryLoadMappings) {
    const auto path = (temp.path() / "nested.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"record","name":"p","fields":[
        {"name":"bytes","type":"bytes"},{"name":"parts","type":{"type":"array","items":"string"}}]}},
        {"name":"payload","type":"string"}]})");
    const std::string bytes("\xff\0\\\"'", 5);
    const std::string text = R"(a","b\c)";
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& record =
                datum.value<::avro::GenericRecord>().fieldAt(0).value<::avro::GenericRecord>();
        record.fieldAt(0).value<std::vector<uint8_t>>().assign(bytes.begin(), bytes.end());
        record.fieldAt(1).value<::avro::GenericArray>().value().emplace_back(text);
        writer.write(datum);
        writer.close();
    }
    for (const bool varbinary : {false, true}) {
        const DataTypePtr binary_type = varbinary
                                                ? DataTypePtr(std::make_shared<DataTypeVarbinary>())
                                                : DataTypePtr(std::make_shared<DataTypeString>());
        const auto type = make_nullable(std::make_shared<DataTypeStruct>(
                DataTypes {make_nullable(binary_type),
                           make_nullable(std::make_shared<DataTypeArray>(
                                   make_nullable(std::make_shared<DataTypeString>())))},
                Strings {"bytes", "parts"}));
        Block output;
        const auto status = read_load_file(path, type, true, &output, varbinary);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_NO_FATAL_FAILURE(expect_nested_binary_load(output, varbinary, bytes, text));
    }
}

TEST_F(AvroLoadSourceTest, SharedRawAndTypedAliasesPreserveNullsAndBytesInEitherOrder) {
    const auto path = (temp.path() / "nullable_strings.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"instant","type":{"type":"array","items":["null","string"]}},
        {"name":"payload","type":"string"}]})");
    const std::vector<std::optional<std::string>> values {R"(a","b)", R"(a\b)", "'quoted'",  "",
                                                          "null",     "NULL",   std::nullopt};
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        auto& array = datum.value<::avro::GenericRecord>()
                              .fieldAt(0)
                              .value<::avro::GenericArray>()
                              .value();
        for (const auto& text : values) {
            ::avro::GenericDatum value(schema.root()->leafAt(0)->leafAt(0));
            value.selectBranch(text.has_value() ? 1 : 0);
            if (text.has_value()) {
                value.value<std::string>() = *text;
            }
            array.push_back(std::move(value));
        }
        writer.write(datum);
        writer.close();
    }
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto array_type = make_nullable(std::make_shared<DataTypeArray>(string_type));
    for (const bool strict : {false, true}) {
        for (const bool raw_first : {false, true}) {
            SCOPED_TRACE(testing::Message() << "strict=" << strict << " raw_first=" << raw_first);
            const DataTypes types = raw_first ? DataTypes {string_type, array_type, array_type}
                                              : DataTypes {array_type, array_type, string_type};
            const int raw_position = raw_first ? 0 : 2;
            Block output;
            const auto status = read_load_destinations(
                    path, types, {.strict = strict, .raw_source_position = raw_position}, &output);
            ASSERT_TRUE(status.ok()) << status;
            // A raw alias evaluated before either CAST still shares its source bytes afterward.
            ASSERT_NO_FATAL_FAILURE(expect_shared_array_load(output, raw_position, values));
        }
    }
}

TEST_F(AvroLoadSourceTest, CivilDestinationsKeepHistoricalOffsetsWithoutParsingThemAsInputOffsets) {
    for (const auto& [zone, expected] : std::vector<std::pair<std::string, std::string>> {
                 {"America/New_York", "1879-12-31 19:03:58.000000"},
                 {"Asia/Kathmandu", "1880-01-01 05:41:16.000000"}}) {
        SCOPED_TRACE(zone);
        Block source;
        ASSERT_TRUE(read_source(zone, {-2840140800000000LL}, true, &source).ok());
        ColumnPtr civil;
        ASSERT_TRUE(cast_source(source, 0, std::make_shared<DataTypeDateTimeV2>(6), &civil).ok());
        ASSERT_FALSE(civil->is_null_at(0));
        EXPECT_EQ((*civil)[0].get<TYPE_DATETIMEV2>().to_string(6), expected);
        ColumnPtr nested;
        ASSERT_TRUE(
                cast_source(
                        source, 1,
                        std::make_shared<DataTypeStruct>(
                                DataTypes {make_nullable(std::make_shared<DataTypeDateTimeV2>(6))},
                                Strings {"instant"}),
                        &nested)
                        .ok());
        ASSERT_FALSE(nested->is_null_at(0));
        ASSERT_FALSE((*nested)[0].get<TYPE_STRUCT>()[0].is_null());
        EXPECT_EQ((*nested)[0].get<TYPE_STRUCT>()[0].get<TYPE_DATETIMEV2>().to_string(6), expected);
    }
}

TEST_F(AvroLoadSourceTest, QueryStringCastsStillUseTheSessionTimezone) {
    Block source;
    ASSERT_TRUE(read_source("America/New_York", {1730611800000000LL}, false, &source).ok());
    EXPECT_EQ((*source.get_by_position(0).column)[0].get<TYPE_STRING>(),
              "2024-11-03 01:30:00.000000-04:00");
    EXPECT_NE((*source.get_by_position(1).column)[0].get<TYPE_STRING>().find(
                      "2024-11-03 01:30:00.000000-04:00"),
              std::string::npos);
}

TEST(FileScannerV2Test, AvroUsesAdaptiveProbeAndLearnsNarrowAndWideRows) {
    const bool original = std::exchange(config::enable_adaptive_batch_size, true);
    Defer restore([&] { config::enable_adaptive_batch_size = original; });
    TQueryOptions options;
    options.__set_batch_size(8192);
    options.__set_preferred_block_size_bytes(1024 * 1024);
    RuntimeState state(options, TQueryGlobals());
    RuntimeProfile profile("avro_adaptive");
    FileScannerV2 scanner(&state, &profile, std::make_unique<format::NativeTableReader>());
    scanner._adaptive_batch_predicted_rows_counter =
            ADD_COUNTER(&profile, "Predicted", TUnit::UNIT);
    scanner._adaptive_batch_actual_bytes_counter = ADD_COUNTER(&profile, "Actual", TUnit::BYTES);
    scanner._adaptive_batch_probe_count_counter = ADD_COUNTER(&profile, "Probes", TUnit::UNIT);
    for (size_t width : {size_t(16), size_t(65536)}) {
        scanner._init_adaptive_batch_size_state(TFileFormatType::FORMAT_AVRO);
        ASSERT_NE(scanner._block_size_predictor, nullptr);
        const auto probe = scanner._predict_reader_batch_rows();
        auto type = std::make_shared<DataTypeString>();
        auto column = type->create_column();
        const std::string value(width, 'x');
        for (size_t i = 0; i < 64; ++i) {
            column->insert_data(value.data(), value.size());
        }
        Block block {{std::move(column), type, "value"}};
        scanner._update_adaptive_batch_size(block);
        EXPECT_TRUE(scanner._block_size_predictor->has_history());
        const auto predicted = scanner._predict_reader_batch_rows();
        if (width == 16) {
            EXPECT_GE(predicted, probe);
        } else {
            EXPECT_LT(predicted, probe);
        }
    }
    config::enable_adaptive_batch_size = false;
    scanner._init_adaptive_batch_size_state(TFileFormatType::FORMAT_AVRO);
    EXPECT_EQ(scanner._block_size_predictor, nullptr);
}

TEST(FileScannerV2Test, ReaderDispatchIgnoresDeprecatedOptionAndRejectsUnknownTables) {
    for (int option = 0; option < 3; ++option) {
        TQueryOptions options;
        if (option != 0) {
            options.__set_enable_file_scanner_v2(option == 2);
        }
        RuntimeState state(options, TQueryGlobals());
        RuntimeProfile profile("file_scan");
        TFileScanRangeParams params;
        params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
        FileScannerV2 scanner(&state, &profile, nullptr);
        scanner._params = &params;
        std::unique_ptr<format::ITableReader> reader;
        ASSERT_TRUE(
                scanner._create_table_reader_for_format(
                               range_with_format("tvf", TFileFormatType::FORMAT_PARQUET), &reader)
                        .ok());
        ASSERT_NE(reader, nullptr);
        EXPECT_TRUE(
                scanner._create_table_reader_for_format(
                               range_with_format("unknown_table", TFileFormatType::FORMAT_PARQUET),
                               &reader)
                        .is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
    }
}

struct RetryableCloseState {
    int close_calls = 0;
};

class RetryableCloseTableReader final : public format::NativeTableReader {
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

class CapturingSplitTableReader final : public format::NativeTableReader {
public:
    Status prepare_split(const format::SplitReadOptions& options) override {
        conjunct_count = options.conjuncts.has_value() ? options.conjuncts->size() : 0;
        partition_prune_conjunct_count = options.partition_prune_conjuncts.size();
        return Status::OK();
    }

    size_t conjunct_count = 0;
    size_t partition_prune_conjunct_count = 0;
};

class CapturingEncryptionInitReader final : public format::NativeTableReader {
public:
    Status init(format::TableReadOptions&& options) override {
        aggregate = options.push_down_agg_type;
        count_columns = options.push_down_count_columns;
        projection_only = options.count_star_projection_only;
        return Status::OK();
    }

    TPushAggOp::type aggregate = TPushAggOp::type::NONE;
    std::optional<std::vector<format::GlobalIndex>> count_columns;
    bool projection_only = false;
};

TEST(FileScannerV2Test, EncryptionCountDisablesMetadataAggregationForTheWholeScan) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("encryption_count_admission");
    ObjectPool pool;
    TDescriptorTable thrift_descriptors;
    TTupleDescriptor tuple;
    tuple.__set_id(0);
    thrift_descriptors.tupleDescriptors.push_back(tuple);
    DescriptorTbl* descriptors = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, thrift_descriptors, &descriptors).ok());
    TPlanNode plan;
    plan.__set_node_id(0);
    plan.__set_node_type(TPlanNodeType::FILE_SCAN_NODE);
    plan.__set_limit(-1);
    plan.__set_row_tuples({0});
    TFileScanNode scan;
    scan.__set_tuple_id(0);
    plan.__set_file_scan_node(scan);
    FileScanOperatorX parent(&pool, plan, 0, *descriptors, 1);
    parent._push_down_agg_type = TPushAggOp::type::COUNT;
    FileScanLocalState local_state(&state, &parent);
    using CountColumns = std::optional<std::vector<format::GlobalIndex>>;
    const std::vector<format::GlobalIndex> no_arguments;
    auto check = [&](int marker, bool projection_only, const CountColumns& expected_columns) {
        const auto encrypted = marker >= 3 ? TFileFormatType::FORMAT_AVRO_ENCRYPTED
                                           : TFileFormatType::FORMAT_PARQUET_PME;
        TFileScanRangeParams params;
        params.__set_format_type((marker == 1 || marker == 3) ? encrypted
                                                              : TFileFormatType::FORMAT_PARQUET);
        auto reader = std::make_unique<CapturingEncryptionInitReader>();
        auto* captured = reader.get();
        FileScannerV2 scanner(&state, &profile, std::move(reader));
        scanner._params = &params;
        scanner._slot_id_to_global_index.emplace(1, format::GlobalIndex(0));
        scanner._local_state = &local_state;
        const auto range = range_with_format("iceberg", (marker == 2 || marker == 4)
                                                                ? encrypted
                                                                : TFileFormatType::FORMAT_PARQUET);
        ASSERT_TRUE(scanner._init_table_reader(range).ok());
        EXPECT_EQ(marker == 0 ? TPushAggOp::type::COUNT : TPushAggOp::type::NONE,
                  captured->aggregate);
        EXPECT_EQ(projection_only, captured->projection_only);
        EXPECT_EQ(expected_columns, captured->count_columns);
    };
    for (int marker : {0, 1, 2, 3, 4}) {
        SCOPED_TRACE(marker);
        parent._push_down_count_slot_ids.reset();
        ASSERT_NO_FATAL_FAILURE(check(marker, false, std::nullopt));
        parent._push_down_count_slot_ids = std::vector<int32_t> {};
        ASSERT_NO_FATAL_FAILURE(check(marker, marker != 0, no_arguments));
    }
    parent._push_down_count_slot_ids = std::vector<int32_t> {1};
    ASSERT_NO_FATAL_FAILURE(
            check(3, false, std::vector<format::GlobalIndex> {format::GlobalIndex(0)}));
    parent._push_down_agg_type = TPushAggOp::NONE;
    parent._push_down_count_slot_ids = std::vector<int32_t> {};
    ASSERT_NO_FATAL_FAILURE(check(3, false, no_arguments));
}

class ErrorContextTableReader final : public format::NativeTableReader {
public:
    Status prepare_split(const format::SplitReadOptions&) override {
        ++prepare_calls;
        return prepare_status;
    }
    Status refresh_conjuncts(VExprContextSPtrs, std::optional<uint64_t>, bool,
                             std::shared_ptr<const format::PredicateSnapshot>) override {
        return refresh_status;
    }
    Status get_block(Block*, bool* eof) override {
        ++read_calls;
        *eof = read_eof;
        return read_status;
    }
    Status close() override {
        if (close_calls != nullptr) {
            ++*close_calls;
        }
        return format::NativeTableReader::close();
    }

    Result<format::ScanSplitPlan> build_physical_splits(const FileScanSplit&) override {
        ++plan_calls;
        RETURN_IF_ERROR_RESULT(split_status);
        return split_plan;
    }

    Status prepare_status;
    Status refresh_status;
    Status split_status;
    format::ScanSplitPlan split_plan;
    Status read_status;
    int prepare_calls = 0;
    int plan_calls = 0;
    int read_calls = 0;
    int* close_calls = nullptr;
    bool read_eof = false;
};

class MissingFileLogSink : public google::LogSink {
public:
    explicit MissingFileLogSink(std::string path) : _path(std::move(path)) {
        google::AddLogSink(this);
    }
    ~MissingFileLogSink() override { google::RemoveLogSink(this); }

    void send(google::LogSeverity severity, const char*, const char* base_filename, int,
              const google::LogMessageTime&, const char* message, size_t message_len) override {
        std::string text(message, message_len);
        if (severity == google::GLOG_WARNING &&
            std::string_view(base_filename) == "file_scanner_v2.cpp" &&
            text.find("FileScanner file not found:") != std::string::npos &&
            text.find(_path) != std::string::npos) {
            std::lock_guard lock(_mutex);
            _messages.emplace_back(std::move(text));
        }
    }

    std::vector<std::string> messages() const {
        std::lock_guard lock(_mutex);
        return _messages;
    }

private:
    const std::string _path;
    mutable std::mutex _mutex;
    std::vector<std::string> _messages;
};

struct ReaderFailurePoint {
    const char* name;
    Status ErrorContextTableReader::*status;
};

struct ExpectedScanObservation {
    int warnings = 0;
    int skipped = 0;
    int empty = 0;
    int pruned = 0;
    bool eof = false;
    bool same_path = false;
};

void expect_scan_output(FileScannerV2& scanner, RuntimeState& state, const std::string& prefix,
                        const Status& expected_status, ExpectedScanObservation expected) {
    constexpr auto metric = "file_scanner_file_not_found";
    const auto before = bvar::Variable::describe_exposed(metric);
    ASSERT_FALSE(before.empty());
    MissingFileLogSink warnings(prefix);
    Block block;
    bool eof = false;
    const auto result = scanner._get_block_impl(&state, &block, &eof);
    if (expected.eof || expected_status.ok()) {
        EXPECT_TRUE(result.ok()) << result;
    } else {
        EXPECT_EQ(result.code(), expected_status.code()) << result;
        EXPECT_EQ(result.msg(), std::string(expected_status.msg()) + ". cur path: " + prefix + "0");
    }
    EXPECT_EQ(eof, expected.eof);
    EXPECT_EQ(scanner._not_found_file_counter->value(), expected.skipped);
    EXPECT_EQ(scanner._empty_file_counter->value(), expected.empty);
    EXPECT_EQ(state.num_finished_range(), expected.skipped + expected.empty + expected.pruned);
    EXPECT_EQ(bvar::Variable::describe_exposed(metric),
              std::to_string(std::stoull(before) + expected.warnings));
    std::vector<std::string> expected_messages;
    for (int i = 0; i < expected.warnings; ++i) {
        expected_messages.push_back(
                "FileScanner file not found: query_id=" + print_id(state.query_id()) +
                " scan_range_path=" + prefix + std::to_string(expected.same_path ? 0 : i) +
                " ignored=" + (expected.skipped ? "true" : "false") +
                " error=" + expected_status.to_string_no_stack());
    }
    EXPECT_EQ(warnings.messages(), expected_messages);
}

void with_test_scanner(std::unique_ptr<format::ITableReader> reader,
                       const TFileRangeDesc& range_template, const std::string& prefix,
                       int range_count, bool same_path, auto check) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state._query_id.__set_lo(0x1234);
    RuntimeProfile profile("file_scan");
    ObjectPool pool;
    TDescriptorTable thrift_descriptors;
    TTupleDescriptor tuple;
    tuple.__set_id(0);
    thrift_descriptors.tupleDescriptors.push_back(tuple);
    DescriptorTbl* descriptors = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, thrift_descriptors, &descriptors).ok());
    TPlanNode plan;
    plan.__set_node_id(0);
    plan.__set_node_type(TPlanNodeType::FILE_SCAN_NODE);
    plan.__set_limit(-1);
    plan.__set_row_tuples({0});
    TFileScanNode scan;
    scan.__set_tuple_id(0);
    plan.__set_file_scan_node(scan);
    FileScanOperatorX parent(&pool, plan, 0, *descriptors, 1);
    parent._push_down_agg_type = TPushAggOp::type::NONE;
    FileScanLocalState local_state(&state, &parent);
    TFileScanRangeParams params;
    params.__set_format_type(range_template.format_type);
    params.__set_file_type(TFileType::FILE_LOCAL);
    TFileTextScanRangeParams text_params;
    text_params.__set_column_separator(",");
    text_params.__set_line_delimiter("\n");
    TFileAttributes attributes;
    attributes.__set_text_params(text_params);
    params.__set_file_attributes(attributes);
    TScanRangeParams split;
    for (int i = 0; i < range_count; ++i) {
        auto range = range_template;
        range.__set_file_size(1024);
        range.__set_size(1024);
        range.__set_path(prefix + std::to_string(same_path ? 0 : i));
        split.scan_range.ext_scan_range.file_scan_range.ranges.push_back(std::move(range));
    }
    FileScannerV2 scanner(&state, &profile, std::move(reader));
    scanner._params = &params;
    scanner._local_state = &local_state;
    scanner._io_ctx = std::make_shared<io::IOContext>();
    const auto init = scanner._init_table_reader(range_template);
    ASSERT_TRUE(init.ok()) << init;
    scanner._constructed_scanners = 2;
    ShardedKVCache cache(1);
    scanner._kv_cache = &cache;
    scanner._split_source = std::make_shared<LocalSplitSourceConnector>(
            std::vector<TScanRangeParams> {std::move(split)}, 1);
    scanner._file_counter = ADD_COUNTER(&profile, "FileNumber", TUnit::UNIT);
    scanner._not_found_file_counter = ADD_COUNTER(&profile, "NotFoundFileNum", TUnit::UNIT);
    scanner._empty_file_counter = ADD_COUNTER(&profile, "EmptyFileNum", TUnit::UNIT);
    scanner._adaptive_batch_predicted_rows_counter =
            ADD_COUNTER(&profile, "Predicted", TUnit::UNIT);
    scanner._adaptive_batch_actual_bytes_counter = ADD_COUNTER(&profile, "Actual", TUnit::BYTES);

    check(scanner, state);
}

void check_scan_observation(std::unique_ptr<format::ITableReader> reader,
                            const TFileRangeDesc& range_template, const std::string& prefix,
                            bool ignore, const Status& expected_status, int range_count,
                            ExpectedScanObservation expected) {
    SCOPED_TRACE(testing::Message()
                 << "format=" << range_template.format_type << " table="
                 << range_template.table_format_params.table_format_type << " ignore=" << ignore
                 << " status=" << expected_status << " ranges=" << range_count);
    test::set_config(config::ignore_not_found_file_in_external_table, ignore);

    with_test_scanner(std::move(reader), range_template, prefix, range_count, expected.same_path,
                      [&](FileScannerV2& scanner, RuntimeState& state) {
                          expect_scan_output(scanner, state, prefix, expected_status, expected);
                      });
}

void check_split_planning(const TFileRangeDesc& range, int scanners, bool expect_planning) {
    SCOPED_TRACE(testing::Message()
                 << "scanners=" << scanners << " target=" << range.target_split_size);
    auto reader = std::make_unique<ErrorContextTableReader>();
    auto* observed = reader.get();
    with_test_scanner(std::move(reader), range, "plan-input-", 1, false,
                      [&](FileScannerV2& scanner, RuntimeState&) {
                          // Start with a claimed split so the planning test needs no encrypted I/O.
                          bool has_next = false;
                          ASSERT_TRUE(scanner._split_source
                                              ->get_next_split(&has_next, &scanner._current_split)
                                              .ok());
                          ASSERT_TRUE(has_next);
                          scanner._current_range = scanner._current_split.materialize_range();
                          scanner._constructed_scanners = scanners;
                          const auto status = scanner._prepare_current_split();
                          ASSERT_TRUE(status.ok()) << status;
                          EXPECT_EQ(observed->plan_calls, expect_planning ? 1 : 0);
                      });
}

class FileScannerMissingFileTest : public testing::TestWithParam<ReaderFailurePoint> {
protected:
    void check_scan(TFileFormatType::type format, const char* table, bool ignore,
                    const Status& injected, int range_count, ExpectedScanObservation expected) {
        auto reader = std::make_unique<ErrorContextTableReader>();
        reader.get()->*(GetParam().status) = injected;
        check_scan_observation(std::move(reader), range_with_format(table, format),
                               "/missing-file-observation/input-", ignore, injected, range_count,
                               expected);
    }
};

TEST(FileScannerV2Test, PrunedSplitsCompleteWithoutPlanningOrReading) {
    auto reader = std::make_unique<ErrorContextTableReader>();
    auto* observed = reader.get();
    reader->prepare_status = Status::SplitPruned();
    const auto range = range_with_format("hive", TFileFormatType::FORMAT_PARQUET);
    const std::string prefix = "pruned-input-";
    with_test_scanner(std::move(reader), range, prefix, 2, false,
                      [&](FileScannerV2& scanner, RuntimeState& state) {
                          expect_scan_output(scanner, state, prefix, Status::OK(),
                                             {.pruned = 2, .eof = true});
                          EXPECT_EQ(observed->prepare_calls, 2);
                          EXPECT_EQ(observed->plan_calls, 0);
                          EXPECT_EQ(observed->read_calls, 0);
                          EXPECT_EQ(scanner._file_counter->value(), 0);
                      });
}

TEST(FileScannerV2Test, EmptySplitPlanCompletesSourceWithoutReadingIt) {
    auto reader = std::make_unique<ErrorContextTableReader>();
    reader->split_plan.emplace();
    reader->read_status = Status::InternalError<false>("A fully pruned split must not be read");
    check_scan_observation(std::move(reader),
                           range_with_format("hive", TFileFormatType::FORMAT_PARQUET),
                           "pruned-input-", false, Status::OK(), 1, {.pruned = 1, .eof = true});
}

TEST(FileScannerV2Test, ReportsMissingFilesFromLocalParquetAndCsvReaders) {
    const test::ScopedTempDirectory dir("doris_file_scanner_missing_files");
    const auto prefix = (dir.path() / "input-").string();
    io::FileReaderOptions options;
    options.file_size = 1024;
    io::FileReaderSPtr file;
    const auto missing = io::global_local_filesystem()->open_file(prefix + "0", &file, &options);
    ASSERT_TRUE(missing.is<ErrorCode::NOT_FOUND>()) << missing;
    for (auto file_format : {TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_CSV_PLAIN}) {
        for (bool ignore : {false, true}) {
            check_scan_observation(
                    format::hive::HiveReader::create_unique(),
                    range_with_format("hive", file_format), prefix, ignore, missing, 1,
                    {.warnings = 1, .skipped = static_cast<int>(ignore), .eof = ignore});
        }
    }
}

TEST(FileScannerV2Test, MissingNativePaimonSnapshotFileIsNeverSkipped) {
    const test::ScopedTempDirectory dir("doris_missing_paimon_snapshot");
    const auto prefix = (dir.path() / "data-").string();
    io::FileReaderOptions options;
    options.file_size = 1024;
    io::FileReaderSPtr file;
    const auto missing = io::global_local_filesystem()->open_file(prefix + "0", &file, &options);
    ASSERT_TRUE(missing.is<ErrorCode::NOT_FOUND>()) << missing;

    auto range = range_with_format("paimon", TFileFormatType::FORMAT_PARQUET);
    TPaimonFileDesc paimon;
    paimon.__set_file_format("parquet");
    range.table_format_params.__set_paimon_params(paimon);
    check_scan_observation(std::make_unique<format::paimon::PaimonHybridReader>(), range, prefix,
                           true, missing, 1, {.warnings = 1, .skipped = 0});
}

TEST(FileScannerV2Test, ReportsMissingIcebergDeleteFilesWithScanContext) {
    const test::ScopedTempDirectory dir("doris_missing_iceberg_deletes");
    const auto prefix = (dir.path() / "data-").string();
    // Iceberg prepares delete predicates before opening the data file. Reuse the real reader,
    // with distinct data/delete paths, so a warning cannot mistake one for the other.
    for (int content : {1, 2}) {
        for (auto file_format : {TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_ORC}) {
            const auto delete_path = (dir.path() / ("delete-" + std::to_string(content) + "-" +
                                                    std::to_string(file_format)))
                                             .string();
            io::FileReaderOptions options;
            options.file_size = 1024;
            io::FileReaderSPtr file;
            const auto missing =
                    io::global_local_filesystem()->open_file(delete_path, &file, &options);
            ASSERT_TRUE(missing.is<ErrorCode::NOT_FOUND>()) << missing;
            TIcebergDeleteFileDesc delete_file;
            delete_file.__set_path(delete_path);
            delete_file.__set_file_size(1024);
            delete_file.__set_content(content);
            delete_file.__set_file_format(file_format);
            delete_file.__set_field_ids({1});
            TIcebergFileDesc iceberg;
            iceberg.__set_format_version(2);
            iceberg.__set_delete_files({delete_file});
            auto range = range_with_format("iceberg", file_format);
            range.table_format_params.__set_iceberg_params(iceberg);
            for (bool ignore : {false, true}) {
                check_scan_observation(std::make_unique<format::iceberg::IcebergTableReader>(),
                                       range, prefix, ignore, missing, 1, {.warnings = 1});
            }
        }
    }
}

class FileScannerRowIdMissingFileTest : public testing::Test {
protected:
    static void check_reader_state(const FileScannerV2& scanner,
                                   const ErrorContextTableReader* errors, int close_calls,
                                   bool successful) {
        // Successful row-id reads close and clear their reader before returning.
        if (successful) {
            EXPECT_EQ(scanner._table_reader, nullptr);
            EXPECT_EQ(close_calls, 1);
            return;
        }
        // Failed row-id reads retain the reader until the scanner is explicitly closed.
        ASSERT_NE(scanner._table_reader, nullptr);
        // Injected readers expose call counts; real readers share only the lifetime checks.
        if (errors != nullptr) {
            EXPECT_EQ(errors->prepare_calls, 1);
            EXPECT_EQ(errors->read_calls, errors->prepare_status.ok() ? 1 : 0);
            EXPECT_EQ(close_calls, 0);
        }
    }

    void check_read(const TFileRangeDesc& range, const Status& expected_status,
                    std::unique_ptr<ErrorContextTableReader> reader = nullptr) {
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        state._query_id.__set_lo(0x5678);
        RuntimeProfile profile("row_id_missing_file");
        TFileScanRangeParams params;
        params.__set_format_type(range.format_type);
        params.__set_file_type(TFileType::FILE_LOCAL);
        TupleDescriptor tuple;
        FileScannerV2 scanner(&state, &profile, &params, nullptr, &tuple);
        auto* errors = reader.get();
        int close_calls = 0;
        if (reader != nullptr) {
            reader->close_calls = &close_calls;
        }
        auto* sp = SyncPoint::get_instance();
        sp->enable_processing();
        Defer disable([&] { sp->disable_processing(); });
        SyncPoint::CallbackGuard guard;
        if (reader != nullptr) {
            sp->set_call_back(
                    "FileScannerV2::read_by_rows::create_reader",
                    [&](auto&& args) {
                        *try_any_cast<std::unique_ptr<format::ITableReader>*>(args[0]) =
                                std::move(reader);
                    },
                    &guard);
        }
        constexpr auto metric = "file_scanner_file_not_found";
        const auto before = bvar::Variable::describe_exposed(metric);
        ASSERT_FALSE(before.empty());
        MissingFileLogSink warnings(range.path);
        Block block;
        int64_t init_ms = 0;
        int64_t read_ms = 0;
        const auto status = scanner.read_by_rows(range, {0}, &block, &init_ms, &read_ms, nullptr);
        EXPECT_EQ(status.code(), expected_status.code()) << status;
        if (!expected_status.ok()) {
            EXPECT_EQ(status.msg(),
                      std::string(expected_status.msg()) + ". cur path: " + range.path);
        }
        check_reader_state(scanner, errors, close_calls, expected_status.ok());
        const bool missing = expected_status.is<ErrorCode::NOT_FOUND>();
        EXPECT_EQ(bvar::Variable::describe_exposed(metric),
                  std::to_string(std::stoull(before) + static_cast<int>(missing)));
        std::vector<std::string> expected_messages;
        if (missing) {
            expected_messages.push_back(
                    "FileScanner file not found: query_id=" + print_id(state.query_id()) +
                    " scan_range_path=" + range.path +
                    " ignored=false error=" + expected_status.to_string_no_stack());
        }
        EXPECT_EQ(warnings.messages(), expected_messages);
        EXPECT_TRUE(scanner.close(&state).ok());
        if (errors != nullptr) {
            EXPECT_EQ(close_calls, 1);
        }
        EXPECT_EQ(warnings.messages(), expected_messages);
        EXPECT_EQ(bvar::Variable::describe_exposed(metric),
                  std::to_string(std::stoull(before) + static_cast<int>(missing)));
    }
};

TEST_F(FileScannerRowIdMissingFileTest, PrepareAndReadFailuresAlwaysPropagate) {
    for (auto file_format : {TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_ORC}) {
        auto range = range_with_format("hive", file_format);
        for (bool prepare : {false, true}) {
            for (bool ignore : {false, true}) {
                test::set_config(config::ignore_not_found_file_in_external_table, ignore);
                range.__set_path("/row-id-observation/" + std::to_string(file_format) + "-" +
                                 std::to_string(prepare) + "-" + std::to_string(ignore));
                for (const auto& failure : {Status::NotFound<false>("missing row-id input"),
                                            Status::IOError<false>("NOT_FOUND is only text"),
                                            Status::EndOfFile("interrupted row-id read")}) {
                    auto reader = std::make_unique<ErrorContextTableReader>();
                    (prepare ? reader->prepare_status : reader->read_status) = failure;
                    check_read(range, failure, std::move(reader));
                }
            }
        }
    }
}

TEST_F(FileScannerRowIdMissingFileTest, LocalMissingFilesReachRealGetBlock) {
    const test::ScopedTempDirectory dir("doris_row_id_missing_files");
    for (auto file_format : {TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_ORC}) {
        auto range = range_with_format("hive", file_format);
        range.__set_path((dir.path() / std::to_string(file_format)).string());
        range.__set_file_size(1024);
        range.__set_size(1024);
        io::FileReaderOptions options;
        options.file_size = 1024;
        io::FileReaderSPtr file;
        const auto missing = io::global_local_filesystem()->open_file(range.path, &file, &options);
        ASSERT_TRUE(missing.is<ErrorCode::NOT_FOUND>()) << missing;
        for (bool ignore : {false, true}) {
            test::set_config(config::ignore_not_found_file_in_external_table, ignore);
            check_read(range, missing);
        }
    }
}

TEST_F(FileScannerRowIdMissingFileTest, SuccessfulReadDoesNotReportMissingFile) {
    auto range = range_with_format("hive", TFileFormatType::FORMAT_PARQUET);
    range.__set_path("/row-id-observation/success");
    auto reader = std::make_unique<ErrorContextTableReader>();
    reader->read_eof = true;
    check_read(range, Status::OK(), std::move(reader));
}

TEST_P(FileScannerMissingFileTest, ReportsMissingFilesWithEffectivePolicy) {
    const auto missing = Status::NotFound<false>("missing reader input");
    for (auto format : {TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_CSV_PLAIN}) {
        check_scan(format, "hive", true, missing, 2, {.warnings = 2, .skipped = 2, .eof = true});
        check_scan(format, "hive", false, missing, 1, {.warnings = 1});
        check_scan(format, "iceberg", true, missing, 1, {.warnings = 1});
        check_scan(format, "paimon", true, missing, 1, {.warnings = 1});
    }
}

TEST_P(FileScannerMissingFileTest, ReportsEachMissingSplitOfTheSameFile) {
    check_scan(TFileFormatType::FORMAT_PARQUET, "hive", true, Status::NotFound("missing file"), 2,
               {.warnings = 2, .skipped = 2, .eof = true, .same_path = true});
}

TEST_P(FileScannerMissingFileTest, ReportsOnlyNotFoundStatus) {
    const auto format = TFileFormatType::FORMAT_PARQUET;
    check_scan(format, "hive", true, Status::IOError<false>("NOT_FOUND is only text"), 1, {});
    check_scan(format, "hive", true, Status::EndOfFile("empty input"), 1,
               {.empty = 1, .eof = true});
    check_scan(format, "hive", false, Status::EndOfFile("empty input"), 2,
               {.empty = 2, .eof = true});
    check_scan(format, "hive", true, Status::NotFound<false>("unused status"), 0, {.eof = true});
    check_scan(format, "hive", true, Status::OK(), 1, {});
}

INSTANTIATE_TEST_SUITE_P(
        ReaderStages, FileScannerMissingFileTest,
        testing::Values(ReaderFailurePoint {"Prepare", &ErrorContextTableReader::prepare_status},
                        ReaderFailurePoint {"PlanSplits", &ErrorContextTableReader::split_status},
                        ReaderFailurePoint {"Read", &ErrorContextTableReader::read_status}),
        [](const auto& info) { return info.param.name; });

TEST(FileScannerV2Test, InterruptedReadDoesNotCompleteAnEmptySplit) {
    for (bool stop_scanner : {false, true}) {
        SCOPED_TRACE(stop_scanner);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        RuntimeProfile profile("interrupted_read");
        auto reader = std::make_unique<ErrorContextTableReader>();
        reader->read_status = Status::EndOfFile("stop read.");
        FileScannerV2 scanner(&state, &profile, std::move(reader));
        scanner._has_prepared_split = true;
        scanner._current_split.source_progress = std::make_shared<SourceSplitProgress>();
        scanner._split_source =
                std::make_shared<LocalSplitSourceConnector>(std::vector<TScanRangeParams> {}, 1);
        scanner._empty_file_counter = ADD_COUNTER(&profile, "EmptyFileNum", TUnit::UNIT);
        scanner._io_ctx = std::make_shared<io::IOContext>();
        scanner._should_stop = stop_scanner;
        scanner._io_ctx->should_stop = !stop_scanner;

        Block block;
        bool eof = false;
        const auto status = scanner._get_block_impl(&state, &block, &eof);
        EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>()) << status;
        EXPECT_EQ(scanner._empty_file_counter->value(), 0);
        EXPECT_EQ(state.num_finished_range(), 0);
        EXPECT_TRUE(scanner._has_prepared_split);
    }
}

TEST(FileScannerV2Test, ReaderErrorsRetainCurrentPathAndOrcContext) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("file_error_context");
    TFileScanRangeParams params;
    auto reader = std::make_unique<ErrorContextTableReader>();
    auto* errors = reader.get();
    FileScannerV2 scanner(&state, &profile, std::move(reader));
    scanner._params = &params;
    scanner._io_ctx = std::make_shared<io::IOContext>();
    scanner._has_prepared_split = true;
    Block block;
    bool eof = false;
    for (const auto format : {TFileFormatType::FORMAT_PARQUET, TFileFormatType::FORMAT_ORC}) {
        params.__set_format_type(format);
        const std::string reason = format == TFileFormatType::FORMAT_ORC
                                           ? "Orc row reader nextBatch failed. reason = bad data"
                                           : "bad data";
        errors->read_status = Status::InvalidArgument(reason);
        for (const auto* path : {"s3://test-bucket/first.data", "s3://test-bucket/second.data"}) {
            scanner._current_range.__set_path(path);
            auto status = scanner._get_block_impl(&state, &block, &eof);
            EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
            EXPECT_NE(status.to_string().find(reason), std::string::npos) << status;
            EXPECT_NE(status.to_string().find(std::string(". cur path: ") + path),
                      std::string::npos)
                    << status;
            EXPECT_FALSE(eof);
        }
    }
    errors->read_status = Status::OK();
    EXPECT_TRUE(scanner._get_block_impl(&state, &block, &eof).ok());
}

TEST(FileScannerV2Test, RefreshErrorsRetainCurrentPath) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("refresh_error_context");
    ObjectPool pool;
    TDescriptorTable thrift_descriptors;
    TTupleDescriptor tuple;
    tuple.__set_id(0);
    thrift_descriptors.tupleDescriptors.push_back(tuple);
    DescriptorTbl* descriptors = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, thrift_descriptors, &descriptors).ok());
    TPlanNode plan;
    plan.__set_node_id(0);
    plan.__set_node_type(TPlanNodeType::FILE_SCAN_NODE);
    plan.__set_limit(-1);
    plan.__set_row_tuples({0});
    TFileScanNode scan;
    scan.__set_tuple_id(0);
    plan.__set_file_scan_node(scan);
    FileScanOperatorX parent(&pool, plan, 0, *descriptors, 1);
    FileScanLocalState local_state(&state, &parent);
    TFileScanRangeParams params;
    auto reader = std::make_unique<ErrorContextTableReader>();
    reader->refresh_status = Status::InvalidArgument("injected refresh failure");
    FileScannerV2 scanner(&state, &profile, std::move(reader));
    scanner._params = &params;
    scanner._local_state = &local_state;
    scanner._has_prepared_split = true;
    scanner._applied_rf_num = 1;
    scanner._current_range.__set_path("s3://test-bucket/refresh.parquet");
    Block block;
    bool eof = false;
    const auto status = scanner._get_block_impl(&state, &block, &eof);
    EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
    EXPECT_NE(status.to_string().find("injected refresh failure"), std::string::npos) << status;
    EXPECT_NE(status.to_string().find(". cur path: s3://test-bucket/refresh.parquet"),
              std::string::npos)
            << status;
}

TEST(FileScannerV2Test, OpenErrorsNameSelectedRangeBeforePreparingReader) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("open_error_context");
    TFileScanRangeParams params;
    TScanRangeParams split;
    auto range = range_with_format("lakesoul", TFileFormatType::FORMAT_PARQUET);
    range.__set_path("s3://test-bucket/unsupported.file");
    split.scan_range.ext_scan_range.file_scan_range.ranges.push_back(range);
    FileScannerV2 scanner(&state, &profile, nullptr);
    scanner._params = &params;
    scanner._split_source =
            std::make_shared<LocalSplitSourceConnector>(std::vector<TScanRangeParams> {split}, 1);
    const auto status = scanner._open_impl(&state);
    EXPECT_EQ(status.code(), ErrorCode::NOT_IMPLEMENTED_ERROR);
    EXPECT_NE(status.to_string().find("LakeSoul reads are no longer supported"), std::string::npos)
            << status;
    EXPECT_NE(status.to_string().find(". cur path: s3://test-bucket/unsupported.file"),
              std::string::npos)
            << status;
    EXPECT_EQ(scanner.get_current_scan_range_name(), range.path);
}

TEST(FileScannerV2Test, PrepareErrorsNameNextFileInsteadOfPreviousFile) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("prepare_error_context");
    ObjectPool pool;
    TDescriptorTable thrift_descriptors;
    TTupleDescriptor tuple;
    tuple.__set_id(0);
    thrift_descriptors.tupleDescriptors.push_back(tuple);
    DescriptorTbl* descriptors = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, thrift_descriptors, &descriptors).ok());
    TPlanNode plan;
    plan.__set_node_id(0);
    plan.__set_node_type(TPlanNodeType::FILE_SCAN_NODE);
    plan.__set_limit(-1);
    plan.__set_row_tuples({0});
    TFileScanNode scan;
    scan.__set_tuple_id(0);
    plan.__set_file_scan_node(scan);
    FileScanOperatorX parent(&pool, plan, 0, *descriptors, 1);
    FileScanLocalState local_state(&state, &parent);
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_WAL);
    auto reader = std::make_unique<ErrorContextTableReader>();
    reader->prepare_status = Status::InvalidArgument("injected prepare failure");
    FileScannerV2 scanner(&state, &profile, std::move(reader));
    scanner._params = &params;
    scanner._local_state = &local_state;
    scanner._io_ctx = std::make_shared<io::IOContext>();
    scanner._adaptive_batch_predicted_rows_counter =
            ADD_COUNTER(&profile, "Predicted", TUnit::UNIT);
    scanner._adaptive_batch_actual_bytes_counter = ADD_COUNTER(&profile, "Actual", TUnit::BYTES);
    scanner._current_range.__set_path("s3://test-bucket/previous.wal");
    auto range = range_with_format("", TFileFormatType::FORMAT_WAL);
    range.__set_path("s3://test-bucket/next.wal");
    TScanRangeParams split;
    split.scan_range.ext_scan_range.file_scan_range.ranges.push_back(range);
    scanner._split_source =
            std::make_shared<LocalSplitSourceConnector>(std::vector<TScanRangeParams> {split}, 1);
    Block block;
    bool eof = false;
    const auto status = scanner._get_block_impl(&state, &block, &eof);
    EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
    EXPECT_NE(status.to_string().find("injected prepare failure"), std::string::npos) << status;
    EXPECT_NE(status.to_string().find(". cur path: s3://test-bucket/next.wal"), std::string::npos)
            << status;
    EXPECT_EQ(status.to_string().find("previous.wal"), std::string::npos) << status;
}

TEST(FileScannerV2Test, RowIdErrorsRetainCurrentPath) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("row_id_error_context");
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
    auto range = range_with_format("", TFileFormatType::FORMAT_CSV_PLAIN);
    range.__set_path("s3://test-bucket/row-id.csv");
    FileScannerV2 scanner(&state, &profile, nullptr);
    scanner._params = &params;
    Block block;
    int64_t init_ms = 0;
    int64_t read_ms = 0;
    const auto status = scanner.read_by_rows(range, {0}, &block, &init_ms, &read_ms, nullptr);
    EXPECT_EQ(status.code(), ErrorCode::NOT_IMPLEMENTED_ERROR);
    EXPECT_NE(status.to_string().find("row-id fetch supports only"), std::string::npos) << status;
    EXPECT_NE(status.to_string().find(". cur path: s3://test-bucket/row-id.csv"), std::string::npos)
            << status;
}

VExprSPtr slot_ref(int slot_id, int column_id, DataTypePtr type, const std::string& name) {
    return VSlotRef::create_shared(slot_id, column_id, -1, std::move(type), name);
}

TExprNode bool_in_pred_node();

class UndigestibleRuntimePredicate final : public VExpr {
public:
    UndigestibleRuntimePredicate()
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE) {}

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
            RuntimeFilterExpr::create_shared(node, std::move(impl), 0.4, false, filter_id));
}

class CloudFileCacheConfigGuard {
public:
    CloudFileCacheConfigGuard()
            : _cloud_unique_id(config::cloud_unique_id),
              _enable_file_cache(config::enable_file_cache) {}

    ~CloudFileCacheConfigGuard() {
        test::set_config(config::cloud_unique_id, _cloud_unique_id);
        test::set_config(config::enable_file_cache, _enable_file_cache);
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

TEST(FileScannerV2Test, PredicateSnapshotSurvivesSplitsAndChangesOnLateRuntimeFilters) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("predicate_snapshot");
    FileScannerV2 scanner(&state, &profile, nullptr);
    scanner._is_load = false;
    scanner._slot_id_to_global_index.emplace(1, format::GlobalIndex(0));
    scanner._conjuncts = {int_in_runtime_filter({7, 9}, 1)};
    scanner._applied_rf_num = 1;
    VExprContextSPtrs conjuncts;
    ASSERT_TRUE(scanner._build_table_conjuncts(&conjuncts).ok());
    const auto first = scanner._predicate_snapshot;
    ASSERT_NE(first, nullptr);
    const auto digest = first->digest();
    ASSERT_TRUE(digest.has_value());
    for (int split = 0; split < 10; ++split) {
        ASSERT_TRUE(scanner._build_table_conjuncts(&conjuncts).ok());
        EXPECT_EQ(scanner._predicate_snapshot, first);
        EXPECT_EQ(scanner._predicate_snapshot->digest(), digest);
    }
    scanner._conjuncts.push_back(int_minmax_runtime_filter(10, 2));
    scanner._applied_rf_num = 2;
    ASSERT_TRUE(scanner._build_table_conjuncts(&conjuncts).ok());
    EXPECT_NE(scanner._predicate_snapshot, first);
    EXPECT_NE(scanner._predicate_snapshot->digest(), digest);
    EXPECT_EQ(first->digest(), digest);
}

TEST(FileScannerV2Test, RemoteRangeChargesRetainedCapacityWithoutWireOverhead) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "range-capacity", 1024 * 1024);
    FileScanSplit split;
    auto& range = split.range;
    range.__set_path("f");
    ASSERT_TRUE(SplitPayloadCharge::acquire(range, tracker, &split.payload_charge).ok());
    EXPECT_EQ(sizeof(TFileRangeDesc), split.payload_charge->bytes());
    split.payload_charge.reset();

    range.__set_columns_from_path({"p"});
    range.columns_from_path.front().reserve(32768);
    auto& table = range.table_format_params;
    table.__set_fluss_params({{"partition", "x"}});
    table.fluss_params.begin()->second.reserve(32768);
    range.__isset.table_format_params = true;
    ASSERT_TRUE(SplitPayloadCharge::acquire(range, tracker, &split.payload_charge).ok());
    EXPECT_GE(split.payload_charge->bytes(), sizeof(TFileRangeDesc) + 2 * 32768);
    split.payload_charge.reset();
    EXPECT_EQ(0, tracker->consumption());
}

TEST(FileScannerV2Test, RemoteRangeChargesNestedDeleteStorageAndTransfersKeys) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "delete-capacity", 1024 * 1024);
    FileScanSplit split;
    split.range.__isset.table_format_params = true;
    auto& table = split.range.table_format_params;
    table.__isset.iceberg_params = true;
    auto& iceberg = table.iceberg_params;
    iceberg.__isset.delete_files = true;
    auto& file = iceberg.delete_files.emplace_back();
    file.__set_path("d");
    file.path.reserve(16384);
    file.field_ids.reserve(2048);
    file.__isset.encryption_info = true;
    file.encryption_info.__set_column_keys({{1, "k"}});
    file.encryption_info.column_keys.at(1).reserve(32768);

    ASSERT_TRUE(SplitPayloadCharge::acquire(split.range, tracker, &split.payload_charge).ok());
    auto keys = split.payload_charge->detach_keys(file.encryption_info);
    EXPECT_GE(keys->bytes(), 32768);
    EXPECT_GE(split.payload_charge->bytes(), sizeof(TFileRangeDesc) +
                                                     sizeof(TIcebergDeleteFileDesc) + 16384 +
                                                     2048 * sizeof(int32_t));
    split.payload_charge.reset();
    EXPECT_EQ(keys->bytes(), tracker->consumption());
    keys.reset();
    EXPECT_EQ(0, tracker->consumption());
}

TEST(FileScannerV2Test, ShortDeletePathsStillChargeNativeDescriptorStorage) {
    constexpr size_t count = 1024;
    TIcebergDeleteFileDesc file;
    file.__set_path("d");
    file.__set_content(1);
    TIcebergFileDesc iceberg;
    iceberg.__set_delete_files(std::vector<TIcebergDeleteFileDesc>(count, file));
    TTableFormatFileDesc table;
    table.__set_iceberg_params(iceberg);
    FileScanSplit split;
    split.range.__set_table_format_params(table);
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "short-paths",
                                                    count * sizeof(TIcebergDeleteFileDesc) - 1);
    EXPECT_TRUE(SplitPayloadCharge::acquire(split.range, tracker, &split.payload_charge)
                        .is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(FileScannerV2Test, RemotePayloadChargeIncludesNestedStringsAndSurvivesRefinement) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "split-payload",
                                                    128 * 1024);
    FileScanSplit source;
    TIcebergFileDesc iceberg;
    iceberg.__set_partition_data_json(std::string(96 * 1024, 'a'));
    TTableFormatFileDesc table;
    table.__set_iceberg_params(iceberg);
    source.range.__set_table_format_params(table);
    ASSERT_TRUE(SplitPayloadCharge::acquire(source.range, tracker, &source.payload_charge).ok());
    EXPECT_GE(tracker->consumption(), 96 * 1024);
    {
        FileScanSplit child;
        child.payload_charge = std::move(source.payload_charge);
        child.source_range = std::shared_ptr<const TFileRangeDesc>(
                new TFileRangeDesc(std::move(source.range)), [&](const TFileRangeDesc* range) {
                    // A second scanner cannot spend these bytes while the child is unwinding.
                    EXPECT_GE(tracker->consumption(), 96 * 1024);
                    delete range;
                });
        std::shared_ptr<SplitPayloadCharge> copy;
        EXPECT_FALSE(SplitPayloadCharge::duplicate(child.payload_charge, &copy).ok());
    }
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(FileScannerV2Test, RemoteSourceStopAndEndOfScanReleasePayloads) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "remote-ranges",
                                                    256 * 1024);
    MockRuntimeState state;
    RuntimeProfile profile("remote_payload");
    auto source = std::make_shared<RemoteSplitSourceConnector>(&state, nullptr, 1, 2, 1);
    for (int i = 0; i < 2; ++i) {
        auto& split = source->_pending.emplace_back();
        split.range.__set_file_type(TFileType::FILE_S3);
        split.range.__set_path(std::string(96 * 1024, 'p'));
        ASSERT_TRUE(SplitPayloadCharge::acquire(split.range, tracker, &split.payload_charge).ok());
    }
    const auto bytes = tracker->consumption();
    ASSERT_GE(bytes, 192 * 1024);
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    FileScannerV2 scanner(&state, &profile, nullptr);
    scanner._params = &params;
    scanner._split_source = source;
    bool has_next = false;
    ASSERT_TRUE(scanner._get_next_scan_range(&has_next).ok());
    ASSERT_TRUE(has_next);
    ASSERT_TRUE(source->finish_source_split(scanner._current_split, {}).ok());
    source->stop();
    EXPECT_EQ(tracker->consumption(), bytes / 2);
    ASSERT_TRUE(scanner._get_next_scan_range(&has_next).ok());
    EXPECT_FALSE(has_next);
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_LT(scanner._current_range.path.capacity(), 96 * 1024);
    EXPECT_EQ(scanner._current_range.file_type, TFileType::FILE_S3);
}

TEST(FileScannerV2Test, RemoteSplitSourceStopsLocallyWithoutQueryCancellation) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RemoteSplitSourceConnector source(&state, nullptr, 1, 1, 1);
    std::atomic_bool scanner_stop {true};
    bool has_next = true;
    FileScanSplit range;

    ASSERT_FALSE(state.is_cancelled());
    ASSERT_TRUE(source.get_next(&has_next, &range, &scanner_stop).ok());
    EXPECT_FALSE(has_next);
}

// Scenario: every range of a fluss scan carries the one table format "fluss", and which side reads
// it - fluss's own JNI scanner, or the paimon sibling's stack - is named per range in
// fluss.range_type. Support therefore follows that key: a lake split is supported exactly where the
// paimon payload it carries is, not by a separate rule that could start disagreeing with paimon's
// after the sibling changes how it plans a split.
// The scanner builds ONE reader from the first range and keeps it for its whole life, so the one
// "fluss" format must map to the hybrid dispatcher whichever range kind happens to arrive first --
// and the retired per-range format "fluss_union" must not resolve to a reader at all.
TEST(FileScannerV2Test, EveryFlussRangeGetsTheOneHybridReader) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("file_scanner_v2_fluss_reader");
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_JNI);

    FileScannerV2 scanner(&state, &profile, nullptr);
    scanner._params = &params;

    auto log_range = range_with_format("fluss", TFileFormatType::FORMAT_JNI);
    log_range.table_format_params.__set_fluss_params({{"fluss.range_type", "LOG"}});
    auto lake_range = range_with_format("fluss", TFileFormatType::FORMAT_PARQUET);
    lake_range.table_format_params.__set_fluss_params({{"fluss.range_type", "LAKE"}});

    std::unique_ptr<format::ITableReader> from_log_range;
    std::unique_ptr<format::ITableReader> from_lake_range;
    ASSERT_TRUE(scanner._create_table_reader_for_format(log_range, &from_log_range).ok());
    ASSERT_TRUE(scanner._create_table_reader_for_format(lake_range, &from_lake_range).ok());
    const format::ITableReader& log_reader = *from_log_range;
    const format::ITableReader& lake_reader = *from_lake_range;
    EXPECT_TRUE(typeid(log_reader) == typeid(format::fluss::FlussHybridReader));
    EXPECT_TRUE(typeid(lake_reader) == typeid(format::fluss::FlussHybridReader));

    std::unique_ptr<format::ITableReader> from_retired_format;
    const auto retired = scanner._create_table_reader_for_format(
            range_with_format("fluss_union", TFileFormatType::FORMAT_PARQUET),
            &from_retired_format);
    EXPECT_TRUE(retired.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << retired;
}

TEST(FileScannerV2Test, TimestampPartitionUsesSessionTimezone) {
    TimezoneUtils::load_timezones_to_cache();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("timestamp_partition");
    FileScannerV2 scanner(&state, &profile, nullptr);
    SlotDescriptor slot;
    slot._type = std::make_shared<DataTypeTimeStampTz>();

    for (const auto& [timezone, offset] :
         std::vector<std::pair<std::string, std::string>> {{"UTC", "+00:00"},
                                                           {"Asia/Shanghai", "+08:00"},
                                                           {"America/Los_Angeles", "-08:00"}}) {
        state.set_timezone(timezone);
        Field local;
        const auto status =
                scanner._parse_partition_value(&slot, "2023-12-01 08:00:00", false, &local);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(local.get<TYPE_TIMESTAMPTZ>().to_string(state.timezone_obj()),
                  "2023-12-01 08:00:00.000000" + offset);
    }

    // An offset in the partition value overrides the session zone, as it does for SQL literals.
    state.set_timezone("UTC");
    Field explicit_offset;
    ASSERT_TRUE(scanner._parse_partition_value(&slot, "2023-12-01 08:00:00+08:00", false,
                                               &explicit_offset)
                        .ok());
    EXPECT_EQ(explicit_offset.get<TYPE_TIMESTAMPTZ>().to_string(state.timezone_obj()),
              "2023-12-01 00:00:00.000000+00:00");
    Field null_value;
    ASSERT_TRUE(scanner._parse_partition_value(&slot, "not a timestamp", true, &null_value).ok());
    EXPECT_EQ(null_value.get_type(), TYPE_NULL);
    EXPECT_FALSE(scanner._parse_partition_value(&slot, "not a timestamp", false, &null_value).ok());
}

TEST(FileScannerV2Test, FailedTableReaderCloseCanBeRetriedThroughScanner) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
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

// Scenario: external file scan IO contexts are query readers for SELECT so the shared file-cache
// gate can apply the query-level remote scan write limiter.
TEST(FileScannerV2Test, FileScanIoContextPropagatesQueryLimiterForSelect) {
    CloudFileCacheConfigGuard config_guard;
    test::set_config(config::cloud_unique_id, "file_scanner_io_context_ut");
    test::set_config(config::enable_file_cache, true);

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
// rejects everything else before NativeTableReader::init sees an unsupported FileFormat.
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
    RuntimeProfile profile("file_scanner_v2");
    io::FileCacheStatistics file_cache_statistics;
    file_cache_statistics.num_local_io_total = 3;
    file_cache_statistics.num_remote_io_total = 5;
    file_cache_statistics.num_peer_io_total = 7;
    file_cache_statistics.bytes_read_from_local = 11;
    file_cache_statistics.bytes_read_from_remote = 13;
    file_cache_statistics.bytes_read_from_peer = 17;
    file_cache_statistics.bytes_write_into_cache = 19;
    file_cache_statistics.peer_hosts = {"peer-a", "peer-b"};

    FileScannerV2::TEST_report_file_cache_profile(&profile, file_cache_statistics);

    ASSERT_NE(profile.get_counter("FileCache"), nullptr);
    EXPECT_EQ(profile.get_counter("NumLocalIOTotal")->value(), 3);
    EXPECT_EQ(profile.get_counter("NumRemoteIOTotal")->value(), 5);
    EXPECT_EQ(profile.get_counter("NumPeerIOTotal")->value(), 7);
    EXPECT_EQ(profile.get_counter("BytesScannedFromCache")->value(), 11);
    EXPECT_EQ(profile.get_counter("BytesScannedFromRemote")->value(), 13);
    EXPECT_EQ(profile.get_counter("BytesScannedFromPeer")->value(), 17);
    EXPECT_EQ(profile.get_counter("BytesWriteIntoCache")->value(), 19);
    ASSERT_NE(profile.get_info_string("PeerCacheNodes"), nullptr);
    EXPECT_EQ(*profile.get_info_string("PeerCacheNodes"), "peer-a, peer-b");

    TRuntimeProfileTree tree;
    profile.to_thrift(&tree, 3);
    ASSERT_FALSE(tree.nodes.empty());
    const auto& children = tree.nodes[0].child_counters_map;
    ASSERT_TRUE(children.contains("FileReader"));
    EXPECT_TRUE(children.at("FileReader").contains("IO"));
    ASSERT_TRUE(children.contains("IO"));
    EXPECT_TRUE(children.at("IO").contains("FileCache"));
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

TEST(FileScannerV2Test, RemotePartitionAdmissionPrecedesDecoding) {
    TFileRangeDesc range;
    range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    range.__set_path("partition-input");
    range.__set_columns_from_path_keys({"part"});
    range.__set_columns_from_path({std::string(64 * 1024, 'x')});
    SlotDescriptor slot;
    slot._type = std::make_shared<DataTypeString>();
    auto reader = std::make_unique<format::NativeTableReader>();
    auto* native = reader.get();
    with_test_scanner(
            std::move(reader), range, "partition-input", 1, false,
            [&](FileScannerV2& scanner, RuntimeState&) {
                scanner._partition_slot_descs["part"] = {&slot, "part"};
                scanner._current_range = range;
                scanner._current_split.is_source_split = false;
                auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                                "partition-values");
                ASSERT_TRUE(SplitPayloadCharge::acquire(range, tracker,
                                                        &scanner._current_split.payload_charge)
                                    .ok());
                const auto baseline = tracker->consumption();
                tracker->set_limit(baseline + 1024);
                EXPECT_TRUE(scanner._prepare_current_split().is<ErrorCode::MEM_LIMIT_EXCEEDED>());
                EXPECT_EQ(tracker->consumption(), baseline);
                // Allow all three descriptors and just one decoded copy. The native reader must
                // also reserve its own Field while the scanner still holds the first copy.
                tracker->set_limit(3 * baseline + 96 * 1024);
                EXPECT_TRUE(scanner._prepare_current_split().is<ErrorCode::MEM_LIMIT_EXCEEDED>());
                EXPECT_GE(tracker->consumption(), baseline + 64 * 1024);
                ASSERT_TRUE(native->abort_split().ok());
                EXPECT_EQ(tracker->consumption(), baseline);
                tracker->set_limit(3 * baseline + 192 * 1024);
                const auto status = scanner._prepare_current_split();
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_GE(tracker->consumption(), 2 * baseline + 64 * 1024);
                EXPECT_EQ(native->_partition_values.at("part").get<TYPE_STRING>(),
                          range.columns_from_path[0]);
                ASSERT_TRUE(native->abort_split().ok());
                EXPECT_EQ(tracker->consumption(), baseline);
            });
}

TEST(FileScannerV2Test, BinaryPartitionChargeExcludesHexAndAllocatorOwnedBytes) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("binary_partition");
    SlotDescriptor slot;
    slot._type = make_nullable(std::make_shared<DataTypeVarbinary>());
    FileScannerV2 scanner(&state, &profile, nullptr);
    scanner._partition_slot_descs["part"] = {&slot, "part"};
    auto query = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "partition");
    TFileRangeDesc range;
    range.__set_columns_from_path_keys({"part"});
    range.__set_columns_from_path({"0x" + std::string(2 * 4096, 'a')});
    ASSERT_TRUE(
            SplitPayloadCharge::acquire(range, query, &scanner._current_split.payload_charge).ok());
    auto charge = [&] {
        std::shared_ptr<SplitPayloadCharge> owner;
        EXPECT_TRUE(scanner._reserve_partition_values(range, &owner).ok());
        return owner ? owner->bytes() : 0;
    };
    // A row-ID worker allocates on a different tracker. Only the decoded bytes belong to the query.
    const auto remote = charge();
    {
        SCOPED_ATTACH_TASK(query);
        const auto local = charge();
        EXPECT_GT(local, 0);
        EXPECT_EQ(remote - local, 4096);
        std::map<std::string, Field> values;
        ASSERT_TRUE(scanner._generate_partition_values(range, &values).ok());
        EXPECT_EQ(values.at("part").get<TYPE_VARBINARY>().size(), 4096);
    }
    range.__set_columns_from_path_is_null({true});
    EXPECT_EQ(charge(), remote - 4096);
    range.__set_columns_from_path_is_null({false});
    range.__set_columns_from_path({"0x0001"});
    EXPECT_EQ(charge(), remote - 4096);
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
// from the legacy is_file_slot flag. Only pre-existing row-id columns use the name-based legacy
// fallback. New connector metadata columns require an explicit category so an old FE can still scan
// unrelated physical fields that share a metadata spelling.
TEST(FileScannerV2Test, PartitionSlotClassificationMatrix) {
    TFileScanSlotInfo legacy_partition;
    legacy_partition.__set_is_file_slot(false);
    EXPECT_TRUE(FileScannerV2::TEST_is_partition_slot(legacy_partition, "dt"));

    TFileScanSlotInfo legacy_file;
    legacy_file.__set_is_file_slot(true);
    EXPECT_FALSE(FileScannerV2::TEST_is_partition_slot(legacy_file, "value"));

    TFileScanSlotInfo categorized_partition;
    categorized_partition.__set_is_file_slot(true);
    categorized_partition.__set_category(TColumnCategory::PARTITION_KEY);
    EXPECT_TRUE(FileScannerV2::TEST_is_partition_slot(categorized_partition, "p"));

    TFileScanSlotInfo categorized_regular;
    categorized_regular.__set_is_file_slot(false);
    categorized_regular.__set_category(TColumnCategory::REGULAR);
    EXPECT_FALSE(FileScannerV2::TEST_is_partition_slot(categorized_regular, "regular_col"));
    EXPECT_FALSE(FileScannerV2::TEST_is_partition_slot(categorized_regular, "_FILE"));

    EXPECT_FALSE(
            FileScannerV2::TEST_is_partition_slot(legacy_partition, BeConsts::GLOBAL_ROWID_COL));
    EXPECT_FALSE(
            FileScannerV2::TEST_is_partition_slot(legacy_partition, BeConsts::ICEBERG_ROWID_COL));

    TFileScanSlotInfo synthesized;
    synthesized.__set_is_file_slot(true);
    synthesized.__set_category(TColumnCategory::SYNTHESIZED);
    EXPECT_FALSE(
            FileScannerV2::TEST_is_partition_slot(synthesized, BeConsts::ICEBERG_FILE_PATH_COL));
    EXPECT_FALSE(
            FileScannerV2::TEST_is_partition_slot(synthesized, BeConsts::ICEBERG_ROW_POSITION_COL));
    EXPECT_FALSE(
            FileScannerV2::TEST_is_partition_slot(synthesized, BeConsts::PAIMON_FILE_PATH_COL));
    EXPECT_FALSE(
            FileScannerV2::TEST_is_partition_slot(synthesized, BeConsts::PAIMON_ROW_POSITION_COL));

    EXPECT_TRUE(FileScannerV2::TEST_is_partition_slot(legacy_partition, "_FILE"));
    EXPECT_TRUE(FileScannerV2::TEST_is_partition_slot(legacy_partition, "_POS"));
    EXPECT_TRUE(FileScannerV2::TEST_is_partition_slot(legacy_partition, "__PAIMON_FILE_PATH"));
    EXPECT_TRUE(FileScannerV2::TEST_is_partition_slot(legacy_partition, "__PAIMON_ROW_INDEX"));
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

    TFileScanSlotInfo categorized_regular;
    categorized_regular.__set_is_file_slot(false);
    categorized_regular.__set_category(TColumnCategory::REGULAR);
    EXPECT_TRUE(FileScannerV2::TEST_is_data_file_slot(categorized_regular, "regular_col"));
    EXPECT_TRUE(FileScannerV2::TEST_is_data_file_slot(categorized_regular, "_POS"));

    TFileScanSlotInfo categorized_generated;
    categorized_generated.__set_is_file_slot(false);
    categorized_generated.__set_category(TColumnCategory::GENERATED);
    EXPECT_TRUE(FileScannerV2::TEST_is_data_file_slot(categorized_generated, "generated_col"));

    TFileScanSlotInfo categorized_partition;
    categorized_partition.__set_is_file_slot(true);
    categorized_partition.__set_category(TColumnCategory::PARTITION_KEY);
    EXPECT_FALSE(FileScannerV2::TEST_is_data_file_slot(categorized_partition, "p"));

    TFileScanSlotInfo categorized_synthesized;
    categorized_synthesized.__set_is_file_slot(true);
    categorized_synthesized.__set_category(TColumnCategory::SYNTHESIZED);
    EXPECT_FALSE(FileScannerV2::TEST_is_data_file_slot(categorized_synthesized, "virtual_col"));

    EXPECT_FALSE(FileScannerV2::TEST_is_data_file_slot(legacy_file, BeConsts::GLOBAL_ROWID_COL));
    EXPECT_FALSE(FileScannerV2::TEST_is_data_file_slot(legacy_file, BeConsts::ICEBERG_ROWID_COL));

    TFileScanSlotInfo synthesized;
    synthesized.__set_is_file_slot(true);
    synthesized.__set_category(TColumnCategory::SYNTHESIZED);
    EXPECT_FALSE(
            FileScannerV2::TEST_is_data_file_slot(synthesized, BeConsts::ICEBERG_FILE_PATH_COL));
    EXPECT_FALSE(
            FileScannerV2::TEST_is_data_file_slot(synthesized, BeConsts::ICEBERG_ROW_POSITION_COL));
    EXPECT_FALSE(
            FileScannerV2::TEST_is_data_file_slot(synthesized, BeConsts::PAIMON_FILE_PATH_COL));
    EXPECT_FALSE(
            FileScannerV2::TEST_is_data_file_slot(synthesized, BeConsts::PAIMON_ROW_POSITION_COL));

    EXPECT_TRUE(FileScannerV2::TEST_is_data_file_slot(legacy_file, "_FILE"));
    EXPECT_TRUE(FileScannerV2::TEST_is_data_file_slot(legacy_file, "_POS"));
    EXPECT_TRUE(FileScannerV2::TEST_is_data_file_slot(legacy_file, "__PAIMON_FILE_PATH"));
    EXPECT_TRUE(FileScannerV2::TEST_is_data_file_slot(legacy_file, "__PAIMON_ROW_INDEX"));
}

// Scenario: table conjuncts are cloned into global-index space before they are handed to
// NativeTableReader. Explicit slot-id mappings use the required_slots order; missing mappings are an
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
        VExprSPtr expr = RuntimeFilterExpr::create_shared(node, impl, 0.4, false, 7);
        const auto status = FileScannerV2::TEST_rewrite_slot_refs_to_global_index(
                &expr, {{11, format::GlobalIndex(2)}});
        ASSERT_TRUE(status.ok()) << status;

        auto* runtime_filter = assert_cast<RuntimeFilterExpr*>(expr.get());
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

    Status get_next(bool* has_next, FileScanSplit* split, const std::atomic_bool*) override {
        std::scoped_lock lock(_lock);
        ++_get_next_calls;
        *has_next = _next < _ranges.size();
        if (*has_next) {
            split->range = _ranges[_next++];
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

    Status get_next(bool* has_next, FileScanSplit* split, const std::atomic_bool*) override {
        std::unique_lock lock(_lock);
        if (!_source_returned) {
            _source_returned = true;
            *has_next = true;
            split->range = _range;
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
            std::scoped_lock lock(_lock);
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
    EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);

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
    ASSERT_TRUE(connector.finish_source_split(source, {child}).ok());
    connector.release_fetch();

    ASSERT_EQ(remote_fetch.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    auto [fetch_status, fetch_has_next, generated] = remote_fetch.get();
    ASSERT_TRUE(fetch_status.ok()) << fetch_status;
    ASSERT_TRUE(fetch_has_next);
    EXPECT_EQ(generated.range.start_offset, 101);
    EXPECT_EQ(generated.range.size, 17);

    FileScanSplit end;
    ASSERT_TRUE(connector.get_next_split(&has_next, &end).ok());
    EXPECT_FALSE(has_next);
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

    bool has_next = false;
    ASSERT_TRUE(scanner._get_next_scan_range(&has_next).ok());
    ASSERT_TRUE(has_next);
    ASSERT_TRUE(scanner._split_source->finish_source_split(scanner._current_split, {}).ok());
    ASSERT_TRUE(scanner._get_next_scan_range(&has_next).ok());
    EXPECT_FALSE(has_next);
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

TEST(FileScannerV2Test, EagerEncryptedMappingCarriesQueryBudgetToFetch) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "eager-topn");
    FileScanSplit source;
    source.range.__set_path("encrypted.parquet");
    TIcebergFileDesc iceberg;
    iceberg.__set_encryption_info(TFileEncryptionInfo {});
    TTableFormatFileDesc table;
    table.__set_iceberg_params(iceberg);
    source.range.__set_table_format_params(table);
    {
        IdFileMap mappings(0);
        uint32_t id = 0;
        ASSERT_TRUE(
                FileScannerV2::_register_external_range(mappings, 7, source, false, &id, tracker)
                        .ok());
        auto mapping = mappings.get_file_mapping(id);
        ASSERT_NE(mapping, nullptr);
        const auto& charge = mapping->get_external_file_info().payload_charge;
        ASSERT_NE(charge, nullptr);
        EXPECT_EQ(charge->tracker(), tracker);
        EXPECT_GT(tracker->consumption(), 0);
    }
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(FileScannerV2Test, TopNMappingOwnsRemotePayloadUntilLastFetch) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "remote-topn",
                                                    128 * 1024);
    std::shared_ptr<FileMapping> fetch;
    {
        IdFileMap mappings(0);
        FileScanSplit source;
        source.range.__set_path("data.parquet");
        TIcebergFileDesc iceberg;
        iceberg.__set_partition_data_json(std::string(96 * 1024, 'a'));
        TTableFormatFileDesc table;
        table.__set_iceberg_params(iceberg);
        source.range.__set_table_format_params(table);
        ASSERT_TRUE(
                SplitPayloadCharge::acquire(source.range, tracker, &source.payload_charge).ok());
        const auto bytes = tracker->consumption();
        uint32_t id = 0;
        EXPECT_TRUE(
                FileScannerV2::_register_external_range(mappings, 7, source, false, &id, tracker)
                        .is<ErrorCode::MEM_LIMIT_EXCEEDED>());
        EXPECT_EQ(mappings.get_file_mapping(id), nullptr);
        tracker->set_limit(2 * bytes);
        ASSERT_TRUE(
                FileScannerV2::_register_external_range(mappings, 7, source, false, &id, tracker)
                        .ok());
        FileScanSplit child;
        child.source_range = std::make_shared<TFileRangeDesc>(std::move(source.range));
        child.payload_charge = std::move(source.payload_charge);
        child.start_offset = 1024;
        uint32_t child_id = 0;
        ASSERT_TRUE(FileScannerV2::_register_external_range(mappings, 7, child, false, &child_id,
                                                            tracker)
                            .ok());
        EXPECT_EQ(child_id, id);
        EXPECT_EQ(tracker->consumption(), 2 * bytes);
        fetch = mappings.get_file_mapping(id);
        ASSERT_NE(fetch, nullptr);
    }
    EXPECT_GE(tracker->consumption(), 96 * 1024);
    tracker->set_limit(tracker->consumption());
    {
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        RuntimeProfile profile("remote_topn_fetch");
        TFileScanRangeParams params;
        params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
        FileScannerV2 scanner(&state, &profile, nullptr);
        scanner._params = &params;
        Block block;
        int64_t init_ms = 0;
        int64_t read_ms = 0;
        const auto& info = fetch->get_external_file_info();
        ASSERT_NE(info.payload_charge, nullptr);
        EXPECT_TRUE(scanner.read_by_rows(info.scan_range_desc, {0}, &block, &init_ms, &read_ms,
                                         info.payload_charge)
                            .is<ErrorCode::MEM_LIMIT_EXCEEDED>());
        EXPECT_TRUE(scanner._current_range.path.empty());
    }
    fetch.reset();
    EXPECT_EQ(tracker->consumption(), 0);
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

TEST(FileScannerV2Test, IcebergDeleteSplitKeepsInitialScannerCountCap) {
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

    EXPECT_FALSE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
    EXPECT_EQ(FileScanLocalState::TEST_adjust_scanner_count(16, 1, false), 1);

    range.table_format_params.iceberg_params.__set_delete_files({});
    EXPECT_TRUE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
    EXPECT_EQ(FileScanLocalState::TEST_adjust_scanner_count(16, 1, true), 16);

    params.__set_format_type(TFileFormatType::FORMAT_ORC);
    range.__set_format_type(TFileFormatType::FORMAT_ORC);
    EXPECT_TRUE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
    range.table_format_params.iceberg_params.__set_delete_files({delete_file});
    EXPECT_FALSE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
}

TEST(FileScannerV2Test, EncryptedParquetCoarseRangeKeepsRefinementParallelism) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET_PME);
    TFileRangeDesc range;
    range.__set_path("encrypted.parquet");
    range.__set_start_offset(0);
    range.__set_size(256L << 20);
    range.__set_target_split_size(64L << 20);
    TFileEncryptionInfo encryption;
    encryption.__set_version(1);
    encryption.__set_key(std::string(16, 'k'));
    encryption.__set_aad_prefix("fixture");
    TIcebergFileDesc iceberg;
    iceberg.__set_encryption_info(encryption);
    TTableFormatFileDesc table_format;
    table_format.__set_table_format_type("iceberg");
    table_format.__set_iceberg_params(iceberg);
    range.__set_table_format_params(table_format);

    EXPECT_TRUE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
    range.__set_format_type(TFileFormatType::FORMAT_PARQUET_PME);
    const bool can_refine =
            FileScanLocalState::TEST_can_generate_physical_splits(false, params, range);
    ASSERT_TRUE(can_refine);
    const int scanners = FileScanLocalState::TEST_adjust_scanner_count(16, 1, can_refine);
    EXPECT_EQ(scanners, 16);
    check_split_planning(range, scanners, true);
    check_split_planning(range, 1, false);
    EXPECT_FALSE(FileScanLocalState::TEST_can_generate_physical_splits(true, params, range));

    TIcebergDeleteFileDesc delete_file;
    delete_file.__set_path("delete.parquet");
    range.table_format_params.iceberg_params.__set_delete_files({delete_file});
    EXPECT_FALSE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
    check_split_planning(range, scanners, false);
}

TEST(FileScannerV2Test, NativePaimonOrcCanGeneratePhysicalSplits) {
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

    EXPECT_TRUE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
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

TEST(FileScannerV2Test, IcebergDeleteFilesDisablePhysicalSplitRefinement) {
    TFileRangeDesc range;
    EXPECT_TRUE(FileScannerV2::can_refine_source_split(range));

    TTableFormatFileDesc table_format;
    TIcebergFileDesc iceberg;
    iceberg.__set_delete_files({});
    table_format.__set_iceberg_params(iceberg);
    range.__set_table_format_params(table_format);
    EXPECT_TRUE(FileScannerV2::can_refine_source_split(range));

    TIcebergDeleteFileDesc delete_file;
    delete_file.__set_path("delete.parquet");
    iceberg.__set_delete_files({delete_file});
    table_format.__set_iceberg_params(iceberg);
    range.__set_table_format_params(table_format);
    EXPECT_FALSE(FileScannerV2::can_refine_source_split(range));
}

TEST(FileScannerV2Test, LoadRangesKeepTheirFeBoundaries) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    TFileRangeDesc range;
    range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    EXPECT_TRUE(FileScanLocalState::TEST_can_generate_physical_splits(false, params, range));
    EXPECT_FALSE(FileScanLocalState::TEST_can_generate_physical_splits(true, params, range));
}

TEST(FileScannerV2Test, PhysicalSplitRefinementRequiresMultipleConstructedScanners) {
    auto range = range_with_format("iceberg", TFileFormatType::FORMAT_PARQUET);
    check_split_planning(range, 1, false);
    check_split_planning(range, 2, true);
    for (int64_t target : {0, -1, 64 << 20}) {
        range.__set_target_split_size(target);
        check_split_planning(range, 2, true);
    }

    TIcebergDeleteFileDesc delete_file;
    delete_file.__set_path("delete.parquet");
    TIcebergFileDesc iceberg;
    iceberg.__set_delete_files({delete_file});
    range.table_format_params.__set_iceberg_params(iceberg);
    check_split_planning(range, 2, false);
}

} // namespace doris
