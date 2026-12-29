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

#include "format_v2/jni/jni_table_reader.h"

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "core/column/column_nullable.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_uuid.h"
#include "core/value/uuid_value.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "format/jni/jni_data_bridge.h"
#include "format_v2/jni/hudi_jni_reader.h"
#include "io/io_common.h"
#include "runtime/runtime_state.h"

namespace doris::format {
namespace {

class FakeJniTableReader final : public JniTableReader {
public:
    int get_next_calls = 0;
    int close_calls = 0;
    int64_t close_profile_delta = 0;
    RuntimeProfile::Counter* close_profile_counter = nullptr;
    std::vector<size_t> open_batch_sizes;
    std::vector<size_t> propagated_batch_sizes;
    std::vector<Status> close_results;
    bool next_eof = false;
    std::chrono::milliseconds init_delay {0};
    std::chrono::milliseconds open_delay {0};
    std::chrono::milliseconds close_delay {0};

protected:
    std::string connector_class() const override {
        std::this_thread::sleep_for(init_delay);
        return "test/FakeJniScanner";
    }

    Status build_scanner_params(std::map<std::string, std::string>* params) const override {
        params->clear();
        return Status::OK();
    }

    Status _get_next_jni_block(size_t* rows, bool* eof) override {
        ++get_next_calls;
        *rows = 0;
        *eof = next_eof;
        return Status::OK();
    }

    Status _close_jni_scanner() override {
        std::this_thread::sleep_for(close_delay);
        if (!TEST_scanner_opened()) {
            return Status::OK();
        }
        ++close_calls;
        if (_reserve_split_profile_publication() && close_profile_counter != nullptr) {
            COUNTER_UPDATE(close_profile_counter, close_profile_delta);
        }
        Status status = Status::OK();
        if (static_cast<size_t>(close_calls) <= close_results.size()) {
            status = close_results[close_calls - 1];
        }
        if (status.ok()) {
            TEST_set_split_state(false, TEST_eof());
        }
        return status;
    }

    Status _set_open_scanner_batch_size(size_t batch_size) override {
        propagated_batch_sizes.push_back(batch_size);
        return Status::OK();
    }

    Status _open_jni_scanner() override {
        std::this_thread::sleep_for(open_delay);
        open_batch_sizes.push_back(TEST_batch_size());
        TEST_set_split_state(true, false);
        return Status::OK();
    }
};

Status init_reader(FakeJniTableReader* reader, const std::shared_ptr<io::IOContext>& io_ctx,
                   RuntimeProfile* scanner_profile = nullptr) {
    return reader->init({
            .projected_columns = {},
            .conjuncts = {},
            .format = FileFormat::JNI,
            .scan_params = nullptr,
            .io_ctx = io_ctx,
            .runtime_state = nullptr,
            .scanner_profile = scanner_profile,
    });
}

TEST(JniTableReaderTest, PartitionPruningPreservesJniStringWidth) {
    TQueryOptions options;
    options.__set_truncate_char_or_varchar_columns(true);
    RuntimeState state {options, TQueryGlobals()};
    auto type = make_nullable(std::make_shared<DataTypeString>(3, TYPE_CHAR));
    ColumnDefinition city;
    city.name = "city";
    city.type = type;
    city.is_partition_key = true;
    FakeJniTableReader reader;
    reader._runtime_state = &state;
    reader._projected_columns = {city};
    reader._partition_values.emplace("city", Field::create_field<TYPE_STRING>("hangzhou"));
    reader._jni_columns.push_back(
            {.java_name = "city", .output_index = 0, .output_type = type, .transfer_type = type});

    Block partition;
    ASSERT_TRUE(reader._build_partition_prune_block(&partition).ok());
    auto raw = type->create_column();
    raw->insert(Field::create_field<TYPE_STRING>("hangzhou"));
    Block input {{std::move(raw), type, "city"}};
    Block output {{type->create_column(), type, "city"}};
    size_t rows = 1;
    ASSERT_TRUE(reader.finalize_jni_block(&input, &output, &rows).ok());
    ASSERT_EQ(rows, 1);
    EXPECT_EQ("hangzhou", type->to_string(*output.get_by_position(0).column, 0));
    EXPECT_EQ("hangzhou", type->to_string(*partition.get_by_position(0).column, 0));
}

TEST(JniTableReaderTest, RequiredFieldEncodingPreservesQuotedIdentifiers) {
    EXPECT_EQ(JniDataBridge::encode_string_list({"region,code", "hash#name", "地区 名"}),
              "$cmVnaW9uLGNvZGU=,$aGFzaCNuYW1l,$5Zyw5Yy6IOWQjQ==");
    EXPECT_EQ(JniDataBridge::encode_string_list({}), "");
    EXPECT_EQ(JniDataBridge::encode_string_list({""}), "$");
}

TEST(JniTableReaderTest, EncodedTypeDescriptorsPreserveNestedQuotedIdentifiers) {
    auto type = std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>(),
                       std::make_shared<DataTypeString>()},
            Strings {"hash#name", "region,code", "colon:name"});

    // Keep standard Base64 padding in the wire-contract expectation; Java decodes these tokens
    // verbatim, and field names whose length is not divisible by three require trailing '=' bytes.
    EXPECT_EQ(JniDataBridge::get_jni_type_with_encoded_struct_fields(type),
              "struct<$aGFzaCNuYW1l:string,$cmVnaW9uLGNvZGU=:string,$Y29sb246bmFtZQ==:string>");
}

TEST(JniTableReaderTest, TimestampNsTypeDescriptorPreservesNestedTypes) {
    const auto timestamp_ns = std::make_shared<DataTypeTimeStampNs>();
    const auto type = std::make_shared<DataTypeStruct>(
            DataTypes {timestamp_ns, std::make_shared<DataTypeArray>(timestamp_ns),
                       std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(),
                                                     timestamp_ns)},
            Strings {"ts", "items", "by_name"});

    EXPECT_EQ(JniDataBridge::get_jni_type(timestamp_ns), "timestamp_ns");
    EXPECT_EQ(JniDataBridge::get_jni_type(type),
              "struct<ts:timestamp_ns,items:array<timestamp_ns>,by_name:map<string,timestamp_ns>>");
}

namespace {
Status finalize_hudi_uuid_transport_for_test(bool nullable, bool physical_null, Block* result) {
    hudi::HudiJniReader reader;
    DataTypePtr uuid = std::make_shared<DataTypeUUID>();
    DataTypePtr output = nullable ? make_nullable(uuid) : uuid;
    ColumnDefinition field;
    field.name = "u";
    field.type = output;
    reader._projected_columns = {field};
    RETURN_IF_ERROR(reader.build_jni_columns(&reader._jni_columns));
    const auto& transfer = reader._jni_columns[0].transfer_type;
    const std::array<bool, 2> nulls = {physical_null, false};
    const std::array<UUIDValueType, 2> values = {0, 1};
    const std::array<long, 2> meta = {reinterpret_cast<long>(nulls.data()),
                                      reinterpret_cast<long>(values.data())};
    JniDataBridge::TableMetaAddress address(reinterpret_cast<long>(meta.data()));
    ColumnPtr column = transfer->create_column();
    RETURN_IF_ERROR(JniDataBridge::fill_column(address, column, transfer, values.size()));
    Block input {{column, transfer, "u"}};
    *result = Block {{output->create_column(), output, "u"}};
    size_t rows = values.size();
    return reader.finalize_jni_block(&input, result, &rows);
}
} // namespace

TEST(JniTableReaderTest, HudiRequiresUuidProtocolOnlyForUuidVectors) {
    hudi::HudiJniReader reader;
    for (const auto& type :
         DataTypes {std::make_shared<DataTypeInt32>(),
                    std::make_shared<DataTypeArray>(std::make_shared<DataTypeUUID>())}) {
        ColumnDefinition field;
        field.name = "value";
        field.type = type;
        reader._projected_columns = {field};
        ASSERT_TRUE(reader.build_jni_columns(&reader._jni_columns).ok());
        EXPECT_EQ(type->get_primitive_type() == TYPE_INT
                          ? "org/apache/doris/hudi/HadoopHudiJniScanner"
                          : "org/apache/doris/hudi/HadoopHudiUuidJniScanner",
                  reader.connector_class());
    }
}

TEST(JniTableReaderTest, HudiRequiredUuidRejectsPhysicalNullBeforePublishing) {
    Block result;
    const auto status = finalize_hudi_uuid_transport_for_test(false, true, &result);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("non-nullable"), std::string::npos);
}

TEST(JniTableReaderTest, HudiRequiredUuidPreservesTheValidNilValue) {
    Block result;
    ASSERT_TRUE(finalize_hudi_uuid_transport_for_test(false, false, &result).ok());
    ASSERT_EQ(result.rows(), 2);
    EXPECT_FALSE(result.get_by_position(0).column->is_nullable());
    EXPECT_EQ("00000000-0000-0000-0000-000000000000",
              result.get_by_position(0).type->to_string(*result.get_by_position(0).column, 0));
}

TEST(JniTableReaderTest, HudiNullableUuidRetainsThePhysicalNullBit) {
    Block result;
    ASSERT_TRUE(finalize_hudi_uuid_transport_for_test(true, true, &result).ok());
    ASSERT_EQ(result.rows(), 2);
    EXPECT_TRUE(
            assert_cast<const ColumnNullable&>(*result.get_by_position(0).column).is_null_at(0));
}

TEST(JniTableReaderTest, HudiRequiredUuidChildHonorsTheNullableStructMask) {
    for (bool parent_null : {false, true}) {
        hudi::HudiJniReader reader;
        auto output = make_nullable(std::make_shared<DataTypeStruct>(
                DataTypes {std::make_shared<DataTypeUUID>()}, Strings {"u"}));
        ColumnDefinition field;
        field.name = "s";
        field.type = output;
        reader._projected_columns = {field};
        ASSERT_TRUE(reader.build_jni_columns(&reader._jni_columns).ok());
        const auto& transfer = reader._jni_columns[0].transfer_type;
        const std::array<bool, 1> parent_nulls = {parent_null};
        const std::array<bool, 1> child_nulls = {true};
        const std::array<UUIDValueType, 1> values = {0};
        const std::array<long, 3> meta = {reinterpret_cast<long>(parent_nulls.data()),
                                          reinterpret_cast<long>(child_nulls.data()),
                                          reinterpret_cast<long>(values.data())};
        JniDataBridge::TableMetaAddress address(reinterpret_cast<long>(meta.data()));
        ColumnPtr column = transfer->create_column();
        ASSERT_TRUE(JniDataBridge::fill_column(address, column, transfer, 1).ok());
        Block input {{column, transfer, "s"}};
        Block result {{output->create_column(), output, "s"}};
        size_t rows = 1;
        auto status = reader.finalize_jni_block(&input, &result, &rows);
        EXPECT_EQ(status.ok(), parent_null) << status;
        if (parent_null) {
            EXPECT_TRUE(assert_cast<const ColumnNullable&>(*result.get_by_position(0).column)
                                .is_null_at(0));
        }
    }
}

TEST(JniTableReaderTest, FillTimestampNsColumnFromEpochNanoseconds) {
    const std::array<Int64, 5> epoch_nanos = {std::numeric_limits<Int64>::min(), -1, 0,
                                              1'708'000'496'123'456'789,
                                              std::numeric_limits<Int64>::max()};
    const std::array<bool, epoch_nanos.size()> null_map = {};
    const std::array<long, 2> meta = {reinterpret_cast<long>(null_map.data()),
                                      reinterpret_cast<long>(epoch_nanos.data())};
    JniDataBridge::TableMetaAddress address(reinterpret_cast<long>(meta.data()));
    const DataTypePtr data_type = std::make_shared<DataTypeTimeStampNs>();
    ColumnPtr column = data_type->create_column();

    ASSERT_TRUE(JniDataBridge::fill_column(address, column, data_type, epoch_nanos.size()).ok());

    const auto& column_data = assert_cast<const ColumnTimeStampNs&>(*column).get_data();
    ASSERT_EQ(column_data.size(), epoch_nanos.size());
    for (size_t i = 0; i < epoch_nanos.size(); ++i) {
        EXPECT_EQ(column_data[i].epoch_nanos(), epoch_nanos[i]);
    }
}

TEST(JniTableReaderTest, GenericConnectorDoesNotPublishPaimonEncodedSchema) {
    FakeJniTableReader reader;
    reader._jni_columns = {JniTableReader::JniColumn {
            .java_name = "region,code",
            // Keep the aggregate complete because BE UT treats omitted JNI column fields as errors.
            .output_type = std::make_shared<DataTypeString>(),
            .transfer_type = std::make_shared<DataTypeString>(),
    }};

    reader._prepare_jni_scanner_schema();

    EXPECT_FALSE(reader._scanner_params.contains("required_fields_base64"));
    EXPECT_FALSE(reader._scanner_params.contains("columns_types_base64"));
}

TEST(JniTableReaderTest, CancellationStopsBeforeFetchingAnotherJavaBatch) {
    auto io_ctx = std::make_shared<io::IOContext>();
    FakeJniTableReader reader;
    ASSERT_TRUE(init_reader(&reader, io_ctx).ok());
    reader.TEST_set_split_state(true, false);
    io_ctx->should_stop = true;

    Block block;
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(reader.get_next_calls, 0);
    EXPECT_EQ(reader.close_calls, 1);
}

TEST(JniTableReaderTest, EndOfSplitRemainsIdempotentAfterScannerClose) {
    FakeJniTableReader reader;
    ASSERT_TRUE(init_reader(&reader, nullptr).ok());
    reader.TEST_set_split_state(true, false);
    reader.next_eof = true;

    Block block;
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_TRUE(reader.TEST_eof());
    EXPECT_FALSE(reader.TEST_scanner_opened());

    eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(reader.get_next_calls, 1);
    EXPECT_EQ(reader.close_calls, 1);
}

TEST(JniTableReaderTest, FailedCloseCanBeRetried) {
    RuntimeProfile profile("FailedCloseCanBeRetried");
    FakeJniTableReader reader;
    reader.close_profile_counter = profile.add_counter("PublishedCloseProfile", TUnit::UNIT);
    reader.close_profile_delta = 17;
    ASSERT_TRUE(init_reader(&reader, nullptr, &profile).ok());
    reader.TEST_set_split_state(true, false);
    reader.close_results = {Status::InternalError("injected close failure"), Status::OK()};

    EXPECT_FALSE(reader.close().ok());
    EXPECT_FALSE(reader.TEST_closed());
    EXPECT_TRUE(reader.TEST_scanner_opened());
    EXPECT_EQ(reader.close_calls, 1);
    EXPECT_EQ(reader.close_profile_counter->value(), 17);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.TEST_closed());
    EXPECT_EQ(reader.close_calls, 2);
    EXPECT_EQ(reader.close_profile_counter->value(), 17);
}

TEST(JniTableReaderTest, AdaptiveBatchSizeUpdatesAnOpenJavaScanner) {
    FakeJniTableReader reader;
    ASSERT_TRUE(init_reader(&reader, nullptr).ok());

    reader.set_batch_size(17);
    EXPECT_EQ(reader.TEST_batch_size(), 17);
    EXPECT_TRUE(reader.propagated_batch_sizes.empty());

    reader.TEST_set_split_state(true, false);
    reader.set_batch_size(33);
    EXPECT_EQ(reader.TEST_batch_size(), 33);
    EXPECT_EQ(reader.propagated_batch_sizes, std::vector<size_t>({33}));
}

TEST(JniTableReaderTest, AdaptiveProbeSetBeforePrepareControlsFirstJniOpen) {
    FakeJniTableReader reader;
    ASSERT_TRUE(init_reader(&reader, nullptr).ok());

    reader.set_batch_size(32);
    // Keep this aggregate initializer exhaustive because BE UT promotes omitted split-contract
    // fields to compile errors, catching JNI callers that drift from scanner-created options.
    ASSERT_TRUE(reader.prepare_split({
                                             .partition_values = {},
                                             .conjuncts = std::nullopt,
                                             .partition_prune_conjuncts = {},
                                             .all_runtime_filters_applied = true,
                                             .condition_cache_digest = std::nullopt,
                                             .cache = nullptr,
                                             .current_range = {},
                                             .current_split_format = FileFormat::JNI,
                                             .file_context = nullptr,
                                             .condition_cache_source_range = std::nullopt,
                                             .condition_cache_split_context = nullptr,
                                             .format_split_id = -1,
                                             .global_rowid_context = std::nullopt,
                                     })
                        .ok());

    EXPECT_EQ(reader.open_batch_sizes, std::vector<size_t>({32}));
    EXPECT_TRUE(reader.TEST_scanner_opened());
}

TEST(JniTableReaderTest, RefreshedConjunctIsReadyBeforeFilteringOpenScanner) {
    FakeJniTableReader reader;
    ASSERT_TRUE(init_reader(&reader, nullptr).ok());
    ASSERT_TRUE(reader.prepare_split({
                                             .partition_values = {},
                                             .conjuncts = std::nullopt,
                                             .partition_prune_conjuncts = {},
                                             .all_runtime_filters_applied = true,
                                             .condition_cache_digest = std::nullopt,
                                             .cache = nullptr,
                                             .current_range = {},
                                             .current_split_format = FileFormat::JNI,
                                             .file_context = nullptr,
                                             .condition_cache_source_range = std::nullopt,
                                             .condition_cache_split_context = nullptr,
                                             .format_split_id = -1,
                                             .global_rowid_context = std::nullopt,
                                     })
                        .ok());

    auto refreshed = VExprContext::create_shared(
            VSlotRef::create_shared(0, 0, 0, std::make_shared<DataTypeUInt8>(), "filter_column"));
    ASSERT_FALSE(refreshed->root()->ready_status().ok());
    ASSERT_TRUE(reader.refresh_conjuncts({refreshed}).ok());
    EXPECT_TRUE(refreshed->root()->ready_status().ok());
}

TEST(JniTableReaderTest, CommonLifecycleTimersContainJniLifecycleWork) {
    constexpr auto delay = std::chrono::milliseconds(8);
    RuntimeProfile profile("JniLifecycleContainment");
    FakeJniTableReader reader;
    reader.init_delay = delay;
    ASSERT_TRUE(init_reader(&reader, nullptr, &profile).ok());
    ASSERT_GE(profile.get_counter("InitTime")->value(),
              std::chrono::duration_cast<std::chrono::nanoseconds>(delay).count());

    reader.open_delay = delay;
    ASSERT_TRUE(reader.prepare_split({
                                             .partition_values = {},
                                             .conjuncts = std::nullopt,
                                             .partition_prune_conjuncts = {},
                                             .all_runtime_filters_applied = true,
                                             .condition_cache_digest = std::nullopt,
                                             .cache = nullptr,
                                             .current_range = {},
                                             .current_split_format = FileFormat::JNI,
                                             .file_context = nullptr,
                                             .condition_cache_source_range = std::nullopt,
                                             .condition_cache_split_context = nullptr,
                                             .format_split_id = -1,
                                             .global_rowid_context = std::nullopt,
                                     })
                        .ok());
    ASSERT_GE(profile.get_counter("PrepareSplitTime")->value(),
              std::chrono::duration_cast<std::chrono::nanoseconds>(delay).count());

    reader.close_delay = delay;
    ASSERT_TRUE(reader.close().ok());
    EXPECT_GE(profile.get_counter("CloseTime")->value(),
              std::chrono::duration_cast<std::chrono::nanoseconds>(delay).count());
}

} // namespace
} // namespace doris::format
