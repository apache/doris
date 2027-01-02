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

#include "udf/python/python_udaf_client.h"

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/extension/uuid.h>
#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <gtest/gtest.h>
#include <sys/stat.h>

#include <boost/process.hpp>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "common/exception.h"
#include "common/object_pool.h"
#include "core/arena.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/string_buffer.hpp"
#include "exprs/aggregate/aggregate_function_python_udaf.h"
#include "exprs/vectorized_agg_fn.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "udf/python/python_server.h"
#include "util/defer_op.h"

namespace doris {

TEST(PythonUDAFClientTest, UuidControlBatchesPreserveNestedExtensions) {
    auto* environment = ExecEnv::GetInstance();
    auto* original_pool = environment->arrow_memory_pool();
    environment->_arrow_memory_pool = arrow::default_memory_pool();
    Defer restore_pool {[&]() { environment->_arrow_memory_pool = original_pool; }};
    PythonUDAFClient client;
    client._schema = arrow::schema(
            {arrow::field("uuid", arrow::extension::uuid()),
             arrow::field("array", arrow::list(arrow::extension::uuid())),
             arrow::field("map", arrow::map(arrow::extension::uuid(), arrow::extension::uuid())),
             arrow::field("struct",
                          arrow::struct_({arrow::field("uuid", arrow::extension::uuid())})),
             arrow::field("places", arrow::int64()), arrow::field("binary_data", arrow::binary())});
    std::shared_ptr<arrow::RecordBatch> empty;
    ASSERT_TRUE(client._get_empty_request_batch(&empty).ok());
    ASSERT_TRUE(empty->ValidateFull().ok());
    for (const auto& column : empty->columns()) {
        EXPECT_EQ(column->null_count(), 1);
    }
    std::shared_ptr<arrow::RecordBatch> cached;
    ASSERT_TRUE(client._get_empty_request_batch(&cached).ok());
    EXPECT_EQ(cached, empty);
    std::shared_ptr<arrow::RecordBatch> merge;
    ASSERT_TRUE(
            client._create_binary_request_batch(arrow::Buffer::FromString("state"), &merge).ok());
    ASSERT_TRUE(merge->ValidateFull().ok());
    EXPECT_TRUE(merge->schema()->Equals(*empty->schema(), true));
    for (int index = 0; index < merge->num_columns() - 1; ++index) {
        EXPECT_EQ(merge->column(index)->null_count(), 1);
    }
    EXPECT_EQ(static_cast<const arrow::BinaryArray&>(*merge->column(5)).GetString(0), "state");
}

std::shared_ptr<arrow::RecordBatch> make_udaf_response(const std::optional<std::string>& error) {
    arrow::BooleanBuilder success_builder;
    std::shared_ptr<arrow::Array> success_array;
    EXPECT_TRUE(success_builder.Append(false).ok());
    EXPECT_TRUE(success_builder.Finish(&success_array).ok());

    arrow::Int64Builder rows_processed_builder;
    std::shared_ptr<arrow::Array> rows_processed_array;
    EXPECT_TRUE(rows_processed_builder.Append(0).ok());
    EXPECT_TRUE(rows_processed_builder.Finish(&rows_processed_array).ok());

    arrow::BinaryBuilder data_builder;
    std::shared_ptr<arrow::Array> data_array;
    if (error.has_value()) {
        EXPECT_TRUE(data_builder.Append(error->data(), static_cast<int32_t>(error->size())).ok());
    } else {
        EXPECT_TRUE(data_builder.AppendNull().ok());
    }
    EXPECT_TRUE(data_builder.Finish(&data_array).ok());

    auto schema = arrow::schema({
            arrow::field("success", arrow::boolean()),
            arrow::field("rows_processed", arrow::int64()),
            arrow::field("serialized_data", arrow::binary()),
    });
    return arrow::RecordBatch::Make(schema, 1, {success_array, rows_processed_array, data_array});
}

std::shared_ptr<arrow::RecordBatch> make_udaf_response_with_data_array(
        const std::shared_ptr<arrow::Array>& data_array) {
    arrow::BooleanBuilder success_builder;
    std::shared_ptr<arrow::Array> success_array;
    EXPECT_TRUE(success_builder.Append(false).ok());
    EXPECT_TRUE(success_builder.Finish(&success_array).ok());

    arrow::Int64Builder rows_processed_builder;
    std::shared_ptr<arrow::Array> rows_processed_array;
    EXPECT_TRUE(rows_processed_builder.Append(0).ok());
    EXPECT_TRUE(rows_processed_builder.Finish(&rows_processed_array).ok());

    auto schema = arrow::schema({
            arrow::field("success", arrow::boolean()),
            arrow::field("rows_processed", arrow::int64()),
            arrow::field("serialized_data", arrow::binary()),
    });
    return arrow::RecordBatch::Make(schema, 1, {success_array, rows_processed_array, data_array});
}

TEST(PythonUDAFClientTest, FailureStatusIncludesPythonErrorMessage) {
    auto response = make_udaf_response("finish failed");
    Status status = PythonUDAFClient::make_udaf_failure_status_for_test(response, "FINALIZE", 7);

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("FINALIZE operation failed for place_id=7: finish failed"),
              std::string::npos);
}

TEST(PythonUDAFClientTest, FailureStatusHandlesUnalignedBinaryOffsets) {
    std::string error = "finalize failed";
    std::vector<uint8_t> offset_storage(1 + 2 * sizeof(int32_t));
    uint8_t* unaligned_offsets = offset_storage.data() + 1;
    int32_t offset_start = 0;
    int32_t offset_end = static_cast<int32_t>(error.size());
    memcpy(unaligned_offsets, &offset_start, sizeof(int32_t));
    memcpy(unaligned_offsets + sizeof(int32_t), &offset_end, sizeof(int32_t));

    auto offset_buffer = arrow::Buffer::Wrap(unaligned_offsets, 2 * sizeof(int32_t));
    auto value_buffer =
            arrow::Buffer::Wrap(reinterpret_cast<const uint8_t*>(error.data()), error.size());
    auto data_array = std::make_shared<arrow::BinaryArray>(1, offset_buffer, value_buffer);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(data_array->raw_value_offsets()) % alignof(int32_t), 1);

    Status status = PythonUDAFClient::make_udaf_failure_status_for_test(
            make_udaf_response_with_data_array(data_array), "FINALIZE", 13);

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("FINALIZE operation failed for place_id=13: finalize failed"),
              std::string::npos);
}

TEST(PythonUDAFClientTest, FailureStatusFallsBackWhenErrorMessageIsNullOrEmpty) {
    Status null_status = PythonUDAFClient::make_udaf_failure_status_for_test(
            make_udaf_response(std::nullopt), "RESET", 8);
    EXPECT_FALSE(null_status.ok());
    EXPECT_NE(null_status.to_string().find("RESET operation failed for place_id=8"),
              std::string::npos);

    Status empty_status =
            PythonUDAFClient::make_udaf_failure_status_for_test(make_udaf_response(""), "MERGE", 9);
    EXPECT_FALSE(empty_status.ok());
    EXPECT_NE(empty_status.to_string().find("MERGE operation failed for place_id=9"),
              std::string::npos);
}

TEST(PythonUDAFClientTest, FailureStatusRejectsInvalidResponseShape) {
    Status null_status =
            PythonUDAFClient::make_udaf_failure_status_for_test(nullptr, "ACCUMULATE", 10);
    EXPECT_FALSE(null_status.ok());
    EXPECT_NE(null_status.to_string().find("Invalid ACCUMULATE failure response for place_id=10"),
              std::string::npos);

    auto zero_row_response = make_udaf_response("accumulate failed")->Slice(0, 0);
    Status zero_row_status = PythonUDAFClient::make_udaf_failure_status_for_test(zero_row_response,
                                                                                 "ACCUMULATE", 11);
    EXPECT_FALSE(zero_row_status.ok());
    EXPECT_NE(
            zero_row_status.to_string().find("Invalid ACCUMULATE failure response for place_id=11"),
            std::string::npos);

    auto response = make_udaf_response("reset failed");
    auto two_column_response = arrow::RecordBatch::Make(
            arrow::schema({response->schema()->field(0), response->schema()->field(1)}), 1,
            {response->column(0), response->column(1)});
    Status two_column_status =
            PythonUDAFClient::make_udaf_failure_status_for_test(two_column_response, "RESET", 12);
    EXPECT_FALSE(two_column_status.ok());
    EXPECT_NE(two_column_status.to_string().find("Invalid RESET failure response for place_id=12"),
              std::string::npos);
}

namespace {

std::optional<PythonVersion> detect_python_flight_env() {
    namespace bp = boost::process;
    namespace fs = std::filesystem;
    bp::ipstream output;
    bp::child check("/usr/bin/env", "python3", "-c",
                    "import pandas, pyarrow.flight, platform, sys\n"
                    "print(sys.executable)\nprint(platform.python_version())",
                    bp::std_out > output);
    check.wait();
    if (check.exit_code() != 0) {
        return std::nullopt;
    }
    std::string python_exe;
    std::string version;
    if (!std::getline(output, python_exe) || !std::getline(output, version)) {
        return std::nullopt;
    }
    return PythonVersion(version, fs::path(python_exe).parent_path().string(), python_exe);
}

ProcessPtr start_real_python_server(const PythonVersion& version) {
    namespace bp = boost::process;
    namespace fs = std::filesystem;
    auto be_dir = fs::path(__FILE__).parent_path().parent_path().parent_path().parent_path();
    std::string server_script = (be_dir / "src/udf/python/python_server.py").string();
    std::vector<std::string> args = {"-u", server_script, get_base_unix_socket_path()};
    bp::ipstream child_output;
    bp::child child(version.get_executable_path(), args, bp::std_out > child_output);
    pid_t pid = child.id();
    std::string socket_file = get_unix_socket_file_path(pid);

    auto start = std::chrono::steady_clock::now();
    bool ready = false;
    while (std::chrono::steady_clock::now() - start < std::chrono::seconds(10)) {
        struct stat st {};
        if (stat(socket_file.c_str(), &st) == 0) {
            ready = true;
            break;
        }
        if (!child.running()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    if (!ready) {
        auto proc = std::make_shared<PythonUDFProcess>(std::move(child), std::move(child_output));
        proc->shutdown();
        return nullptr;
    }
    return std::make_shared<PythonUDFProcess>(std::move(child), std::move(child_output));
}

size_t total_active_clients(const std::shared_ptr<PythonFunctionRuntime>& runtime) {
    std::scoped_lock lock(runtime->_mutex);
    size_t total = 0;
    for (const auto& slot : runtime->_processes) {
        total += slot.active_clients;
    }
    return total;
}

std::shared_ptr<AggregatePythonUDAF> make_opened_inline_udaf(
        const PythonVersion& version, int64_t fn_id, int pool_size, const std::string& name,
        const std::string& symbol, std::string code, const DataTypes& arg_types,
        const DataTypePtr& return_type, const std::vector<ProcessPtr>& workers) {
    TFunction tfn;
    tfn.__set_id(fn_id);
    tfn.__set_binary_type(TFunctionBinaryType::PYTHON_UDF);
    tfn.name.__set_function_name(name);
    tfn.__set_pool_size(pool_size);
    tfn.__set_runtime_version(version.full_version);
    tfn.__set_function_code(code);
    tfn.__isset.aggregate_fn = true;
    tfn.aggregate_fn.__set_symbol(symbol);

    auto fn = std::make_shared<AggregatePythonUDAF>(tfn, arg_types, return_type);
    fn->_func_meta.id = fn_id;
    fn->_func_meta.pool_size = pool_size;
    fn->_func_meta.auto_suspend = PythonUDFMeta::DEFAULT_AUTO_SUSPEND_SECONDS;
    fn->_func_meta.name = name;
    fn->_func_meta.symbol = symbol;
    fn->_func_meta.type = PythonUDFLoadType::INLINE;
    fn->_func_meta.location = "inline";
    fn->_func_meta.inline_code = std::move(code);
    fn->_func_meta.input_types = arg_types;
    fn->_func_meta.return_type = return_type;
    fn->_func_meta.client_type = PythonClientType::UDAF;
    fn->_func_meta.runtime_version = version.full_version;
    fn->_func_meta.timezone = "UTC";
    fn->_func_meta.datetime_naive = true;
    fn->_func_meta.always_nullable = return_type->is_nullable();
    fn->_python_version = version;
    fn->_timezone_obj = cctz::utc_time_zone();

    auto runtime =
            std::make_shared<PythonFunctionRuntime>(fn->_func_meta, version, nullptr, nullptr);
    {
        std::scoped_lock lock(runtime->_mutex);
        for (const auto& worker : workers) {
            runtime->_processes.push_back(PythonFunctionRuntime::ProcessSlot {
                    .process = worker,
                    .active_clients = 0,
                    .idle_since = std::chrono::steady_clock::now(),
            });
        }
    }
    fn->_runtime = std::move(runtime);
    EXPECT_TRUE(fn->_init_schema().ok());
    return fn;
}

} // namespace

TEST(PythonUDAFClientTest, UnclonedTemplateRejectsExecution) {
    auto str_type = std::make_shared<DataTypeString>();
    TFunction tfn;
    tfn.name.__set_function_name("uncloned_udaf");
    AggregatePythonUDAF fn(tfn, DataTypes {str_type}, str_type);
    fn._func_meta.name = "uncloned_udaf";

    Arena arena;
    auto* place = arena.aligned_alloc(fn.size_of_data(), fn.align_of_data());
    auto col = ColumnString::create();
    col->insert_value("x");
    const IColumn* cols[] = {col.get()};
    AggregateDataPtr places[] = {place};

    EXPECT_THROW(fn.create(place), doris::Exception);
    new (place) AggregatePythonUDAFData();
    EXPECT_THROW(fn.add(place, cols, 0, arena), doris::Exception);
    EXPECT_THROW(fn.add_batch(1, places, 0, cols, arena, false), doris::Exception);
    EXPECT_THROW(fn.add_batch_single_place(1, place, cols, arena), doris::Exception);
    EXPECT_THROW(fn.reset(place), doris::Exception);
    EXPECT_THROW(fn.merge(place, place, arena), doris::Exception);
    auto out_col = ColumnString::create();
    VectorBufferWriter writer(*out_col);
    EXPECT_THROW(fn.serialize(place, writer), doris::Exception);
    EXPECT_THROW(fn.insert_result_into(place, *out_col), doris::Exception);
    EXPECT_NO_THROW(fn.destroy(place));
}

TEST(PythonUDAFClientTest, ClonedInstanceSharesSingleClientAcrossGroupsAndCleansUpOnClose) {
    auto version = detect_python_flight_env();
    if (!version) {
        GTEST_SKIP() << "Requires python3 with pandas and pyarrow.flight";
    }

    auto* env = ExecEnv::GetInstance();
    auto* old_pool = env->arrow_memory_pool();
    env->_arrow_memory_pool = arrow::default_memory_pool();
    Defer restore_pool([&] { env->_arrow_memory_pool = old_pool; });

    auto worker1 = start_real_python_server(*version);
    auto worker2 = start_real_python_server(*version);
    ASSERT_NE(worker1, nullptr);
    ASSERT_NE(worker2, nullptr);
    Defer shutdown_workers([&] {
        worker1->shutdown();
        worker2->shutdown();
    });

    auto str_type = std::make_shared<DataTypeString>();
    auto tmpl = make_opened_inline_udaf(*version, 7401, 2, "concat_vals", "ConcatVals", R"(
class ConcatVals:
    live_instances = 0
    def __init__(self):
        ConcatVals.live_instances += 1
        self.items = []
    def __del__(self):
        ConcatVals.live_instances -= 1
    @property
    def aggregate_state(self):
        return self.items
    def accumulate(self, s):
        self.items.append("NULL" if s is None else s)
    def merge(self, other):
        self.items.extend(other)
    def finish(self):
        if self.items == ["__live__"]:
            return str(ConcatVals.live_instances)
        return ",".join(self.items)
)",
                                        DataTypes {make_nullable(str_type)}, str_type,
                                        {worker1, worker2});
    ASSERT_EQ(tmpl->_client, nullptr);
    ASSERT_NE(tmpl->_schema, nullptr);
    EXPECT_EQ(0, total_active_clients(tmpl->_runtime));

    AggregateFunctionPtr task1_base;
    AggregateFunctionPtr task2_base;
    ASSERT_TRUE(tmpl->clone(&task1_base).ok());
    ASSERT_TRUE(tmpl->clone(&task2_base).ok());
    auto task1 = std::static_pointer_cast<AggregatePythonUDAF>(task1_base);
    auto task2 = std::static_pointer_cast<AggregatePythonUDAF>(task2_base);
    ASSERT_NE(task1->_client, nullptr);
    ASSERT_NE(task2->_client, nullptr);
    EXPECT_NE(task1->_client, task2->_client);
    EXPECT_NE(task1->_client->get_process(), task2->_client->get_process());
    EXPECT_EQ(2, total_active_clients(tmpl->_runtime));

    Arena arena;
    const size_t offset = task1->align_of_data();
    std::vector<AggregateDataPtr> groups;
    for (int i = 0; i < 6; ++i) {
        auto* raw = arena.aligned_alloc(offset + task1->size_of_data(), offset);
        task1->create(raw + offset);
        groups.push_back(raw);
    }
    // Creating 6 groups must not open additional clients.
    EXPECT_EQ(2, total_active_clients(tmpl->_runtime));

    auto strings = ColumnString::create();
    auto nulls = ColumnUInt8::create();
    std::vector<AggregateDataPtr> places;
    std::vector<std::string> expected(groups.size());
    for (int i = 0; i < 30; ++i) {
        int g = i % 6;
        places.push_back(groups[g]);
        bool is_null = (i % 7 == 0);
        std::string val = fmt::format("v{}", i);
        strings->insert_value(val);
        nulls->insert_value(is_null ? 1 : 0);
        if (!expected[g].empty()) {
            expected[g] += ",";
        }
        expected[g] += is_null ? "NULL" : val;
    }
    auto nullable = ColumnNullable::create(std::move(strings), std::move(nulls));
    const IColumn* cols[] = {nullable.get()};
    task1->add_batch(places.size(), places.data(), offset, cols, arena, false);
    for (size_t i = 0; i < groups.size(); ++i) {
        auto result = ColumnString::create();
        task1->insert_result_into(groups[i] + offset, *result);
        EXPECT_EQ(expected[i], result->get_data_at(0).to_string());
    }

    // Verify serialize -> deserialize -> merge across two cloned task instances on distinct workers.
    auto serialized_col = ColumnString::create();
    {
        VectorBufferWriter writer(*serialized_col);
        task1->serialize(groups[0] + offset, writer);
        writer.commit();
    }
    auto* merged_place = arena.aligned_alloc(task2->size_of_data(), task2->align_of_data());
    auto* rhs_place = arena.aligned_alloc(task2->size_of_data(), task2->align_of_data());
    task2->create(merged_place);
    new (rhs_place) AggregatePythonUDAFData();
    {
        VectorBufferReader reader(serialized_col->get_data_at(0));
        task2->deserialize(rhs_place, reader, arena);
    }
    task2->merge(merged_place, rhs_place, arena);
    reinterpret_cast<AggregatePythonUDAFData*>(rhs_place)->~AggregatePythonUDAFData();

    // Also test empty single-place add, single-place add, and reset on task2.
    task2->add_batch_single_place(0, merged_place, cols, arena);
    {
        auto result = ColumnString::create();
        task2->insert_result_into(merged_place, *result);
        EXPECT_EQ(expected[0], result->get_data_at(0).to_string());
    }
    task2->reset(merged_place);
    {
        auto result = ColumnString::create();
        task2->insert_result_into(merged_place, *result);
        EXPECT_EQ("", result->get_data_at(0).to_string());
    }

    // Explicitly destroy 2 groups and leave 4 groups to be reclaimed when task1's stream closes.
    task1->destroy(groups[0] + offset);
    task1->destroy(groups[1] + offset);

    auto task1_worker = task1->_client->get_process();
    // Open a concurrent stream on task1's worker to verify stream isolation and reclamation.
    auto peer = std::make_shared<AggregatePythonUDAF>(tmpl->_fn, tmpl->get_argument_types(),
                                                      tmpl->get_return_type());
    peer->_func_meta = tmpl->_func_meta;
    peer->_python_version = tmpl->_python_version;
    peer->_timezone_obj = tmpl->_timezone_obj;
    peer->_runtime = tmpl->_runtime;
    peer->_schema = tmpl->_schema;
    ASSERT_TRUE(
            PythonUDAFClient::create(tmpl->_func_meta, task1_worker, tmpl->_schema, &peer->_client)
                    .ok());
    auto* peer_place = arena.aligned_alloc(peer->size_of_data(), peer->align_of_data());
    peer->create(peer_place);
    {
        auto marker_str = ColumnString::create();
        marker_str->insert_value("__live__");
        auto marker_null = ColumnUInt8::create();
        marker_null->insert_value(0);
        auto marker = ColumnNullable::create(std::move(marker_str), std::move(marker_null));
        const IColumn* marker_cols[] = {marker.get()};
        peer->add(peer_place, marker_cols, 0, arena);

        auto result = ColumnString::create();
        peer->insert_result_into(peer_place, *result);
        EXPECT_EQ("5", result->get_data_at(0).to_string());
    }
    // States created on task1's stream must not be visible to peer's stream.
    {
        std::shared_ptr<arrow::RecordBatch> out;
        EXPECT_FALSE(
                peer->_client->finalize(reinterpret_cast<int64_t>(groups[2] + offset), &out).ok());
    }

    task1.reset();
    task1_base.reset();
    for (size_t i = 2; i < groups.size(); ++i) {
        reinterpret_cast<AggregatePythonUDAFData*>(groups[i] + offset)->~AggregatePythonUDAFData();
    }
    EXPECT_EQ(1, total_active_clients(tmpl->_runtime));

    // Closing task1's stream must reclaim its 4 remaining instances while keeping peer's state intact.
    std::string live_after_close;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        auto result = ColumnString::create();
        peer->insert_result_into(peer_place, *result);
        live_after_close = result->get_data_at(0).to_string();
        if (live_after_close == "1") {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ("1", live_after_close);
    peer->destroy(peer_place);
    ASSERT_TRUE(peer->_client->close().ok());
    peer.reset();

    task2->destroy(merged_place);
    task2.reset();
    task2_base.reset();
    EXPECT_EQ(0, total_active_clients(tmpl->_runtime));
}

TEST(PythonUDAFClientTest, AggFnEvaluatorCloneCreatesDedicatedPythonUdafClients) {
    auto version = detect_python_flight_env();
    if (!version) {
        GTEST_SKIP() << "Requires python3 with pandas and pyarrow.flight";
    }

    auto* env = ExecEnv::GetInstance();
    auto* old_pool = env->arrow_memory_pool();
    env->_arrow_memory_pool = arrow::default_memory_pool();
    Defer restore_pool([&] { env->_arrow_memory_pool = old_pool; });

    auto worker1 = start_real_python_server(*version);
    auto worker2 = start_real_python_server(*version);
    ASSERT_NE(worker1, nullptr);
    ASSERT_NE(worker2, nullptr);
    Defer shutdown_workers([&] {
        worker1->shutdown();
        worker2->shutdown();
    });

    auto str_type = std::make_shared<DataTypeString>();
    auto tmpl = make_opened_inline_udaf(*version, 7402, 2, "join_ordered", "JoinOrdered", R"(
class JoinOrdered:
    def __init__(self):
        self.items = []
    @property
    def aggregate_state(self):
        return self.items
    def accumulate(self, s):
        self.items.append(s)
    def merge(self, other):
        self.items.extend(other)
    def finish(self):
        return "-".join(self.items)
)",
                                        DataTypes {str_type}, str_type, {worker1, worker2});
    auto runtime = tmpl->_runtime;

    TTypeNode ret_type_node;
    ret_type_node.__set_type(TTypeNodeType::SCALAR);
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::STRING);
    ret_type_node.__set_scalar_type(scalar_type);
    TTypeDesc ret_type;
    ret_type.__set_types({ret_type_node});

    TExprNode desc;
    desc.__set_node_type(TExprNodeType::AGG_EXPR);
    desc.__set_is_nullable(false);
    desc.__set_fn(tmpl->_fn);
    desc.fn.__set_ret_type(ret_type);
    desc.__isset.fn = true;

    RuntimeState state;
    {
        ObjectPool pool;
        auto plain_eval = AggFnEvaluator::create_unique(desc, false, false);
        plain_eval->_data_type = str_type;
        plain_eval->_function = tmpl;

        auto* cloned1 = plain_eval->clone(&state, &pool);
        auto* cloned2 = plain_eval->clone(&state, &pool);
        auto* fn1 = assert_cast<AggregatePythonUDAF*>(cloned1->_function.get());
        auto* fn2 = assert_cast<AggregatePythonUDAF*>(cloned2->_function.get());
        EXPECT_NE(fn1, tmpl.get());
        EXPECT_NE(fn2, tmpl.get());
        EXPECT_NE(fn1, fn2);
        EXPECT_NE(fn1->_client->get_process(), fn2->_client->get_process());
        EXPECT_EQ(2, total_active_clients(runtime));
    }
    EXPECT_EQ(0, total_active_clients(runtime));
}

} // namespace doris
