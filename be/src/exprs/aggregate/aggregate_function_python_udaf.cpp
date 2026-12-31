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

#include "exprs/aggregate/aggregate_function_python_udaf.h"

#include <arrow/buffer.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <fmt/format.h>

#include <algorithm>

#include "common/exception.h"
#include "common/logging.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/define_primitive_type.h"
#include "format/arrow/arrow_block_convertor.h"
#include "format/arrow/arrow_row_batch.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "runtime/user_function_cache.h"
#include "udf/python/python_env.h"
#include "udf/python/python_server.h"

namespace doris {

void AggregatePythonUDAFData::read(BufferReadable& buf) {
    // Read serialized state from buffer into serialize_data
    // This will be used later by merge() in deserialize_and_merge()
    buf.read_binary(serialize_data);
}

Status AggregatePythonUDAF::open(RuntimeState* state) {
    // Build function metadata from TFunction
    _func_meta.id = _fn.id;
    _func_meta.pool_size = _fn.__isset.pool_size ? _fn.pool_size : 3;
    _func_meta.auto_suspend = _fn.__isset.auto_suspend
                                      ? _fn.auto_suspend
                                      : PythonUDFMeta::DEFAULT_AUTO_SUSPEND_SECONDS;
    _func_meta.name = _fn.name.function_name;

    // For UDAF, symbol is in aggregate_fn
    if (_fn.__isset.aggregate_fn && _fn.aggregate_fn.__isset.symbol) {
        _func_meta.symbol = _fn.aggregate_fn.symbol;
    } else {
        return Status::InvalidArgument("Python UDAF symbol is not set");
    }

    // Determine load type (inline code or module)
    if (!_fn.function_code.empty()) {
        _func_meta.type = PythonUDFLoadType::INLINE;
        _func_meta.location = "inline";
        _func_meta.inline_code = _fn.function_code;
    } else if (!_fn.hdfs_location.empty()) {
        _func_meta.type = PythonUDFLoadType::MODULE;
        _func_meta.location = _fn.hdfs_location;
        _func_meta.checksum = _fn.checksum;
    } else {
        _func_meta.type = PythonUDFLoadType::UNKNOWN;
        _func_meta.location = "unknown";
    }

    _func_meta.input_types = argument_types;
    _func_meta.return_type = _return_type;
    _func_meta.client_type = PythonClientType::UDAF;
    _func_meta.datetime_naive = PythonUDFMeta::uses_naive_datetime(_fn);
    _func_meta.timezone = state->timezone();
    _timezone_obj = state->timezone_obj();

    // Get Python version
    if (_fn.__isset.runtime_version && !_fn.runtime_version.empty()) {
        RETURN_IF_ERROR(PythonVersionManager::instance().get_version(_fn.runtime_version,
                                                                     &_python_version));
    } else {
        return Status::InvalidArgument("Python UDAF runtime version is not set");
    }

    _func_meta.runtime_version = _python_version.full_version;
    RETURN_IF_ERROR(_func_meta.check());
    _func_meta.always_nullable = _return_type->is_nullable();

    LOG(INFO) << fmt::format("Creating Python UDAF: {}, runtime_version: {}, func_meta: {}",
                             _fn.name.function_name, _python_version.to_string(),
                             _func_meta.to_string());

    std::shared_ptr<UserFunctionCacheEntry> package_cache_entry;
    if (_func_meta.type == PythonUDFLoadType::MODULE) {
        RETURN_IF_ERROR(UserFunctionCache::instance()->get_pypath(
                _func_meta.id, _func_meta.location, _func_meta.checksum, &_func_meta.location,
                &package_cache_entry));
    }

    _runtime = DORIS_TRY(PythonServerManager::instance().get_runtime(
            _func_meta, _python_version, std::move(package_cache_entry)));
    RETURN_IF_ERROR(_init_schema());

    return Status::OK();
}

Status AggregatePythonUDAF::clone(AggregateFunctionPtr* out) const {
    if (UNLIKELY(!_runtime || !_schema)) {
        return Status::InternalError("Python UDAF {} must be opened before cloning",
                                     _func_meta.name);
    }
    auto cloned = std::make_shared<AggregatePythonUDAF>(_fn, argument_types, _return_type);
    cloned->set_version(this->version);
    cloned->_func_meta = _func_meta;
    cloned->_python_version = _python_version;
    cloned->_timezone_obj = _timezone_obj;
    cloned->_runtime = _runtime;
    cloned->_schema = _schema;
    RETURN_IF_ERROR(PythonServerManager::instance().get_client(cloned->_runtime, cloned->_func_meta,
                                                               &cloned->_client, cloned->_schema));
    *out = std::move(cloned);
    return Status::OK();
}

void AggregatePythonUDAF::create(AggregateDataPtr __restrict place) const {
    if (UNLIKELY(!_client)) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "Python UDAF client is not initialized for function {}",
                               _func_meta.name);
    }

    // Initialize the data structure
    new (place) Data();
    DCHECK(reinterpret_cast<Data*>(place)) << "Place must not be null";

    // Initialize UDAF state in Python server
    int64_t place_id = reinterpret_cast<int64_t>(place);
    if (Status st = _client->create(place_id); UNLIKELY(!st.ok())) {
        this->data(place).~Data();
        throw doris::Exception(ErrorCode::INTERNAL_ERROR, st.to_string());
    }
}

void AggregatePythonUDAF::destroy(AggregateDataPtr __restrict place) const noexcept {
    try {
        int64_t place_id = reinterpret_cast<int64_t>(place);

        // Destroy state in Python server
        if (_client) {
            Status st = _client->destroy(place_id);
            if (UNLIKELY(!st.ok())) {
                LOG(WARNING) << "Failed to destroy Python UDAF state for place_id=" << place_id
                             << ", function=" << _func_meta.name << ": " << st.to_string();
            }
        }

        this->data(place).~Data();
    } catch (const std::exception& e) {
        LOG(ERROR) << "Exception in AggregatePythonUDAF::destroy: " << e.what();
    } catch (...) {
        LOG(ERROR) << "Unknown exception in AggregatePythonUDAF::destroy";
    }
}

void AggregatePythonUDAF::add(AggregateDataPtr __restrict place, const IColumn** columns,
                              ssize_t row_num, Arena&) const {
    int64_t place_id = reinterpret_cast<int64_t>(place);
    THROW_IF_ERROR(_accumulate(place_id, columns, row_num, row_num + 1));
}

void AggregatePythonUDAF::add_batch(size_t batch_size, AggregateDataPtr* places,
                                    size_t place_offset, const IColumn** columns, Arena&,
                                    bool /*agg_many*/) const {
    if (batch_size == 0) {
        return;
    }
    THROW_IF_ERROR(_accumulate(0, columns, 0, batch_size, places, place_offset));
}

void AggregatePythonUDAF::add_batch_single_place(size_t batch_size, AggregateDataPtr place,
                                                 const IColumn** columns, Arena&) const {
    if (batch_size == 0) {
        return;
    }
    int64_t place_id = reinterpret_cast<int64_t>(place);
    THROW_IF_ERROR(_accumulate(place_id, columns, 0, batch_size));
}

void AggregatePythonUDAF::add_range_single_place(int64_t partition_start, int64_t partition_end,
                                                 int64_t frame_start, int64_t frame_end,
                                                 AggregateDataPtr place, const IColumn** columns,
                                                 Arena& arena, UInt8* current_window_empty,
                                                 UInt8* current_window_has_inited) const {
    // Calculate actual frame range
    frame_start = std::max<int64_t>(frame_start, partition_start);
    frame_end = std::min<int64_t>(frame_end, partition_end);

    if (frame_start >= frame_end) {
        if (!*current_window_has_inited) {
            *current_window_empty = true;
        }
        return;
    }

    int64_t place_id = reinterpret_cast<int64_t>(place);
    THROW_IF_ERROR(_accumulate(place_id, columns, frame_start, frame_end));

    *current_window_empty = false;
    *current_window_has_inited = true;
}

void AggregatePythonUDAF::reset(AggregateDataPtr place) const {
    if (UNLIKELY(!_client)) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "Python UDAF client is not initialized for function {}",
                               _func_meta.name);
    }
    int64_t place_id = reinterpret_cast<int64_t>(place);
    Status st = _client->reset(place_id);
    if (UNLIKELY(!st.ok())) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR, st.to_string());
    }
}

void AggregatePythonUDAF::merge(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs,
                                Arena&) const {
    if (UNLIKELY(!_client)) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "Python UDAF client is not initialized for function {}",
                               _func_meta.name);
    }
    int64_t place_id = reinterpret_cast<int64_t>(place);
    const auto& rhs_data = this->data(rhs);
    auto serialized_state =
            arrow::Buffer::Wrap(reinterpret_cast<const uint8_t*>(rhs_data.serialize_data.data()),
                                rhs_data.serialize_data.size());
    Status st = _client->merge(place_id, serialized_state);
    if (UNLIKELY(!st.ok())) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR, st.to_string());
    }
}

void AggregatePythonUDAF::serialize(ConstAggregateDataPtr __restrict place,
                                    BufferWritable& buf) const {
    if (UNLIKELY(!_client)) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "Python UDAF client is not initialized for function {}",
                               _func_meta.name);
    }
    int64_t place_id = reinterpret_cast<int64_t>(place);
    std::shared_ptr<arrow::Buffer> serialized_state;
    Status st = _client->serialize(place_id, &serialized_state);
    if (UNLIKELY(!st.ok())) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR, st.to_string());
    }
    const char* data = reinterpret_cast<const char*>(serialized_state->data());
    size_t size = serialized_state->size();
    buf.write_binary(StringRef {data, size});
}

void AggregatePythonUDAF::deserialize(AggregateDataPtr __restrict place, BufferReadable& buf,
                                      Arena&) const {
    this->data(place).read(buf);
}

void AggregatePythonUDAF::insert_result_into(ConstAggregateDataPtr __restrict place,
                                             IColumn& to) const {
    if (UNLIKELY(!_client)) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "Python UDAF client is not initialized for function {}",
                               _func_meta.name);
    }
    int64_t place_id = reinterpret_cast<int64_t>(place);
    std::shared_ptr<arrow::RecordBatch> result;
    THROW_IF_ERROR(_client->finalize(place_id, &result));

    Block result_block;
    DataTypes types = {_return_type};
    THROW_IF_ERROR(PythonArrowBlockConvertor(result->schema(), _timezone_obj)
                           .convert_from_arrow(result, types, &result_block));

    if (result_block.rows() != 1) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR, "Expected 1 row in result block, got {}",
                               result_block.rows());
    }

    auto& result_column = result_block.get_by_position(0).column;
    to.insert_from(*result_column, 0);
}

Status AggregatePythonUDAF::_init_schema() {
    std::vector<std::shared_ptr<arrow::Field>> fields;

    // Flight fixes the stream schema once; it must match the accumulated Python batches.
    const PythonArrowSchemaConvertor schema_convertor(_func_meta.timezone,
                                                      _func_meta.datetime_naive);
    for (size_t i = 0; i < argument_types.size(); ++i) {
        std::shared_ptr<arrow::DataType> arrow_type;
        RETURN_IF_ERROR(schema_convertor.convert_to_arrow_type(argument_types[i], &arrow_type));
        fields.push_back(create_arrow_field_with_metadata(std::to_string(i), arrow_type,
                                                          argument_types[i]->is_nullable(),
                                                          argument_types[i]->get_primitive_type()));
    }

    // Add places column for GROUP BY aggregation (always included, NULL in single-place mode)
    fields.push_back(arrow::field("places", arrow::int64()));
    // Add binary_data column for merge operations
    fields.push_back(arrow::field("binary_data", arrow::binary()));
    _schema = arrow::schema(fields);
    return Status::OK();
}

Status AggregatePythonUDAF::_accumulate(int64_t place_id, const IColumn** columns,
                                        int64_t row_num_start, int64_t row_num_end,
                                        AggregateDataPtr* places, size_t place_offset) const {
    if (UNLIKELY(!_client)) {
        return Status::InternalError("Python UDAF client is not initialized for function {}",
                                     _func_meta.name);
    }

    // Zero-copy: Use full columns with range specification
    Block input_block;
    for (size_t i = 0; i < argument_types.size(); ++i) {
        input_block.insert(
                ColumnWithTypeAndName(columns[i]->get_ptr(), argument_types[i], std::to_string(i)));
    }

    const bool is_single_place = (places == nullptr);
    if (!is_single_place) {
        auto batch_size = static_cast<size_t>(row_num_end);
        for (size_t i = 0; i < argument_types.size(); ++i) {
            DCHECK_EQ(columns[i]->size(), batch_size);
        }
        auto places_col = ColumnInt64::create(batch_size);
        auto& places_data = places_col->get_data();
        for (size_t i = static_cast<size_t>(row_num_start); i < batch_size; ++i) {
            places_data[i] = reinterpret_cast<int64_t>(places[i] + place_offset);
        }
        static DataTypePtr places_type =
                DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);
        input_block.insert(ColumnWithTypeAndName(std::move(places_col), places_type, "places"));
    }

    PythonArrowBlockConvertor converter(input_block, _func_meta.timezone, _timezone_obj,
                                        _func_meta.datetime_naive);
    RETURN_IF_ERROR(converter.init());
    std::shared_ptr<arrow::RecordBatch> batch;
    RETURN_IF_ERROR(converter.convert_to_arrow(input_block,
                                               ExecEnv::GetInstance()->arrow_memory_pool(), &batch,
                                               row_num_start, row_num_end));
    RETURN_IF_ERROR(_client->accumulate(place_id, is_single_place, *batch, 0, batch->num_rows()));
    return Status::OK();
}

} // namespace doris
