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

#include "exprs/function/function_python_udf.h"

#include <arrow/record_batch.h>
#include <arrow/type_fwd.h>
#include <fmt/core.h>
#include <glog/logging.h>

#include <cstddef>
#include <cstdint>
#include <ctime>
#include <memory>

#include "common/status.h"
#include "core/block/block.h"
#include "format/arrow/arrow_block_convertor.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "udf/python/python_server.h"
#include "udf/python/python_udf_client.h"
#include "udf/python/python_udf_meta.h"
#include "util/timezone_utils.h"

namespace doris {

PythonFunctionCall::PythonFunctionCall(const TFunction& fn, const DataTypes& argument_types,
                                       const DataTypePtr& return_type)
        : _fn(fn), _argument_types(argument_types), _return_type(return_type) {}

Status PythonFunctionCall::open(FunctionContext* context,
                                FunctionContext::FunctionStateScope scope) {
    // Global prepare also calls THREAD_LOCAL open; create the client on first execution
    // so package installation cannot stall fragment preparation.
    if (scope == FunctionContext::FunctionStateScope::FRAGMENT_LOCAL ||
        !_fn.python_packages.empty()) {
        return Status::OK();
    }
    return _create_python_udf_client(context);
}

Status PythonFunctionCall::_create_python_udf_client(FunctionContext* context) const {
    PythonVersion version;
    PythonUDFMeta func_meta;
    RETURN_IF_ERROR(PythonUDFMeta::from_thrift(_fn, PythonClientType::UDF, _argument_types,
                                               _return_type, context->state()->timezone(),
                                               &func_meta, &version));
    LOG(INFO) << fmt::format("runtime_version: {}, func_meta: {}", version.to_string(),
                             func_meta.to_string());

    PythonUDFClientPtr client = nullptr;
    RETURN_IF_ERROR(PythonServerManager::instance().get_client(
            func_meta, version, &client, nullptr, nullptr,
            [context] { return context->state()->is_cancelled(); }));

    if (!client) {
        return Status::InternalError("Python UDF client is null");
    }

    context->set_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL, client);
    LOG(INFO) << fmt::format("Successfully get python UDF client, process: {}",
                             client->print_process());
    return Status::OK();
}

Status PythonFunctionCall::execute_impl(FunctionContext* context, Block& block,
                                        const ColumnNumbers& arguments, uint32_t result,
                                        size_t num_rows) const {
    auto client = reinterpret_cast<PythonUDFClient*>(
            context->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
    if (!client) {
        RETURN_IF_ERROR(_create_python_udf_client(context));
        client = reinterpret_cast<PythonUDFClient*>(
                context->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
    }

    int64_t input_rows = num_rows;
    uint32_t input_columns = block.columns();
    DCHECK(input_columns > 0 && result < input_columns &&
           _argument_types.size() == arguments.size());
    Block input_block;
    Block output_block;

    if (!_return_type->equals(*block.get_by_position(result).type)) {
        return Status::InternalError(fmt::format("Python UDF output type {} not equal to {}",
                                                 block.get_by_position(result).type->get_name(),
                                                 _return_type->get_name()));
    }

    for (uint32_t i = 0; i < arguments.size(); ++i) {
        if (!_argument_types[i]->equals(*block.get_by_position(arguments[i]).type)) {
            return Status::InternalError(
                    fmt::format("Python UDF input type {} not equal to {}",
                                block.get_by_position(arguments[i]).type->get_name(),
                                _argument_types[i]->get_name()));
        }
        input_block.insert(block.get_by_position(arguments[i]));
    }

    std::shared_ptr<arrow::RecordBatch> input_batch;
    std::shared_ptr<arrow::RecordBatch> output_batch;
    const auto& timezone_obj = context->state()->timezone_obj();
    PythonArrowBlockConvertor converter(input_block, context->state()->timezone(), timezone_obj,
                                        PythonUDFMeta::uses_naive_datetime(_fn));
    RETURN_IF_ERROR(converter.init());
    if (arguments.empty()) {
        RETURN_IF_ERROR(
                make_zero_column_arrow_batch(converter.arrow_schema(), input_rows, &input_batch));
    } else {
        RETURN_IF_ERROR(converter.convert_to_arrow(
                input_block, ExecEnv::GetInstance()->arrow_memory_pool(), &input_batch));
    }
    RETURN_IF_ERROR(client->evaluate(*input_batch, &output_batch));
    int64_t output_rows = output_batch->num_rows();

    if (output_batch->num_columns() != 1) {
        return Status::InternalError(fmt::format("Python UDF output columns {} not equal to 1",
                                                 output_batch->num_columns()));
    }

    if (input_rows != output_rows) {
        return Status::InternalError(fmt::format(
                "Python UDF output rows {} not equal to input rows {}", output_rows, input_rows));
    }

    RETURN_IF_ERROR(PythonArrowBlockConvertor(output_batch->schema(), timezone_obj)
                            .convert_from_arrow(output_batch, {_return_type}, &output_block));
    DCHECK_EQ(output_block.columns(), 1);
    block.replace_by_position(result, std::move(output_block.get_by_position(0).column));
    return Status::OK();
}

Status PythonFunctionCall::close(FunctionContext* context,
                                 FunctionContext::FunctionStateScope scope) {
    if (scope != FunctionContext::FunctionStateScope::THREAD_LOCAL) {
        return Status::OK();
    }
    auto client = reinterpret_cast<PythonUDFClient*>(context->get_function_state(scope));
    // Empty inputs and preparation-only contexts may never have executed the function.
    if (!client) {
        return Status::OK();
    }
    Status st = client->close();
    context->set_function_state(scope, nullptr);
    return st;
}

} // namespace doris
