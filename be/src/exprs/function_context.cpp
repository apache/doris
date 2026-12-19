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

#include "exprs/function_context.h"

#include <gen_cpp/Types_types.h>

#include <iostream>
#include <utility>

// Be careful what this includes since this needs to be linked into UDF's
// binary. For example, it would be unfortunate if they had a random dependency
// on libhdfs.
#include "common/cast_set.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/string_ref.h"
#include "runtime/query_context.h"
#include "runtime/runtime_state.h"

namespace doris {

static const int MAX_WARNINGS = 1000;

std::unique_ptr<doris::FunctionContext> FunctionContext::create_context(
        RuntimeState* state, const DataTypePtr& return_type,
        const std::vector<DataTypePtr>& arg_types) {
    auto ctx = std::unique_ptr<doris::FunctionContext>(new doris::FunctionContext());
    ctx->_state = state;
    ctx->_return_type = return_type;
    ctx->_arg_types = arg_types;
    ctx->_num_warnings = 0;
    ctx->_thread_local_fn_state = nullptr;
    ctx->_fragment_local_fn_state = nullptr;
    return ctx;
}

void FunctionContext::set_constant_cols(
        const std::vector<std::shared_ptr<doris::ConstantExprResult>>& constant_cols) {
    _constant_cols = constant_cols;
}

void FunctionContext::set_dict_function(const TDictFunction& dict_function) {
    _dict_function = std::make_shared<const TDictFunction>(dict_function);
}

std::unique_ptr<FunctionContext> FunctionContext::clone() {
    auto new_context = create_context(_state, _return_type, _arg_types);
    new_context->_constant_cols = _constant_cols;
    new_context->_fragment_local_fn_state = _fragment_local_fn_state;
    new_context->_check_overflow_for_decimal = _check_overflow_for_decimal;
    new_context->_enable_strict_mode = _enable_strict_mode;
    new_context->_is_auto_partition_boundary_context = _is_auto_partition_boundary_context;
    new_context->_string_as_jsonb_string = _string_as_jsonb_string;
    new_context->_jsonb_string_as_string = _jsonb_string_as_string;
    return new_context;
}

void FunctionContext::set_function_state(FunctionStateScope scope, std::shared_ptr<void> ptr) {
    switch (scope) {
    case FunctionStateScope::THREAD_LOCAL:
        _thread_local_fn_state = std::move(ptr);
        break;
    case FunctionStateScope::FRAGMENT_LOCAL:
        _fragment_local_fn_state = std::move(ptr);
        break;
    default:
        std::stringstream ss;
        ss << "Unknown FunctionStateScope: " << static_cast<int>(scope);
        set_error(ss.str().c_str());
    }
}

void FunctionContext::set_error(const char* error_msg) {
    if (_error_msg.empty()) {
        _error_msg = error_msg;
        std::stringstream ss;
        ss << "UDF ERROR: " << error_msg;

        if (_state != nullptr) {
            _state->cancel(Status::InternalError(ss.str()));
        }
    }
}

bool FunctionContext::add_warning(const char* warning_msg) {
    if (_num_warnings++ >= MAX_WARNINGS) {
        return false;
    }

    std::stringstream ss;
    ss << "UDF WARNING: " << warning_msg;

    if (_state != nullptr) {
        return _state->log_error(ss.str());
    } else {
        std::cerr << ss.str() << std::endl;
        return true;
    }
}

const DataTypePtr FunctionContext::get_arg_type(int arg_idx) const {
    if (arg_idx < 0 || arg_idx >= _arg_types.size()) {
        return nullptr;
    }
    return _arg_types[arg_idx];
}

bool FunctionContext::is_col_constant(int i) const {
    if (i < 0 || i >= _constant_cols.size()) {
        return false;
    }
    return _constant_cols[i] != nullptr;
}

doris::ConstantExprResult* FunctionContext::get_constant_col(int i) const {
    if (i < 0 || i >= _constant_cols.size()) {
        return nullptr;
    }
    return _constant_cols[i].get();
}

Status FunctionContext::set_udf_prepare_params(TJavaUdfExecutorCtorParams& params) const {
    if (!params.fn.use_ai_resource) {
        return Status::OK();
    }
    const auto* arg = get_constant_col(0);
    if (arg == nullptr || arg->column().is_null_at(0)) {
        return Status::InvalidArgument("Expected a constant resource name");
    }
    auto* query = _state ? _state->get_query_ctx() : nullptr;
    if (query == nullptr || !query->get_ai_resources()) {
        return Status::InvalidArgument("Missing AI resources for function");
    }
    const auto& resources = *query->get_ai_resources();
    const auto name = arg->column().get_data_at(0).to_string();
    const auto it = resources.find(name);
    if (it == resources.end()) {
        return Status::InvalidArgument("AI resource '{}' not found", name);
    }
    // Only the selected endpoint is authorized. Embedding can have independent credentials.
    const auto& r = it->second;
    auto& prepare = params.prepare_params;
    prepare.__set_ai_resource({{"endpoint", r.endpoint},
                               {"provider_type", r.provider_type},
                               {"model_name", r.model_name},
                               {"max_retries", std::to_string(r.max_retries)},
                               {"retry_delay_second", std::to_string(r.retry_delay_second)}});
    if (r.__isset.api_key) {
        prepare.ai_resource.emplace("api_key", r.api_key);
    }
    params.__isset.prepare_params = true;
    return Status::OK();
}

int FunctionContext::get_num_args() const {
    return cast_set<int>(_arg_types.size());
}

const DataTypePtr FunctionContext::get_return_type() const {
    return _return_type;
}

void* FunctionContext::get_function_state(FunctionStateScope scope) const {
    switch (scope) {
    case FunctionStateScope::THREAD_LOCAL:
        return _thread_local_fn_state.get();
    case FunctionStateScope::FRAGMENT_LOCAL:
        return _fragment_local_fn_state.get();
    default:
        // TODO: signal error somehow
        return nullptr;
    }
}

StringRef FunctionContext::create_temp_string_val(int64_t len) {
    _string_result.resize(len);
    return StringRef((uint8_t*)_string_result.c_str(), len);
}

} // namespace doris
