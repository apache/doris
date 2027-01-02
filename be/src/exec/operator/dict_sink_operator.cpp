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

#include "exec/operator/dict_sink_operator.h"

#include "common/exception.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/primitive_type.h"
#include "exec/common/hash_table/hash_key_type.h"
#include "exec/common/util.hpp"
#include "exprs/function/complex_hash_map_dictionary.h"
#include "exprs/function/dictionary.h"
#include "exprs/function/dictionary_factory.h"
#include "exprs/function/dictionary_util.h"
#include "exprs/function/ip_address_dictionary.h"

namespace doris {

Status DictSinkLocalState::init(RuntimeState* state, LocalSinkStateInfo& info) {
    RETURN_IF_ERROR(Base::init(state, info));
    auto& p = _parent->cast<DictSinkOperatorX>();
    _output_vexpr_ctxs.resize(p._output_vexpr_ctxs.size());
    for (size_t i = 0; i < _output_vexpr_ctxs.size(); i++) {
        RETURN_IF_ERROR(p._output_vexpr_ctxs[i]->clone(state, _output_vexpr_ctxs[i]));
    }
    return Status::OK();
}

Status DictSinkLocalState::close(RuntimeState* state, Status exec_status) {
    // Cancellation can leave buffered columns here before load_dict consumes them.
    if (_dict_input_block.columns() != 0) {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
                ExecEnv::GetInstance()->dict_factory()->mem_tracker());
        _dict_input_block.clear();
    }
    return Base::close(state, exec_status);
}

Status DictSinkLocalState::load_dict(RuntimeState* state) {
    const auto& p = _parent->cast<DictSinkOperatorX>();

    // now key_output_expr_slots size only 1
    auto input_block = _dict_input_block.to_block();

    for (auto& data : input_block) {
        data.column = std::move(*data.column).mutate()->convert_column_if_overflow();
    }

    ColumnsWithTypeAndName key_data;

    ColumnsWithTypeAndName value_data;

    for (long key_expr_id : p._key_output_expr_slots) {
        auto key_expr_ctx = _output_vexpr_ctxs[key_expr_id];
        ColumnWithTypeAndName key_exec_data;
        RETURN_IF_ERROR(key_expr_ctx->execute(&input_block, key_exec_data));

        key_data.push_back(key_exec_data);
    }

    for (size_t i = 0; i < p._value_output_expr_slots.size(); i++) {
        auto value_expr_id = p._value_output_expr_slots[i];
        auto value_name = p._value_names[i];
        auto value_expr_ctx = _output_vexpr_ctxs[value_expr_id];

        ColumnPtr value_column;
        RETURN_IF_ERROR(value_expr_ctx->execute(&input_block, value_column));
        auto value_type = value_expr_ctx->execute_type(&input_block);
        value_data.push_back({value_column, value_type, value_name});
    }

    RETURN_IF_ERROR(check_dict_input_data(key_data, value_data, p._skip_null_key));
    const auto& dict_name = p._dictionary_name;

    DictionaryPtr dict = nullptr;

    switch (p._layout_type) {
    case TDictLayoutType::type::IP_TRIE: {
        if (key_data.size() != 1) {
            return Status::InvalidArgument("IP_TRIE dict key size must be 1");
        }
        dict = create_ip_trie_dict_from_column(dict_name, key_data[0], value_data);
        break;
    }
    case TDictLayoutType::type::HASH_MAP: {
        dict = create_complex_hash_map_dict_from_column(dict_name, key_data, value_data);
        break;
    }
    default:
        return Status::InvalidArgument("Unknown layout type");
    }
    if (dict == nullptr) {
        return Status::InternalError("Failed to create dictionary");
    }

    if (dict->allocated_bytes() > p._memory_limit) {
        return Status::InvalidArgument(
                "load dict memory limit exceeded , current memory usage: {} , memory limit: {}",
                dict->allocated_bytes(), p._memory_limit);
    }

    LOG(INFO) << fmt::format("Refresh dictionary {}, version: {}", p._dictionary_id, p._version_id);
    RETURN_IF_ERROR(ExecEnv::GetInstance()->dict_factory()->refresh_dict(p._dictionary_id,
                                                                         p._version_id, dict));
    return Status::OK();
}

DictSinkOperatorX::DictSinkOperatorX(int operator_id, const RowDescriptor& row_desc,
                                     const std::vector<TExpr>& dict_input_expr,
                                     const TDictionarySink& dict_sink)
        : Base(operator_id, 0, 0),
          _dictionary_id(dict_sink.dictionary_id),
          _version_id(dict_sink.version_id),
          _dictionary_name(dict_sink.dictionary_name),
          _layout_type(dict_sink.layout_type),
          _key_output_expr_slots(dict_sink.key_output_expr_slots),
          _value_output_expr_slots(dict_sink.value_output_expr_slots),
          _value_names(dict_sink.value_names),
          _row_desc(row_desc),
          _t_output_expr(dict_input_expr),
          _skip_null_key(dict_sink.skip_null_key),
          _memory_limit(dict_sink.memory_limit) {}

Status DictSinkOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Base::prepare(state));
    if (_value_output_expr_slots.size() != _value_names.size()) {
        return Status::InternalError("value_output_expr_slots.size() != value_names.size()");
    }
    if (_child->parallel_tasks() != 1) {
        return Status::InternalError("DictSinkOperatorX parallel must be 1");
    }
    // prepare output_expr
    // From the thrift expressions create the real exprs.
    RETURN_IF_ERROR(VExpr::create_expr_trees(_t_output_expr, _output_vexpr_ctxs));
    // Prepare the exprs to run.
    RETURN_IF_ERROR(VExpr::prepare(_output_vexpr_ctxs, state, _row_desc));
    RETURN_IF_ERROR(VExpr::open(_output_vexpr_ctxs, state));

    // Resolve slots against load_dict's input before staging any rows. A rejected
    // digest key or value would otherwise be released on the dictionary tracker.
    const Block input_schema(VectorizedUtils::create_columns_with_type_and_name(_row_desc));
    DataTypes key_types;
    key_types.reserve(_key_output_expr_slots.size());
    for (auto key_expr_id : _key_output_expr_slots) {
        auto key_expr = _output_vexpr_ctxs[key_expr_id]->root();
        if (!key_expr->is_slot_ref()) {
            return Status::InvalidArgument(
                    "DictSinkOperatorX expr must be slot ref , but now is {}",
                    key_expr->expr_name());
        }
        auto type = key_expr->execute_type(&input_schema);
        // Composite keys can fall back to serialization, but ColumnComplexType
        // (e.g. QUANTILE_STATE) does not implement the hash-key serializer.
        if (is_var_len_object(type->get_primitive_type())) {
            return Status::InvalidArgument("Dictionary({}) key has unsupported type {}",
                                           _dictionary_name, type->get_name());
        }
        key_types.push_back(std::move(type));
    }
    if (_layout_type == TDictLayoutType::HASH_MAP) {
        // Use the same key selection as ComplexHashMapDictionary, independently of
        // the attribute types accepted by IDictionary::cast_type.
        RETURN_IF_CATCH_EXCEPTION({ (void)get_hash_key_type(key_types); });
    } else if (_layout_type == TDictLayoutType::IP_TRIE &&
               (key_types.size() != 1 ||
                !is_string_type(key_types.front()->get_primitive_type()))) {
        return Status::InvalidArgument("Dictionary({}) IP_TRIE requires one string key",
                                       _dictionary_name);
    }
    for (size_t i = 0; i < _value_output_expr_slots.size(); ++i) {
        auto value_expr = _output_vexpr_ctxs[_value_output_expr_slots[i]]->root();
        if (!value_expr->is_slot_ref()) {
            return Status::InvalidArgument(
                    "DictSinkOperatorX expr must be slot ref , but now is {}",
                    value_expr->expr_name());
        }
        const auto type = value_expr->execute_type(&input_schema);
        if (!IDictionary::cast_type(remove_nullable(type).get(),
                                    [](const auto&) { return true; })) {
            return Status::InvalidArgument("Dictionary({}) attribute {} has unsupported type {}",
                                           _dictionary_name, _value_names[i], type->get_name());
        }
    }

    return Status::OK();
}

Status DictSinkOperatorX::sink_impl(RuntimeState* state, Block* in_block, bool eos) {
    auto& local_state = get_local_state(state);
    SCOPED_TIMER(local_state.exec_time_counter());
    COUNTER_UPDATE(local_state.rows_input_counter(), (int64_t)in_block->rows());

    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(ExecEnv::GetInstance()->dict_factory()->mem_tracker());

    if (local_state._dict_input_block.columns() == 0) {
        local_state._dict_input_block = Block(VectorizedUtils::create_empty_block(_row_desc));
    }

    if (in_block->rows() != 0) {
        RETURN_IF_ERROR(local_state._dict_input_block.merge_ignore_overflow(std::move(*in_block)));
    }

    if (eos) {
        RETURN_IF_ERROR(local_state.load_dict(state));
    }

    return Status::OK();
}

} // namespace doris
