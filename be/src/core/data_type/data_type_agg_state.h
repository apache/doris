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

#pragma once

#include <gen_cpp/data.pb.h>

#include "common/consts.h"
#include "common/exception.h"
#include "common/status.h"
#include "core/column/column_fixed_length_object.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_fixed_length_object.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type_serde/data_type_string_serde.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"

namespace doris {

class DataTypeAggState : public DataTypeString {
public:
    DataTypeAggState(DataTypes sub_types, bool result_is_nullable, std::string function_name,
                     int be_exec_version, DataTypePtr result_type)
            : _result_is_nullable(result_is_nullable),
              _sub_types(std::move(sub_types)),
              _function_name(std::move(function_name)),
              _be_exec_version(be_exec_version),
              _result_type(result_type) {
        // Legacy tables have no result signature. Reproduce the old factory argument exactly:
        // decimal inputs up to Decimal128 use a Decimal128 accumulator, even when the new
        // session enables Decimal256. Keep _result_type absent when forwarding old metadata.
        if (!result_type) {
            DORIS_CHECK(!_sub_types.empty());
            const auto& input = _sub_types.front();
            auto primitive = input->get_primitive_type();
            if (is_decimalv3(primitive)) {
                int precision = primitive == PrimitiveType::TYPE_DECIMAL256
                                        ? BeConsts::MAX_DECIMAL256_PRECISION
                                        : BeConsts::MAX_DECIMAL128_PRECISION;
                result_type = DataTypeFactory::instance().create_data_type(
                        primitive, input->is_nullable(), precision, input->get_scale());
            } else {
                result_type = input;
            }
        }
        _agg_function = AggregateFunctionSimpleFactory::instance().get(
                _function_name, _sub_types, result_type, _result_is_nullable, _be_exec_version);
        if (_agg_function == nullptr ||
            !BeExecVersionManager::check_be_exec_version(be_exec_version)) {
            throw Exception(ErrorCode::INVALID_ARGUMENT,
                            "DataTypeAggState function get failed, type={}",
                            DataTypeAggState::do_get_name());
        }
        // Keep the published AGG_STATE column/storage contract independent of query options.
        // Only nullable byte encoding is adapted; the nested aggregate always executes V2.
        _agg_function = make_agg_state_compatible_function(std::move(_agg_function));
        // Old SUM cells contain only the numeric value. In particular, an old zero
        // must remain a real zero. Nullable SUM already has a persisted validity flag.
        if (has_presence_flag()) {
            _agg_function = make_agg_state_with_presence(std::move(_agg_function));
        }
        _agg_function->set_version(be_exec_version);
        _agg_serialized_type = _agg_function->get_serialized_type();
    }
    DataTypeAggState() {
        // Nothing to do. For this constructor, we only need it to represent a basic primitive type.
    }

    const std::string get_family_name() const override { return "AggState"; }

    bool equals(const IDataType& rhs) const override {
        const auto* other = typeid_cast<const DataTypeAggState*>(&rhs);
        if (!other) {
            return false;
        }
        return has_presence_flag() == other->has_presence_flag() && same_signature(*other);
    }

    bool same_signature(const DataTypeAggState& rhs) const {
        if (_function_name != rhs._function_name ||
            _result_is_nullable != rhs._result_is_nullable ||
            _sub_types.size() != rhs._sub_types.size()) {
            return false;
        }
        for (size_t i = 0; i < _sub_types.size(); ++i) {
            if (!_sub_types[i]->equals(*rhs._sub_types[i])) {
                return false;
            }
        }
        // Default-constructed types only represent the primitive AggState type and have no function.
        if (_function_name.empty()) {
            return true;
        }
        // Legacy SUM(INT) and explicit SUM(INT) both return BIGINT. Compare the effective
        // result, not whether it was persisted; different Decimal128/256 results still differ.
        return _agg_function->get_return_type()->equals(*rhs._agg_function->get_return_type());
    }

    std::string do_get_name() const override {
        return fmt::format(
                       "AggState(function_name={},result_is_nullable={},arguments=[{}],be_exec_"
                       "version={}"
                       ")",
                       _function_name, _result_is_nullable, get_types_string(), _be_exec_version) +
               (_result_type ? " result=" + _result_type->get_name() : "");
    }

    std::string get_function_name() const { return _function_name; }

    PrimitiveType get_primitive_type() const override { return PrimitiveType::TYPE_AGG_STATE; }

    const DataTypes& get_sub_types() const { return _sub_types; }

    using IDataType::to_protobuf;
    void to_protobuf(PTypeDesc*, PTypeNode* node, PScalarType*) const override {
        if (_function_name.empty()) {
            return;
        }
        auto* state = node->mutable_agg_state();
        state->set_function_name(_function_name);
        state->set_result_is_nullable(_result_is_nullable);
        state->set_be_exec_version(_be_exec_version);
        for (const auto& arg : _sub_types) {
            arg->to_protobuf(state->add_sub_types());
            state->add_sub_type_nullables(arg->is_nullable());
        }
        if (_result_type) {
            _result_type->to_protobuf(state->mutable_result_type());
        }
    }

    void to_pb_column_meta(PColumnMeta* col_meta) const override {
        IDataType::to_pb_column_meta(col_meta);
        for (auto type : _sub_types) {
            type->to_pb_column_meta(col_meta->add_children());
        }
        col_meta->set_function_name(_function_name);
        col_meta->set_result_is_nullable(_result_is_nullable);
        col_meta->set_be_exec_version(_be_exec_version);
        // Preserve the legacy marker across block exchanges.
        if (_result_type) {
            _result_type->to_protobuf(col_meta->mutable_agg_state_result_type());
        }
    }

    bool has_presence_flag() const {
        return _be_exec_version >= AGG_STATE_PRESENCE_VERSION &&
               (_function_name == "bitmap_intersect" ||
                (_function_name == "sum" && !_sub_types[0]->is_nullable()));
    }

    MutableColumnPtr convert_presence(const DataTypeAggState& target, const IColumn& input,
                                      const UInt8* null_map) const;

    DataTypePtr get_finalized_type() const {
        auto result = _agg_function->get_return_type();
        // Only functions with a recoverable empty state can add NULL to a non-nullable
        // result. COUNT and BITMAP_INTERSECT retain their native empty-set identities.
        if (_be_exec_version >= AGG_STATE_PRESENCE_VERSION && _result_is_nullable &&
            (has_presence_flag() || _function_name == "avg" || _function_name == "min" ||
             _function_name == "max" || _function_name == "any_value" ||
             _function_name == "group_concat")) {
            return make_nullable(result);
        }
        return result;
    }

    AggregateFunctionPtr get_nested_function() const { return _agg_function; }

    int64_t get_uncompressed_serialized_bytes(const IColumn& column,
                                              int be_exec_version) const override {
        return _agg_serialized_type->get_uncompressed_serialized_bytes(column, be_exec_version);
    }

    char* serialize(const IColumn& column, char* buf, int be_exec_version) const override {
        return _agg_serialized_type->serialize(column, buf, be_exec_version);
    }

    const char* deserialize(const char* buf, MutableColumnPtr* column,
                            int be_exec_version) const override {
        return _agg_serialized_type->deserialize(buf, column, be_exec_version);
    }

    MutableColumnPtr create_column() const override {
        //need pass the agg sizeof data
        return _agg_function->create_serialize_column();
    }

    Status check_column(const IColumn& column) const override {
        return _agg_serialized_type->check_column(column);
    }

    DataTypeSerDeSPtr get_serde(int nesting_level = 1) const override {
        return _agg_serialized_type->get_serde(nesting_level);
    };

    DataTypePtr get_serialized_type() const { return _agg_serialized_type; }

    void check_function_compatibility(int read_be_exec_version) const {
        BeExecVersionManager::check_function_compatibility(read_be_exec_version, _be_exec_version,
                                                           get_nested_function()->get_name());
    }

private:
    std::string get_types_string() const {
        std::string types;
        for (auto type : _sub_types) {
            if (!types.empty()) {
                types += ", ";
            }
            types += type->get_name();
        }
        return types;
    }

    bool _result_is_nullable = false;
    //because the agg_state type maybe mapped to ColumnString or ColumnFixedLengthObject
    DataTypePtr _agg_serialized_type;
    AggregateFunctionPtr _agg_function;
    DataTypes _sub_types;
    std::string _function_name;
    int _be_exec_version = -1;
    DataTypePtr _result_type;
};

inline DataTypePtr get_serialized_type(const DataTypePtr& type) {
    if (const auto* typed = typeid_cast<const DataTypeAggState*>(type.get()); typed) {
        return typed->get_serialized_type();
    }
    return type;
}
} // namespace doris
