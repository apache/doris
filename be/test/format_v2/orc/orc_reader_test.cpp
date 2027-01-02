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

#include "format_v2/orc/orc_reader.h"

#include <cctz/time_zone.h>
#include <errno.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <orc/OrcFile.hh>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type/primitive_type.h"
#include "core/data_type_serde/orc_timestamp_decode_context.h"
#include "core/value/timestamptz_value.h"
#include "cpp/sync_point.h"
#include "exprs/create_predicate_function.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vdirect_in_predicate.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format/orc/orc_memory_stream_test.h"
#include "format_v2/column_mapper.h"
#include "format_v2/expr/cast.h"
#include "format_v2/expr/delete_predicate.h"
#include "format_v2/file_reader.h"
#include "format_v2/native_table_reader.h"
#include "format_v2/orc/orc_search_argument.h"
#include "format_v2/parquet/parquet_profile.h"
#include "format_v2/schema_projection.h"
#include "format_v2/schema_reader.h"
#include "gen_cpp/Types_types.h"
#include "io/fs/buffered_reader.h"
#include "io/fs/file_meta_cache.h"
#include "io/io_common.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "storage/segment/condition_cache.h"
#include "storage/utils.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/timezone_utils.h"

namespace doris {
namespace {

class ScopedDebugPoint {
public:
    ScopedDebugPoint(std::string name, std::function<void()> callback)
            : _name(std::move(name)), _enable_debug_points(config::enable_debug_points) {
        test::set_config(config::enable_debug_points, true);
        DebugPoints::instance()->add_with_callback(_name, std::move(callback));
    }

    ScopedDebugPoint(std::string name, std::function<void(::orc::StringDictionary*)> callback)
            : _name(std::move(name)), _enable_debug_points(config::enable_debug_points) {
        test::set_config(config::enable_debug_points, true);
        DebugPoints::instance()->add_with_callback(_name, std::move(callback));
    }

    ~ScopedDebugPoint() {
        DebugPoints::instance()->remove(_name);
        test::set_config(config::enable_debug_points, _enable_debug_points);
    }

private:
    std::string _name;
    bool _enable_debug_points;
};

std::filesystem::path find_repo_file(std::string_view relative_path) {
    auto dir = std::filesystem::current_path();
    while (true) {
        auto candidate = dir / relative_path;
        if (std::filesystem::exists(candidate)) {
            return candidate;
        }
        if (!dir.has_parent_path() || dir.parent_path() == dir) {
            return candidate;
        }
        dir = dir.parent_path();
    }
}

DateV2Value<DateV2ValueType> make_date_v2(uint16_t year, uint8_t month, uint8_t day) {
    DateV2Value<DateV2ValueType> value;
    value.unchecked_set_time(year, month, day, 0, 0, 0, 0);
    return value;
}

int64_t orc_date_offset(uint16_t year, uint8_t month, uint8_t day) {
    // ORC DATE is days since 1970-01-01 in the proleptic Gregorian calendar, which is not the
    // same as Doris's daynr minus the epoch daynr for year-zero dates.
    return daynr_to_epoch_days(make_date_v2(year, month, day).daynr());
}

DateV2Value<DateTimeV2ValueType> make_datetime_v2(uint16_t year, uint8_t month, uint8_t day,
                                                  uint8_t hour = 0, uint8_t minute = 0,
                                                  uint8_t second = 0, uint32_t microsecond = 0) {
    DateV2Value<DateTimeV2ValueType> value;
    value.unchecked_set_time(year, month, day, hour, minute, second, microsecond);
    return value;
}

TEST(OrcStatisticsBoundsTest, RejectsInvertedAndNanDecodedBounds) {
    EXPECT_TRUE(format::orc::detail::valid_statistics_bounds(Field::create_field<TYPE_INT>(1),
                                                             Field::create_field<TYPE_INT>(10)));
    EXPECT_FALSE(format::orc::detail::valid_statistics_bounds(Field::create_field<TYPE_INT>(10),
                                                              Field::create_field<TYPE_INT>(1)));
    EXPECT_FALSE(format::orc::detail::valid_statistics_bounds(
            Field::create_field<TYPE_DOUBLE>(std::numeric_limits<double>::quiet_NaN()),
            Field::create_field<TYPE_DOUBLE>(10)));
    EXPECT_FALSE(format::orc::detail::valid_statistics_bounds(
            Field::create_field<TYPE_STRING>("z"), Field::create_field<TYPE_STRING>("a")));
    EXPECT_FALSE(format::orc::detail::valid_statistics_bounds(
            Field::create_field<TYPE_DATEV2>(make_date_v2(2026, 7, 13)),
            Field::create_field<TYPE_DATEV2>(make_date_v2(2026, 7, 12))));
    EXPECT_FALSE(format::orc::detail::valid_statistics_bounds(
            Field::create_field<TYPE_DECIMAL128I>(Decimal128V3(10)),
            Field::create_field<TYPE_DECIMAL128I>(Decimal128V3(1))));
}

class TableLiteral : public VLiteral {
public:
    template <typename... Args>
    static std::shared_ptr<TableLiteral> create_shared(Args&&... args) {
        return std::make_shared<TableLiteral>(std::forward<Args>(args)...);
    }

    TableLiteral(const DataTypePtr& type, const Field& field)
            : VLiteral(type, field, node_type_for_field(field)) {}

private:
    static TExprNodeType::type node_type_for_field(const Field& field) {
        switch (field.get_type()) {
        case TYPE_BOOLEAN:
            return TExprNodeType::BOOL_LITERAL;
        case TYPE_TINYINT:
        case TYPE_SMALLINT:
        case TYPE_INT:
        case TYPE_BIGINT:
            return TExprNodeType::INT_LITERAL;
        case TYPE_LARGEINT:
            return TExprNodeType::LARGE_INT_LITERAL;
        case TYPE_FLOAT:
        case TYPE_DOUBLE:
            return TExprNodeType::FLOAT_LITERAL;
        case TYPE_DATE:
        case TYPE_DATETIME:
        case TYPE_DATEV2:
        case TYPE_DATETIMEV2:
        case TYPE_TIMESTAMPTZ:
            return TExprNodeType::DATE_LITERAL;
        case TYPE_DECIMALV2:
        case TYPE_DECIMAL32:
        case TYPE_DECIMAL64:
        case TYPE_DECIMAL128I:
        case TYPE_DECIMAL256:
            return TExprNodeType::DECIMAL_LITERAL;
        case TYPE_CHAR:
        case TYPE_VARCHAR:
        case TYPE_STRING:
            return TExprNodeType::STRING_LITERAL;
        case TYPE_IPV4:
            return TExprNodeType::IPV4_LITERAL;
        case TYPE_IPV6:
            return TExprNodeType::IPV6_LITERAL;
        case TYPE_TIMEV2:
            return TExprNodeType::TIMEV2_LITERAL;
        case TYPE_VARBINARY:
            return TExprNodeType::VARBINARY_LITERAL;
        case TYPE_ARRAY:
            return TExprNodeType::ARRAY_LITERAL;
        case TYPE_MAP:
            return TExprNodeType::MAP_LITERAL;
        case TYPE_STRUCT:
            return TExprNodeType::STRUCT_LITERAL;
        case TYPE_NULL:
            return TExprNodeType::NULL_LITERAL;
        default:
            return TExprNodeType::LITERAL_PRED;
        }
    }
};

class TableSlotRef : public VSlotRef {
public:
    template <typename... Args>
    static std::shared_ptr<TableSlotRef> create_shared(Args&&... args) {
        return std::make_shared<TableSlotRef>(std::forward<Args>(args)...);
    }

    TableSlotRef(int slot_id, int column_id, int column_uniq_id, const DataTypePtr& type,
                 const std::string& column_name)
            : VSlotRef(slot_id, column_id, column_uniq_id), _cname(column_name) {
        _data_type = type;
    }

    Status prepare(RuntimeState* state, const RowDescriptor& desc, VExprContext* context) override {
        if (_prepared) {
            return Status::OK();
        }
        _prepared = true;
        _prepare_finished = true;
        return Status::OK();
    }

    const std::string& expr_name() const override { return _cname; }
    const std::string& column_name() const override { return _cname; }

private:
    const std::string _cname;
};

constexpr int64_t ROW_COUNT = 5;
constexpr int64_t PRIMITIVE_ROW_COUNT = 3;
constexpr int64_t TIMESTAMP_ROUNDING_ROW_COUNT = 4;
constexpr int64_t COMPLEX_ROW_COUNT = 3;
constexpr int64_t DEEP_NESTED_ROW_COUNT = 4;
constexpr int64_t DEEP_NESTED_BATCH_CAPACITY = 16;
constexpr int64_t NULL_ROW = 1;
constexpr int64_t PREFETCH_ROW_COUNT = 256;

VExprSPtr function_expr(const std::string& function_name, const DataTypePtr& return_type,
                        const std::vector<DataTypePtr>& arg_types,
                        TExprNodeType::type node_type = TExprNodeType::FUNCTION_CALL,
                        TExprOpcode::type opcode = TExprOpcode::INVALID_OPCODE) {
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    std::vector<TTypeDesc> thrift_arg_types;
    thrift_arg_types.reserve(arg_types.size());
    for (const auto& arg_type : arg_types) {
        thrift_arg_types.push_back(arg_type->to_thrift());
    }
    fn.__set_arg_types(thrift_arg_types);
    fn.__set_ret_type(return_type->to_thrift());
    fn.__set_has_var_args(false);

    TExprNode node;
    node.__set_node_type(node_type);
    node.__set_opcode(opcode);
    node.__set_type(return_type->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(static_cast<int16_t>(arg_types.size()));
    node.__set_is_nullable(return_type->is_nullable());
    return VectorizedFnCall::create_shared(node);
}

TExprNode make_filter_in_node(TExprNodeType::type node_type) {
    TExprNode node;
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_node_type(node_type);
    node.__set_opcode(TExprOpcode::FILTER_IN);
    node.__set_num_children(1);
    node.__set_is_nullable(false);
    node.in_predicate.__set_is_not_in(false);
    return node;
}

class NullableInt32GreaterThanExpr final : public VExpr {
public:
    NullableInt32GreaterThanExpr(int column_id, int32_t value, const char* column_name = "id")
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int_type = std::make_shared<DataTypeInt32>();
        add_child(TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(int_type),
                                              column_name));
        add_child(TableLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] =
                    !nullable_column.is_null_at(input_row) && input.get_element(input_row) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableInt32GreaterThanExpr";
};

class FailingRowFilterExpr final : public VExpr {
public:
    FailingRowFilterExpr() : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE) {}

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t,
                               ColumnPtr&) const override {
        return Status::InvalidArgument("synthetic row filter failure");
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const std::string _expr_name = "FailingRowFilterExpr";
};

class NullableInt32LessThanExpr final : public VExpr {
public:
    NullableInt32LessThanExpr(int column_id, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::LT;
        const auto int_type = std::make_shared<DataTypeInt32>();
        add_child(TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(int_type),
                                              "id"));
        add_child(TableLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] =
                    !nullable_column.is_null_at(input_row) && input.get_element(input_row) < _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableInt32LessThanExpr";
};

class NullableInt32EqualsExpr final : public VExpr {
public:
    NullableInt32EqualsExpr(int column_id, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE),
              _column_id(column_id),
              _value(value) {}

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) == _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableInt32EqualsExpr";
};

class NullableInt32NullSafeEqualsNullExpr final : public VExpr {
public:
    NullableInt32NullSafeEqualsNullExpr(int column_id, bool literal_on_left)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::NULL_AWARE_BINARY_PRED),
              _column_id(column_id) {
        _opcode = TExprOpcode::EQ_FOR_NULL;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        auto slot = TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(int32_type),
                                                "id");
        auto null_literal = TableLiteral::create_shared(make_nullable(int32_type),
                                                        Field::create_field<TYPE_NULL>(Null()));
        if (literal_on_left) {
            add_child(std::move(null_literal));
            add_child(std::move(slot));
        } else {
            add_child(std::move(slot));
            add_child(std::move(null_literal));
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = nullable_column.is_null_at(input_row);
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _expr_name = "NullableInt32NullSafeEqualsNullExpr";
};

class NullableInt32NullSafeEqualsLiteralExpr final : public VExpr {
public:
    NullableInt32NullSafeEqualsLiteralExpr(int column_id, int32_t value, bool literal_on_left)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::NULL_AWARE_BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::EQ_FOR_NULL;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        auto slot = TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(int32_type),
                                                "id");
        auto literal =
                TableLiteral::create_shared(int32_type, Field::create_field<TYPE_INT>(value));
        if (literal_on_left) {
            add_child(std::move(literal));
            add_child(std::move(slot));
        } else {
            add_child(std::move(slot));
            add_child(std::move(literal));
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) == _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableInt32NullSafeEqualsLiteralExpr";
};

class NullableInt32NullSafeEqualsSlotExpr final : public VExpr {
public:
    NullableInt32NullSafeEqualsSlotExpr(int left_column_id, int right_column_id)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::NULL_AWARE_BINARY_PRED),
              _left_column_id(left_column_id),
              _right_column_id(right_column_id) {
        _opcode = TExprOpcode::EQ_FOR_NULL;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        add_child(TableSlotRef::create_shared(left_column_id, left_column_id, -1,
                                              make_nullable(int32_type), "lhs"));
        add_child(TableSlotRef::create_shared(right_column_id, right_column_id, -1,
                                              make_nullable(int32_type), "rhs"));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& left_nullable =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_left_column_id).column);
        const auto& right_nullable = assert_cast<const ColumnNullable&>(
                *block->get_by_position(_right_column_id).column);
        const auto& left = assert_cast<const ColumnInt32&>(left_nullable.get_nested_column());
        const auto& right = assert_cast<const ColumnInt32&>(right_nullable.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            const bool left_is_null = left_nullable.is_null_at(input_row);
            const bool right_is_null = right_nullable.is_null_at(input_row);
            result_data[row] =
                    left_is_null == right_is_null &&
                    (left_is_null || left.get_element(input_row) == right.get_element(input_row));
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _left_column_id;
    const int _right_column_id;
    const std::string _expr_name = "NullableInt32NullSafeEqualsSlotExpr";
};

class NullableInt32IsNullExpr final : public VExpr {
public:
    explicit NullableInt32IsNullExpr(int column_id)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::FUNCTION_CALL),
              _column_id(column_id) {
        _opcode = TExprOpcode::INVALID_OPCODE;
        TFunctionName fn_name;
        fn_name.__set_function_name("is_null_pred");
        _fn.__set_name(fn_name);
        const auto int32_type = std::make_shared<DataTypeInt32>();
        add_child(TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(int32_type),
                                              "id"));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = nullable_column.is_null_at(input_row);
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _expr_name = "NullableInt32IsNullExpr";
};

class CompoundPredicateExpr final : public VExpr {
public:
    CompoundPredicateExpr(TExprOpcode::type opcode, VExprSPtrs children)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::COMPOUND_PRED),
              _expr_name("CompoundPredicateExpr") {
        _opcode = opcode;
        set_children(std::move(children));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        if (_opcode == TExprOpcode::COMPOUND_NOT) {
            DORIS_CHECK(_children.size() == 1);
            ColumnPtr child_column;
            RETURN_IF_ERROR(
                    _children[0]->execute_column(context, block, selector, count, child_column));
            for (size_t row = 0; row < count; ++row) {
                result_data[row] = !bool_value(*child_column, row);
            }
            result_column = std::move(result);
            return Status::OK();
        }

        DORIS_CHECK(_opcode == TExprOpcode::COMPOUND_AND || _opcode == TExprOpcode::COMPOUND_OR);
        DORIS_CHECK(!_children.empty());
        std::vector<ColumnPtr> child_columns;
        child_columns.reserve(_children.size());
        for (const auto& child : _children) {
            ColumnPtr child_column;
            RETURN_IF_ERROR(child->execute_column(context, block, selector, count, child_column));
            child_columns.push_back(std::move(child_column));
        }
        for (size_t row = 0; row < count; ++row) {
            result_data[row] = _opcode == TExprOpcode::COMPOUND_AND;
            for (const auto& child_column : child_columns) {
                const auto child_value = bool_value(*child_column, row);
                if (_opcode == TExprOpcode::COMPOUND_OR && child_value) {
                    result_data[row] = 1;
                    break;
                }
                if (_opcode == TExprOpcode::COMPOUND_AND && !child_value) {
                    result_data[row] = 0;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    static bool bool_value(const IColumn& column, size_t row) {
        if (const auto* nullable = check_and_get_column<ColumnNullable>(column)) {
            if (nullable->is_null_at(row)) {
                return false;
            }
            const auto& nested = assert_cast<const ColumnUInt8&>(nullable->get_nested_column());
            return nested.get_element(row) != 0;
        }
        const auto& data = assert_cast<const ColumnUInt8&>(column);
        return data.get_element(row) != 0;
    }

    std::string _expr_name;
};

class RuntimeFilterWrapperExpr final : public VExpr {
public:
    explicit RuntimeFilterWrapperExpr(VExprSPtr impl)
            : VExpr(std::make_shared<DataTypeUInt8>(), CHECK_NOTNULL(impl.get())->node_type()),
              _impl(std::move(impl)),
              _expr_name("RuntimeFilterWrapperExpr") {
        _opcode = _impl->op();
    }

    bool is_rf_wrapper() const override { return true; }

    VExprSPtr get_impl() const override { return _impl; }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        return _impl->execute_column(context, block, selector, count, result_column);
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    VExprSPtr _impl;
    const std::string _expr_name;
};

class CountingIntHybridSet final : public HybridSet<TYPE_INT> {
public:
    using HybridSet<TYPE_INT>::HybridSet;

    HybridSetBase::IteratorBase* begin() override {
        ++_begin_calls;
        return HybridSet<TYPE_INT>::begin();
    }

    void reset_begin_calls() { _begin_calls = 0; }
    size_t begin_calls() const { return _begin_calls; }

private:
    size_t _begin_calls = 0;
};

class NullableInt32CastToInt64GreaterThanExpr final : public VExpr {
public:
    NullableInt32CastToInt64GreaterThanExpr(int column_id, int64_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto int64_type = std::make_shared<DataTypeInt64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(int64_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int32_type), "id"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(int64_type, Field::create_field<TYPE_BIGINT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<int64_t>(input.get_element(input_row)) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int64_t _value;
    const std::string _expr_name = "NullableInt32CastToInt64GreaterThanExpr";
};

class NullableInt32CastToInt64NullSafeEqualsNullExpr final : public VExpr {
public:
    explicit NullableInt32CastToInt64NullSafeEqualsNullExpr(int column_id)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::NULL_AWARE_BINARY_PRED),
              _column_id(column_id) {
        _opcode = TExprOpcode::EQ_FOR_NULL;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto int64_type = std::make_shared<DataTypeInt64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(int64_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int32_type), "id"));
        auto null_literal = TableLiteral::create_shared(make_nullable(int64_type),
                                                        Field::create_field<TYPE_NULL>(Null()));
        add_child(std::move(cast_expr));
        add_child(std::move(null_literal));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = nullable_column.is_null_at(input_row);
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _expr_name = "NullableInt32CastToInt64NullSafeEqualsNullExpr";
};

class NullableInt32CastToInt64NullSafeEqualsLiteralExpr final : public VExpr {
public:
    NullableInt32CastToInt64NullSafeEqualsLiteralExpr(int column_id, int64_t value,
                                                      bool literal_on_left)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::NULL_AWARE_BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::EQ_FOR_NULL;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto int64_type = std::make_shared<DataTypeInt64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(int64_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int32_type), "id"));
        auto literal =
                TableLiteral::create_shared(int64_type, Field::create_field<TYPE_BIGINT>(value));
        if (literal_on_left) {
            add_child(std::move(literal));
            add_child(std::move(cast_expr));
        } else {
            add_child(std::move(cast_expr));
            add_child(std::move(literal));
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<int64_t>(input.get_element(input_row)) == _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int64_t _value;
    const std::string _expr_name = "NullableInt32CastToInt64NullSafeEqualsLiteralExpr";
};

class NullableInt32CastToDoubleGreaterThanExpr final : public VExpr {
public:
    NullableInt32CastToDoubleGreaterThanExpr(int column_id, double value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto double_type = std::make_shared<DataTypeFloat64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(double_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int32_type), "id"));
        add_child(std::move(cast_expr));
        add_child(
                TableLiteral::create_shared(double_type, Field::create_field<TYPE_DOUBLE>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<double>(input.get_element(input_row)) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const double _value;
    const std::string _expr_name = "NullableInt32CastToDoubleGreaterThanExpr";
};

class NullableInt32CastToFloatGreaterThanExpr final : public VExpr {
public:
    NullableInt32CastToFloatGreaterThanExpr(int column_id, float value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto float_type = std::make_shared<DataTypeFloat32>();
        auto cast_expr = format::Cast::create_shared(make_nullable(float_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int32_type), "id"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(float_type, Field::create_field<TYPE_FLOAT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<float>(input.get_element(input_row)) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const float _value;
    const std::string _expr_name = "NullableInt32CastToFloatGreaterThanExpr";
};

class NullableInt64CastToDoubleGreaterThanExpr final : public VExpr {
public:
    NullableInt64CastToDoubleGreaterThanExpr(int column_id, double value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int64_type = std::make_shared<DataTypeInt64>();
        const auto double_type = std::make_shared<DataTypeFloat64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(double_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int64_type), "id"));
        add_child(std::move(cast_expr));
        add_child(
                TableLiteral::create_shared(double_type, Field::create_field<TYPE_DOUBLE>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt64&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<double>(input.get_element(input_row)) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const double _value;
    const std::string _expr_name = "NullableInt64CastToDoubleGreaterThanExpr";
};

class NullableInt32CastToDoubleLessThanExpr final : public VExpr {
public:
    NullableInt32CastToDoubleLessThanExpr(int column_id, double value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::LT;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto double_type = std::make_shared<DataTypeFloat64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(double_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int32_type), "id"));
        add_child(std::move(cast_expr));
        add_child(
                TableLiteral::create_shared(double_type, Field::create_field<TYPE_DOUBLE>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<double>(input.get_element(input_row)) < _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const double _value;
    const std::string _expr_name = "NullableInt32CastToDoubleLessThanExpr";
};

class NullableInt32CastToDoubleInExpr final : public VExpr {
public:
    NullableInt32CastToDoubleInExpr(int column_id, std::vector<double> values)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::IN_PRED),
              _column_id(column_id),
              _values(std::move(values)) {
        _opcode = TExprOpcode::FILTER_IN;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto double_type = std::make_shared<DataTypeFloat64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(double_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int32_type), "id"));
        add_child(std::move(cast_expr));
        for (const auto value : _values) {
            add_child(TableLiteral::create_shared(double_type,
                                                  Field::create_field<TYPE_DOUBLE>(value)));
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (nullable_column.is_null_at(input_row)) {
                continue;
            }
            const auto value = static_cast<double>(input.get_element(input_row));
            for (const auto literal : _values) {
                if (value == literal) {
                    result_data[row] = 1;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::vector<double> _values;
    const std::string _expr_name = "NullableInt32CastToDoubleInExpr";
};

class NullableInt32CastToFloatInExpr final : public VExpr {
public:
    NullableInt32CastToFloatInExpr(int column_id, std::vector<float> values)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::IN_PRED),
              _column_id(column_id),
              _values(std::move(values)) {
        _opcode = TExprOpcode::FILTER_IN;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto float_type = std::make_shared<DataTypeFloat32>();
        auto cast_expr = format::Cast::create_shared(make_nullable(float_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int32_type), "id"));
        add_child(std::move(cast_expr));
        for (const auto value : _values) {
            add_child(TableLiteral::create_shared(float_type,
                                                  Field::create_field<TYPE_FLOAT>(value)));
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (nullable_column.is_null_at(input_row)) {
                continue;
            }
            const auto value = static_cast<float>(input.get_element(input_row));
            for (const auto literal : _values) {
                if (value == literal) {
                    result_data[row] = 1;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::vector<float> _values;
    const std::string _expr_name = "NullableInt32CastToFloatInExpr";
};

class NullableInt64CastToDoubleInExpr final : public VExpr {
public:
    NullableInt64CastToDoubleInExpr(int column_id, std::vector<double> values)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::IN_PRED),
              _column_id(column_id),
              _values(std::move(values)) {
        _opcode = TExprOpcode::FILTER_IN;
        const auto int64_type = std::make_shared<DataTypeInt64>();
        const auto double_type = std::make_shared<DataTypeFloat64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(double_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int64_type), "id"));
        add_child(std::move(cast_expr));
        for (const auto value : _values) {
            add_child(TableLiteral::create_shared(double_type,
                                                  Field::create_field<TYPE_DOUBLE>(value)));
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt64&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (nullable_column.is_null_at(input_row)) {
                continue;
            }
            const auto value = static_cast<double>(input.get_element(input_row));
            for (const auto literal : _values) {
                if (value == literal) {
                    result_data[row] = 1;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::vector<double> _values;
    const std::string _expr_name = "NullableInt64CastToDoubleInExpr";
};

class NullableInt64CastToInt32GreaterThanExpr final : public VExpr {
public:
    NullableInt64CastToInt32GreaterThanExpr(int column_id, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int64_type = std::make_shared<DataTypeInt64>();
        const auto int32_type = std::make_shared<DataTypeInt32>();
        auto cast_expr = format::Cast::create_shared(make_nullable(int32_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int64_type), "id"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(int32_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt64&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<int32_t>(input.get_element(input_row)) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableInt64CastToInt32GreaterThanExpr";
};

class NullableInt64CastToDoubleNullSafeEqualsLiteralExpr final : public VExpr {
public:
    NullableInt64CastToDoubleNullSafeEqualsLiteralExpr(int column_id, double value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::NULL_AWARE_BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::EQ_FOR_NULL;
        const auto int64_type = std::make_shared<DataTypeInt64>();
        const auto double_type = std::make_shared<DataTypeFloat64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(double_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int64_type), "id"));
        add_child(std::move(cast_expr));
        add_child(
                TableLiteral::create_shared(double_type, Field::create_field<TYPE_DOUBLE>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt64&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<double>(input.get_element(input_row)) == _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const double _value;
    const std::string _expr_name = "NullableInt64CastToDoubleNullSafeEqualsLiteralExpr";
};

class NullableInt16CastToFloatGreaterThanExpr final : public VExpr {
public:
    NullableInt16CastToFloatGreaterThanExpr(int column_id, float value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int16_type = std::make_shared<DataTypeInt16>();
        const auto float_type = std::make_shared<DataTypeFloat32>();
        auto cast_expr = format::Cast::create_shared(make_nullable(float_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(int16_type), "id"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(float_type, Field::create_field<TYPE_FLOAT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnInt16&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<float>(input.get_element(input_row)) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const float _value;
    const std::string _expr_name = "NullableInt16CastToFloatGreaterThanExpr";
};

class NullableFloatCastToDoubleGreaterThanExpr final : public VExpr {
public:
    NullableFloatCastToDoubleGreaterThanExpr(int column_id, double value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto float_type = std::make_shared<DataTypeFloat32>();
        const auto double_type = std::make_shared<DataTypeFloat64>();
        auto cast_expr = format::Cast::create_shared(make_nullable(double_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(float_type), "float_col"));
        add_child(std::move(cast_expr));
        add_child(
                TableLiteral::create_shared(double_type, Field::create_field<TYPE_DOUBLE>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnFloat32&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               static_cast<double>(input.get_element(input_row)) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const double _value;
    const std::string _expr_name = "NullableFloatCastToDoubleGreaterThanExpr";
};

class NullableDateV2CastToDateGreaterThanExpr final : public VExpr {
public:
    NullableDateV2CastToDateGreaterThanExpr(int column_id, DateV2Value<DateV2ValueType> file_value,
                                            const VecDateTimeValue& literal)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _file_value(file_value) {
        _opcode = TExprOpcode::GT;
        const auto date_v2_type = std::make_shared<DataTypeDateV2>();
        const auto date_type = std::make_shared<DataTypeDate>();
        auto cast_expr = format::Cast::create_shared(make_nullable(date_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(date_v2_type), "date_col"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(date_type, Field::create_field<TYPE_DATE>(literal)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnDateV2&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) > _file_value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const DateV2Value<DateV2ValueType> _file_value;
    const std::string _expr_name = "NullableDateV2CastToDateGreaterThanExpr";
};

class NullableDateV2CastToDateTimeV2GreaterThanExpr final : public VExpr {
public:
    NullableDateV2CastToDateTimeV2GreaterThanExpr(int column_id,
                                                  DateV2Value<DateV2ValueType> file_value,
                                                  DateV2Value<DateTimeV2ValueType> literal)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _file_value(file_value) {
        _opcode = TExprOpcode::GT;
        const auto date_v2_type = std::make_shared<DataTypeDateV2>();
        const auto datetime_v2_type = std::make_shared<DataTypeDateTimeV2>();
        auto cast_expr = format::Cast::create_shared(make_nullable(datetime_v2_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(date_v2_type), "date_col"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(datetime_v2_type,
                                              Field::create_field<TYPE_DATETIMEV2>(literal)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnDateV2&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) > _file_value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const DateV2Value<DateV2ValueType> _file_value;
    const std::string _expr_name = "NullableDateV2CastToDateTimeV2GreaterThanExpr";
};

class NullableDateV2CastToDateTimeV2ComparisonExpr final : public VExpr {
public:
    NullableDateV2CastToDateTimeV2ComparisonExpr(int column_id, TExprOpcode::type opcode,
                                                 DateV2Value<DateTimeV2ValueType> literal)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _literal(literal) {
        _opcode = opcode;
        const auto date_v2_type = std::make_shared<DataTypeDateV2>();
        const auto datetime_v2_type = std::make_shared<DataTypeDateTimeV2>();
        auto cast_expr = format::Cast::create_shared(make_nullable(datetime_v2_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(date_v2_type), "date_col"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(datetime_v2_type,
                                              Field::create_field<TYPE_DATETIMEV2>(literal)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnDateV2&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               compare(date_to_midnight(input.get_element(input_row)));
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    DateV2Value<DateTimeV2ValueType> date_to_midnight(
            const DateV2Value<DateV2ValueType>& date) const {
        return make_datetime_v2(date.year(), date.month(), date.day());
    }

    bool compare(const DateV2Value<DateTimeV2ValueType>& value) const {
        switch (_opcode) {
        case TExprOpcode::GE:
            return value >= _literal;
        case TExprOpcode::GT:
            return value > _literal;
        case TExprOpcode::LE:
            return value <= _literal;
        case TExprOpcode::LT:
            return value < _literal;
        default:
            return false;
        }
    }

    const int _column_id;
    const DateV2Value<DateTimeV2ValueType> _literal;
    const std::string _expr_name = "NullableDateV2CastToDateTimeV2ComparisonExpr";
};

class NullableDateV2CastToDateTimeV2InExpr final : public VExpr {
public:
    NullableDateV2CastToDateTimeV2InExpr(int column_id,
                                         std::vector<DateV2Value<DateTimeV2ValueType>> values)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::IN_PRED),
              _column_id(column_id),
              _values(std::move(values)) {
        _opcode = TExprOpcode::FILTER_IN;
        const auto date_v2_type = std::make_shared<DataTypeDateV2>();
        const auto datetime_v2_type = std::make_shared<DataTypeDateTimeV2>();
        auto cast_expr = format::Cast::create_shared(make_nullable(datetime_v2_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(date_v2_type), "date_col"));
        add_child(std::move(cast_expr));
        for (const auto& value : _values) {
            add_child(TableLiteral::create_shared(datetime_v2_type,
                                                  Field::create_field<TYPE_DATETIMEV2>(value)));
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnDateV2&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (nullable_column.is_null_at(input_row)) {
                continue;
            }
            const auto value = date_to_midnight(input.get_element(input_row));
            for (const auto& literal : _values) {
                if (value == literal) {
                    result_data[row] = 1;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    DateV2Value<DateTimeV2ValueType> date_to_midnight(
            const DateV2Value<DateV2ValueType>& date) const {
        return make_datetime_v2(date.year(), date.month(), date.day());
    }

    const int _column_id;
    const std::vector<DateV2Value<DateTimeV2ValueType>> _values;
    const std::string _expr_name = "NullableDateV2CastToDateTimeV2InExpr";
};

class NullableDateV2CastToDateTimeGreaterThanExpr final : public VExpr {
public:
    NullableDateV2CastToDateTimeGreaterThanExpr(int column_id,
                                                DateV2Value<DateV2ValueType> file_value,
                                                const VecDateTimeValue& literal)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _file_value(file_value) {
        _opcode = TExprOpcode::GT;
        const auto date_v2_type = std::make_shared<DataTypeDateV2>();
        const auto datetime_type = std::make_shared<DataTypeDateTime>();
        auto cast_expr = format::Cast::create_shared(make_nullable(datetime_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(date_v2_type), "date_col"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(datetime_type,
                                              Field::create_field<TYPE_DATETIME>(literal)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnDateV2&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) > _file_value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const DateV2Value<DateV2ValueType> _file_value;
    const std::string _expr_name = "NullableDateV2CastToDateTimeGreaterThanExpr";
};

class NullableStringCastToStringGreaterThanExpr final : public VExpr {
public:
    NullableStringCastToStringGreaterThanExpr(int column_id, DataTypePtr source_type,
                                              std::string value, std::string column_name)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(std::move(value)) {
        _opcode = TExprOpcode::GT;
        const auto string_type = std::make_shared<DataTypeString>();
        auto cast_expr = format::Cast::create_shared(string_type);
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(std::move(source_type)),
                                                         std::move(column_name)));
        add_child(std::move(cast_expr));
        add_child(
                TableLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(_value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnString&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_data_at(input_row).to_string_view().compare(_value) > 0;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _value;
    const std::string _expr_name = "NullableStringCastToStringGreaterThanExpr";
};

class NullableStringEqualsExpr final : public VExpr {
public:
    NullableStringEqualsExpr(int column_id, DataTypePtr source_type, std::string value,
                             std::string column_name, bool null_literal = false,
                             size_t* materialized_bytes = nullptr)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(std::move(value)),
              _null_literal(null_literal),
              _materialized_bytes(materialized_bytes) {
        _opcode = null_literal ? TExprOpcode::EQ_FOR_NULL : TExprOpcode::EQ;
        // ORC BINARY now has its own physical column; residual checks must use the
        // inferred type as well, otherwise a BINARY scan is cast to ColumnString.
        const bool binary = source_type->get_primitive_type() == TYPE_VARBINARY;
        const DataTypePtr literal_type = binary ? DataTypePtr(std::make_shared<DataTypeVarbinary>())
                                                : DataTypePtr(std::make_shared<DataTypeString>());
        add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                              make_nullable(std::move(source_type)),
                                              std::move(column_name)));
        add_child(TableLiteral::create_shared(
                null_literal ? make_nullable(literal_type) : literal_type,
                null_literal ? Field::create_field<TYPE_NULL>(Null())
                : binary     ? Field::create_field<TYPE_VARBINARY>(StringView(_value))
                             : Field::create_field<TYPE_STRING>(_value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = nullable_column.get_nested_column();
        if (_materialized_bytes != nullptr) {
            *_materialized_bytes =
                    std::max(*_materialized_bytes,
                             assert_cast<const ColumnString&>(input).get_chars().size());
        }
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] =
                    _null_literal ? nullable_column.is_null_at(input_row)
                                  : !nullable_column.is_null_at(input_row) &&
                                            input.get_data_at(input_row).to_string_view().compare(
                                                    _value) == 0;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _value;
    const bool _null_literal;
    size_t* _materialized_bytes;
    const std::string _expr_name = "NullableStringEqualsExpr";
};

class SargOnlyStringEqualsVarbinaryLiteralExpr final : public VExpr {
public:
    SargOnlyStringEqualsVarbinaryLiteralExpr(int column_id, DataTypePtr source_type,
                                             std::string value, std::string column_name)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _value(std::move(value)) {
        _opcode = TExprOpcode::EQ;
        add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                              make_nullable(std::move(source_type)),
                                              std::move(column_name)));
        add_child(TableLiteral::create_shared(
                std::make_shared<DataTypeVarbinary>(),
                Field::create_field<TYPE_VARBINARY>(StringView(_value))));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            result_data[row] = 1;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const std::string _value;
    const std::string _expr_name = "SargOnlyStringEqualsVarbinaryLiteralExpr";
};

class SargOnlyStringCastToStringEqualsExpr final : public VExpr {
public:
    SargOnlyStringCastToStringEqualsExpr(int column_id, DataTypePtr source_type, std::string value,
                                         std::string column_name)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _value(std::move(value)) {
        _opcode = TExprOpcode::EQ;
        const auto string_type = std::make_shared<DataTypeString>();
        auto cast_expr = format::Cast::create_shared(string_type);
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(std::move(source_type)),
                                                         std::move(column_name)));
        add_child(std::move(cast_expr));
        add_child(
                TableLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(_value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            result_data[row] = 1;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const std::string _value;
    const std::string _expr_name = "SargOnlyStringCastToStringEqualsExpr";
};

class NullableDateV2CastToStringGreaterThanExpr final : public VExpr {
public:
    NullableDateV2CastToStringGreaterThanExpr(int column_id, std::string value,
                                              DateV2Value<DateV2ValueType> file_value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _file_value(file_value) {
        _opcode = TExprOpcode::GT;
        const auto date_type = std::make_shared<DataTypeDateV2>();
        const auto string_type = std::make_shared<DataTypeString>();
        auto cast_expr = format::Cast::create_shared(string_type);
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(date_type), "date_col"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(string_type,
                                              Field::create_field<TYPE_STRING>(std::move(value))));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnDateV2&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) > _file_value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const DateV2Value<DateV2ValueType> _file_value;
    const std::string _expr_name = "NullableDateV2CastToStringGreaterThanExpr";
};

class NullableDateTimeV2LowerPrecisionCastGreaterThanExpr final : public VExpr {
public:
    NullableDateTimeV2LowerPrecisionCastGreaterThanExpr(int column_id, DataTypePtr source_type,
                                                        DateV2Value<DateTimeV2ValueType> literal)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _literal(literal) {
        _opcode = TExprOpcode::GT;
        const auto lower_precision_type = std::make_shared<DataTypeDateTimeV2>(0);
        auto cast_expr = format::Cast::create_shared(make_nullable(lower_precision_type));
        cast_expr->add_child(TableSlotRef::create_shared(
                column_id, column_id, -1, make_nullable(std::move(source_type)), "timestamp_col"));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(lower_precision_type,
                                              Field::create_field<TYPE_DATETIMEV2>(literal)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input =
                assert_cast<const ColumnDateTimeV2&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) > _literal;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const DateV2Value<DateTimeV2ValueType> _literal;
    const std::string _expr_name = "NullableDateTimeV2LowerPrecisionCastGreaterThanExpr";
};

class NullableStructChildInt32GreaterThanExpr final : public VExpr {
public:
    NullableStructChildInt32GreaterThanExpr(int column_id, DataTypePtr struct_type,
                                            std::string child_name, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int_type = std::make_shared<DataTypeInt32>();
        auto child_expr = function_expr("struct_element", make_nullable(int_type),
                                        {struct_type, std::make_shared<DataTypeString>()});
        child_expr->add_child(
                TableSlotRef::create_shared(column_id, column_id, -1, struct_type, "struct_col"));
        child_expr->add_child(TableLiteral::create_shared(
                std::make_shared<DataTypeString>(),
                Field::create_field<TYPE_STRING>(std::move(child_name))));
        add_child(std::move(child_expr));
        add_child(TableLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_struct =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& struct_column =
                assert_cast<const ColumnStruct&>(nullable_struct.get_nested_column());
        const auto& nullable_child =
                assert_cast<const ColumnNullable&>(struct_column.get_column(0));
        const auto& child = assert_cast<const ColumnInt32&>(nullable_child.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_struct.is_null_at(input_row) &&
                               !nullable_child.is_null_at(input_row) &&
                               child.get_element(input_row) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableStructChildInt32GreaterThanExpr";
};

class NullableStructChildInt32CastToInt64GreaterThanExpr final : public VExpr {
public:
    NullableStructChildInt32CastToInt64GreaterThanExpr(int column_id, DataTypePtr struct_type,
                                                       std::string child_name, int64_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int_type = std::make_shared<DataTypeInt32>();
        const auto int64_type = std::make_shared<DataTypeInt64>();
        auto child_expr = function_expr("struct_element", make_nullable(int_type),
                                        {struct_type, std::make_shared<DataTypeString>()});
        child_expr->add_child(
                TableSlotRef::create_shared(column_id, column_id, -1, struct_type, "struct_col"));
        child_expr->add_child(TableLiteral::create_shared(
                std::make_shared<DataTypeString>(),
                Field::create_field<TYPE_STRING>(std::move(child_name))));
        auto cast_expr = format::Cast::create_shared(make_nullable(int64_type));
        cast_expr->add_child(std::move(child_expr));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(int64_type, Field::create_field<TYPE_BIGINT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_struct =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& struct_column =
                assert_cast<const ColumnStruct&>(nullable_struct.get_nested_column());
        const auto& nullable_child =
                assert_cast<const ColumnNullable&>(struct_column.get_column(0));
        const auto& child = assert_cast<const ColumnInt32&>(nullable_child.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_struct.is_null_at(input_row) &&
                               !nullable_child.is_null_at(input_row) &&
                               static_cast<int64_t>(child.get_element(input_row)) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int64_t _value;
    const std::string _expr_name = "NullableStructChildInt32CastToInt64GreaterThanExpr";
};

class NullableStructChildInt32NullSafeEqualsLiteralExpr final : public VExpr {
public:
    NullableStructChildInt32NullSafeEqualsLiteralExpr(int column_id, DataTypePtr struct_type,
                                                      std::string child_name, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::NULL_AWARE_BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::EQ_FOR_NULL;
        const auto int_type = std::make_shared<DataTypeInt32>();
        auto child_expr = function_expr("struct_element", make_nullable(int_type),
                                        {struct_type, std::make_shared<DataTypeString>()});
        child_expr->add_child(
                TableSlotRef::create_shared(column_id, column_id, -1, struct_type, "struct_col"));
        child_expr->add_child(TableLiteral::create_shared(
                std::make_shared<DataTypeString>(),
                Field::create_field<TYPE_STRING>(std::move(child_name))));
        add_child(std::move(child_expr));
        add_child(TableLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_struct =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& struct_column =
                assert_cast<const ColumnStruct&>(nullable_struct.get_nested_column());
        const auto& nullable_child =
                assert_cast<const ColumnNullable&>(struct_column.get_column(0));
        const auto& child = assert_cast<const ColumnInt32&>(nullable_child.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_struct.is_null_at(input_row) &&
                               !nullable_child.is_null_at(input_row) &&
                               child.get_element(input_row) == _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableStructChildInt32NullSafeEqualsLiteralExpr";
};

class NullableStructChildArrayNullSafeEqualsLiteralExpr final : public VExpr {
public:
    NullableStructChildArrayNullSafeEqualsLiteralExpr(int column_id, DataTypePtr struct_type,
                                                      DataTypePtr array_type,
                                                      std::string child_name, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::NULL_AWARE_BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::EQ_FOR_NULL;
        const auto string_type = std::make_shared<DataTypeString>();
        auto child_expr = function_expr("struct_element", array_type, {struct_type, string_type});
        child_expr->add_child(
                TableSlotRef::create_shared(column_id, column_id, -1, struct_type, "struct_col"));
        child_expr->add_child(TableLiteral::create_shared(
                string_type, Field::create_field<TYPE_STRING>(std::move(child_name))));

        Array literal_values {Field::create_field<TYPE_INT>(value)};
        add_child(std::move(child_expr));
        add_child(TableLiteral::create_shared(
                std::move(array_type), Field::create_field<TYPE_ARRAY>(std::move(literal_values))));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_struct =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& struct_column =
                assert_cast<const ColumnStruct&>(nullable_struct.get_nested_column());
        const auto& nullable_array =
                assert_cast<const ColumnNullable&>(struct_column.get_column(0));
        const auto& array_column =
                assert_cast<const ColumnArray&>(nullable_array.get_nested_column());
        const auto& offsets = array_column.get_offsets();
        const auto& values_nullable = assert_cast<const ColumnNullable&>(array_column.get_data());
        const auto& values = assert_cast<const ColumnInt32&>(values_nullable.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (nullable_struct.is_null_at(input_row) || nullable_array.is_null_at(input_row)) {
                continue;
            }
            const auto begin = input_row == 0 ? 0 : offsets[input_row - 1];
            const auto end = offsets[input_row];
            result_data[row] = end == begin + 1 && !values_nullable.is_null_at(begin) &&
                               values.get_element(begin) == _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableStructChildArrayNullSafeEqualsLiteralExpr";
};

class NullableNestedStructChildInt32GreaterThanExpr final : public VExpr {
public:
    NullableNestedStructChildInt32GreaterThanExpr(int column_id, DataTypePtr struct_type,
                                                  DataTypePtr nested_struct_type,
                                                  std::string nested_child_name,
                                                  std::string child_name, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int_type = std::make_shared<DataTypeInt32>();
        const auto string_type = std::make_shared<DataTypeString>();
        auto nested_expr =
                function_expr("struct_element", nested_struct_type, {struct_type, string_type});
        nested_expr->add_child(
                TableSlotRef::create_shared(column_id, column_id, -1, struct_type, "struct_col"));
        nested_expr->add_child(TableLiteral::create_shared(
                string_type, Field::create_field<TYPE_STRING>(std::move(nested_child_name))));
        auto child_expr = function_expr("struct_element", make_nullable(int_type),
                                        {nested_struct_type, std::make_shared<DataTypeString>()});
        child_expr->add_child(std::move(nested_expr));
        child_expr->add_child(TableLiteral::create_shared(
                std::make_shared<DataTypeString>(),
                Field::create_field<TYPE_STRING>(std::move(child_name))));
        add_child(std::move(child_expr));
        add_child(TableLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_struct =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& struct_column =
                assert_cast<const ColumnStruct&>(nullable_struct.get_nested_column());
        const auto& nullable_nested =
                assert_cast<const ColumnNullable&>(struct_column.get_column(0));
        const auto& nested_struct =
                assert_cast<const ColumnStruct&>(nullable_nested.get_nested_column());
        const auto& nullable_child =
                assert_cast<const ColumnNullable&>(nested_struct.get_column(0));
        const auto& child = assert_cast<const ColumnInt32&>(nullable_child.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_struct.is_null_at(input_row) &&
                               !nullable_nested.is_null_at(input_row) &&
                               !nullable_child.is_null_at(input_row) &&
                               child.get_element(input_row) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableNestedStructChildInt32GreaterThanExpr";
};

class NullableArrayContainsInt32Expr final : public VExpr {
public:
    NullableArrayContainsInt32Expr(int column_id, DataTypePtr array_type, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::FUNCTION_CALL),
              _column_id(column_id),
              _value(value) {
        const auto int32_type = std::make_shared<DataTypeInt32>();
        add_child(TableSlotRef::create_shared(column_id, column_id, -1, std::move(array_type),
                                              "array_col"));
        add_child(TableLiteral::create_shared(int32_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& array_nullable =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& array_column =
                assert_cast<const ColumnArray&>(array_nullable.get_nested_column());
        const auto& offsets = array_column.get_offsets();
        const auto& values_nullable = assert_cast<const ColumnNullable&>(array_column.get_data());
        const auto& values = assert_cast<const ColumnInt32&>(values_nullable.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (array_nullable.is_null_at(input_row)) {
                continue;
            }
            const auto begin = input_row == 0 ? 0 : offsets[input_row - 1];
            const auto end = offsets[input_row];
            for (auto element = begin; element < end; ++element) {
                if (!values_nullable.is_null_at(element) && values.get_element(element) == _value) {
                    result_data[row] = 1;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableArrayContainsInt32Expr";
};

class NullableMapContainsKeyExpr final : public VExpr {
public:
    NullableMapContainsKeyExpr(int column_id, DataTypePtr map_type, std::string key)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::FUNCTION_CALL),
              _column_id(column_id),
              _key(std::move(key)) {
        const auto string_type = std::make_shared<DataTypeString>();
        add_child(TableSlotRef::create_shared(column_id, column_id, -1, std::move(map_type),
                                              "map_col"));
        add_child(TableLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(_key)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& map_nullable =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& map_column = assert_cast<const ColumnMap&>(map_nullable.get_nested_column());
        const auto& offsets = map_column.get_offsets();
        const auto& keys_nullable = assert_cast<const ColumnNullable&>(map_column.get_keys());
        const auto& keys = assert_cast<const ColumnString&>(keys_nullable.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (map_nullable.is_null_at(input_row)) {
                continue;
            }
            const auto begin = input_row == 0 ? 0 : offsets[input_row - 1];
            const auto end = offsets[input_row];
            for (auto entry = begin; entry < end; ++entry) {
                if (!keys_nullable.is_null_at(entry) &&
                    keys.get_data_at(entry).to_string_view() == _key) {
                    result_data[row] = 1;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _key;
    const std::string _expr_name = "NullableMapContainsKeyExpr";
};

class NullableMapElementInt32GreaterThanExpr final : public VExpr {
public:
    NullableMapElementInt32GreaterThanExpr(int column_id, DataTypePtr map_type, std::string key,
                                           int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _key(std::move(key)),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto string_type = std::make_shared<DataTypeString>();
        auto element_expr =
                function_expr("element_at", make_nullable(int32_type), {map_type, string_type});
        element_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                            std::move(map_type), "map_col"));
        element_expr->add_child(
                TableLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(_key)));
        add_child(std::move(element_expr));
        add_child(TableLiteral::create_shared(int32_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& map_nullable =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& map_column = assert_cast<const ColumnMap&>(map_nullable.get_nested_column());
        const auto& offsets = map_column.get_offsets();
        const auto& keys_nullable = assert_cast<const ColumnNullable&>(map_column.get_keys());
        const auto& keys = assert_cast<const ColumnString&>(keys_nullable.get_nested_column());
        const auto& values_nullable = assert_cast<const ColumnNullable&>(map_column.get_values());
        const auto& values = assert_cast<const ColumnInt32&>(values_nullable.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (map_nullable.is_null_at(input_row)) {
                continue;
            }
            const auto begin = input_row == 0 ? 0 : offsets[input_row - 1];
            const auto end = offsets[input_row];
            for (auto entry = begin; entry < end; ++entry) {
                if (!keys_nullable.is_null_at(entry) &&
                    keys.get_data_at(entry).to_string_view() == _key &&
                    !values_nullable.is_null_at(entry) && values.get_element(entry) > _value) {
                    result_data[row] = 1;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _key;
    const int32_t _value;
    const std::string _expr_name = "NullableMapElementInt32GreaterThanExpr";
};

class NullableMapKeysInExpr final : public VExpr {
public:
    NullableMapKeysInExpr(int column_id, DataTypePtr map_type, std::string key)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::IN_PRED),
              _column_id(column_id),
              _key(std::move(key)) {
        _opcode = TExprOpcode::FILTER_IN;
        const auto string_type = std::make_shared<DataTypeString>();
        auto keys_expr = function_expr("map_keys",
                                       std::make_shared<DataTypeArray>(make_nullable(string_type)),
                                       {map_type});
        keys_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         std::move(map_type), "map_col"));
        add_child(std::move(keys_expr));
        add_child(TableLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(_key)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& map_nullable =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& map_column = assert_cast<const ColumnMap&>(map_nullable.get_nested_column());
        const auto& offsets = map_column.get_offsets();
        const auto& keys_nullable = assert_cast<const ColumnNullable&>(map_column.get_keys());
        const auto& keys = assert_cast<const ColumnString&>(keys_nullable.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = 0;
            if (map_nullable.is_null_at(input_row)) {
                continue;
            }
            const auto begin = input_row == 0 ? 0 : offsets[input_row - 1];
            const auto end = offsets[input_row];
            for (auto entry = begin; entry < end; ++entry) {
                if (!keys_nullable.is_null_at(entry) &&
                    keys.get_data_at(entry).to_string_view() == _key) {
                    result_data[row] = 1;
                    break;
                }
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _key;
    const std::string _expr_name = "NullableMapKeysInExpr";
};

class NullableArraySizeGreaterThanExpr final : public VExpr {
public:
    NullableArraySizeGreaterThanExpr(int column_id, DataTypePtr array_type, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        auto size_expr = function_expr("size", int32_type, {array_type});
        size_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         std::move(array_type), "array_col"));
        add_child(std::move(size_expr));
        add_child(TableLiteral::create_shared(int32_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& array_nullable =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& array_column =
                assert_cast<const ColumnArray&>(array_nullable.get_nested_column());
        const auto& offsets = array_column.get_offsets();
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            const auto begin = input_row == 0 ? 0 : offsets[input_row - 1];
            const auto end = offsets[input_row];
            result_data[row] = !array_nullable.is_null_at(input_row) &&
                               cast_set<int32_t>(end - begin) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableArraySizeGreaterThanExpr";
};

class NullableArrayStructChildInt32GreaterThanExpr final : public VExpr {
public:
    NullableArrayStructChildInt32GreaterThanExpr(int column_id, DataTypePtr array_type,
                                                 DataTypePtr struct_type, std::string child_name,
                                                 int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value) {
        _opcode = TExprOpcode::GT;
        const auto int32_type = std::make_shared<DataTypeInt32>();
        const auto string_type = std::make_shared<DataTypeString>();
        auto element_expr = function_expr("element_at", struct_type, {array_type, int32_type});
        element_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                            std::move(array_type), "array_col"));
        element_expr->add_child(
                TableLiteral::create_shared(int32_type, Field::create_field<TYPE_INT>(1)));
        auto child_expr = function_expr("struct_element", make_nullable(int32_type),
                                        {struct_type, string_type});
        child_expr->add_child(std::move(element_expr));
        child_expr->add_child(TableLiteral::create_shared(
                string_type, Field::create_field<TYPE_STRING>(std::move(child_name))));
        add_child(std::move(child_expr));
        add_child(TableLiteral::create_shared(int32_type, Field::create_field<TYPE_INT>(value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& array_nullable =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& array_column =
                assert_cast<const ColumnArray&>(array_nullable.get_nested_column());
        const auto& offsets = array_column.get_offsets();
        const auto& values_nullable = assert_cast<const ColumnNullable&>(array_column.get_data());
        const auto& struct_values =
                assert_cast<const ColumnStruct&>(values_nullable.get_nested_column());
        const auto& child_nullable =
                assert_cast<const ColumnNullable&>(struct_values.get_column(0));
        const auto& child = assert_cast<const ColumnInt32&>(child_nullable.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            const auto begin = input_row == 0 ? 0 : offsets[input_row - 1];
            const auto end = offsets[input_row];
            result_data[row] = 0;
            if (array_nullable.is_null_at(input_row) || begin == end ||
                values_nullable.is_null_at(begin) || child_nullable.is_null_at(begin)) {
                continue;
            }
            result_data[row] = child.get_element(begin) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const int32_t _value;
    const std::string _expr_name = "NullableArrayStructChildInt32GreaterThanExpr";
};

template <PrimitiveType Primitive>
class NullableGreaterThanExpr final : public VExpr {
public:
    using ColumnType = typename PrimitiveTypeTraits<Primitive>::ColumnType;
    using ValueType = typename PrimitiveTypeTraits<Primitive>::CppType;

    NullableGreaterThanExpr(int column_id, DataTypePtr type, const Field& value,
                            std::string column_name, bool literal_on_left = false,
                            TExprOpcode::type comparison_op = TExprOpcode::GT)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value.get<Primitive>()),
              _comparison_op(comparison_op),
              _expr_name("NullableGreaterThanExpr") {
        if (literal_on_left) {
            DORIS_CHECK(comparison_op == TExprOpcode::GT);
            _opcode = TExprOpcode::LT;
        } else {
            _opcode = comparison_op;
        }
        auto slot = TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(type),
                                                column_name);
        auto literal = TableLiteral::create_shared(std::move(type), value);
        if (literal_on_left) {
            add_child(literal);
            add_child(slot);
        } else {
            add_child(slot);
            add_child(literal);
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnType&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            if (nullable_column.is_null_at(input_row)) {
                result_data[row] = false;
                continue;
            }
            const auto input_value = input.get_element(input_row);
            switch (_comparison_op) {
            case TExprOpcode::GT:
                result_data[row] = input_value > _value;
                break;
            case TExprOpcode::LT:
                result_data[row] = input_value < _value;
                break;
            case TExprOpcode::NE:
                result_data[row] = input_value != _value;
                break;
            default:
                DORIS_CHECK(false) << "Unsupported test comparison opcode " << _comparison_op;
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const ValueType _value;
    const TExprOpcode::type _comparison_op;
    const std::string _expr_name;
};

template <PrimitiveType Primitive>
class NullableEqualsExpr final : public VExpr {
public:
    using ColumnType = typename PrimitiveTypeTraits<Primitive>::ColumnType;
    using ValueType = typename PrimitiveTypeTraits<Primitive>::CppType;

    NullableEqualsExpr(int column_id, DataTypePtr type, const Field& value, std::string column_name)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(value.get<Primitive>()),
              _expr_name("NullableEqualsExpr") {
        _opcode = TExprOpcode::EQ;
        add_child(TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(type),
                                              std::move(column_name)));
        add_child(TableLiteral::create_shared(std::move(type), value));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnType&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) == _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const ValueType _value;
    const std::string _expr_name;
};

template <PrimitiveType Primitive>
class NullableInExpr final : public VExpr {
public:
    using ColumnType = typename PrimitiveTypeTraits<Primitive>::ColumnType;
    using ValueType = typename PrimitiveTypeTraits<Primitive>::CppType;

    NullableInExpr(int column_id, DataTypePtr type, std::vector<Field> values,
                   std::string column_name, bool not_in = false)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::IN_PRED),
              _column_id(column_id),
              _not_in(not_in) {
        _opcode = not_in ? TExprOpcode::FILTER_NOT_IN : TExprOpcode::FILTER_IN;
        add_child(TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(type),
                                              column_name));
        _values.reserve(values.size());
        for (const auto& value : values) {
            _values.push_back(value.get<Primitive>());
            add_child(TableLiteral::create_shared(type, value));
        }
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input = assert_cast<const ColumnType&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            if (nullable_column.is_null_at(input_row)) {
                result_data[row] = 0;
                continue;
            }
            const auto value = input.get_element(input_row);
            const auto contains = std::find(_values.begin(), _values.end(), value) != _values.end();
            result_data[row] = _not_in ? !contains : contains;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const bool _not_in;
    std::vector<ValueType> _values;
    const std::string _expr_name = "NullableInExpr";
};

class NullableDecimalCastToStringGreaterThanExpr final : public VExpr {
public:
    NullableDecimalCastToStringGreaterThanExpr(int column_id, DataTypePtr slot_type,
                                               std::string value, std::string column_name,
                                               uint32_t scale)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _value(std::move(value)),
              _scale(scale) {
        _opcode = TExprOpcode::GT;
        const auto string_type = std::make_shared<DataTypeString>();
        auto cast_expr = format::Cast::create_shared(string_type);
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(std::move(slot_type)),
                                                         std::move(column_name)));
        add_child(std::move(cast_expr));
        add_child(
                TableLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(_value)));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input =
                assert_cast<const ColumnDecimal128V3&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row).to_string(_scale).compare(_value) > 0;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const std::string _value;
    const uint32_t _scale;
    const std::string _expr_name = "NullableDecimalCastToStringGreaterThanExpr";
};

class NullableDecimalGreaterThanExpr final : public VExpr {
public:
    NullableDecimalGreaterThanExpr(int column_id, DataTypePtr slot_type, DataTypePtr literal_type,
                                   const Field& literal, Decimal128V3 file_scale_value,
                                   std::string column_name)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _file_scale_value(file_scale_value) {
        _opcode = TExprOpcode::GT;
        add_child(TableSlotRef::create_shared(column_id, column_id, -1, make_nullable(slot_type),
                                              column_name));
        add_child(TableLiteral::create_shared(std::move(literal_type), literal));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input =
                assert_cast<const ColumnDecimal128V3&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) > _file_scale_value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const Decimal128V3 _file_scale_value;
    const std::string _expr_name = "NullableDecimalGreaterThanExpr";
};

class NullableDecimalCastGreaterThanExpr final : public VExpr {
public:
    NullableDecimalCastGreaterThanExpr(int column_id, DataTypePtr slot_type, DataTypePtr cast_type,
                                       const Field& literal, Decimal128V3 file_scale_value,
                                       std::string column_name)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _file_scale_value(file_scale_value) {
        _opcode = TExprOpcode::GT;
        auto cast_expr = format::Cast::create_shared(make_nullable(cast_type));
        cast_expr->add_child(TableSlotRef::create_shared(column_id, column_id, -1,
                                                         make_nullable(std::move(slot_type)),
                                                         std::move(column_name)));
        add_child(std::move(cast_expr));
        add_child(TableLiteral::create_shared(std::move(cast_type), literal));
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column);
        const auto& input =
                assert_cast<const ColumnDecimal128V3&>(nullable_column.get_nested_column());
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const size_t input_row = selector == nullptr ? row : (*selector)[row];
            result_data[row] = !nullable_column.is_null_at(input_row) &&
                               input.get_element(input_row) > _file_scale_value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

private:
    const int _column_id;
    const Decimal128V3 _file_scale_value;
    const std::string _expr_name = "NullableDecimalCastGreaterThanExpr";
};

void set_nullable_batch(::orc::ColumnVectorBatch& batch) {
    batch.hasNulls = true;
    batch.numElements = PRIMITIVE_ROW_COUNT;
    for (int64_t row = 0; row < PRIMITIVE_ROW_COUNT; ++row) {
        batch.notNull[row] = 1;
    }
    batch.notNull[NULL_ROW] = 0;
}

void set_string_value(::orc::StringVectorBatch& batch, int64_t row, std::string_view value) {
    static constexpr uint64_t MAX_TEST_STRING_BYTES_PER_ROW = 4096;
    // Reserve once per batch so previously assigned data pointers remain stable.
    const auto reserve_bytes = std::max<uint64_t>(batch.capacity * MAX_TEST_STRING_BYTES_PER_ROW,
                                                  MAX_TEST_STRING_BYTES_PER_ROW);
    batch.blob.reserve(reserve_bytes);
    const auto offset = batch.blob.size();
    ASSERT_LE(offset + value.size(), reserve_bytes);
    batch.blob.resize(offset + value.size());
    auto* stored_value = batch.blob.data() + offset;
    if (!value.empty()) {
        memcpy(stored_value, value.data(), value.size());
    }
    batch.data[row] = stored_value;
    batch.length[row] = static_cast<int64_t>(value.size());
}

template <typename Offsets>
void expect_offsets(const Offsets& offsets, std::initializer_list<size_t> expected) {
    ASSERT_EQ(offsets.size(), expected.size());
    size_t idx = 0;
    for (const auto value : expected) {
        EXPECT_EQ(offsets[idx++], value);
    }
}

void expect_string_values(const ColumnString& column,
                          std::initializer_list<std::string_view> expected) {
    ASSERT_EQ(column.size(), expected.size());
    size_t idx = 0;
    for (const auto value : expected) {
        EXPECT_EQ(column.get_data_at(idx++).to_string(), value);
    }
}

void expect_int32_values(const ColumnInt32& column, std::initializer_list<int32_t> expected) {
    ASSERT_EQ(column.size(), expected.size());
    size_t idx = 0;
    for (const auto value : expected) {
        EXPECT_EQ(column.get_element(idx++), value);
    }
}

void expect_deep_nested_column(const IColumn& column, std::initializer_list<bool> expected_nulls,
                               std::initializer_list<size_t> expected_array_offsets,
                               std::initializer_list<std::string_view> expected_names,
                               std::initializer_list<size_t> expected_map_offsets,
                               std::initializer_list<std::string_view> expected_keys,
                               std::initializer_list<size_t> expected_value_array_offsets,
                               std::initializer_list<int32_t> expected_values,
                               std::initializer_list<std::string_view> expected_labels) {
    const auto& deep_nullable = assert_cast<const ColumnNullable&>(column);
    ASSERT_EQ(deep_nullable.size(), expected_nulls.size());
    size_t row = 0;
    for (const auto expected_null : expected_nulls) {
        EXPECT_EQ(deep_nullable.is_null_at(row++), expected_null);
    }

    const auto& deep_array = assert_cast<const ColumnArray&>(deep_nullable.get_nested_column());
    expect_offsets(deep_array.get_offsets(), expected_array_offsets);

    const auto& element_struct = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(deep_array.get_data()).get_nested_column());
    ASSERT_EQ(element_struct.tuple_size(), 2);
    const auto& names = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(element_struct.get_column(0)).get_nested_column());
    expect_string_values(names, expected_names);

    const auto& nested_map = assert_cast<const ColumnMap&>(
            assert_cast<const ColumnNullable&>(element_struct.get_column(1)).get_nested_column());
    expect_offsets(nested_map.get_offsets(), expected_map_offsets);
    const auto& keys = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(nested_map.get_keys()).get_nested_column());
    expect_string_values(keys, expected_keys);

    const auto& value_array = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(nested_map.get_values()).get_nested_column());
    expect_offsets(value_array.get_offsets(), expected_value_array_offsets);
    const auto& leaf_struct = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(value_array.get_data()).get_nested_column());
    ASSERT_EQ(leaf_struct.tuple_size(), 2);
    const auto& values = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(leaf_struct.get_column(0)).get_nested_column());
    expect_int32_values(values, expected_values);
    const auto& labels = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(leaf_struct.get_column(1)).get_nested_column());
    expect_string_values(labels, expected_labels);
}

void write_orc_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:int,value:string>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(ROW_COUNT);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
    auto& value_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);

    std::vector<std::string> values {"one", "two", "three", "four", "five"};
    for (int64_t row = 0; row < ROW_COUNT; ++row) {
        id_batch.data[row] = row + 1;
        set_string_value(value_batch, row, values[row]);
    }
    struct_batch.numElements = ROW_COUNT;
    id_batch.numElements = ROW_COUNT;
    value_batch.numElements = ROW_COUNT;

    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_string_filter_orc_file(const std::string& path, bool dictionary,
                                  bool with_null = false) {
    auto type = ::orc::Type::buildTypeFromString("struct<value:string,payload:string>");
    MemoryOutputStream stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setDictionaryKeySizeThreshold(dictionary ? 1.0 : 0.0);
    auto writer = ::orc::createWriter(*type, &stream, options);
    auto batch = writer->createRowBatch(64);
    auto& fields = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& values = dynamic_cast<::orc::StringVectorBatch&>(*fields.fields[0]);
    auto& payloads = dynamic_cast<::orc::StringVectorBatch&>(*fields.fields[1]);
    const std::array<std::string, 2> dictionary_values {"aa", "zz"};
    const std::string payload(2048, 'p');
    values.hasNulls = with_null;
    for (size_t row = 0; row < 64; ++row) {
        values.notNull[row] = !with_null || row != 7;
        set_string_value(values, row, dictionary_values[row % 2]);
        set_string_value(payloads, row, payload);
    }
    fields.numElements = values.numElements = payloads.numElements = 64;
    writer->add(*batch);
    writer->close();
    std::ofstream out(path, std::ios::binary);
    out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
}

void write_dictionary_name_collision_file(const std::string& path, bool nested_first,
                                          const std::string& root_name) {
    auto type = ::orc::createStructType();
    auto nested = ::orc::createStructType();
    nested->addStructField("b", ::orc::createPrimitiveType(::orc::STRING));
    if (nested_first) {
        type->addStructField("a", std::move(nested));
        type->addStructField(root_name, ::orc::createPrimitiveType(::orc::STRING));
    } else {
        type->addStructField(root_name, ::orc::createPrimitiveType(::orc::STRING));
        type->addStructField("a", std::move(nested));
    }
    MemoryOutputStream stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setDictionaryKeySizeThreshold(1.0);
    auto writer = ::orc::createWriter(*type, &stream, options);
    auto batch = writer->createRowBatch(64);
    auto& fields = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& root = dynamic_cast<::orc::StringVectorBatch&>(*fields.fields[nested_first ? 1 : 0]);
    auto& parent = dynamic_cast<::orc::StructVectorBatch&>(*fields.fields[nested_first ? 0 : 1]);
    auto& child = dynamic_cast<::orc::StringVectorBatch&>(*parent.fields[0]);
    const std::string hit = "hit";
    const std::string miss = "miss";
    for (size_t row = 0; row < 64; ++row) {
        set_string_value(root, row, hit);
        set_string_value(child, row, miss);
    }
    fields.numElements = root.numElements = parent.numElements = child.numElements = 64;
    writer->add(*batch);
    writer->close();
    std::ofstream out(path, std::ios::binary);
    out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
}

void write_orc_prefetch_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<a:int,b:int,c:int,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setDictionaryKeySizeThreshold(0);
    options.setStripeSize(64 * 1024 * 1024);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(PREFETCH_ROW_COUNT);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& a_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
    auto& b_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[1]);
    auto& c_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[2]);
    auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[3]);

    std::vector<std::string> payloads;
    payloads.reserve(PREFETCH_ROW_COUNT);
    for (int64_t row = 0; row < PREFETCH_ROW_COUNT; ++row) {
        a_batch.data[row] = row;
        b_batch.data[row] = row * 2;
        c_batch.data[row] = row * 3;
        payloads.push_back("payload-" + std::to_string(row));
        set_string_value(payload_batch, row, payloads.back());
    }
    struct_batch.numElements = PREFETCH_ROW_COUNT;
    a_batch.numElements = PREFETCH_ROW_COUNT;
    b_batch.numElements = PREFETCH_ROW_COUNT;
    c_batch.numElements = PREFETCH_ROW_COUNT;
    payload_batch.numElements = PREFETCH_ROW_COUNT;

    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

bool has_mergeable_orc_stream_cluster(const std::string& file_path,
                                      int64_t max_merge_distance_bytes,
                                      int64_t once_max_read_bytes) {
    std::ifstream in(file_path, std::ios::binary | std::ios::ate);
    const auto file_size = in.tellg();
    in.seekg(0);
    std::vector<char> data(static_cast<size_t>(file_size));
    in.read(data.data(), file_size);

    ::orc::ReaderOptions options;
    options.setMemoryPool(*::orc::getDefaultPool());
    auto input_stream = std::make_unique<MemoryInputStream>(data.data(), data.size());
    auto reader = ::orc::createReader(std::move(input_stream), options);
    if (reader->getNumberOfStripes() != 1) {
        return false;
    }

    auto stripe = reader->getStripe(0);
    std::vector<io::PrefetchRange> small_ranges;
    for (uint64_t stream_id = 0; stream_id < stripe->getNumberOfStreams(); ++stream_id) {
        const auto stream = stripe->getStreamInformation(stream_id);
        if (stream->getLength() > 0 &&
            stream->getLength() <= static_cast<uint64_t>(once_max_read_bytes)) {
            small_ranges.emplace_back(stream->getOffset(),
                                      stream->getOffset() + stream->getLength());
        }
    }
    if (small_ranges.size() < 2) {
        return false;
    }

    const auto merged_ranges = io::PrefetchRange::merge_adjacent_seq_ranges(
            small_ranges, max_merge_distance_bytes, once_max_read_bytes);
    for (const auto& merged_range : merged_ranges) {
        size_t member_count = 0;
        for (const auto& range : small_ranges) {
            if (range.start_offset >= merged_range.start_offset &&
                range.end_offset <= merged_range.end_offset) {
                ++member_count;
            }
        }
        if (member_count > 1) {
            return true;
        }
    }
    return false;
}

void write_primitive_orc_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<bool_col:boolean,byte_col:tinyint,short_col:smallint,int_col:int,"
            "long_col:bigint,float_col:float,double_col:double,string_col:string,"
            "binary_col:binary,varchar_col:varchar(8),char_col:char(6),date_col:date,"
            "timestamp_col:timestamp,timestamp_instant_col:timestamp with local time zone,"
            "decimal64_col:decimal(12,2),decimal128_col:decimal(30,6)>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setTimezoneName("UTC");
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(PRIMITIVE_ROW_COUNT);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);

    auto& bool_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
    auto& byte_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[1]);
    auto& short_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[2]);
    auto& int_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[3]);
    auto& long_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[4]);
    auto& float_batch = dynamic_cast<::orc::DoubleVectorBatch&>(*struct_batch.fields[5]);
    auto& double_batch = dynamic_cast<::orc::DoubleVectorBatch&>(*struct_batch.fields[6]);
    auto& string_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[7]);
    auto& binary_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[8]);
    auto& varchar_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[9]);
    auto& char_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[10]);
    auto& date_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[11]);
    auto& timestamp_batch = dynamic_cast<::orc::TimestampVectorBatch&>(*struct_batch.fields[12]);
    auto& timestamp_instant_batch =
            dynamic_cast<::orc::TimestampVectorBatch&>(*struct_batch.fields[13]);
    auto& decimal64_batch = dynamic_cast<::orc::Decimal64VectorBatch&>(*struct_batch.fields[14]);
    auto& decimal128_batch = dynamic_cast<::orc::Decimal128VectorBatch&>(*struct_batch.fields[15]);

    std::array<::orc::ColumnVectorBatch*, 16> fields {
            &bool_batch,      &byte_batch,
            &short_batch,     &int_batch,
            &long_batch,      &float_batch,
            &double_batch,    &string_batch,
            &binary_batch,    &varchar_batch,
            &char_batch,      &date_batch,
            &timestamp_batch, &timestamp_instant_batch,
            &decimal64_batch, &decimal128_batch,
    };
    for (auto* field : fields) {
        set_nullable_batch(*field);
    }

    bool_batch.data[0] = 1;
    bool_batch.data[2] = 0;
    byte_batch.data[0] = -7;
    byte_batch.data[2] = 8;
    short_batch.data[0] = -300;
    short_batch.data[2] = 301;
    int_batch.data[0] = -70000;
    int_batch.data[2] = 70001;
    long_batch.data[0] = -9000000000L;
    long_batch.data[2] = 9000000001L;
    float_batch.data[0] = 1.25;
    float_batch.data[2] = -2.5;
    double_batch.data[0] = 10.5;
    double_batch.data[2] = -20.25;

    static constexpr std::array<std::string_view, PRIMITIVE_ROW_COUNT> string_values {"alpha", "",
                                                                                      "gamma"};
    static constexpr std::array<std::string_view, PRIMITIVE_ROW_COUNT> binary_values {"bin_a", "",
                                                                                      "bin_c"};
    static constexpr std::array<std::string_view, PRIMITIVE_ROW_COUNT> varchar_values {"varchar",
                                                                                       "", "tail"};
    static constexpr std::array<std::string_view, PRIMITIVE_ROW_COUNT> char_values {"ab    ", "",
                                                                                    "xy    "};
    set_string_value(string_batch, 0, string_values[0]);
    set_string_value(string_batch, 2, string_values[2]);
    set_string_value(binary_batch, 0, binary_values[0]);
    set_string_value(binary_batch, 2, binary_values[2]);
    set_string_value(varchar_batch, 0, varchar_values[0]);
    set_string_value(varchar_batch, 2, varchar_values[2]);
    set_string_value(char_batch, 0, char_values[0]);
    set_string_value(char_batch, 2, char_values[2]);

    date_batch.data[0] = 0;
    date_batch.data[2] = 18628;
    timestamp_batch.data[0] = 86401;
    timestamp_batch.nanoseconds[0] = 234567000;
    timestamp_batch.data[2] = 1609459200;
    timestamp_batch.nanoseconds[2] = 123456000;
    timestamp_instant_batch.data[0] = 2;
    timestamp_instant_batch.nanoseconds[0] = 345678000;
    timestamp_instant_batch.data[2] = 1609459201;
    timestamp_instant_batch.nanoseconds[2] = 654321000;
    decimal64_batch.values[0] = 12345;
    decimal64_batch.values[2] = -6700;
    decimal128_batch.values[0] = ::orc::Int128("123456789012345678");
    decimal128_batch.values[2] = ::orc::Int128("-987654321000000");

    struct_batch.numElements = PRIMITIVE_ROW_COUNT;
    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_timestamp_rounding_orc_file(const std::string& file_path,
                                       int64_t row_count = TIMESTAMP_ROUNDING_ROW_COUNT,
                                       int64_t first_source_row = 0) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<timestamp_col:timestamp,"
            "timestamp_instant_col:timestamp with local time zone>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    // ORC treats GMT as its canonical zero-offset writer timezone.
    options.setTimezoneName("GMT");
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(row_count);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& timestamp_batch = dynamic_cast<::orc::TimestampVectorBatch&>(*struct_batch.fields[0]);
    auto& timestamp_instant_batch =
            dynamic_cast<::orc::TimestampVectorBatch&>(*struct_batch.fields[1]);

    static constexpr std::array<int64_t, TIMESTAMP_ROUNDING_ROW_COUNT> seconds {1, 2, 1609459199,
                                                                                -2};
    static constexpr std::array<int64_t, TIMESTAMP_ROUNDING_ROW_COUNT> nanoseconds {
            111001900, 345678499, 999999999, 999998500};
    for (int64_t row = 0; row < row_count; ++row) {
        const auto source_row = first_source_row + row;
        timestamp_batch.data[row] = seconds[source_row];
        timestamp_batch.nanoseconds[row] = nanoseconds[source_row];
        timestamp_instant_batch.data[row] = seconds[source_row];
        timestamp_instant_batch.nanoseconds[row] = nanoseconds[source_row];
    }
    struct_batch.numElements = row_count;
    timestamp_batch.numElements = row_count;
    timestamp_instant_batch.numElements = row_count;

    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void fill_complex_struct_column(::orc::StructVectorBatch& struct_col) {
    auto& struct_a = dynamic_cast<::orc::LongVectorBatch&>(*struct_col.fields[0]);
    auto& struct_b = dynamic_cast<::orc::StringVectorBatch&>(*struct_col.fields[1]);
    std::array<int64_t, COMPLEX_ROW_COUNT> struct_a_values {10, 20, 30};
    static constexpr std::array<std::string_view, COMPLEX_ROW_COUNT> struct_b_values {
            "ten", "twenty", "thirty"};
    for (int64_t row = 0; row < COMPLEX_ROW_COUNT; ++row) {
        struct_a.data[row] = struct_a_values[row];
        set_string_value(struct_b, row, struct_b_values[row]);
    }
    struct_col.numElements = COMPLEX_ROW_COUNT;
    struct_a.numElements = COMPLEX_ROW_COUNT;
    struct_b.numElements = COMPLEX_ROW_COUNT;
}

void fill_complex_array_column(::orc::ListVectorBatch& array_col) {
    auto& array_values = dynamic_cast<::orc::LongVectorBatch&>(*array_col.elements);
    std::array<int64_t, 4> array_offsets {0, 1, 1, 3};
    std::array<int64_t, 3> array_data {1, 2, 3};
    for (int64_t row = 0; row <= COMPLEX_ROW_COUNT; ++row) {
        array_col.offsets[row] = array_offsets[row];
    }
    for (size_t idx = 0; idx < array_data.size(); ++idx) {
        array_values.data[idx] = array_data[idx];
    }
    array_col.numElements = COMPLEX_ROW_COUNT;
    array_values.numElements = array_data.size();
}

void fill_complex_map_column(::orc::MapVectorBatch& map_col) {
    auto& map_keys = dynamic_cast<::orc::StringVectorBatch&>(*map_col.keys);
    auto& map_values = dynamic_cast<::orc::LongVectorBatch&>(*map_col.elements);
    std::array<int64_t, 4> map_offsets {0, 2, 2, 3};
    static constexpr std::array<std::string_view, 3> map_key_values {"a", "b", "c"};
    std::array<int64_t, 3> map_data {100, 200, 300};
    for (int64_t row = 0; row <= COMPLEX_ROW_COUNT; ++row) {
        map_col.offsets[row] = map_offsets[row];
    }
    for (size_t idx = 0; idx < map_key_values.size(); ++idx) {
        set_string_value(map_keys, static_cast<int64_t>(idx), map_key_values[idx]);
        map_values.data[idx] = map_data[idx];
    }
    map_col.numElements = COMPLEX_ROW_COUNT;
    map_keys.numElements = map_key_values.size();
    map_values.numElements = map_data.size();
}

void fill_complex_array_struct_column(::orc::ListVectorBatch& array_struct_col) {
    auto& array_struct_values = dynamic_cast<::orc::StructVectorBatch&>(*array_struct_col.elements);
    auto& array_struct_a = dynamic_cast<::orc::LongVectorBatch&>(*array_struct_values.fields[0]);
    auto& array_struct_b = dynamic_cast<::orc::StringVectorBatch&>(*array_struct_values.fields[1]);
    std::array<int64_t, 4> array_struct_offsets {0, 1, 3, 3};
    std::array<int64_t, 3> array_struct_a_values {1, 2, 3};
    static constexpr std::array<std::string_view, 3> array_struct_b_values {"one", "two", "three"};
    for (int64_t row = 0; row <= COMPLEX_ROW_COUNT; ++row) {
        array_struct_col.offsets[row] = array_struct_offsets[row];
    }
    for (size_t idx = 0; idx < array_struct_a_values.size(); ++idx) {
        array_struct_a.data[idx] = array_struct_a_values[idx];
        set_string_value(array_struct_b, static_cast<int64_t>(idx), array_struct_b_values[idx]);
    }
    array_struct_col.numElements = COMPLEX_ROW_COUNT;
    array_struct_values.numElements = array_struct_a_values.size();
    array_struct_a.numElements = array_struct_a_values.size();
    array_struct_b.numElements = array_struct_b_values.size();
}

void fill_complex_map_struct_column(::orc::MapVectorBatch& map_struct_col) {
    auto& map_struct_keys = dynamic_cast<::orc::StringVectorBatch&>(*map_struct_col.keys);
    auto& map_struct_values = dynamic_cast<::orc::StructVectorBatch&>(*map_struct_col.elements);
    auto& map_struct_a = dynamic_cast<::orc::LongVectorBatch&>(*map_struct_values.fields[0]);
    auto& map_struct_b = dynamic_cast<::orc::StringVectorBatch&>(*map_struct_values.fields[1]);
    std::array<int64_t, 4> map_struct_offsets {0, 1, 1, 2};
    static constexpr std::array<std::string_view, 2> map_struct_key_values {"first", "second"};
    std::array<int64_t, 2> map_struct_a_values {7, 8};
    static constexpr std::array<std::string_view, 2> map_struct_b_values {"seven", "eight"};
    for (int64_t row = 0; row <= COMPLEX_ROW_COUNT; ++row) {
        map_struct_col.offsets[row] = map_struct_offsets[row];
    }
    for (size_t idx = 0; idx < map_struct_key_values.size(); ++idx) {
        set_string_value(map_struct_keys, static_cast<int64_t>(idx), map_struct_key_values[idx]);
        map_struct_a.data[idx] = map_struct_a_values[idx];
        set_string_value(map_struct_b, static_cast<int64_t>(idx), map_struct_b_values[idx]);
    }
    map_struct_col.numElements = COMPLEX_ROW_COUNT;
    map_struct_keys.numElements = map_struct_key_values.size();
    map_struct_values.numElements = map_struct_a_values.size();
    map_struct_a.numElements = map_struct_a_values.size();
    map_struct_b.numElements = map_struct_b_values.size();
}

void fill_nullable_struct_column(::orc::StructVectorBatch& struct_col) {
    auto& struct_a = dynamic_cast<::orc::LongVectorBatch&>(*struct_col.fields[0]);
    auto& struct_b = dynamic_cast<::orc::StringVectorBatch&>(*struct_col.fields[1]);
    set_nullable_batch(struct_col);
    std::array<int64_t, COMPLEX_ROW_COUNT> struct_a_values {10, 20, 30};
    static constexpr std::array<std::string_view, COMPLEX_ROW_COUNT> struct_b_values {
            "ten", "ignored", ""};
    for (int64_t row = 0; row < COMPLEX_ROW_COUNT; ++row) {
        struct_a.data[row] = struct_a_values[row];
        set_string_value(struct_b, row, struct_b_values[row]);
    }
    struct_b.hasNulls = true;
    struct_b.notNull[0] = 1;
    struct_b.notNull[1] = 1;
    struct_b.notNull[2] = 0;
    struct_a.numElements = COMPLEX_ROW_COUNT;
    struct_b.numElements = COMPLEX_ROW_COUNT;
}

void fill_nullable_array_struct_column(::orc::ListVectorBatch& array_struct_col) {
    auto& array_struct_values = dynamic_cast<::orc::StructVectorBatch&>(*array_struct_col.elements);
    auto& array_struct_a = dynamic_cast<::orc::LongVectorBatch&>(*array_struct_values.fields[0]);
    auto& array_struct_b = dynamic_cast<::orc::StringVectorBatch&>(*array_struct_values.fields[1]);
    std::array<int64_t, 4> array_struct_offsets {0, 1, 1, 2};
    std::array<int64_t, 2> array_struct_a_values {11, 22};
    static constexpr std::array<std::string_view, 2> array_struct_b_values {"eleven", "twenty_two"};
    set_nullable_batch(array_struct_col);
    for (int64_t row = 0; row <= COMPLEX_ROW_COUNT; ++row) {
        array_struct_col.offsets[row] = array_struct_offsets[row];
    }
    for (size_t idx = 0; idx < array_struct_a_values.size(); ++idx) {
        array_struct_a.data[idx] = array_struct_a_values[idx];
        set_string_value(array_struct_b, static_cast<int64_t>(idx), array_struct_b_values[idx]);
    }
    array_struct_values.numElements = array_struct_a_values.size();
    array_struct_a.numElements = array_struct_a_values.size();
    array_struct_b.numElements = array_struct_b_values.size();
}

void fill_nullable_map_struct_column(::orc::MapVectorBatch& map_struct_col) {
    auto& map_struct_keys = dynamic_cast<::orc::StringVectorBatch&>(*map_struct_col.keys);
    auto& map_struct_values = dynamic_cast<::orc::StructVectorBatch&>(*map_struct_col.elements);
    auto& map_struct_a = dynamic_cast<::orc::LongVectorBatch&>(*map_struct_values.fields[0]);
    auto& map_struct_b = dynamic_cast<::orc::StringVectorBatch&>(*map_struct_values.fields[1]);
    std::array<int64_t, 4> map_struct_offsets {0, 1, 1, 2};
    static constexpr std::array<std::string_view, 2> map_struct_key_values {"left", "right"};
    std::array<int64_t, 2> map_struct_a_values {101, 202};
    static constexpr std::array<std::string_view, 2> map_struct_b_values {"one_zero_one",
                                                                          "two_zero_two"};
    set_nullable_batch(map_struct_col);
    for (int64_t row = 0; row <= COMPLEX_ROW_COUNT; ++row) {
        map_struct_col.offsets[row] = map_struct_offsets[row];
    }
    for (size_t idx = 0; idx < map_struct_key_values.size(); ++idx) {
        set_string_value(map_struct_keys, static_cast<int64_t>(idx), map_struct_key_values[idx]);
        map_struct_a.data[idx] = map_struct_a_values[idx];
        set_string_value(map_struct_b, static_cast<int64_t>(idx), map_struct_b_values[idx]);
    }
    map_struct_keys.numElements = map_struct_key_values.size();
    map_struct_values.numElements = map_struct_a_values.size();
    map_struct_a.numElements = map_struct_a_values.size();
    map_struct_b.numElements = map_struct_b_values.size();
}

void write_complex_orc_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<struct_col:struct<a:int,b:string>,array_col:array<int>,"
            "map_col:map<string,int>,array_struct_col:array<struct<a:int,b:string>>,"
            "map_struct_col:map<string,struct<a:int,b:string>>>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(COMPLEX_ROW_COUNT);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);

    fill_complex_struct_column(dynamic_cast<::orc::StructVectorBatch&>(*struct_batch.fields[0]));
    fill_complex_array_column(dynamic_cast<::orc::ListVectorBatch&>(*struct_batch.fields[1]));
    fill_complex_map_column(dynamic_cast<::orc::MapVectorBatch&>(*struct_batch.fields[2]));
    fill_complex_array_struct_column(
            dynamic_cast<::orc::ListVectorBatch&>(*struct_batch.fields[3]));
    fill_complex_map_struct_column(dynamic_cast<::orc::MapVectorBatch&>(*struct_batch.fields[4]));

    struct_batch.numElements = COMPLEX_ROW_COUNT;
    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_map_decimal_date_orc_file(const std::string& file_path) {
    constexpr size_t ROWS = 4;
    constexpr int64_t YEAR_0000_12_29_DAY_OFFSET = -719165;
    constexpr int64_t YEAR_1000_10_16_DAY_OFFSET = -353997;

    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:int,map_col:map<decimal(10,5),date>>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_LZ4);
    options.setMemoryPool(::orc::getDefaultPool());
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(ROWS);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
    auto& map_batch = dynamic_cast<::orc::MapVectorBatch&>(*struct_batch.fields[1]);
    auto& key_batch = dynamic_cast<::orc::Decimal64VectorBatch&>(*map_batch.keys);
    auto& value_batch = dynamic_cast<::orc::LongVectorBatch&>(*map_batch.elements);

    id_batch.data[0] = 1;
    id_batch.data[1] = 2;
    id_batch.data[2] = 3;
    id_batch.data[3] = 4;
    map_batch.offsets[0] = 0;
    map_batch.offsets[1] = 1;
    map_batch.offsets[2] = 2;
    map_batch.offsets[3] = 3;
    map_batch.offsets[4] = 4;
    key_batch.values[0] = -9999999999L;
    key_batch.values[1] = 9999999999L;
    key_batch.values[2] = 0;
    key_batch.values[3] = 1;
    // The smallest DATE Doris can represent: -719528 in the proleptic Gregorian calendar the ORC
    // spec defines DATE in, one day below what Doris's own MySQL-calendar daynr would suggest.
    value_batch.data[0] = orc_date_offset(0, 1, 1);
    value_batch.data[1] = orc_date_offset(9999, 12, 31);
    value_batch.data[2] = YEAR_0000_12_29_DAY_OFFSET;
    value_batch.data[3] = YEAR_1000_10_16_DAY_OFFSET;

    struct_batch.numElements = ROWS;
    id_batch.numElements = ROWS;
    map_batch.numElements = ROWS;
    key_batch.numElements = ROWS;
    value_batch.numElements = ROWS;

    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

// A flat `struct<id:int,d:date>` file whose DATE ordinals are written verbatim, so a test can
// place a value that no Doris DATE maps to (the proleptic-only 0000-02-29, or an ordinal outside
// the type's range) next to representable ones.
void write_date_orc_file(const std::string& file_path,
                         const std::vector<std::optional<int64_t>>& day_offsets) {
    auto type =
            std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString("struct<id:int,d:date>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(day_offsets.size());
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
    auto& date_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[1]);

    date_batch.hasNulls = true;
    for (size_t row = 0; row < day_offsets.size(); ++row) {
        id_batch.data[row] = static_cast<int64_t>(row) + 1;
        date_batch.notNull[row] = day_offsets[row].has_value() ? 1 : 0;
        // Deliberately garbage under a null slot: a decoder must never look at it.
        date_batch.data[row] = day_offsets[row].value_or(std::numeric_limits<int64_t>::min());
    }

    struct_batch.numElements = day_offsets.size();
    id_batch.numElements = day_offsets.size();
    date_batch.numElements = day_offsets.size();
    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_two_stripe_orc_array_map_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<array_col:array<int>,map_col:map<string,int>,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int32_t array_value, std::string_view map_key, int32_t map_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& array_batch = dynamic_cast<::orc::ListVectorBatch&>(*struct_batch.fields[0]);
        auto& array_values = dynamic_cast<::orc::LongVectorBatch&>(*array_batch.elements);
        auto& map_batch = dynamic_cast<::orc::MapVectorBatch&>(*struct_batch.fields[1]);
        auto& map_keys = dynamic_cast<::orc::StringVectorBatch&>(*map_batch.keys);
        auto& map_values = dynamic_cast<::orc::LongVectorBatch&>(*map_batch.elements);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[2]);
        std::vector<std::string> keys;
        std::vector<std::string> payloads;
        keys.reserve(ROWS_PER_STRIPE);
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row <= ROWS_PER_STRIPE; ++row) {
            array_batch.offsets[row] = row;
            map_batch.offsets[row] = row;
        }
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            array_values.data[row] = array_value;
            keys.emplace_back(map_key);
            set_string_value(map_keys, row, keys.back());
            map_values.data[row] = map_value;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        array_batch.numElements = ROWS_PER_STRIPE;
        array_values.numElements = ROWS_PER_STRIPE;
        map_batch.numElements = ROWS_PER_STRIPE;
        map_keys.numElements = ROWS_PER_STRIPE;
        map_values.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(1, "a", 100);
    add_batch(2, "c", 300);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_two_stripe_orc_array_size_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<array_col:array<int>,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](bool has_element) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& array_batch = dynamic_cast<::orc::ListVectorBatch&>(*struct_batch.fields[0]);
        auto& array_values = dynamic_cast<::orc::LongVectorBatch&>(*array_batch.elements);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row <= ROWS_PER_STRIPE; ++row) {
            array_batch.offsets[row] = has_element ? row : 0;
        }
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            if (has_element) {
                array_values.data[row] = 7;
            }
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        array_batch.numElements = ROWS_PER_STRIPE;
        array_values.numElements = has_element ? ROWS_PER_STRIPE : 0;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(false);
    add_batch(true);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_two_stripe_orc_array_struct_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<array_col:array<struct<a:int,b:string>>,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t child_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& array_batch = dynamic_cast<::orc::ListVectorBatch&>(*struct_batch.fields[0]);
        auto& array_values = dynamic_cast<::orc::StructVectorBatch&>(*array_batch.elements);
        auto& child_a = dynamic_cast<::orc::LongVectorBatch&>(*array_values.fields[0]);
        auto& child_b = dynamic_cast<::orc::StringVectorBatch&>(*array_values.fields[1]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> child_values;
        std::vector<std::string> payloads;
        child_values.reserve(ROWS_PER_STRIPE);
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row <= ROWS_PER_STRIPE; ++row) {
            array_batch.offsets[row] = row;
        }
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            child_a.data[row] = child_value;
            child_values.push_back("child-" + std::to_string(child_value));
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(child_b, row, child_values.back());
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        array_batch.numElements = ROWS_PER_STRIPE;
        array_values.numElements = ROWS_PER_STRIPE;
        child_a.numElements = ROWS_PER_STRIPE;
        child_b.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(1);
    add_batch(1000);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_nullable_complex_orc_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<nullable_struct_col:struct<a:int,b:string>,"
            "nullable_array_struct_col:array<struct<a:int,b:string>>,"
            "nullable_map_struct_col:map<string,struct<a:int,b:string>>>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(COMPLEX_ROW_COUNT);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);

    fill_nullable_struct_column(dynamic_cast<::orc::StructVectorBatch&>(*struct_batch.fields[0]));
    fill_nullable_array_struct_column(
            dynamic_cast<::orc::ListVectorBatch&>(*struct_batch.fields[1]));
    fill_nullable_map_struct_column(dynamic_cast<::orc::MapVectorBatch&>(*struct_batch.fields[2]));

    struct_batch.numElements = COMPLEX_ROW_COUNT;
    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void fill_deep_nested_complex_column(::orc::ListVectorBatch& deep_col) {
    auto& element_struct = dynamic_cast<::orc::StructVectorBatch&>(*deep_col.elements);
    auto& name_batch = dynamic_cast<::orc::StringVectorBatch&>(*element_struct.fields[0]);
    auto& nested_map = dynamic_cast<::orc::MapVectorBatch&>(*element_struct.fields[1]);
    auto& map_keys = dynamic_cast<::orc::StringVectorBatch&>(*nested_map.keys);
    auto& value_array = dynamic_cast<::orc::ListVectorBatch&>(*nested_map.elements);
    auto& leaf_struct = dynamic_cast<::orc::StructVectorBatch&>(*value_array.elements);
    auto& value_batch = dynamic_cast<::orc::LongVectorBatch&>(*leaf_struct.fields[0]);
    auto& label_batch = dynamic_cast<::orc::StringVectorBatch&>(*leaf_struct.fields[1]);

    deep_col.hasNulls = true;
    for (int64_t row = 0; row < DEEP_NESTED_ROW_COUNT; ++row) {
        deep_col.notNull[row] = 1;
    }
    deep_col.notNull[1] = 0;

    std::array<int64_t, 5> array_offsets {0, 1, 1, 3, 4};
    static constexpr std::array<std::string_view, 4> names {"row1", "row3_left", "row3_right",
                                                            "row4"};
    for (int64_t row = 0; row <= DEEP_NESTED_ROW_COUNT; ++row) {
        deep_col.offsets[row] = array_offsets[row];
    }
    for (size_t idx = 0; idx < names.size(); ++idx) {
        set_string_value(name_batch, static_cast<int64_t>(idx), names[idx]);
    }

    std::array<int64_t, 5> map_offsets {0, 1, 2, 4, 5};
    static constexpr std::array<std::string_view, 5> keys {
            "row1_key", "row3_left_key", "row3_right_a", "row3_right_empty", "row4_key"};
    for (size_t idx = 0; idx < map_offsets.size(); ++idx) {
        nested_map.offsets[idx] = map_offsets[idx];
    }
    for (size_t idx = 0; idx < keys.size(); ++idx) {
        set_string_value(map_keys, static_cast<int64_t>(idx), keys[idx]);
    }

    std::array<int64_t, 6> value_array_offsets {0, 2, 3, 5, 5, 6};
    std::array<int64_t, 6> values {10, 11, 30, 31, 32, 40};
    static constexpr std::array<std::string_view, 6> labels {"ten",        "eleven",     "thirty",
                                                             "thirty_one", "thirty_two", "forty"};
    for (size_t idx = 0; idx < value_array_offsets.size(); ++idx) {
        value_array.offsets[idx] = value_array_offsets[idx];
    }
    for (size_t idx = 0; idx < values.size(); ++idx) {
        value_batch.data[idx] = values[idx];
        set_string_value(label_batch, static_cast<int64_t>(idx), labels[idx]);
    }

    deep_col.numElements = DEEP_NESTED_ROW_COUNT;
    element_struct.numElements = names.size();
    name_batch.numElements = names.size();
    nested_map.numElements = names.size();
    map_keys.numElements = keys.size();
    value_array.numElements = keys.size();
    leaf_struct.numElements = values.size();
    value_batch.numElements = values.size();
    label_batch.numElements = labels.size();
}

void write_deep_nested_complex_orc_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<id:int,deep:array<struct<name:string,"
            "nested:map<string,array<struct<value:int,label:string>>>>>>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    auto writer = ::orc::createWriter(*type, &memory_stream, options);
    auto batch = writer->createRowBatch(DEEP_NESTED_BATCH_CAPACITY);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);

    for (int64_t row = 0; row < DEEP_NESTED_ROW_COUNT; ++row) {
        id_batch.data[row] = row + 1;
    }
    id_batch.numElements = DEEP_NESTED_ROW_COUNT;
    fill_deep_nested_complex_column(dynamic_cast<::orc::ListVectorBatch&>(*struct_batch.fields[1]));

    struct_batch.numElements = DEEP_NESTED_ROW_COUNT;
    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_int_file(const std::string& file_path,
                                     std::vector<int64_t> first_values = {1, 1000}) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:int,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            id_batch.data[row] = first_value + row;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        id_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    for (const auto first_value : first_values) {
        add_batch(first_value);
    }
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_int_only_file(const std::string& file_path,
                                          const std::vector<int64_t>& first_values,
                                          int64_t rows_per_stripe = 200) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString("struct<id:int>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_value) {
        auto batch = writer->createRowBatch(rows_per_stripe);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
        for (int64_t row = 0; row < rows_per_stripe; ++row) {
            id_batch.data[row] = first_value + row;
        }
        struct_batch.numElements = rows_per_stripe;
        id_batch.numElements = rows_per_stripe;
        writer->add(*batch);
    };

    for (const auto first_value : first_values) {
        add_batch(first_value);
    }
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_large_orc_int_file(const std::string& file_path, int64_t row_count) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString("struct<id:int>"));

    MemoryOutputStream memory_stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto batch = writer->createRowBatch(row_count);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
    for (int64_t row = 0; row < row_count; ++row) {
        id_batch.data[row] = row + 1;
    }
    struct_batch.numElements = row_count;
    id_batch.numElements = row_count;
    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_sarg_skipped_row_group_orc_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:int,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(64 * 1024 * 1024);
    options.setRowIndexStride(ConditionCacheContext::GRANULE_SIZE);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    constexpr int64_t ROWS_PER_GROUP = ConditionCacheContext::GRANULE_SIZE;
    constexpr int64_t ROW_GROUPS = 3;
    auto batch = writer->createRowBatch(ROWS_PER_GROUP * ROW_GROUPS);
    auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
    auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
    std::vector<std::string> payloads;
    payloads.reserve(ROWS_PER_GROUP * ROW_GROUPS);
    for (int64_t group = 0; group < ROW_GROUPS; ++group) {
        for (int64_t row = 0; row < ROWS_PER_GROUP; ++row) {
            const auto batch_row = group * ROWS_PER_GROUP + row;
            id_batch.data[batch_row] = group == 1 ? 10000 + row : row + 1;
            payloads.push_back("payload_" + std::to_string(batch_row));
            set_string_value(payload_batch, batch_row, payloads.back());
        }
    }
    struct_batch.numElements = ROWS_PER_GROUP * ROW_GROUPS;
    id_batch.numElements = ROWS_PER_GROUP * ROW_GROUPS;
    payload_batch.numElements = ROWS_PER_GROUP * ROW_GROUPS;
    writer->add(*batch);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_pair_int_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<lhs:int,rhs:int,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& lhs_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
        auto& rhs_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[1]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[2]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            lhs_batch.data[row] = first_value + row;
            rhs_batch.data[row] = first_value + row;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        lhs_batch.numElements = ROWS_PER_STRIPE;
        rhs_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(1);
    add_batch(1000);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_two_stripe_orc_nullable_int_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:int,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](bool null_ids) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        id_batch.hasNulls = null_ids;
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            id_batch.notNull[row] = null_ids ? 0 : 1;
            id_batch.data[row] = null_ids ? 0 : row + 1;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        id_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(false);
    add_batch(true);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_short_file(const std::string& file_path,
                                       std::vector<int64_t> first_values = {1, 1000}) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:smallint,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            id_batch.data[row] = first_value + row;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        id_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    for (const auto first_value : first_values) {
        add_batch(first_value);
    }
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_long_file(const std::string& file_path,
                                      std::vector<int64_t> first_values = {1, 1000}) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:bigint,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& id_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            id_batch.data[row] = first_value + row;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        id_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    for (const auto first_value : first_values) {
        add_batch(first_value);
    }
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_varchar_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<value:varchar(16),payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](std::string_view prefix) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& value_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> values;
        std::vector<std::string> payloads;
        values.reserve(ROWS_PER_STRIPE);
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            values.push_back(std::string(prefix) + "_" + std::to_string(1000 + row));
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(value_batch, row, values.back());
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        value_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch("aaa");
    add_batch("zzz");
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_binary_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<value:binary,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setRowIndexStride(50);
    options.setDictionaryKeySizeThreshold(0);
    options.setColumnsUseBloomFilter(std::set<uint64_t> {1});
    options.setBloomFilterFPP(0.000001);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](std::string_view prefix) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& value_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> values;
        std::vector<std::string> payloads;
        values.reserve(ROWS_PER_STRIPE);
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            values.push_back(std::string(prefix) + "_" + std::to_string(1000 + row));
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(value_batch, row, values.back());
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        value_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch("aaa");
    add_batch("zzz");
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_char_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<value:char(16),payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](std::string_view prefix) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& value_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> values;
        std::vector<std::string> payloads;
        values.reserve(ROWS_PER_STRIPE);
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            values.push_back(std::string(prefix) + "_" + std::to_string(1000 + row));
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(value_batch, row, values.back());
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        value_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch("aaa");
    add_batch("zzz");
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_struct_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<struct_col:struct<a:int,b:string>,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& nested_struct = dynamic_cast<::orc::StructVectorBatch&>(*struct_batch.fields[0]);
        auto& child_a = dynamic_cast<::orc::LongVectorBatch&>(*nested_struct.fields[0]);
        auto& child_b = dynamic_cast<::orc::StringVectorBatch&>(*nested_struct.fields[1]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> child_values;
        std::vector<std::string> payloads;
        child_values.reserve(ROWS_PER_STRIPE);
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            child_a.data[row] = first_value + row;
            child_values.push_back("child-" + std::to_string(first_value + row));
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(child_b, row, child_values.back());
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        nested_struct.numElements = ROWS_PER_STRIPE;
        child_a.numElements = ROWS_PER_STRIPE;
        child_b.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(1);
    add_batch(1000);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_nested_struct_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<struct_col:struct<nested:struct<a:int>,b:string>,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& struct_col = dynamic_cast<::orc::StructVectorBatch&>(*struct_batch.fields[0]);
        auto& nested_struct = dynamic_cast<::orc::StructVectorBatch&>(*struct_col.fields[0]);
        auto& child_a = dynamic_cast<::orc::LongVectorBatch&>(*nested_struct.fields[0]);
        auto& child_b = dynamic_cast<::orc::StringVectorBatch&>(*struct_col.fields[1]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> child_values;
        std::vector<std::string> payloads;
        child_values.reserve(ROWS_PER_STRIPE);
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            child_a.data[row] = first_value + row;
            child_values.push_back("child-" + std::to_string(first_value + row));
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(child_b, row, child_values.back());
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        struct_col.numElements = ROWS_PER_STRIPE;
        nested_struct.numElements = ROWS_PER_STRIPE;
        child_a.numElements = ROWS_PER_STRIPE;
        child_b.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(1);
    add_batch(1000);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_struct_array_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<struct_col:struct<items:array<int>>,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& struct_col = dynamic_cast<::orc::StructVectorBatch&>(*struct_batch.fields[0]);
        auto& array_child = dynamic_cast<::orc::ListVectorBatch&>(*struct_col.fields[0]);
        auto& array_values = dynamic_cast<::orc::LongVectorBatch&>(*array_child.elements);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            array_child.offsets[row] = row;
            array_values.data[row] = value;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        array_child.offsets[ROWS_PER_STRIPE] = ROWS_PER_STRIPE;
        struct_batch.numElements = ROWS_PER_STRIPE;
        struct_col.numElements = ROWS_PER_STRIPE;
        array_child.numElements = ROWS_PER_STRIPE;
        array_values.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(1);
    add_batch(1000);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_float_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<float_col:float,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](double first_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& float_batch = dynamic_cast<::orc::DoubleVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            float_batch.data[row] = first_value + static_cast<double>(row);
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        float_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(1);
    add_batch(1000);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_sarg_types_file(const std::string& file_path) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<date_col:date,timestamp_col:timestamp,decimal_col:decimal(12,2),"
            "payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    // ORC treats GMT as its canonical zero-offset writer timezone.
    options.setTimezoneName("GMT");
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_date_day, int64_t first_timestamp_second,
                         int64_t first_decimal_value) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& date_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
        auto& timestamp_batch = dynamic_cast<::orc::TimestampVectorBatch&>(*struct_batch.fields[1]);
        auto& decimal_batch = dynamic_cast<::orc::Decimal64VectorBatch&>(*struct_batch.fields[2]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[3]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            date_batch.data[row] = first_date_day + row;
            timestamp_batch.data[row] = first_timestamp_second + row;
            timestamp_batch.nanoseconds[row] = 123000000;
            decimal_batch.values[row] = first_decimal_value + row;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        date_batch.numElements = ROWS_PER_STRIPE;
        timestamp_batch.numElements = ROWS_PER_STRIPE;
        decimal_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(0, 0, 0);
    add_batch(18628, 1609459200, 100000);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_multi_stripe_orc_timestamp_instant_sarg_file(
        const std::string& file_path, int64_t first_timestamp_second = 0,
        int64_t second_timestamp_second = 1609459200, int64_t nanoseconds = 123000000) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            "struct<timestamp_instant_col:timestamp with local time zone,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t first_timestamp_second) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& timestamp_batch = dynamic_cast<::orc::TimestampVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            timestamp_batch.data[row] = first_timestamp_second + row;
            timestamp_batch.nanoseconds[row] = nanoseconds;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        timestamp_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(first_timestamp_second);
    add_batch(second_timestamp_second);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_two_stripe_constant_date_file(const std::string& file_path, int64_t first_date_day,
                                         int64_t second_date_day) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<date_col:date,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t date_day) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& date_batch = dynamic_cast<::orc::LongVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            date_batch.data[row] = date_day;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        date_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(first_date_day);
    add_batch(second_date_day);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_two_stripe_constant_timestamp_file(const std::string& file_path,
                                              int64_t first_timestamp_second,
                                              int64_t second_timestamp_second,
                                              std::string_view writer_timezone = "GMT",
                                              int64_t nanoseconds = 123000000) {
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<timestamp_col:timestamp,payload:string>"));

    MemoryOutputStream memory_stream(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setMemoryPool(::orc::getDefaultPool());
    options.setTimezoneName(std::string(writer_timezone));
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &memory_stream, options);

    auto add_batch = [&](int64_t timestamp_second) {
        constexpr int64_t ROWS_PER_STRIPE = 200;
        auto batch = writer->createRowBatch(ROWS_PER_STRIPE);
        auto& struct_batch = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& timestamp_batch = dynamic_cast<::orc::TimestampVectorBatch&>(*struct_batch.fields[0]);
        auto& payload_batch = dynamic_cast<::orc::StringVectorBatch&>(*struct_batch.fields[1]);
        std::vector<std::string> payloads;
        payloads.reserve(ROWS_PER_STRIPE);
        for (int64_t row = 0; row < ROWS_PER_STRIPE; ++row) {
            timestamp_batch.data[row] = timestamp_second;
            timestamp_batch.nanoseconds[row] = nanoseconds;
            payloads.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload_batch, row, payloads.back());
        }
        struct_batch.numElements = ROWS_PER_STRIPE;
        timestamp_batch.numElements = ROWS_PER_STRIPE;
        payload_batch.numElements = ROWS_PER_STRIPE;
        writer->add(*batch);
    };

    add_batch(first_timestamp_second);
    add_batch(second_timestamp_second);
    writer->close();

    std::ofstream out(file_path, std::ios::binary);
    out.write(memory_stream.getData(), static_cast<std::streamsize>(memory_stream.getLength()));
}

void write_orc_floating_statistics_file(
        const std::string& path, bool single_precision,
        const std::vector<std::vector<std::optional<double>>>& stripes) {
    const auto type = ::orc::Type::buildTypeFromString(
            single_precision ? "struct<value:float,stripe_id:int,payload:string>"
                             : "struct<value:double,stripe_id:int,payload:string>");
    MemoryOutputStream output(4 * 1024 * 1024);
    ::orc::WriterOptions options;
    options.setCompression(::orc::CompressionKind_NONE);
    options.setStripeSize(1);
    options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &output, options);
    int64_t stripe_id = 0;
    for (const auto& values : stripes) {
        auto batch = writer->createRowBatch(values.size());
        auto& rows = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& numbers = dynamic_cast<::orc::DoubleVectorBatch&>(*rows.fields[0]);
        auto& ids = dynamic_cast<::orc::LongVectorBatch&>(*rows.fields[1]);
        auto& payload = dynamic_cast<::orc::StringVectorBatch&>(*rows.fields[2]);
        numbers.hasNulls = std::any_of(values.begin(), values.end(),
                                       [](const auto& value) { return !value.has_value(); });
        std::vector<std::string> strings;
        strings.reserve(values.size());
        for (size_t row = 0; row < values.size(); ++row) {
            numbers.notNull[row] = values[row].has_value();
            numbers.data[row] = values[row].value_or(0);
            ids.data[row] = stripe_id;
            strings.push_back(std::string(2048, static_cast<char>('a' + row % 26)));
            set_string_value(payload, row, strings.back());
        }
        rows.numElements = values.size();
        numbers.numElements = values.size();
        ids.numElements = values.size();
        payload.numElements = values.size();
        writer->add(*batch);
        ++stripe_id;
    }
    writer->close();
    std::ofstream file(path, std::ios::binary);
    file.write(output.getData(), static_cast<std::streamsize>(output.getLength()));
}

size_t omit_orc_floating_sum(const std::string& path) {
    std::ifstream input(path, std::ios::binary | std::ios::ate);
    const auto size = static_cast<size_t>(input.tellg());
    input.seekg(0);
    std::vector<char> data(size);
    input.read(data.data(), static_cast<std::streamsize>(size));
    auto reader = ::orc::createReader(std::make_unique<MemoryInputStream>(data.data(), size),
                                      ::orc::ReaderOptions());
    const size_t metadata_size = reader->getStripeStatisticsLength();
    const size_t begin = size - metadata_size - reader->getFileFooterLength() -
                         reader->getFilePostscriptLength() - 1;
    auto varint = [&](size_t& offset) {
        uint64_t value = 0;
        for (int shift = 0; shift < 64; shift += 7) {
            const auto byte = static_cast<uint8_t>(data.at(offset++));
            value |= static_cast<uint64_t>(byte & 0x7f) << shift;
            if ((byte & 0x80) == 0) {
                return value;
            }
        }
        throw std::runtime_error("Invalid fixture protobuf varint");
    };
    size_t omitted = 0;
    auto visit = [&](auto&& self, size_t offset, size_t end, int depth) -> void {
        while (offset < end) {
            const auto tag_offset = offset;
            const auto tag = varint(offset);
            const auto field = tag >> 3;
            switch (tag & 7) {
            case 0:
                varint(offset);
                break;
            case 1:
                if (depth == 3 && field == 3) {
                    // Rename the optional sum to an unknown fixed64 field without changing any lengths.
                    // This valid compatibility fixture keeps min/max and every data stream intact.
                    data[tag_offset] = 0x79;
                    ++omitted;
                }
                offset += 8;
                break;
            case 2: {
                const auto length = varint(offset);
                // Metadata.stripeStats -> StripeStatistics.colStats -> ColumnStatistics.doubleStatistics.
                if ((depth < 2 && field == 1) || (depth == 2 && field == 3)) {
                    self(self, offset, offset + length, depth + 1);
                }
                offset += length;
                break;
            }
            case 5:
                offset += 4;
                break;
            default:
                throw std::runtime_error("Unexpected fixture protobuf wire type");
            }
        }
    };
    visit(visit, begin, begin + metadata_size, 0);
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(data.data(), static_cast<std::streamsize>(size));
    return omitted;
}

uint64_t get_orc_stripe_count(const std::string& file_path) {
    std::ifstream in(file_path, std::ios::binary | std::ios::ate);
    const auto file_size = in.tellg();
    in.seekg(0);
    std::vector<char> data(static_cast<size_t>(file_size));
    in.read(data.data(), file_size);

    ::orc::ReaderOptions options;
    options.setMemoryPool(*::orc::getDefaultPool());
    auto input_stream = std::make_unique<MemoryInputStream>(data.data(), data.size());
    auto reader = ::orc::createReader(std::move(input_stream), options);
    return reader->getNumberOfStripes();
}

struct OrcStripeLayout {
    uint64_t offset = 0;
    uint64_t length = 0;
    uint64_t rows = 0;
};

std::vector<OrcStripeLayout> get_orc_stripe_layout(const std::string& file_path) {
    std::ifstream in(file_path, std::ios::binary | std::ios::ate);
    const auto file_size = in.tellg();
    in.seekg(0);
    std::vector<char> data(static_cast<size_t>(file_size));
    in.read(data.data(), file_size);

    ::orc::ReaderOptions options;
    options.setMemoryPool(*::orc::getDefaultPool());
    auto input_stream = std::make_unique<MemoryInputStream>(data.data(), data.size());
    auto reader = ::orc::createReader(std::move(input_stream), options);

    std::vector<OrcStripeLayout> layout;
    const auto stripe_count = reader->getNumberOfStripes();
    layout.reserve(stripe_count);
    for (uint64_t i = 0; i < stripe_count; ++i) {
        const auto stripe = reader->getStripe(i);
        layout.push_back({.offset = stripe->getOffset(),
                          .length = stripe->getLength(),
                          .rows = stripe->getNumberOfRows()});
    }
    return layout;
}

bool corrupt_orc_stripe_statistics(const std::string& file_path) {
    std::ifstream in(file_path, std::ios::binary | std::ios::ate);
    const auto file_size = in.tellg();
    if (file_size <= 0) {
        return false;
    }
    in.seekg(0);
    std::vector<char> data(static_cast<size_t>(file_size));
    in.read(data.data(), static_cast<std::streamsize>(data.size()));
    if (!in.good()) {
        return false;
    }

    ::orc::ReaderOptions options;
    options.setMemoryPool(*::orc::getDefaultPool());
    auto input_stream = std::make_unique<MemoryInputStream>(data.data(), data.size());
    auto reader = ::orc::createReader(std::move(input_stream), options);
    const auto metadata_length = reader->getStripeStatisticsLength();
    const auto footer_length = reader->getFileFooterLength();
    const auto postscript_length = reader->getFilePostscriptLength();
    const auto orc_file_length = reader->getFileLength();
    const auto trailing_length = metadata_length + footer_length + postscript_length + 1;
    if (metadata_length == 0 || orc_file_length != data.size() ||
        trailing_length > orc_file_length) {
        return false;
    }

    const auto metadata_offset = orc_file_length - trailing_length;
    std::fill_n(data.data() + metadata_offset, metadata_length, static_cast<char>(0xff));
    std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
    return out.good();
}

Block build_file_block(const std::vector<format::ColumnDefinition>& schema) {
    Block block;
    for (const auto& field : schema) {
        block.insert({field.type->create_column(), field.type, field.name});
    }
    return block;
}

const ColumnInt64& int64_data_column(const IColumn& column) {
    if (column.is_nullable()) {
        return assert_cast<const ColumnInt64&>(
                assert_cast<const ColumnNullable&>(column).get_nested_column());
    }
    return assert_cast<const ColumnInt64&>(column);
}

format::LocalColumnIndex field_projection(int32_t field_id, bool project_all_children = true) {
    return project_all_children ? format::LocalColumnIndex::local(field_id)
                                : format::LocalColumnIndex::partial_local(field_id);
}

format::LocalColumnIndex make_projection(const format::ColumnDefinition& field,
                                         bool project_all_children = true) {
    return field_projection(field.file_local_id(), project_all_children);
}

format::LocalColumnIndex struct_child_projection(int32_t root_field_id, int32_t child_field_id) {
    auto projection = format::LocalColumnIndex::partial_local(root_field_id);
    projection.children.push_back(format::LocalColumnIndex::local(child_field_id));
    return projection;
}

class NewOrcReaderTest : public testing::Test {
protected:
    doris::test::ScopedTempDirectory scoped_temp_dir_ {"new_orc_reader"};

    static void SetUpTestSuite() { TimezoneUtils::load_timezones_to_cache(); }

    enum class DirectInPredicateShape {
        ROOT,
        AND,
        OR,
        OR_WITH_NULL_SAFE_EQUAL,
    };

    struct DirectInScanResult {
        std::vector<int32_t> ids;
        size_t begin_calls = 0;
        size_t prepare_literals_calls = 0;
        int64_t filtered_row_groups = 0;
        int64_t filtered_row_groups_by_min_max = 0;
    };

    void SetUp() override {
        _test_dir = scoped_temp_dir_.path() / "reader";
        std::filesystem::remove_all(_test_dir);
        std::filesystem::create_directories(_test_dir);
        _file_path = (_test_dir / "reader.orc").string();
        write_orc_file(_file_path);
    }

    void TearDown() override { std::filesystem::remove_all(_test_dir); }

    std::unique_ptr<format::orc::OrcReader> create_reader(
            RuntimeProfile* profile = nullptr,
            std::optional<format::GlobalRowIdContext> global_rowid_context = std::nullopt) const {
        auto system_properties = std::make_shared<io::FileSystemProperties>();
        system_properties->system_type = TFileType::FILE_LOCAL;
        auto file_description = std::make_unique<io::FileDescription>();
        file_description->path = _file_path;
        file_description->file_size = static_cast<int64_t>(std::filesystem::file_size(_file_path));
        return std::make_unique<format::orc::OrcReader>(
                system_properties, file_description, nullptr, profile, global_rowid_context, false);
    }

    std::unique_ptr<format::orc::OrcReader> create_reader_for_path(
            const std::string& file_path, RuntimeProfile* profile = nullptr,
            std::shared_ptr<io::IOContext> io_ctx = nullptr,
            std::optional<format::GlobalRowIdContext> global_rowid_context = std::nullopt,
            bool enable_mapping_timestamp_tz = false) const {
        auto system_properties = std::make_shared<io::FileSystemProperties>();
        system_properties->system_type = TFileType::FILE_LOCAL;
        auto file_description = std::make_unique<io::FileDescription>();
        file_description->path = file_path;
        file_description->file_size = static_cast<int64_t>(std::filesystem::file_size(file_path));
        return std::make_unique<format::orc::OrcReader>(system_properties, file_description, io_ctx,
                                                        profile, global_rowid_context,
                                                        enable_mapping_timestamp_tz);
    }

    // Builds a reader whose FileDescription carries the split byte window
    // [range_start_offset, range_start_offset + range_size). A negative range_size means the
    // whole file (unset sentinel), matching how FE leaves the range unspecified.
    std::unique_ptr<format::orc::OrcReader> create_reader_with_range(
            const std::string& file_path, int64_t range_start_offset, int64_t range_size,
            RuntimeProfile* profile = nullptr, int64_t mtime = 0,
            std::shared_ptr<const FileContext> file_context = nullptr, int64_t format_split_id = -1,
            int64_t format_split_id_end = -1) const {
        auto system_properties = std::make_shared<io::FileSystemProperties>();
        system_properties->system_type = TFileType::FILE_LOCAL;
        auto file_description = std::make_unique<io::FileDescription>();
        file_description->path = file_path;
        file_description->file_size = static_cast<int64_t>(std::filesystem::file_size(file_path));
        file_description->range_start_offset = range_start_offset;
        file_description->range_size = range_size;
        file_description->mtime = mtime;
        return std::make_unique<format::orc::OrcReader>(
                system_properties, file_description, nullptr, profile, std::nullopt, false,
                std::move(file_context), format_split_id, format_split_id_end);
    }

    Status scan_direct_in_filter(const std::string& file_path, int32_t in_list_size,
                                 bool enable_sarg, int max_pushdown_conditions_per_column,
                                 DirectInPredicateShape shape, DirectInScanResult* result) const {
        DORIS_CHECK(result != nullptr);
        *result = {};

        auto reader = create_reader_for_path(file_path);
        TQueryOptions query_options;
        query_options.__set_enable_orc_filter_by_min_max(enable_sarg);
        query_options.__set_max_pushdown_conditions_per_column(max_pushdown_conditions_per_column);
        RuntimeState state {query_options, TQueryGlobals()};
        RETURN_IF_ERROR(reader->init(&state));

        std::vector<format::ColumnDefinition> schema;
        RETURN_IF_ERROR(reader->get_schema(&schema));
        DORIS_CHECK(schema.size() == 2);

        constexpr int32_t in_list_start = 1000;
        auto filter = std::make_shared<CountingIntHybridSet>(false);
        for (int32_t value = in_list_start; value < in_list_start + in_list_size; ++value) {
            filter->insert(&value);
        }

        auto node = make_filter_in_node(TExprNodeType::IN_PRED);
        auto direct_in = VDirectInPredicate::create_shared(node, filter, true);
        direct_in->add_child(TableSlotRef::create_shared(0, 0, -1, schema[0].type, "id"));
        VExprSPtr predicate = RuntimeFilterExpr::create_shared(node, direct_in, 0.0, false, 7);
        if (shape == DirectInPredicateShape::AND) {
            predicate = std::make_shared<CompoundPredicateExpr>(
                    TExprOpcode::COMPOUND_AND,
                    VExprSPtrs {std::move(predicate),
                                std::make_shared<NullableInt32GreaterThanExpr>(0, 500)});
        } else if (shape == DirectInPredicateShape::OR) {
            predicate = std::make_shared<CompoundPredicateExpr>(
                    TExprOpcode::COMPOUND_OR,
                    VExprSPtrs {std::move(predicate),
                                std::make_shared<NullableInt32LessThanExpr>(0, 0)});
        } else if (shape == DirectInPredicateShape::OR_WITH_NULL_SAFE_EQUAL) {
            predicate = std::make_shared<CompoundPredicateExpr>(
                    TExprOpcode::COMPOUND_OR,
                    VExprSPtrs {std::move(predicate),
                                std::make_shared<NullableInt32NullSafeEqualsLiteralExpr>(0, -1,
                                                                                         false)});
        } else {
            DORIS_CHECK(shape == DirectInPredicateShape::ROOT);
        }
        auto context = VExprContext::create_shared(std::move(predicate));
        RETURN_IF_ERROR(context->prepare(&state, RowDescriptor()));
        RETURN_IF_ERROR(context->open(&state));

        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        request->conjuncts.push_back(std::move(context));

        ScopedDebugPoint debug_point("OrcSearchArgument.make_in_literals_for_sarg",
                                     [&]() { ++result->prepare_literals_calls; });
        filter->reset_begin_calls();
        RETURN_IF_ERROR(reader->open(request));

        bool eof = false;
        while (!eof) {
            Block block = build_file_block({schema[0]});
            size_t rows = 0;
            RETURN_IF_ERROR(reader->get_block(&block, &rows, &eof));
            if (rows == 0) {
                continue;
            }
            const auto& ids_nullable =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
            const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
            for (size_t row = 0; row < rows; ++row) {
                result->ids.push_back(ids.get_element(row));
            }
        }

        result->begin_calls = filter->begin_calls();
        result->filtered_row_groups = reader->reader_statistics().filtered_row_groups;
        result->filtered_row_groups_by_min_max =
                reader->reader_statistics().filtered_row_groups_by_min_max;
        return Status::OK();
    }

    std::filesystem::path _test_dir;
    std::string _file_path;
};

TEST_F(NewOrcReaderTest, UuidBinaryRequiresLogicalTypeAttribute) {
    auto reader = create_reader();
    auto binary = ::orc::createPrimitiveType(::orc::BINARY);
    EXPECT_EQ(remove_nullable(reader->_convert_to_doris_type(*binary))->get_primitive_type(),
              TYPE_VARBINARY);
    binary->setAttribute("doris.logical_type", "uuid");
    EXPECT_EQ(remove_nullable(reader->_convert_to_doris_type(*binary))->get_primitive_type(),
              TYPE_UUID);
    auto list = ::orc::createListType(std::move(binary));
    const auto array = remove_nullable(reader->_convert_to_doris_type(*list));
    const auto& array_type = assert_cast<const DataTypeArray&>(*array);
    EXPECT_EQ(remove_nullable(array_type.get_nested_type())->get_primitive_type(), TYPE_UUID);
}

TEST_F(NewOrcReaderTest, TableUuidOverrideIsBinaryOnlyAndReaderLocal) {
    auto reader = create_reader();
    auto fresh_reader = create_reader();
    auto type = ::orc::Type::buildTypeFromString("struct<raw:binary,text:string,plain:binary>");
    const format::FileColumnReadBinding binding {
            .path = {format::LocalColumnId(0)},
            .representation = format::FileValueRepresentation::UUID};
    ASSERT_TRUE(reader->_apply_output_bindings(*type, {binding}).ok());
    const auto result = reader->_convert_to_doris_type(*type);
    const auto& converted = assert_cast<const DataTypeStruct&>(*remove_nullable(result));
    EXPECT_EQ(remove_nullable(converted.get_element(0))->get_primitive_type(), TYPE_UUID);
    EXPECT_EQ(remove_nullable(converted.get_element(1))->get_primitive_type(), TYPE_STRING);
    EXPECT_EQ(remove_nullable(converted.get_element(2))->get_primitive_type(), TYPE_VARBINARY);
    EXPECT_EQ(reader->_uuid_column_ids.size(), 1);
    EXPECT_EQ(remove_nullable(fresh_reader->_convert_to_doris_type(*type->getSubtype(0)))
                      ->get_primitive_type(),
              TYPE_VARBINARY);
    EXPECT_FALSE(type->getSubtype(0)->hasAttributeKey("doris.logical_type"));
}

TEST_F(NewOrcReaderTest, UuidBindingRejectsInvalidPathsAndText) {
    auto reader = create_reader();
    auto type = ::orc::Type::buildTypeFromString("struct<raw:binary,text:string>");
    format::FileColumnReadBinding binding;
    binding.representation = format::FileValueRepresentation::UUID;
    EXPECT_FALSE(reader->_apply_output_bindings(*type, {binding}).ok());
    for (int id : {-1, 1, 2}) {
        binding.path = {format::LocalColumnId(id)};
        EXPECT_FALSE(reader->_apply_output_bindings(*type, {binding}).ok());
    }
}

TEST_F(NewOrcReaderTest, UuidOverrideRetainsUnchangedNestedSiblingTypes) {
    auto reader = create_reader();
    auto root = ::orc::Type::buildTypeFromString(
            "struct<root:struct<uuid:binary,ordinary:struct<a:array<struct<b:array<bigint>>>>>>");
    std::vector<format::ColumnDefinition> files(1);
    auto& column = files.front();
    ASSERT_TRUE(reader->_fill_schema_field(*root->getSubtype(0), 0, "root", &column).ok());
    const auto ordinary_type = column.children[1].type;
    const auto nested_type = column.children[1].children[0].type;
    auto target = column;
    target.children[0].type = make_nullable(std::make_shared<DataTypeUUID>());
    target.type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {target.children[0].type, ordinary_type}, Strings {"uuid", "ordinary"}));
    ASSERT_TRUE(format::TableColumnMapper::bind_output_types(
                        format::FileValueRepresentation::UUID, {target}, &files,
                        {.mode = format::TableColumnMappingMode::BY_NAME})
                        .ok());
    EXPECT_EQ(ordinary_type.get(), column.children[1].type.get());
    EXPECT_EQ(nested_type.get(), column.children[1].children[0].type.get());
    const auto& structure = assert_cast<const DataTypeStruct&>(*remove_nullable(column.type));
    EXPECT_EQ(TYPE_UUID, remove_nullable(structure.get_element(0))->get_primitive_type());
    EXPECT_EQ(ordinary_type.get(), structure.get_element(1).get());
    format::FileScanRequest request;
    format::TableColumnMapper::collect_output_bindings(files, &request);
    ASSERT_TRUE(reader->_apply_output_bindings(*root, request.output_bindings).ok());
    EXPECT_TRUE(
            reader->_uuid_column_ids.contains(root->getSubtype(0)->getSubtype(0)->getColumnId()));
}

TEST_F(NewOrcReaderTest, UuidAnnotationOverridesBinaryMapping) {
    auto reader = create_reader(nullptr, std::nullopt);
    auto binary = ::orc::createPrimitiveType(::orc::BINARY);
    EXPECT_EQ(remove_nullable(reader->_convert_to_doris_type(*binary))->get_primitive_type(),
              TYPE_VARBINARY);
    binary->setAttribute("doris.logical_type", "uuid");
    EXPECT_EQ(remove_nullable(reader->_convert_to_doris_type(*binary))->get_primitive_type(),
              TYPE_UUID);
    auto string = ::orc::createPrimitiveType(::orc::STRING);
    string->setAttribute("doris.logical_type", "uuid");
    EXPECT_EQ(remove_nullable(reader->_convert_to_doris_type(*string))->get_primitive_type(),
              TYPE_STRING);
}

TEST_F(NewOrcReaderTest, NestedUuidAnnotationsOverrideBinaryMapping) {
    auto reader = create_reader(nullptr, std::nullopt);
    const auto uuid_type = [] {
        auto binary = ::orc::createPrimitiveType(::orc::BINARY);
        binary->setAttribute("doris.logical_type", "uuid");
        return binary;
    };
    auto list = ::orc::createListType(uuid_type());
    const auto array = remove_nullable(reader->_convert_to_doris_type(*list));
    const auto& array_type = assert_cast<const DataTypeArray&>(*array);
    EXPECT_EQ(remove_nullable(array_type.get_nested_type())->get_primitive_type(), TYPE_UUID);

    auto map = ::orc::createMapType(uuid_type(), uuid_type());
    const auto mapped = remove_nullable(reader->_convert_to_doris_type(*map));
    const auto& map_type = assert_cast<const DataTypeMap&>(*mapped);
    EXPECT_EQ(remove_nullable(map_type.get_key_type())->get_primitive_type(), TYPE_UUID);
    EXPECT_EQ(remove_nullable(map_type.get_value_type())->get_primitive_type(), TYPE_UUID);

    auto structure = ::orc::createStructType();
    structure->addStructField("uuid", uuid_type());
    const auto converted = remove_nullable(reader->_convert_to_doris_type(*structure));
    const auto& struct_type = assert_cast<const DataTypeStruct&>(*converted);
    EXPECT_EQ(remove_nullable(struct_type.get_elements()[0])->get_primitive_type(), TYPE_UUID);
}

TEST_F(NewOrcReaderTest, AggregatePushdownReturnsCountFromFileMetadata) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    auto status = reader->open(request);
    ASSERT_TRUE(status.ok()) << status;

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::COUNT;
    format::FileAggregateResult aggregate_result;
    status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(aggregate_result.count, ROW_COUNT);
    EXPECT_TRUE(aggregate_result.columns.empty());
}

// Only ENOENT-style errors map to NotFound so FileScannerV2 does not silently skip unhealthy splits.
TEST_F(NewOrcReaderTest, InitKeepsInternalErrorForDirectory) {
    auto system_properties = std::make_shared<io::FileSystemProperties>();
    system_properties->system_type = TFileType::FILE_LOCAL;
    auto file_description = std::make_unique<io::FileDescription>();
    file_description->path = _test_dir; // open() on a directory succeeds, read fails with EISDIR
    file_description->file_size = 4096;
    format::orc::OrcReader reader(system_properties, file_description, nullptr, nullptr,
                                  std::nullopt);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto st = reader.init(&state);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
}

// ENOENT injected at the file layer surfaces as NotFound so FileScannerV2 can skip the split.
TEST_F(NewOrcReaderTest, InitRestoresNotFoundFromReadFailure) {
    const auto old_enable = config::enable_debug_points;
    test::set_config(config::enable_debug_points, true);
    const std::string point = "LocalFileReader::read_at_impl.io_error";
    DebugPoints::instance()->add_with_params(point, {{"errno", std::to_string(ENOENT)}});

    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto st = reader->init(&state);

    DebugPoints::instance()->remove(point);
    test::set_config(config::enable_debug_points, old_enable);

    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is<ErrorCode::NOT_FOUND>()) << st;
}

TEST_F(NewOrcReaderTest, MetadataAggregatesKeepTablePlanningReader) {
    const auto path = (_test_dir / "metadata_aggregate.orc").string();
    write_multi_stripe_orc_int_file(path);
    ASSERT_EQ(get_orc_stripe_count(path), 2);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    format::ColumnDefinition column;
    column.identifier = Field::create_field<TYPE_STRING>("id");
    column.name = "id";
    column.type = make_nullable(std::make_shared<DataTypeInt32>());
    for (auto agg : {TPushAggOp::COUNT, TPushAggOp::MINMAX}) {
        format::NativeTableReader reader;
        ASSERT_TRUE(
                reader.init({
                                    .projected_columns = {column},
                                    .conjuncts = {},
                                    .format = format::FileFormat::ORC,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = agg,
                                    .push_down_count_columns = std::vector<format::GlobalIndex> {},
                            })
                        .ok());
        format::SplitReadOptions options;
        options.current_split_format = format::FileFormat::ORC;
        options.current_range.__set_path(path);
        options.current_range.__set_file_size(std::filesystem::file_size(path));
        options.current_range.__set_start_offset(0);
        options.current_range.__set_size(std::filesystem::file_size(path));
        options.current_range.__set_modification_time(17);
        options.current_range.__set_target_split_size(1);
        ASSERT_TRUE(reader.prepare_split(options).ok());
        FileScanSplit source;
        source.range = options.current_range;
        source.is_source_split = true;
        const auto plan = TEST_TRY(reader.build_physical_splits(source));
        EXPECT_FALSE(plan.has_value());
        ASSERT_NE(reader._data_reader.reader, nullptr);
        ASSERT_TRUE(reader._metadata_aggregate_result.has_value());
        EXPECT_EQ(reader._metadata_aggregate_result->count, 400);
        if (agg == TPushAggOp::MINMAX) {
            const auto& result = reader._metadata_aggregate_result->columns;
            ASSERT_EQ(result.size(), 1);
            EXPECT_EQ(result[0].min_value.get<TYPE_INT>(), 1);
            EXPECT_EQ(result[0].max_value.get<TYPE_INT>(), 1199);
        }
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(NewOrcReaderTest, AggregatePushdownCountUsesOnlySplitStripes) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_count_split.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);
    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_EQ(layout.size(), 2);

    auto count_split_rows = [&](uint64_t start, uint64_t size) {
        auto reader = create_reader_with_range(multi_stripe_file_path, static_cast<int64_t>(start),
                                               static_cast<int64_t>(size));
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        EXPECT_TRUE(reader->init(&state).ok());

        auto request = std::make_shared<format::FileScanRequest>();
        EXPECT_TRUE(reader->open(request).ok());

        format::FileAggregateRequest aggregate_request;
        aggregate_request.agg_type = TPushAggOp::type::COUNT;
        format::FileAggregateResult aggregate_result;
        auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
        EXPECT_TRUE(status.ok()) << status;
        return aggregate_result.count;
    };

    const int64_t first_split_count =
            count_split_rows(layout[0].offset, layout[1].offset - layout[0].offset);
    const int64_t second_split_count = count_split_rows(layout[1].offset, layout[1].length);

    EXPECT_EQ(first_split_count, layout[0].rows);
    EXPECT_EQ(second_split_count, layout[1].rows);
    EXPECT_EQ(first_split_count + second_split_count, layout[0].rows + layout[1].rows);
}

TEST_F(NewOrcReaderTest, PhysicalSplitPlanningReturnsOwnedStripes) {
    const auto multi_stripe_file_path = (_test_dir / "physical_splits.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path, {1, 1000, 2000});
    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_EQ(layout.size(), 3);

    constexpr int64_t TEST_MTIME = 828282;
    auto reader = create_reader_with_range(multi_stripe_file_path, 0, -1, nullptr, TEST_MTIME);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    ASSERT_TRUE(reader->open(std::make_shared<format::FileScanRequest>()).ok());

    const auto plan = TEST_TRY(reader->build_physical_splits());
    ASSERT_TRUE(plan.has_value());
    const auto& splits = *plan;
    ASSERT_EQ(splits.size(), layout.size());
    for (size_t stripe_id = 0; stripe_id < layout.size(); ++stripe_id) {
        EXPECT_EQ(splits[stripe_id].start_offset, cast_set<int64_t>(layout[stripe_id].offset));
        EXPECT_EQ(splits[stripe_id].size, cast_set<int64_t>(layout[stripe_id].length));
        EXPECT_EQ(splits[stripe_id].format_split_id, cast_set<int64_t>(stripe_id));
        EXPECT_NE(splits[stripe_id].file_context, nullptr);
        EXPECT_EQ(splits[stripe_id].file_context, splits[0].file_context);
    }

    auto partial_reader =
            create_reader_with_range(multi_stripe_file_path, cast_set<int64_t>(layout[1].offset),
                                     cast_set<int64_t>(layout[1].length), nullptr, TEST_MTIME);
    ASSERT_TRUE(partial_reader->init(&state).ok());
    ASSERT_TRUE(partial_reader->open(std::make_shared<format::FileScanRequest>()).ok());
    const auto partial_plan = TEST_TRY(partial_reader->build_physical_splits());
    ASSERT_TRUE(partial_plan.has_value());
    const auto& partial_splits = *partial_plan;
    ASSERT_EQ(partial_splits.size(), 1);
    EXPECT_EQ(partial_splits[0].format_split_id, 1);

    auto mutable_reader = create_reader_with_range(multi_stripe_file_path, 0, -1);
    ASSERT_TRUE(mutable_reader->init(&state).ok());
    ASSERT_TRUE(mutable_reader->open(std::make_shared<format::FileScanRequest>()).ok());
    const auto mutable_plan = TEST_TRY(mutable_reader->build_physical_splits());
    EXPECT_FALSE(mutable_plan.has_value());
}

TEST_F(NewOrcReaderTest, PhysicalStripeChildrenReuseOnlyParentTailAndReadExactRows) {
    const auto multi_stripe_file_path = (_test_dir / "shared_physical_splits.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path, {1, 1000, 2000});
    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_EQ(layout.size(), 3);

    constexpr int64_t TEST_MTIME = 838383;
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto build_splits = [&](std::vector<format::PhysicalFileSplit>* splits) -> Status {
        auto reader = create_reader_with_range(multi_stripe_file_path, 0, -1, nullptr, TEST_MTIME);
        RETURN_IF_ERROR(reader->init(&state));
        RETURN_IF_ERROR(reader->open(std::make_shared<format::FileScanRequest>()));
        auto plan = DORIS_TRY(reader->build_physical_splits());
        if (!plan) {
            return Status::InternalError("ORC reader did not refine the source split");
        }
        *splits = std::move(*plan);
        return Status::OK();
    };

    std::vector<format::PhysicalFileSplit> parent_splits;
    ASSERT_TRUE(build_splits(&parent_splits).ok());
    ASSERT_EQ(parent_splits.size(), layout.size());
    const auto parent_context = parent_splits[0].file_context;
    ASSERT_NE(parent_context, nullptr);
    for (const auto& split : parent_splits) {
        EXPECT_EQ(split.file_context, parent_context);
    }
    std::vector<format::PhysicalFileSplit> sibling_splits;
    ASSERT_TRUE(build_splits(&sibling_splits).ok());
    ASSERT_EQ(sibling_splits.size(), layout.size());
    ASSERT_NE(sibling_splits[0].file_context, parent_splits[0].file_context);
    for (const auto& split : sibling_splits) {
        EXPECT_EQ(split.file_context, sibling_splits[0].file_context);
    }

    auto child =
            create_reader_with_range(multi_stripe_file_path, parent_splits[0].start_offset,
                                     parent_splits[0].size, nullptr, TEST_MTIME, parent_context);
    ASSERT_TRUE(child->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(child->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns.push_back(field_projection(0));
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    ASSERT_TRUE(child->open(request).ok());

    size_t rows_read = 0;
    bool eof = false;
    while (!eof) {
        auto block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(child->get_block(&block, &rows, &eof).ok());
        rows_read += rows;
    }
    EXPECT_EQ(rows_read, layout[0].rows);
}

TEST_F(NewOrcReaderTest, PhysicalStripeChildrenBoundSargDirectoryVisits) {
    const auto path = (_test_dir / "bounded_stripe_directory.orc").string();
    constexpr size_t STRIPES = 8;
    constexpr int64_t ROWS_PER_STRIPE = 200;
    std::vector<int64_t> first_values;
    for (size_t i = 0; i < STRIPES; ++i) {
        first_values.push_back(1 + i * ROWS_PER_STRIPE);
    }
    write_multi_stripe_orc_int_file(path, first_values);
    const auto layout = get_orc_stripe_layout(path);
    ASSERT_EQ(layout.size(), STRIPES);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    format::ColumnDefinition column;
    column.identifier = Field::create_field<TYPE_STRING>("id");
    column.name = "id";
    column.type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto init_reader = [&](format::NativeTableReader* reader, RuntimeProfile* profile,
                                 int32_t cutoff = 1000000, bool with_sarg = true) {
        const auto int_type = std::make_shared<DataTypeInt32>();
        const auto bool_type = make_nullable(std::make_shared<DataTypeUInt8>());
        TFunctionName name;
        name.__set_function_name("lt");
        TFunction function;
        function.__set_name(name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_arg_types({column.type->to_thrift(), int_type->to_thrift()});
        function.__set_ret_type(bool_type->to_thrift());
        function.__set_has_var_args(false);
        TExprNode node;
        node.__set_node_type(TExprNodeType::BINARY_PRED);
        node.__set_opcode(TExprOpcode::LT);
        node.__set_type(bool_type->to_thrift());
        node.__set_fn(function);
        node.__set_num_children(2);
        node.__set_is_nullable(true);
        auto predicate = VectorizedFnCall::create_shared(node);
        predicate->add_child(VSlotRef::create_shared(0, 0, 0, column.type, "id"));
        predicate->add_child(
                VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(cutoff)));
        std::vector<VExprContextSPtr> conjuncts;
        if (with_sarg) {
            conjuncts.push_back(VExprContext::create_shared(std::move(predicate)));
        }
        return reader->init({
                .projected_columns = {column},
                .conjuncts = std::move(conjuncts),
                .format = format::FileFormat::ORC,
                .scan_params = nullptr,
                .io_ctx = nullptr,
                .runtime_state = &state,
                .scanner_profile = profile,
        });
    };
    // Exercise both one-stripe children and the inclusive id-end of coalesced children through
    // NativeTableReader's real factory, so dropping either id argument reintroduces full-file visits.
    // A child may receive a stronger predicate after planning (for example, a late RF).
    // Share file statistics, never the parent's predicate applier or selection result.
    // Planning without a SARG must leave the handle lazy for filters received by children.
    for (const bool parent_sarg : {false, true}) {
        for (const int32_t child_cutoff : {1000000, 700}) {
            for (const int64_t target : {int64_t {1}, cast_set<int64_t>(layout[0].length * 4)}) {
                SCOPED_TRACE(fmt::format("parent_sarg={}, child_cutoff={}, target={}", parent_sarg,
                                         child_cutoff, target));
                RuntimeProfile profile("shared_stripe_statistics");
                format::NativeTableReader source_reader;
                ASSERT_TRUE(init_reader(&source_reader, &profile, 1000000, parent_sarg).ok());
                format::SplitReadOptions options;
                options.current_split_format = format::FileFormat::ORC;
                options.current_range.__set_path(path);
                options.current_range.__set_file_size(std::filesystem::file_size(path));
                options.current_range.__set_start_offset(0);
                options.current_range.__set_size(std::filesystem::file_size(path));
                options.current_range.__set_modification_time(17);
                options.current_range.__set_target_split_size(target);
                ASSERT_TRUE(source_reader.prepare_split(options).ok());
                FileScanSplit source;
                source.range = options.current_range;
                source.is_source_split = true;
                const auto plan = TEST_TRY(source_reader.build_physical_splits(source));
                ASSERT_TRUE(plan.has_value());
                const auto& children = *plan;
                ASSERT_GT(children.size(), 1);
                if (target == 1) {
                    ASSERT_EQ(children.size(), STRIPES);
                } else {
                    ASSERT_LT(children.size(), STRIPES);
                }
                size_t directory_visits = 0;
                size_t total_rows = 0;
                for (const auto& child : children) {
                    format::NativeTableReader reader;
                    ASSERT_TRUE(init_reader(&reader, &profile, child_cutoff).ok());
                    options.current_range = child.materialize_range();
                    options.file_context = child.file_context;
                    options.format_split_id = child.format_split_id;
                    options.format_split_id_end = child.format_split_id_end;
                    ASSERT_TRUE(reader.prepare_split(options).ok());
                    bool eof = false;
                    ASSERT_TRUE(reader.create_next_reader(&eof).ok());
                    ASSERT_FALSE(eof);
                    const auto* orc_reader = dynamic_cast<const format::orc::OrcReader*>(
                            reader._data_reader.reader.get());
                    ASSERT_NE(orc_reader, nullptr);
                    directory_visits += orc_reader->_stripe_ownership_visits;
                    while (!eof) {
                        auto block = build_file_block({column});
                        ASSERT_TRUE(reader.get_block(&block, &eof).ok());
                        const auto& ids = assert_cast<const ColumnInt32&>(
                                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                                        .get_nested_column());
                        for (size_t row = 0; row < block.rows(); ++row) {
                            EXPECT_EQ(ids.get_element(row), ++total_rows);
                        }
                    }
                    ASSERT_TRUE(reader.close().ok());
                }
                EXPECT_EQ(total_rows,
                          std::min<size_t>(STRIPES * ROWS_PER_STRIPE, child_cutoff - 1));
                EXPECT_EQ(directory_visits, STRIPES);
                ASSERT_TRUE(source_reader.close().ok());
                ASSERT_NE(profile.get_counter("OrcStripeStatisticsParses"), nullptr);
                ASSERT_NE(profile.get_counter("OrcStripeStatisticsEvaluations"), nullptr);
                EXPECT_EQ(profile.get_counter("OrcStripeStatisticsParses")->value(), 1);
                EXPECT_EQ(profile.get_counter("OrcStripeStatisticsEvaluations")->value(),
                          STRIPES * (parent_sarg ? 2 : 1));
            }
        }
    }
}

TEST_F(NewOrcReaderTest, PhysicalChildrenBoundSdkSetupWithoutPredicates) {
    const auto path = (_test_dir / "shared_sdk_setup.orc").string();
    constexpr size_t STRIPES = 8;
    constexpr int64_t ROWS_PER_STRIPE = 200;
    std::vector<int64_t> first_values;
    for (size_t stripe = 0; stripe < STRIPES; ++stripe) {
        first_values.push_back(1 + stripe * ROWS_PER_STRIPE);
    }
    write_multi_stripe_orc_int_file(path, first_values);
    const auto layout = get_orc_stripe_layout(path);
    ASSERT_EQ(layout.size(), STRIPES);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    format::ColumnDefinition column;
    column.identifier = Field::create_field<TYPE_STRING>("id");
    column.name = "id";
    column.type = make_nullable(std::make_shared<DataTypeInt32>());

    // No SARG: statistics counters cannot detect repeated footer parsing or prefix construction.
    // Target 0 preserves the legacy FE range and emits one child per stripe; positive targets
    // also cover explicitly small and coalesced child intervals.
    for (const int64_t target :
         {int64_t {0}, int64_t {1}, cast_set<int64_t>(layout[0].length * 4)}) {
        SCOPED_TRACE(target);
        RuntimeProfile profile("shared_sdk_setup");
        const auto init_reader = [&](format::NativeTableReader* reader) {
            return reader->init({.projected_columns = {column},
                                 .conjuncts = {},
                                 .format = format::FileFormat::ORC,
                                 .scan_params = nullptr,
                                 .io_ctx = nullptr,
                                 .runtime_state = &state,
                                 .scanner_profile = &profile});
        };
        format::NativeTableReader source_reader;
        ASSERT_TRUE(init_reader(&source_reader).ok());
        format::SplitReadOptions options;
        options.current_split_format = format::FileFormat::ORC;
        options.current_range.__set_path(path);
        options.current_range.__set_file_size(std::filesystem::file_size(path));
        options.current_range.__set_start_offset(0);
        options.current_range.__set_size(std::filesystem::file_size(path));
        options.current_range.__set_modification_time(19);
        options.current_range.__set_target_split_size(target);
        ASSERT_TRUE(source_reader.prepare_split(options).ok());
        FileScanSplit source;
        source.range = options.current_range;
        source.is_source_split = true;
        const auto plan = TEST_TRY(source_reader.build_physical_splits(source));
        ASSERT_TRUE(plan.has_value());
        const auto& children = *plan;
        ASSERT_GT(children.size(), 1);
        // Children must retain parsed metadata even after their planning reader is closed.
        ASSERT_TRUE(source_reader.close().ok());
        size_t total_rows = 0;
        for (const auto& child : children) {
            format::NativeTableReader reader;
            ASSERT_TRUE(init_reader(&reader).ok());
            options.current_range = child.materialize_range();
            options.file_context = child.file_context;
            options.format_split_id = child.format_split_id;
            options.format_split_id_end = child.format_split_id_end;
            ASSERT_TRUE(reader.prepare_split(options).ok());
            bool eof = false;
            ASSERT_TRUE(reader.create_next_reader(&eof).ok());
            ASSERT_FALSE(eof);
            while (!eof) {
                auto block = build_file_block({column});
                ASSERT_TRUE(reader.get_block(&block, &eof).ok());
                const auto& ids = assert_cast<const ColumnInt32&>(
                        assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                                .get_nested_column());
                for (size_t row = 0; row < block.rows(); ++row) {
                    EXPECT_EQ(ids.get_element(row), ++total_rows);
                }
            }
            ASSERT_TRUE(reader.close().ok());
        }
        EXPECT_EQ(total_rows, STRIPES * ROWS_PER_STRIPE);
        EXPECT_EQ(profile.get_counter("OrcFileTailParses")->value(), 1);
        EXPECT_EQ(profile.get_counter("OrcStripeDirectoryEntries")->value(), STRIPES);
        EXPECT_EQ(profile.get_counter("OrcRowReaderStripeVisits")->value(), 2 * STRIPES);
        EXPECT_EQ(profile.get_counter("OrcStripeStatisticsParses")->value(), 0);
    }
}

TEST_F(NewOrcReaderTest, OpenAcceptsDorisOffsetTimezone) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+08:00");
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    auto status = reader->open(request);
    ASSERT_TRUE(status.ok()) << status;
}

TEST_F(NewOrcReaderTest, OpenAcceptsDorisCstTimezone) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("CST");
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    auto status = reader->open(request);
    ASSERT_TRUE(status.ok()) << status;
}

TEST_F(NewOrcReaderTest, OpenDelegatesNonHourOffsetTimezoneToOrc) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+05:30");
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    auto status = reader->open(request);
    EXPECT_FALSE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status.to_string();
    EXPECT_EQ(status.to_string().find("non-hour offset"), std::string::npos) << status.to_string();
}

TEST_F(NewOrcReaderTest, InitReturnsEndOfFileWhenIoContextShouldStop) {
    auto io_ctx = std::make_shared<io::IOContext>();
    io_ctx->should_stop = true;
    auto reader = create_reader_for_path(_file_path, nullptr, io_ctx);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};

    auto status = reader->init(&state);
    EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>()) << status;
}

TEST_F(NewOrcReaderTest, AggregatePushdownFloatingStatisticsRequireFiniteSums) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double infinity = std::numeric_limits<double>::infinity();
    struct Case {
        std::string name;
        std::vector<std::optional<double>> values;
        bool metadata;
        bool has_values;
        double minimum = 0;
        double maximum = 0;
    };
    const std::vector<Case> cases {{"finite", {1, -2, 3}, true, true, -2, 3},
                                   {"finite_nullable", {std::nullopt, 1, 2}, true, true, 1, 2},
                                   {"all_null", {std::nullopt, std::nullopt}, false, false},
                                   {"nan_middle", {1, nan, 2}, false, true},
                                   {"nan_last", {1, 2, nan}, false, true},
                                   {"nan_first", {nan, 1, 2}, false, true},
                                   {"all_nan", {nan, nan}, false, true},
                                   {"nan_nullable", {std::nullopt, 1, nan, 2}, false, true},
                                   {"positive_infinity", {1, infinity}, false, true},
                                   {"negative_infinity", {-infinity, 2}, false, true},
                                   {"opposite_infinities", {-infinity, infinity}, false, true}};
    for (bool single_precision : {false, true}) {
        auto inputs = cases;
        if (!single_precision) {
            inputs.push_back(
                    {"sum_overflow",
                     {std::numeric_limits<double>::max(), std::numeric_limits<double>::max()},
                     false,
                     true});
        } else {
            const double maximum = std::numeric_limits<float>::max();
            inputs.push_back(
                    {"finite_float_max", {maximum, maximum}, true, true, maximum, maximum});
        }
        for (const auto& input : inputs) {
            SCOPED_TRACE(input.name + (single_precision ? " float" : " double"));
            const auto path =
                    (_test_dir / (input.name + (single_precision ? "_f.orc" : "_d.orc"))).string();
            write_orc_floating_statistics_file(path, single_precision, {input.values});
            auto reader = create_reader_for_path(path);
            RuntimeState state {TQueryOptions(), TQueryGlobals()};
            ASSERT_TRUE(reader->init(&state).ok());
            auto request = std::make_shared<format::FileScanRequest>();
            request->non_predicate_columns = {field_projection(0)};
            ASSERT_TRUE(reader->open(request).ok());
            format::FileAggregateRequest aggregate_request;
            aggregate_request.agg_type = TPushAggOp::MINMAX;
            aggregate_request.columns.push_back({.projection = field_projection(0)});
            format::FileAggregateResult result;
            auto status = reader->get_aggregate_result(aggregate_request, &result);
            if (!input.metadata) {
                EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
                continue;
            }
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(result.count, input.values.size());
            ASSERT_EQ(result.columns.size(), 1);
            EXPECT_EQ(result.columns[0].has_min, input.has_values);
            EXPECT_EQ(result.columns[0].has_max, input.has_values);
            if (input.has_values) {
                const double minimum =
                        single_precision
                                ? static_cast<double>(result.columns[0].min_value.get<TYPE_FLOAT>())
                                : result.columns[0].min_value.get<TYPE_DOUBLE>();
                const double maximum =
                        single_precision
                                ? static_cast<double>(result.columns[0].max_value.get<TYPE_FLOAT>())
                                : result.columns[0].max_value.get<TYPE_DOUBLE>();
                EXPECT_DOUBLE_EQ(minimum, input.minimum);
                EXPECT_DOUBLE_EQ(maximum, input.maximum);
            }
        }
    }
}

TEST_F(NewOrcReaderTest, MetadataFloatingFallbackPreservesRowsAndNaN) {
    for (bool single_precision : {false, true}) {
        for (bool include_nan : {false, true}) {
            SCOPED_TRACE(single_precision);
            SCOPED_TRACE(include_nan);
            // Give each fixture its own identity: metadata cache keys can fall back to path and size.
            const auto path = (_test_dir / (std::string("floating_metadata_") +
                                            (single_precision ? "float_" : "double_") +
                                            (include_nan ? "nan.orc" : "finite.orc")))
                                      .string();
            write_orc_floating_statistics_file(
                    path, single_precision,
                    {{{1}, {include_nan ? std::numeric_limits<double>::quiet_NaN() : 3}, {2}}});
            RuntimeState state {TQueryOptions(), TQueryGlobals()};
            format::ColumnDefinition column;
            column.identifier = Field::create_field<TYPE_STRING>("value");
            column.name = "value";
            column.type = single_precision ? make_nullable(std::make_shared<DataTypeFloat32>())
                                           : make_nullable(std::make_shared<DataTypeFloat64>());
            format::NativeTableReader reader;
            ASSERT_TRUE(reader.init({.projected_columns = {column},
                                     .conjuncts = {},
                                     .format = format::FileFormat::ORC,
                                     .scan_params = nullptr,
                                     .io_ctx = nullptr,
                                     .runtime_state = &state,
                                     .scanner_profile = nullptr,
                                     .push_down_agg_type = TPushAggOp::MINMAX})
                                .ok());
            format::SplitReadOptions options;
            options.current_split_format = format::FileFormat::ORC;
            options.current_range.__set_path(path);
            options.current_range.__set_file_size(std::filesystem::file_size(path));
            options.current_range.__set_start_offset(0);
            options.current_range.__set_size(std::filesystem::file_size(path));
            ASSERT_TRUE(reader.prepare_split(options).ok());
            FileScanSplit source;
            source.range = options.current_range;
            source.is_source_split = true;
            const auto plan = TEST_TRY(reader.build_physical_splits(source));
            EXPECT_FALSE(plan.has_value());
            EXPECT_EQ(reader._metadata_aggregate_result.has_value(), !include_nan);
            Block block = build_file_block({column});
            bool eos = false;
            size_t rows = 0;
            size_t nan_rows = 0;
            while (!eos) {
                block.clear_column_data();
                ASSERT_TRUE(reader.get_block(&block, &eos).ok());
                const auto& nullable =
                        assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
                for (size_t row = 0; row < block.rows(); ++row) {
                    ASSERT_FALSE(nullable.is_null_at(row));
                    const double value =
                            single_precision
                                    ? static_cast<double>(assert_cast<const ColumnFloat32&>(
                                                                  nullable.get_nested_column())
                                                                  .get_data()[row])
                                    : assert_cast<const ColumnFloat64&>(
                                              nullable.get_nested_column())
                                              .get_data()[row];
                    nan_rows += std::isnan(value);
                }
                rows += block.rows();
            }
            EXPECT_EQ(rows, include_nan ? 3 : 2);
            EXPECT_EQ(nan_rows, include_nan ? 1 : 0);
            ASSERT_TRUE(reader.close().ok());
        }
    }
}

TEST_F(NewOrcReaderTest, AggregatePushdownFloatingMissingSumFallsBackOnValidFile) {
    for (bool single_precision : {false, true}) {
        const auto path =
                (_test_dir / (single_precision ? "floating_no_sum_f.orc" : "floating_no_sum_d.orc"))
                        .string();
        write_orc_floating_statistics_file(path, single_precision, {{{1}, {2}, {3}}});
        ASSERT_EQ(omit_orc_floating_sum(path), 1);
        auto physical_reader =
                ::orc::createReader(::orc::readLocalFile(path), ::orc::ReaderOptions());
        auto statistics = physical_reader->getStripeStatistics(0);
        const auto* numbers = dynamic_cast<const ::orc::DoubleColumnStatistics*>(
                statistics->getColumnStatistics(1));
        ASSERT_NE(numbers, nullptr);
        ASSERT_TRUE(numbers->hasMinimum());
        ASSERT_TRUE(numbers->hasMaximum());
        EXPECT_DOUBLE_EQ(numbers->getMinimum(), 1);
        EXPECT_DOUBLE_EQ(numbers->getMaximum(), 3);
        EXPECT_FALSE(numbers->hasSum());

        auto reader = create_reader_for_path(path);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->non_predicate_columns = {field_projection(0)};
        ASSERT_TRUE(reader->open(request).ok());
        format::FileAggregateRequest aggregate_request;
        aggregate_request.agg_type = TPushAggOp::MINMAX;
        aggregate_request.columns.push_back({.projection = field_projection(0)});
        format::FileAggregateResult result;
        EXPECT_TRUE(reader->get_aggregate_result(aggregate_request, &result)
                            .is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        bool eof = false;
        while (!eof) {
            block.clear_column_data();
            size_t read_rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &read_rows, &eof).ok());
            EXPECT_EQ(block.rows(), read_rows);
            rows += read_rows;
        }
        EXPECT_EQ(rows, 3);
    }
}

TEST_F(NewOrcReaderTest, AggregatePushdownFloatingUsesOnlySelectedSafeStripes) {
    for (bool single_precision : {false, true}) {
        for (bool unsafe_first : {false, true}) {
            SCOPED_TRACE(single_precision);
            SCOPED_TRACE(unsafe_first);
            std::vector<std::optional<double>> unsafe(200, 1);
            unsafe[1] = std::numeric_limits<double>::quiet_NaN();
            std::vector<std::optional<double>> safe(200, 1000);
            const auto path = (_test_dir / (std::string("floating_stripes_") +
                                            (single_precision ? "float_" : "double_") +
                                            (unsafe_first ? "first.orc" : "last.orc")))
                                      .string();
            write_orc_floating_statistics_file(
                    path, single_precision,
                    unsafe_first ? std::vector {unsafe, safe} : std::vector {safe, unsafe});
            const auto layout = get_orc_stripe_layout(path);
            ASSERT_EQ(layout.size(), 2);
            RuntimeState state {TQueryOptions(), TQueryGlobals()};
            format::FileAggregateRequest aggregate_request;
            aggregate_request.agg_type = TPushAggOp::MINMAX;
            aggregate_request.columns.push_back({.projection = field_projection(0)});
            auto aggregate = [&](auto& reader, bool expect_metadata) {
                format::FileAggregateResult result;
                const auto status = reader->get_aggregate_result(aggregate_request, &result);
                if (!expect_metadata) {
                    EXPECT_TRUE(status.template is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
                    return;
                }
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_EQ(result.count, 200);
                ASSERT_EQ(result.columns.size(), 1);
                const auto& bounds = result.columns[0];
                const double minimum = single_precision
                                               ? bounds.min_value.template get<TYPE_FLOAT>()
                                               : bounds.min_value.template get<TYPE_DOUBLE>();
                const double maximum = single_precision
                                               ? bounds.max_value.template get<TYPE_FLOAT>()
                                               : bounds.max_value.template get<TYPE_DOUBLE>();
                EXPECT_DOUBLE_EQ(minimum, 1000);
                EXPECT_DOUBLE_EQ(maximum, 1000);
            };
            auto request = std::make_shared<format::FileScanRequest>();
            request->non_predicate_columns = {field_projection(0)};
            auto whole = create_reader_for_path(path);
            ASSERT_TRUE(whole->init(&state).ok());
            ASSERT_TRUE(whole->open(request).ok());
            aggregate(whole, false);
            for (size_t stripe = 0; stripe < layout.size(); ++stripe) {
                auto selected = create_reader_with_range(path, layout[stripe].offset,
                                                         layout[stripe].length);
                ASSERT_TRUE(selected->init(&state).ok());
                ASSERT_TRUE(selected->open(request).ok());
                aggregate(selected, stripe != (unsafe_first ? 0 : 1));
            }
            if (unsafe_first) {
                auto pruned = create_reader_for_path(path);
                ASSERT_TRUE(pruned->init(&state).ok());
                std::vector<format::ColumnDefinition> file_schema;
                ASSERT_TRUE(pruned->get_schema(&file_schema).ok());
                ASSERT_EQ(file_schema.size(), 3);
                auto filtered_request = std::make_shared<format::FileScanRequest>();
                format::FileScanRequestBuilder builder(filtered_request.get());
                ASSERT_TRUE(builder.add_non_predicate_column(field_projection(0)).ok());
                ASSERT_TRUE(builder.add_predicate_column(field_projection(1)).ok());
                filtered_request->conjuncts.push_back(VExprContext::create_shared(
                        std::make_shared<NullableInt32GreaterThanExpr>(1, 0, "stripe_id")));
                ASSERT_TRUE(pruned->open(filtered_request).ok());
                aggregate(pruned, true);
                EXPECT_EQ(pruned->reader_statistics().filtered_row_groups, 1);
            }
        }
    }
}

TEST_F(NewOrcReaderTest, AggregatePushdownReturnsMinMaxForPrimitiveColumn) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_minmax_int.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
    format::FileAggregateResult aggregate_result;
    auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(aggregate_result.columns.size(), 1);
    EXPECT_EQ(aggregate_result.count, 400);
    EXPECT_TRUE(aggregate_result.columns[0].has_min);
    EXPECT_TRUE(aggregate_result.columns[0].has_max);
    EXPECT_EQ(aggregate_result.columns[0].min_value.get<TYPE_INT>(), 1);
    EXPECT_EQ(aggregate_result.columns[0].max_value.get<TYPE_INT>(), 1199);
}

TEST_F(NewOrcReaderTest, AggregatePushdownReturnsMinMaxForStructLeaf) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_minmax_struct.orc").string();
    write_multi_stripe_orc_struct_file(multi_stripe_file_path);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {struct_child_projection(0, 0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back({.projection = struct_child_projection(0, 0)});
    format::FileAggregateResult aggregate_result;
    auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(aggregate_result.columns.size(), 1);
    EXPECT_EQ(aggregate_result.count, 400);
    EXPECT_TRUE(aggregate_result.columns[0].has_min);
    EXPECT_TRUE(aggregate_result.columns[0].has_max);
    EXPECT_EQ(aggregate_result.columns[0].min_value.get<TYPE_INT>(), 1);
    EXPECT_EQ(aggregate_result.columns[0].max_value.get<TYPE_INT>(), 1199);
}

TEST_F(NewOrcReaderTest, AggregatePushdownUsesPrunedStripes) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_pruned_stripes.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest count_request;
    count_request.agg_type = TPushAggOp::type::COUNT;
    format::FileAggregateResult count_result;
    auto status = reader->get_aggregate_result(count_request, &count_result);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(count_result.count, 200);

    format::FileAggregateRequest minmax_request;
    minmax_request.agg_type = TPushAggOp::type::MINMAX;
    minmax_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
    format::FileAggregateResult minmax_result;
    status = reader->get_aggregate_result(minmax_request, &minmax_result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(minmax_result.columns.size(), 1);
    EXPECT_EQ(minmax_result.count, 200);
    EXPECT_TRUE(minmax_result.columns[0].has_min);
    EXPECT_TRUE(minmax_result.columns[0].has_max);
    EXPECT_EQ(minmax_result.columns[0].min_value.get<TYPE_INT>(), 1000);
    EXPECT_EQ(minmax_result.columns[0].max_value.get<TYPE_INT>(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
}

TEST_F(NewOrcReaderTest, AggregatePushdownTimestampMinMaxMatchesScanInSessionTimezone) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_timestamp_timezone.orc").string();
    write_two_stripe_constant_timestamp_file(multi_stripe_file_path, 1609430400, 1609434000,
                                             "Asia/Shanghai", 123456789);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("Asia/Shanghai");

    auto scan_reader = create_reader_for_path(multi_stripe_file_path);
    ASSERT_TRUE(scan_reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(scan_reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    auto scan_request = std::make_shared<format::FileScanRequest>();
    scan_request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(scan_reader->open(scan_request).ok());

    std::optional<DateV2Value<DateTimeV2ValueType>> scan_min;
    std::optional<DateV2Value<DateTimeV2ValueType>> scan_max;
    size_t scan_rows = 0;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(scan_reader->get_block(&block, &rows, &eof).ok());
        scan_rows += rows;
        const auto& nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& values = assert_cast<const ColumnDateTimeV2&>(nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            ASSERT_FALSE(nullable.is_null_at(row));
            const auto value = values.get_element(row);
            scan_min = !scan_min.has_value() || value < *scan_min ? value : *scan_min;
            scan_max = !scan_max.has_value() || *scan_max < value ? value : *scan_max;
        }
    }
    ASSERT_EQ(scan_rows, 400);
    ASSERT_TRUE(scan_min.has_value());
    ASSERT_TRUE(scan_max.has_value());
    // The fixture retains an exact 123456789ns tail, which rounds to 123457 microseconds.
    EXPECT_EQ(*scan_min, make_datetime_v2(2021, 1, 1, 0, 0, 0, 123457));
    EXPECT_EQ(*scan_max, make_datetime_v2(2021, 1, 1, 1, 0, 0, 123457));

    auto reader = create_reader_for_path(multi_stripe_file_path);
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
    format::FileAggregateResult aggregate_result;
    auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(aggregate_result.columns.size(), 1);
    EXPECT_EQ(aggregate_result.count, 400);
    EXPECT_TRUE(aggregate_result.columns[0].has_min);
    EXPECT_TRUE(aggregate_result.columns[0].has_max);
    EXPECT_EQ(aggregate_result.columns[0].min_value.get<TYPE_DATETIMEV2>(), *scan_min);
    EXPECT_EQ(aggregate_result.columns[0].max_value.get<TYPE_DATETIMEV2>(), *scan_max);
}

TEST_F(NewOrcReaderTest, AggregatePushdownTimestampMinMaxFallsBackForPreOrc135Writer) {
    const auto file_path = find_repo_file(
            "contrib/apache-orc/java/core/src/test/resources/orc-file-no-timezone.orc");
    ASSERT_TRUE(std::filesystem::exists(file_path)) << file_path;

    std::ifstream in(file_path, std::ios::binary | std::ios::ate);
    ASSERT_TRUE(in.good());
    const auto file_size = in.tellg();
    ASSERT_GT(file_size, 0);
    in.seekg(0);
    std::vector<char> data(static_cast<size_t>(file_size));
    in.read(data.data(), static_cast<std::streamsize>(data.size()));
    ASSERT_TRUE(in.good());

    ::orc::ReaderOptions options;
    options.setMemoryPool(*::orc::getDefaultPool());
    auto input_stream = std::make_unique<MemoryInputStream>(data.data(), data.size());
    auto metadata_reader = ::orc::createReader(std::move(input_stream), options);
    ASSERT_EQ(metadata_reader->getWriterVersion(), ::orc::WriterVersion_HIVE_8732);
    auto stripe_statistics = metadata_reader->getStripeStatistics(0);
    ASSERT_NE(stripe_statistics, nullptr);
    const auto* timestamp_statistics = dynamic_cast<const ::orc::TimestampColumnStatistics*>(
            stripe_statistics->getColumnStatistics(1));
    ASSERT_NE(timestamp_statistics, nullptr);
    ASSERT_TRUE(timestamp_statistics->hasMinimum());
    ASSERT_TRUE(timestamp_statistics->hasMaximum());

    auto reader = create_reader_for_path(file_path.string());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("UTC");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
    format::FileAggregateResult aggregate_result;
    const auto aggregate_status =
            reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(aggregate_status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << aggregate_status;

    const auto read_values = [&](format::orc::OrcReader* scan_reader,
                                 std::vector<std::string>* values) -> Status {
        DORIS_CHECK(scan_reader != nullptr);
        DORIS_CHECK(values != nullptr);
        bool eof = false;
        while (!eof) {
            Block block = build_file_block(schema);
            size_t rows = 0;
            RETURN_IF_ERROR(scan_reader->get_block(&block, &rows, &eof));
            for (size_t row = 0; row < rows; ++row) {
                values->push_back(schema[0].type->to_string(*block.get_by_position(0).column, row));
            }
        }
        return Status::OK();
    };

    std::vector<std::string> fallback_values;
    ASSERT_TRUE(read_values(reader.get(), &fallback_values).ok());

    auto baseline_reader = create_reader_for_path(file_path.string());
    ASSERT_TRUE(baseline_reader->init(&state).ok());
    auto baseline_request = std::make_shared<format::FileScanRequest>();
    baseline_request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(baseline_reader->open(baseline_request).ok());

    std::vector<std::string> baseline_values;
    ASSERT_TRUE(read_values(baseline_reader.get(), &baseline_values).ok());
    ASSERT_EQ(baseline_values.size(), 2);
    EXPECT_EQ(fallback_values, baseline_values);
}

TEST_F(NewOrcReaderTest, AggregatePushdownTimestampMinMaxMatchesNegativeRowDecoding) {
    const auto file_path = (_test_dir / "aggregate_negative_timestamp.orc").string();
    // Unlike ORC SARG reconstruction, the aggregate path canonicalizes negative millisecond
    // remainders before rounding. Its statistics result must match the decoded row value.
    write_timestamp_rounding_orc_file(file_path, 1, 3);

    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
    format::FileAggregateResult aggregate_result;
    auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(aggregate_result.columns.size(), 1);
    EXPECT_EQ(aggregate_result.count, 1);
    EXPECT_TRUE(aggregate_result.columns[0].has_min);
    EXPECT_TRUE(aggregate_result.columns[0].has_max);
    const auto expected = make_datetime_v2(1969, 12, 31, 23, 59, 58, 999999);
    EXPECT_EQ(aggregate_result.columns[0].min_value.get<TYPE_DATETIMEV2>(), expected);
    EXPECT_EQ(aggregate_result.columns[0].max_value.get<TYPE_DATETIMEV2>(), expected);
}

TEST_F(NewOrcReaderTest, AggregatePushdownTimestampMinMaxFallsBackWithoutExactNanosTails) {
    const auto assert_fallback = [&](std::string_view file_name, bool timestamp_instant) {
        const auto file_path = (_test_dir / file_name).string();
        if (timestamp_instant) {
            write_multi_stripe_orc_timestamp_instant_sarg_file(file_path);
        } else {
            write_two_stripe_constant_timestamp_file(file_path, 1, 2);
        }

        auto reader = create_reader_for_path(file_path, nullptr, nullptr, std::nullopt,
                                             timestamp_instant);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        state.set_timezone("+00:00");
        EXPECT_TRUE(reader->init(&state).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->non_predicate_columns = {field_projection(0)};
        EXPECT_TRUE(reader->open(request).ok());

        format::FileAggregateRequest aggregate_request;
        aggregate_request.agg_type = TPushAggOp::type::MINMAX;
        aggregate_request.columns.push_back(
                {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
        format::FileAggregateResult aggregate_result;
        const auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
        EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
        const auto metadata_status =
                reader->get_metadata_aggregate_result(aggregate_request, &aggregate_result);
        EXPECT_TRUE(metadata_status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << metadata_status;
    };

    assert_fallback("aggregate_timestamp_no_nanos_tail.orc", false);
    assert_fallback("aggregate_timestamp_instant_no_nanos_tail.orc", true);
}

TEST_F(NewOrcReaderTest, AggregatePushdownTimestampMinMaxRejectsNamedTimezone) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_timestamp_dst_fold.orc").string();
    // 2021-11-07 08:30Z and 09:00Z straddle the America/Los_Angeles fall-back transition.
    write_multi_stripe_orc_timestamp_instant_sarg_file(multi_stripe_file_path, 1636273800,
                                                       1636275600);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("America/Los_Angeles");
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
    format::FileAggregateResult aggregate_result;
    auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
}

TEST_F(NewOrcReaderTest, AggregatePushdownTimestampInstantMinMaxUsesTimestampTzWhenMapped) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_timestamp_instant_tz.orc").string();
    write_multi_stripe_orc_timestamp_instant_sarg_file(multi_stripe_file_path, 0, 1609459200,
                                                       123456789);

    auto reader =
            create_reader_for_path(multi_stripe_file_path, nullptr, nullptr, std::nullopt, true);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("Asia/Shanghai");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_TIMESTAMPTZ);

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
    format::FileAggregateResult aggregate_result;
    auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(aggregate_result.columns.size(), 1);
    EXPECT_EQ(aggregate_result.count, 400);
    EXPECT_TRUE(aggregate_result.columns[0].has_min);
    EXPECT_TRUE(aggregate_result.columns[0].has_max);
    ASSERT_EQ(aggregate_result.columns[0].min_value.get_type(), TYPE_TIMESTAMPTZ);
    ASSERT_EQ(aggregate_result.columns[0].max_value.get_type(), TYPE_TIMESTAMPTZ);
    // The fixture retains an exact 123456789ns tail, which rounds to 123457 microseconds.
    EXPECT_EQ(aggregate_result.columns[0].min_value.get<TYPE_TIMESTAMPTZ>().to_string(
                      state.timezone_obj(), 6),
              "1970-01-01 08:00:00.123457+08:00");
    EXPECT_EQ(aggregate_result.columns[0].max_value.get<TYPE_TIMESTAMPTZ>().to_string(
                      state.timezone_obj(), 6),
              "2021-01-01 08:03:19.123457+08:00");
}

TEST_F(NewOrcReaderTest, AggregatePushdownCharMinMaxTrimsTrailingSpaces) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_char_minmax.orc").string();
    write_multi_stripe_orc_char_file(multi_stripe_file_path);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult aggregate_result;
    auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(aggregate_result.columns.size(), 1);
    EXPECT_TRUE(aggregate_result.columns[0].has_min);
    EXPECT_TRUE(aggregate_result.columns[0].has_max);
    EXPECT_EQ(aggregate_result.columns[0].min_value.get<TYPE_STRING>(), "aaa_1000");
    EXPECT_EQ(aggregate_result.columns[0].max_value.get<TYPE_STRING>(), "zzz_1199");
}

TEST_F(NewOrcReaderTest, AggregatePushdownCountColumnUsesNonNullValueCount) {
    const auto multi_stripe_file_path = (_test_dir / "aggregate_count_nullable_int.orc").string();
    write_two_stripe_orc_nullable_int_file(multi_stripe_file_path);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    ASSERT_TRUE(reader->open(std::make_shared<format::FileScanRequest>()).ok());

    format::FileAggregateRequest count_star_request;
    count_star_request.agg_type = TPushAggOp::type::COUNT;
    format::FileAggregateResult count_star_result;
    auto status = reader->get_aggregate_result(count_star_request, &count_star_result);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(count_star_result.count, 400);

    format::FileAggregateRequest count_column_request;
    count_column_request.agg_type = TPushAggOp::type::COUNT;
    count_column_request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult count_column_result;
    status = reader->get_aggregate_result(count_column_request, &count_column_result);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(count_column_result.count, 200);
}

TEST_F(NewOrcReaderTest, GetSchemaReturnsFileLocalColumns) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(schema[0].local_id, 0);
    EXPECT_EQ(schema[0].name, "id");
    EXPECT_EQ(schema[0].type->get_primitive_type(), TYPE_INT);
    EXPECT_TRUE(schema[0].type->is_nullable());
    EXPECT_EQ(schema[1].local_id, 1);
    EXPECT_EQ(schema[1].name, "value");
    EXPECT_EQ(schema[1].type->get_primitive_type(), TYPE_STRING);
    EXPECT_TRUE(schema[1].type->is_nullable());
}

TEST_F(NewOrcReaderTest, GetSchemaReturnsExpectedVirtualColumnNullability) {
    const format::GlobalRowIdContext context {.version = 7, .backend_id = 12345, .file_id = 678};
    auto reader = create_reader(nullptr, context);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    const auto row_position_field = format::orc::OrcReader::row_position_column_definition();
    EXPECT_EQ(row_position_field.local_id, format::ROW_POSITION_COLUMN_ID);
    EXPECT_EQ(row_position_field.name, format::ROW_POSITION_COLUMN_NAME);
    ASSERT_FALSE(row_position_field.type->is_nullable());
    EXPECT_EQ(row_position_field.type->get_primitive_type(), TYPE_BIGINT);

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    const auto& global_rowid_field = schema.back();
    EXPECT_EQ(global_rowid_field.local_id, format::GLOBAL_ROWID_COLUMN_ID);
    EXPECT_EQ(global_rowid_field.column_type, format::ColumnType::GLOBAL_ROWID);
    ASSERT_TRUE(global_rowid_field.type->is_nullable());
    EXPECT_EQ(remove_nullable(global_rowid_field.type)->get_primitive_type(), TYPE_STRING);
}

TEST_F(NewOrcReaderTest, GetSchemaReturnsNullableMapChildren) {
    const auto file_path = (_test_dir / "complex.orc").string();
    write_complex_orc_file(file_path);
    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_GE(schema.size(), 3);
    const auto& map_field = schema[2];
    ASSERT_EQ(map_field.name, "map_col");
    ASSERT_EQ(map_field.children.size(), 2);
    EXPECT_EQ(map_field.children[0].name, "key");
    EXPECT_EQ(map_field.children[1].name, "value");
    ASSERT_NE(map_field.children[0].type, nullptr);
    ASSERT_NE(map_field.children[1].type, nullptr);
    EXPECT_TRUE(map_field.children[0].type->is_nullable());
    EXPECT_TRUE(map_field.children[1].type->is_nullable());
}

TEST_F(NewOrcReaderTest, ReadGlobalRowIdVirtualColumn) {
    const format::GlobalRowIdContext context {.version = 7, .backend_id = 12345, .file_id = 678};
    auto reader = create_reader(nullptr, context);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    Block block = build_file_block({schema.back()});

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(format::GLOBAL_ROWID_COLUMN_ID)};
    request->local_positions = {
            {format::LocalColumnId(format::GLOBAL_ROWID_COLUMN_ID), format::LocalIndex(0)}};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, ROW_COUNT);

    const auto& global_rowids_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& global_rowids =
            assert_cast<const ColumnString&>(global_rowids_nullable.get_nested_column());
    for (int64_t row = 0; row < ROW_COUNT; ++row) {
        EXPECT_FALSE(global_rowids_nullable.is_null_at(row));
        const auto rowid = global_rowids.get_data_at(row);
        ASSERT_EQ(rowid.size, sizeof(GlobalRowLoacationV2));
        GlobalRowLoacationV2 location(0, 0, 0, 0);
        std::memcpy(&location, rowid.data, sizeof(location));
        EXPECT_EQ(location.version, context.version);
        EXPECT_EQ(location.backend_id, context.backend_id);
        EXPECT_EQ(location.file_local.file_id, context.file_id);
        EXPECT_EQ(location.file_local.row_id, row);
    }
}

TEST_F(NewOrcReaderTest, ReadFileLocalColumnsThenEof) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, ROW_COUNT);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    const auto& values_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& values = assert_cast<const ColumnString&>(values_nullable.get_nested_column());
    ASSERT_EQ(ids.size(), ROW_COUNT);
    ASSERT_EQ(values.size(), ROW_COUNT);
    EXPECT_EQ(ids.get_element(0), 1);
    EXPECT_EQ(ids.get_element(4), 5);
    EXPECT_EQ(values.get_data_at(0).to_string(), "one");
    EXPECT_EQ(values.get_data_at(4).to_string(), "five");

    rows = 0;
    eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(block.rows(), 0);
}

TEST_F(NewOrcReaderTest, StripePrefetchPublishesMergedReadProfile) {
    static constexpr int64_t MAX_MERGE_DISTANCE_BYTES = 1L * 1024L * 1024L;
    static constexpr int64_t ONCE_MAX_READ_BYTES = 8L * 1024L * 1024L;
    const auto file_path = (_test_dir / "stripe_prefetch.orc").string();
    write_orc_prefetch_file(file_path);
    ASSERT_TRUE(has_mergeable_orc_stream_cluster(file_path, MAX_MERGE_DISTANCE_BYTES,
                                                 ONCE_MAX_READ_BYTES));

    RuntimeProfile profile("orc_v2_stripe_prefetch");
    io::FileReaderStats file_reader_stats;
    auto io_ctx = std::make_shared<io::IOContext>();
    io_ctx->file_reader_stats = &file_reader_stats;
    auto reader = create_reader_for_path(file_path, &profile, io_ctx);

    TQueryOptions query_options;
    query_options.__set_orc_once_max_read_bytes(ONCE_MAX_READ_BYTES);
    query_options.__set_orc_max_merge_distance_bytes(MAX_MERGE_DISTANCE_BYTES);
    RuntimeState state {query_options, TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    auto request = std::make_shared<format::FileScanRequest>();
    for (const auto& field : schema) {
        request->non_predicate_columns.push_back(make_projection(field));
    }
    ASSERT_TRUE(reader->open(request).ok());

    size_t result_rows = 0;
    std::vector<int32_t> first_values;
    std::vector<int32_t> second_values;
    std::vector<int32_t> third_values;
    std::vector<std::string> payload_values;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows > 0) {
            const auto& first_column = assert_cast<const ColumnInt32&>(
                    assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                            .get_nested_column());
            const auto& second_column = assert_cast<const ColumnInt32&>(
                    assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                            .get_nested_column());
            const auto& third_column = assert_cast<const ColumnInt32&>(
                    assert_cast<const ColumnNullable&>(*block.get_by_position(2).column)
                            .get_nested_column());
            const auto& payload_column = assert_cast<const ColumnString&>(
                    assert_cast<const ColumnNullable&>(*block.get_by_position(3).column)
                            .get_nested_column());
            for (size_t row = 0; row < rows; ++row) {
                first_values.push_back(first_column.get_element(row));
                second_values.push_back(second_column.get_element(row));
                third_values.push_back(third_column.get_element(row));
                payload_values.push_back(payload_column.get_data_at(row).to_string());
            }
        }
        result_rows += rows;
    }
    EXPECT_EQ(result_rows, PREFETCH_ROW_COUNT);
    ASSERT_EQ(first_values.size(), PREFETCH_ROW_COUNT);
    ASSERT_EQ(second_values.size(), PREFETCH_ROW_COUNT);
    ASSERT_EQ(third_values.size(), PREFETCH_ROW_COUNT);
    ASSERT_EQ(payload_values.size(), PREFETCH_ROW_COUNT);
    for (size_t row : std::array<size_t, 3> {0, PREFETCH_ROW_COUNT / 2, PREFETCH_ROW_COUNT - 1}) {
        EXPECT_EQ(first_values[row], row);
        EXPECT_EQ(second_values[row], row * 2);
        EXPECT_EQ(third_values[row], row * 3);
        EXPECT_EQ(payload_values[row], "payload-" + std::to_string(row));
    }
    ASSERT_TRUE(reader->close().ok());

    ASSERT_NE(profile.get_counter("OrcMergedRequestIO"), nullptr);
    ASSERT_NE(profile.get_counter("OrcMergedIO"), nullptr);
    ASSERT_NE(profile.get_counter("OrcMergedApplyBytes"), nullptr);
    ASSERT_NE(profile.get_counter("OrcMergedClusterNum"), nullptr);
    ASSERT_NE(profile.get_counter("OrcMergedOverReadBytes"), nullptr);
    EXPECT_GT(profile.get_counter("OrcMergedRequestIO")->value(),
              profile.get_counter("OrcMergedIO")->value());
    EXPECT_GT(profile.get_counter("OrcMergedIO")->value(), 0);
    EXPECT_GT(profile.get_counter("OrcMergedApplyBytes")->value(), 0);
    EXPECT_GT(profile.get_counter("OrcMergedClusterNum")->value(), 0);
    EXPECT_GE(profile.get_counter("OrcMergedOverReadBytes")->value(), 0);
}

TEST_F(NewOrcReaderTest, StripePrefetchCanBeDisabledByZeroOnceMaxReadBytes) {
    static constexpr int64_t MAX_MERGE_DISTANCE_BYTES = 1L * 1024L * 1024L;
    const auto file_path = (_test_dir / "stripe_prefetch_disabled.orc").string();
    write_orc_prefetch_file(file_path);

    RuntimeProfile profile("orc_v2_stripe_prefetch_disabled");
    auto reader = create_reader_for_path(file_path, &profile);

    TQueryOptions query_options;
    query_options.__set_orc_once_max_read_bytes(0);
    query_options.__set_orc_max_merge_distance_bytes(MAX_MERGE_DISTANCE_BYTES);
    RuntimeState state {query_options, TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {make_projection(schema[0]), make_projection(schema[3])};
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block({schema[0], schema[3]});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_GT(rows, 0);

    const auto& first_column = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    const auto& payload_column = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                    .get_nested_column());
    EXPECT_EQ(first_column.get_element(0), 0);
    EXPECT_EQ(payload_column.get_data_at(0).to_string(), "payload-0");
    EXPECT_EQ(first_column.get_element(rows - 1), rows - 1);
    EXPECT_EQ(payload_column.get_data_at(rows - 1).to_string(),
              "payload-" + std::to_string(rows - 1));

    size_t result_rows = rows;
    while (!eof) {
        Block next_block = build_file_block({schema[0], schema[3]});
        rows = 0;
        ASSERT_TRUE(reader->get_block(&next_block, &rows, &eof).ok());
        result_rows += rows;
    }
    EXPECT_EQ(result_rows, PREFETCH_ROW_COUNT);
    ASSERT_TRUE(reader->close().ok());

    EXPECT_EQ(profile.get_counter("MergedIO"), nullptr);
}

TEST_F(NewOrcReaderTest, RejectsInvalidNaturalReadSizeConfig) {
    // The reader's own check of a value the validator rejects, which only a direct write gets
    // into the field.
    test::expect_config_change(config::orc_natural_read_size_mb);
    config::orc_natural_read_size_mb = 0;
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    const auto status = reader->init(&state);

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("orc_natural_read_size_mb"), std::string::npos);
}

TEST_F(NewOrcReaderTest, GetBlockStopsWhenIoContextShouldStop) {
    auto io_ctx = std::make_shared<io::IOContext>();
    auto reader = create_reader_for_path(_file_path, nullptr, io_ctx);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    Block block = build_file_block({schema[0]});

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    io_ctx->should_stop = true;
    size_t rows = 123;
    bool eof = false;
    auto status = reader->get_block(&block, &rows, &eof);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(block.rows(), 0);
}

TEST_F(NewOrcReaderTest, ReadRowPositionVirtualColumn) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    std::vector<format::ColumnDefinition> block_schema {
            format::orc::OrcReader::row_position_column_definition(), schema[0]};
    Block block = build_file_block(block_schema);

    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(row_position_column_id)};
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions = {
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(0)},
            {format::LocalColumnId(0), format::LocalIndex(1)}};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, ROW_COUNT);

    const auto& row_positions = int64_data_column(*block.get_by_position(0).column);
    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    for (int64_t row = 0; row < ROW_COUNT; ++row) {
        EXPECT_EQ(row_positions.get_element(row), row);
        EXPECT_EQ(ids.get_element(row), row + 1);
    }
}

TEST_F(NewOrcReaderTest, ReadOnlyRowPositionVirtualColumn) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    std::vector<format::ColumnDefinition> block_schema {
            format::orc::OrcReader::row_position_column_definition()};
    Block block = build_file_block(block_schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(row_position_column_id)};
    request->local_positions = {
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(0)}};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, ROW_COUNT);

    const auto& row_positions = int64_data_column(*block.get_by_position(0).column);
    for (int64_t row = 0; row < ROW_COUNT; ++row) {
        EXPECT_EQ(row_positions.get_element(row), row);
    }
}

TEST_F(NewOrcReaderTest, RowPositionDeletePredicateWithoutPhysicalColumnsSkipsOrcLazy) {
    const format::GlobalRowIdContext context {.version = 7, .backend_id = 12345, .file_id = 678};
    auto reader = create_reader(nullptr, context);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    const auto global_rowid_column_id = format::GLOBAL_ROWID_COLUMN_ID;
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    std::vector<format::ColumnDefinition> block_schema {
            format::orc::OrcReader::row_position_column_definition(), schema.back()};
    Block block = build_file_block(block_schema);

    static const std::vector<int64_t> deleted_rows {1, 3};
    auto delete_predicate = std::make_shared<format::DeletePredicate>(deleted_rows);
    delete_predicate->add_child(TableSlotRef::create_shared(
            0, 0, -1, std::make_shared<DataTypeInt64>(), format::ROW_POSITION_COLUMN_NAME));

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(row_position_column_id)};
    request->non_predicate_columns = {field_projection(global_rowid_column_id)};
    request->local_positions = {
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(0)},
            {format::LocalColumnId(global_rowid_column_id), format::LocalIndex(1)}};
    request->delete_conjuncts.push_back(VExprContext::create_shared(std::move(delete_predicate)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 3);

    const auto& row_positions = int64_data_column(*block.get_by_position(0).column);
    EXPECT_EQ(row_positions.get_element(0), 0);
    EXPECT_EQ(row_positions.get_element(1), 2);
    EXPECT_EQ(row_positions.get_element(2), 4);
    const auto& global_rowids_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& global_rowids =
            assert_cast<const ColumnString&>(global_rowids_nullable.get_nested_column());
    ASSERT_EQ(global_rowids.size(), 3);
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 0);
}

TEST_F(NewOrcReaderTest, OrcLazyDecodesSelectedRowPositionRows) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    std::vector<format::ColumnDefinition> block_schema {
            schema[0], format::orc::OrcReader::row_position_column_definition()};
    Block block = build_file_block(block_schema);

    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(row_position_column_id)};
    request->local_positions = {
            {format::LocalColumnId(0), format::LocalIndex(0)},
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(1)}};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 2)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 3);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    const auto& row_positions = int64_data_column(*block.get_by_position(1).column);
    ASSERT_EQ(ids.size(), 3);
    ASSERT_EQ(row_positions.size(), 3);
    EXPECT_EQ(ids.get_element(0), 3);
    EXPECT_EQ(ids.get_element(2), 5);
    EXPECT_EQ(row_positions.get_element(0), 2);
    EXPECT_EQ(row_positions.get_element(1), 3);
    EXPECT_EQ(row_positions.get_element(2), 4);
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 2);
}

TEST_F(NewOrcReaderTest, OrcLazyKeepsRowPositionAfterRejectedBatch) {
    constexpr int64_t row_count = 4101;
    constexpr int32_t first_selected_id = 4091;
    const auto large_file_path = (_test_dir / "large_lazy_row_position.orc").string();
    write_large_orc_int_file(large_file_path, row_count);

    auto reader = create_reader_for_path(large_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);
    std::vector<format::ColumnDefinition> block_schema {
            schema[0], format::orc::OrcReader::row_position_column_definition()};

    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(row_position_column_id)};
    request->local_positions = {
            {format::LocalColumnId(0), format::LocalIndex(0)},
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(1)}};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32GreaterThanExpr>(0, first_selected_id - 1)));
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> result_ids;
    std::vector<int64_t> result_row_positions;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(block_schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        const auto& row_positions = int64_data_column(*block.get_by_position(1).column);
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
            result_row_positions.push_back(row_positions.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), static_cast<size_t>(row_count - first_selected_id + 1));
    ASSERT_EQ(result_row_positions.size(), result_ids.size());
    for (size_t row = 0; row < result_ids.size(); ++row) {
        EXPECT_EQ(result_ids[row], first_selected_id + static_cast<int32_t>(row));
        EXPECT_EQ(result_row_positions[row], first_selected_id - 1 + static_cast<int64_t>(row));
    }
}

TEST_F(NewOrcReaderTest, OrcLazyDeletePredicateUsesRowPositionAcrossBatches) {
    constexpr int64_t row_count = 4101;
    constexpr int32_t first_selected_id = 4091;
    constexpr int64_t deleted_row_position = 4097;
    const auto large_file_path = (_test_dir / "large_lazy_delete_position.orc").string();
    write_large_orc_int_file(large_file_path, row_count);

    auto reader = create_reader_for_path(large_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);
    std::vector<format::ColumnDefinition> block_schema {
            schema[0], format::orc::OrcReader::row_position_column_definition()};

    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0), field_projection(row_position_column_id)};
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions = {
            {format::LocalColumnId(0), format::LocalIndex(0)},
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(1)}};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32GreaterThanExpr>(0, first_selected_id - 1)));
    static const std::vector<int64_t> deleted_rows {deleted_row_position};
    auto delete_predicate = std::make_shared<format::DeletePredicate>(deleted_rows);
    delete_predicate->add_child(TableSlotRef::create_shared(
            1, 1, -1, std::make_shared<DataTypeInt64>(), format::ROW_POSITION_COLUMN_NAME));
    request->delete_conjuncts.push_back(VExprContext::create_shared(std::move(delete_predicate)));
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> result_ids;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(block_schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), static_cast<size_t>(row_count - first_selected_id));
    EXPECT_EQ(result_ids.front(), first_selected_id);
    EXPECT_EQ(result_ids.back(), row_count);
    EXPECT_EQ(std::find(result_ids.begin(), result_ids.end(),
                        static_cast<int32_t>(deleted_row_position + 1)),
              result_ids.end());
}

TEST_F(NewOrcReaderTest, ConjunctFiltersRows) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 2)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 3);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    const auto& values_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& values = assert_cast<const ColumnString&>(values_nullable.get_nested_column());
    EXPECT_EQ(ids.get_element(0), 3);
    EXPECT_EQ(ids.get_element(1), 4);
    EXPECT_EQ(ids.get_element(2), 5);
    EXPECT_EQ(values.get_data_at(0).to_string(), "three");
    EXPECT_EQ(values.get_data_at(2).to_string(), "five");
}

TEST_F(NewOrcReaderTest, RowFilterFailureRetainsNextBatchContext) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<FailingRowFilterExpr>()));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    const auto status = reader->get_block(&block, &rows, &eof);
    EXPECT_NE(status.to_string().find("nextBatch failed"), std::string::npos) << status;
    EXPECT_NE(status.to_string().find("synthetic row filter failure"), std::string::npos) << status;
}

TEST_F(NewOrcReaderTest, OrcLazyPreservesPreEpochSecondsAfterFiltering) {
    const auto path = (_test_dir / "filtered_timestamps.orc").string();
    auto type = ::orc::createStructType();
    {
        // A dotted root name and a nested path can resolve to the same SDK name.
        type->addStructField("id", ::orc::createPrimitiveType(::orc::INT));
        type->addStructField("a.b", ::orc::createPrimitiveType(::orc::TIMESTAMP));
        type->addStructField("instant", ::orc::createPrimitiveType(::orc::TIMESTAMP_INSTANT));
        type->addStructField("a",
                             ::orc::Type::buildTypeFromString(
                                     "struct<b:int,ts:timestamp,other:timestamp,payload:string>"));
        type->addStructField(
                "arr", ::orc::Type::buildTypeFromString("array<struct<ts:timestamp,other:int>>"));
        type->addStructField("mp", ::orc::Type::buildTypeFromString(
                                           "map<string,struct<ts:timestamp,other:int>>"));
        auto stream = ::orc::writeLocalFile(path);
        ::orc::WriterOptions options;
        options.setTimezoneName("GMT");
        auto writer = ::orc::createWriter(*type, stream.get(), options);
        // Select physical rows 1, 2 and 4. The first two have opposite fractional-second
        // corrections from the rows at selection positions 0 and 1.
        constexpr std::array<int64_t, 5> ids {0, 1, 2, 0, 4};
        constexpr std::array<int64_t, 5> seconds {-5, -3, -5, -3, 3};
        constexpr std::array<int64_t, 5> nanos {0, 123456000, 0, 123456000, 123456000};
        auto batch = writer->createRowBatch(ids.size());
        auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        root.numElements = ids.size();
        auto& id = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[0]);
        id.numElements = ids.size();
        std::copy(ids.begin(), ids.end(), id.data.data());
        for (size_t i : {1, 2}) {
            auto& ts = dynamic_cast<::orc::TimestampVectorBatch&>(*root.fields[i]);
            ts.numElements = ids.size();
            std::copy(seconds.begin(), seconds.end(), ts.data.data());
            std::copy(nanos.begin(), nanos.end(), ts.nanoseconds.data());
        }
        auto& nested = dynamic_cast<::orc::StructVectorBatch&>(*root.fields[3]);
        nested.numElements = ids.size();
        auto& child = dynamic_cast<::orc::LongVectorBatch&>(*nested.fields[0]);
        child.numElements = ids.size();
        std::copy(ids.begin(), ids.end(), child.data.data());
        for (size_t i : {1, 2}) {
            auto& ts = dynamic_cast<::orc::TimestampVectorBatch&>(*nested.fields[i]);
            ts.numElements = ids.size();
            std::copy(seconds.begin(), seconds.end(), ts.data.data());
            std::copy(nanos.begin(), nanos.end(), ts.nanoseconds.data());
        }
        auto& payload = dynamic_cast<::orc::StringVectorBatch&>(*nested.fields[3]);
        payload.numElements = ids.size();
        const std::string large_payload(3000, 'x');
        for (size_t row = 0; row < ids.size(); ++row) {
            set_string_value(payload, row, large_payload);
        }
        auto& array = dynamic_cast<::orc::ListVectorBatch&>(*root.fields[4]);
        auto& array_elements = dynamic_cast<::orc::StructVectorBatch&>(*array.elements);
        auto& array_ts = dynamic_cast<::orc::TimestampVectorBatch&>(*array_elements.fields[0]);
        auto& array_other = dynamic_cast<::orc::LongVectorBatch&>(*array_elements.fields[1]);
        auto& map = dynamic_cast<::orc::MapVectorBatch&>(*root.fields[5]);
        auto& map_keys = dynamic_cast<::orc::StringVectorBatch&>(*map.keys);
        auto& map_values = dynamic_cast<::orc::StructVectorBatch&>(*map.elements);
        auto& map_ts = dynamic_cast<::orc::TimestampVectorBatch&>(*map_values.fields[0]);
        auto& map_other = dynamic_cast<::orc::LongVectorBatch&>(*map_values.fields[1]);
        for (size_t row = 0; row <= ids.size(); ++row) {
            array.offsets[row] = row;
            map.offsets[row] = row;
        }
        std::copy(seconds.begin(), seconds.end(), array_ts.data.data());
        std::copy(nanos.begin(), nanos.end(), array_ts.nanoseconds.data());
        std::copy(ids.begin(), ids.end(), array_other.data.data());
        std::copy(seconds.begin(), seconds.end(), map_ts.data.data());
        std::copy(nanos.begin(), nanos.end(), map_ts.nanoseconds.data());
        std::copy(ids.begin(), ids.end(), map_other.data.data());
        for (size_t row = 0; row < ids.size(); ++row) {
            set_string_value(map_keys, row, "key");
        }
        array.numElements = ids.size();
        array_elements.numElements = ids.size();
        array_ts.numElements = ids.size();
        array_other.numElements = ids.size();
        map.numElements = ids.size();
        map_keys.numElements = ids.size();
        map_values.numElements = ids.size();
        map_ts.numElements = ids.size();
        map_other.numElements = ids.size();
        writer->add(*batch);
        writer->close();
    }

    for (bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        TQueryOptions options;
        options.__set_enable_orc_lazy_mat(lazy);
        RuntimeState state {options, TQueryGlobals()};
        state.set_timezone("+00:00");
        auto reader = create_reader_for_path(path);
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        request->non_predicate_columns = {field_projection(1), field_projection(2),
                                          field_projection(3)};
        request->conjuncts.push_back(
                VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 0)));
        ASSERT_TRUE(reader->open(request).ok());
        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        constexpr std::array<std::string_view, 3> expected {"1969-12-31 23:59:57.123456",
                                                            "1969-12-31 23:59:55.000000",
                                                            "1970-01-01 00:00:03.123456"};
        ASSERT_EQ(rows, expected.size());
        EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, lazy ? 2 : 0);
        for (size_t column : {1, 2}) {
            for (size_t row = 0; row < rows; ++row) {
                EXPECT_EQ(
                        schema[column].type->to_string(*block.get_by_position(column).column, row),
                        expected[row]);
            }
        }
    }

    {
        TQueryOptions options;
        options.__set_enable_orc_lazy_mat(true);
        RuntimeState state {options, TQueryGlobals()};
        state.set_timezone("+00:00");
        auto reader = create_reader_for_path(path);
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(1)};
        request->non_predicate_columns = {field_projection(0)};
        request->conjuncts.push_back(VExprContext::create_shared(
                std::make_shared<NullableDateTimeV2LowerPrecisionCastGreaterThanExpr>(
                        0, remove_nullable(schema[1].type),
                        make_datetime_v2(1969, 12, 31, 23, 59, 56))));
        ASSERT_TRUE(reader->open(request).ok());
        Block block = build_file_block({schema[1], schema[0]});
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, 3);
        EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 2);
        const auto& ids = assert_cast<const ColumnInt32&>(
                block.get_by_position(1).get_nullable_column().get_nested_column());
        constexpr std::array<int32_t, 3> expected_ids {1, 0, 4};
        constexpr std::array<std::string_view, 3> expected_times {"1969-12-31 23:59:57.123456",
                                                                  "1969-12-31 23:59:57.123456",
                                                                  "1970-01-01 00:00:03.123456"};
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_EQ(ids.get_element(row), expected_ids[row]);
            EXPECT_EQ(schema[1].type->to_string(*block.get_by_position(0).column, row),
                      expected_times[row]);
        }
    }

    for (bool lazy : {false, true}) {
        SCOPED_TRACE(lazy);
        TQueryOptions options;
        options.__set_enable_orc_lazy_mat(lazy);
        RuntimeState state {options, TQueryGlobals()};
        state.set_timezone("+00:00");
        auto reader = create_reader_for_path(path);
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        const auto& nested_field = schema[3];
        DataTypes child_types {nested_field.children[0].type, nested_field.children[1].type,
                               nested_field.children[3].type};
        Strings child_names {nested_field.children[0].name, nested_field.children[1].name,
                             nested_field.children[3].name};
        auto projected_type =
                make_nullable(std::make_shared<DataTypeStruct>(child_types, child_names));
        Block block;
        block.insert({schema[0].type->create_column(), schema[0].type, schema[0].name});
        block.insert({projected_type->create_column(), projected_type, nested_field.name});
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        auto projection = make_projection(nested_field, false);
        for (size_t child : {0, 1, 3}) {
            projection.children.push_back(make_projection(nested_field.children[child]));
        }
        // The excluded timestamp sibling must not be decoded or promoted to a lazy leader.
        request->non_predicate_columns = {std::move(projection)};
        request->conjuncts.push_back(
                VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 0)));
        ASSERT_TRUE(reader->open(request).ok());
        if (lazy) {
            // Rejected-row counts stay the same even if ORC eagerly decodes the entire STRUCT.
            const std::vector<uint64_t> expected_leaders {
                    type->getSubtype(0)->getColumnId(),
                    type->getSubtype(3)->getSubtype(1)->getColumnId()};
            EXPECT_EQ(reader->_lazy_filter_type_ids_for_test(), expected_leaders);
        }
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, 3);
        EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, lazy ? 2 : 0);
        const auto& result = assert_cast<const ColumnStruct&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                        .get_nested_column());
        constexpr std::array<std::string_view, 3> expected {"1969-12-31 23:59:57.123456",
                                                            "1969-12-31 23:59:55.000000",
                                                            "1970-01-01 00:00:03.123456"};
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_EQ(nested_field.children[1].type->to_string(result.get_column(1), row),
                      expected[row]);
            EXPECT_EQ(nested_field.children[3].type->to_string(result.get_column(2), row),
                      std::string(3000, 'x'));
        }
    }

    for (size_t field_id : {4, 5}) {
        for (bool lazy : {false, true}) {
            for (bool partial : {false, true}) {
                SCOPED_TRACE(field_id);
                SCOPED_TRACE(lazy);
                SCOPED_TRACE(partial);
                TQueryOptions options;
                options.__set_enable_orc_lazy_mat(lazy);
                RuntimeState state {options, TQueryGlobals()};
                state.set_timezone("+00:00");
                auto reader = create_reader_for_path(path);
                ASSERT_TRUE(reader->init(&state).ok());
                std::vector<format::ColumnDefinition> schema;
                ASSERT_TRUE(reader->get_schema(&schema).ok());
                auto projection = make_projection(schema[field_id], !partial);
                const size_t value_id = field_id == 4 ? 0 : 1;
                if (partial) {
                    auto value_projection =
                            make_projection(schema[field_id].children[value_id], false);
                    value_projection.children.push_back(
                            make_projection(schema[field_id].children[value_id].children[0]));
                    projection.children.push_back(std::move(value_projection));
                }
                format::ColumnDefinition projected;
                ASSERT_TRUE(
                        format::project_column_definition(schema[field_id], projection, &projected)
                                .ok());
                Block block;
                block.insert({schema[0].type->create_column(), schema[0].type, schema[0].name});
                block.insert({projected.type->create_column(), projected.type, projected.name});
                auto request = std::make_shared<format::FileScanRequest>();
                request->predicate_columns = {field_projection(0)};
                request->non_predicate_columns = {std::move(projection)};
                request->conjuncts.push_back(VExprContext::create_shared(
                        std::make_shared<NullableInt32GreaterThanExpr>(0, 0)));
                ASSERT_TRUE(reader->open(request).ok());
                size_t rows = 0;
                bool eof = false;
                ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                ASSERT_EQ(rows, 3);
                EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, lazy ? 2 : 0);
                const auto& container =
                        block.get_by_position(1).get_nullable_column().get_nested_column();
                const auto& values =
                        field_id == 4 ? assert_cast<const ColumnArray&>(container).get_data()
                                      : assert_cast<const ColumnMap&>(container).get_values();
                const auto& structs = assert_cast<const ColumnStruct&>(
                        assert_cast<const ColumnNullable&>(values).get_nested_column());
                constexpr std::array<std::string_view, 3> expected {"1969-12-31 23:59:57.123456",
                                                                    "1969-12-31 23:59:55.000000",
                                                                    "1970-01-01 00:00:03.123456"};
                for (size_t row = 0; row < rows; ++row) {
                    EXPECT_EQ(schema[field_id].children[value_id].children[0].type->to_string(
                                      structs.get_column(0), row),
                              expected[row]);
                    if (!partial) {
                        constexpr std::array<int, 3> expected_ids {1, 2, 4};
                        EXPECT_EQ(schema[field_id].children[value_id].children[1].type->to_string(
                                          structs.get_column(1), row),
                                  std::to_string(expected_ids[row]));
                    }
                }
            }
        }
    }
}

TEST_F(NewOrcReaderTest, OrcIndexlessNullableStructTimestampKeepsNextBatch) {
    const auto path = (_test_dir / "indexless_nullable_timestamp.orc").string();
    auto type = ::orc::createStructType();
    type->addStructField("id", ::orc::createPrimitiveType(::orc::INT));
    type->addStructField("item",
                         ::orc::Type::buildTypeFromString("struct<ts:timestamp,other:int>"));
    auto stream = ::orc::writeLocalFile(path);
    ::orc::WriterOptions writer_options;
    writer_options.setTimezoneName("GMT");
    writer_options.setRowIndexStride(0);
    auto writer = ::orc::createWriter(*type, stream.get(), writer_options);
    auto batch = writer->createRowBatch(4);
    auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& ids = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[0]);
    auto& item = dynamic_cast<::orc::StructVectorBatch&>(*root.fields[1]);
    auto& ts = dynamic_cast<::orc::TimestampVectorBatch&>(*item.fields[0]);
    auto& other = dynamic_cast<::orc::LongVectorBatch&>(*item.fields[1]);
    constexpr std::array<int64_t, 4> id_values {0, 0, 1, 2};
    constexpr std::array<int64_t, 4> seconds {-5, -3, -5, -3};
    constexpr std::array<int64_t, 4> nanos {0, 123456000, 0, 123456000};
    std::copy(id_values.begin(), id_values.end(), ids.data.data());
    std::copy(seconds.begin(), seconds.end(), ts.data.data());
    std::copy(nanos.begin(), nanos.end(), ts.nanoseconds.data());
    std::copy(id_values.begin(), id_values.end(), other.data.data());
    root.numElements = 4;
    ids.numElements = 4;
    item.numElements = 4;
    ts.numElements = 4;
    other.numElements = 4;
    item.hasNulls = true;
    ts.hasNulls = true;
    other.hasNulls = true;
    item.notNull[0] = 0;
    ts.notNull[0] = 0;
    other.notNull[0] = 0;
    for (size_t row = 1; row < 4; ++row) {
        item.notNull[row] = 1;
        ts.notNull[row] = 1;
        other.notNull[row] = 1;
    }
    writer->add(*batch);
    writer->close();

    TQueryOptions options;
    options.__set_enable_orc_lazy_mat(true);
    options.__set_batch_size(2);
    RuntimeState state {options, TQueryGlobals()};
    state.set_timezone("+00:00");
    auto reader = create_reader_for_path(path);
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 0)));
    ASSERT_TRUE(reader->open(request).ok());
    bool eof = false;
    std::vector<std::string> values;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        const auto& struct_column = assert_cast<const ColumnStruct&>(
                block.get_by_position(1).get_nullable_column().get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            values.push_back(
                    schema[1].children[0].type->to_string(struct_column.get_column(0), row));
        }
    }
    EXPECT_EQ(values, (std::vector<std::string> {"1969-12-31 23:59:55.000000",
                                                 "1969-12-31 23:59:57.123456"}));
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 0);
}

TEST_F(NewOrcReaderTest, OrcLazyDecodesOnlySelectedNonPredicateRows) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 2)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 3);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    const auto& values_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& values = assert_cast<const ColumnString&>(values_nullable.get_nested_column());
    ASSERT_EQ(ids.size(), 3);
    ASSERT_EQ(values.size(), 3);
    EXPECT_EQ(ids.get_element(0), 3);
    EXPECT_EQ(ids.get_element(2), 5);
    EXPECT_EQ(values.get_data_at(0).to_string(), "three");
    EXPECT_EQ(values.get_data_at(2).to_string(), "five");
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 2);
}

TEST_F(NewOrcReaderTest, ClosePublishesOrcLazyStatisticsToRuntimeProfile) {
    RuntimeProfile profile("new_orc_lazy_profile");
    auto reader = create_reader(&profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 2)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_FALSE(eof);
    ASSERT_EQ(rows, 3);
    ASSERT_TRUE(reader->close().ok());

    ASSERT_NE(profile.get_counter("OrcFilteredRowsByLazyRead"), nullptr);
    EXPECT_EQ(profile.get_counter("OrcFilteredRowsByLazyRead")->value(), 2);
}

TEST_F(NewOrcReaderTest, DisableOrcLazyMaterializationKeepsLazyProfileZero) {
    RuntimeProfile profile("new_orc_lazy_disabled_profile");
    auto reader = create_reader(&profile);
    TQueryOptions query_options;
    query_options.__set_enable_orc_lazy_mat(false);
    RuntimeState state {query_options, TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 2)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_FALSE(eof);
    ASSERT_EQ(rows, 3);
    ASSERT_TRUE(reader->close().ok());

    ASSERT_NE(profile.get_counter("OrcFilteredRowsByLazyRead"), nullptr);
    EXPECT_EQ(profile.get_counter("OrcFilteredRowsByLazyRead")->value(), 0);
}

TEST_F(NewOrcReaderTest, ConditionCacheMissMarksSurvivingGranules) {
    constexpr int64_t row_count = ConditionCacheContext::GRANULE_SIZE * 2;
    const auto large_file_path = (_test_dir / "condition_cache_miss.orc").string();
    write_large_orc_int_file(large_file_path, row_count);

    auto reader = create_reader_for_path(large_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(
                    0, ConditionCacheContext::GRANULE_SIZE)));
    ASSERT_TRUE(reader->open(request).ok());

    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = false;
    ctx->filter_result = std::make_shared<std::vector<bool>>(3, false);
    reader->set_condition_cache_context(ctx);

    std::vector<int32_t> ids;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& id_column = assert_cast<const ColumnInt32&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(id_column.get_element(row));
        }
    }

    ASSERT_EQ(ids.size(), static_cast<size_t>(ConditionCacheContext::GRANULE_SIZE));
    EXPECT_EQ(ids.front(), ConditionCacheContext::GRANULE_SIZE + 1);
    EXPECT_EQ(ids.back(), row_count);
    EXPECT_FALSE((*ctx->filter_result)[0]);
    EXPECT_TRUE((*ctx->filter_result)[1]);
    EXPECT_FALSE((*ctx->filter_result)[2]);
}

TEST_F(NewOrcReaderTest, ConditionCacheMissMarksSargSkippedLazyRowsByFileRow) {
    const auto file_path = (_test_dir / "condition_cache_sarg_skipped_lazy.orc").string();
    write_sarg_skipped_row_group_orc_file(file_path);

    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->local_positions = {{format::LocalColumnId(0), format::LocalIndex(0)},
                                {format::LocalColumnId(1), format::LocalIndex(1)}};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 5000)));
    ASSERT_TRUE(reader->open(request).ok());

    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = false;
    ctx->filter_result = std::make_shared<std::vector<bool>>(4, false);
    reader->set_condition_cache_context(ctx);

    std::vector<int32_t> ids;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& id_column = assert_cast<const ColumnInt32&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(id_column.get_element(row));
        }
    }

    ASSERT_EQ(ids.size(), static_cast<size_t>(ConditionCacheContext::GRANULE_SIZE));
    EXPECT_EQ(ids.front(), 10000);
    EXPECT_EQ(ids.back(), 10000 + ConditionCacheContext::GRANULE_SIZE - 1);
    EXPECT_FALSE((*ctx->filter_result)[0]);
    EXPECT_TRUE((*ctx->filter_result)[1]);
    EXPECT_FALSE((*ctx->filter_result)[2]);
}

TEST_F(NewOrcReaderTest, RowPositionPredicateUsesSargWithoutOrcLazyCallback) {
    const auto file_path = (_test_dir / "lazy_row_position_sarg_skipped.orc").string();
    write_sarg_skipped_row_group_orc_file(file_path);

    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    std::vector<format::ColumnDefinition> block_schema {
            schema[0], format::orc::OrcReader::row_position_column_definition(), schema[1]};

    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0), field_projection(row_position_column_id)};
    request->non_predicate_columns = {field_projection(1)};
    request->local_positions = {
            {format::LocalColumnId(0), format::LocalIndex(0)},
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(1)},
            {format::LocalColumnId(1), format::LocalIndex(2)}};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 5000)));
    static const std::vector<int64_t> deleted_rows {ConditionCacheContext::GRANULE_SIZE};
    auto delete_predicate = std::make_shared<format::DeletePredicate>(deleted_rows);
    delete_predicate->add_child(TableSlotRef::create_shared(
            1, 1, -1, std::make_shared<DataTypeInt64>(), format::ROW_POSITION_COLUMN_NAME));
    request->delete_conjuncts.push_back(VExprContext::create_shared(std::move(delete_predicate)));
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> ids;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(block_schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& id_column = assert_cast<const ColumnInt32&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(id_column.get_element(row));
        }
    }

    ASSERT_EQ(ids.size(), static_cast<size_t>(ConditionCacheContext::GRANULE_SIZE - 1));
    EXPECT_EQ(ids.front(), 10001);
    EXPECT_EQ(ids.back(), 10000 + ConditionCacheContext::GRANULE_SIZE - 1);
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 0);
}

TEST_F(NewOrcReaderTest, ConditionCacheHitSkipsFalseGranulesBeforeColumnRead) {
    constexpr int64_t row_count = ConditionCacheContext::GRANULE_SIZE * 2;
    const auto large_file_path = (_test_dir / "condition_cache_hit.orc").string();
    write_large_orc_int_file(large_file_path, row_count);

    auto io_ctx = std::make_shared<io::IOContext>();
    auto reader = create_reader_for_path(large_file_path, nullptr, io_ctx);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);
    EXPECT_EQ(reader->get_total_rows(), row_count);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(
                    0, ConditionCacheContext::GRANULE_SIZE)));
    ASSERT_TRUE(reader->open(request).ok());

    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->filter_result =
            std::make_shared<std::vector<bool>>(std::vector<bool> {false, true, false});
    reader->set_condition_cache_context(ctx);

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, static_cast<size_t>(ConditionCacheContext::GRANULE_SIZE));
    EXPECT_EQ(io_ctx->condition_cache_filtered_rows, ConditionCacheContext::GRANULE_SIZE);

    const auto& ids = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    EXPECT_EQ(ids.get_element(0), ConditionCacheContext::GRANULE_SIZE + 1);
    EXPECT_EQ(ids.get_element(rows - 1), row_count);

    block = build_file_block(schema);
    rows = 0;
    eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
}

TEST_F(NewOrcReaderTest, ConditionCacheHitSeeksPastSargFilteredStripeSuffix) {
    const auto file_path = find_repo_file(
            "regression-test/data/external_table_p0/tvf/test_data/condition_cache_seek.orc");
    ASSERT_FALSE(file_path.empty());
    for (const bool lazy : {false, true}) {
        for (const bool min_max : {false, true}) {
            SCOPED_TRACE(fmt::format("lazy={}, min_max={}", lazy, min_max));
            auto io_ctx = std::make_shared<io::IOContext>();
            auto reader = create_reader_for_path(file_path.string(), nullptr, io_ctx);
            TQueryOptions options;
            options.__set_enable_orc_lazy_mat(lazy);
            options.__set_enable_orc_filter_by_min_max(min_max);
            RuntimeState state {options, TQueryGlobals()};
            ASSERT_TRUE(reader->init(&state).ok());
            reader->set_batch_size(ConditionCacheContext::GRANULE_SIZE);

            std::vector<format::ColumnDefinition> schema;
            ASSERT_TRUE(reader->get_schema(&schema).ok());
            auto request = std::make_shared<format::FileScanRequest>();
            request->predicate_columns = {field_projection(0)};
            request->non_predicate_columns = {field_projection(1)};
            request->local_positions = {{format::LocalColumnId(0), format::LocalIndex(0)},
                                        {format::LocalColumnId(1), format::LocalIndex(1)}};
            request->conjuncts.push_back(VExprContext::create_shared(
                    std::make_shared<NullableInt32GreaterThanExpr>(0, 5000)));
            ASSERT_TRUE(reader->open(request).ok());

            auto ctx = std::make_shared<ConditionCacheContext>();
            ctx->is_hit = true;
            ctx->filter_result = std::make_shared<std::vector<bool>>(20, false);
            (*ctx->filter_result)[0] = true;
            (*ctx->filter_result)[9] = true;
            reader->set_condition_cache_context(ctx);
            int seeks = 0;
            ScopedDebugPoint debug_point(
                    "OrcReader._skip_condition_cache_false_granules.before_seek_to_row",
                    [&]() { ++seeks; });

            // Granule 9 contains the next stripe's matching row, but starts in the
            // current stripe's filtered suffix. Both columns must resume in stripe 2.
            std::vector<int32_t> ids;
            std::vector<int64_t> payloads;
            bool eof = false;
            while (!eof) {
                Block block = build_file_block(schema);
                size_t rows = 0;
                ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                const auto& id_column = assert_cast<const ColumnInt32&>(
                        assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                                .get_nested_column());
                const auto& payload_column = assert_cast<const ColumnInt64&>(
                        assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                                .get_nested_column());
                for (size_t row = 0; row < rows; ++row) {
                    ids.push_back(id_column.get_element(row));
                    payloads.push_back(payload_column.get_element(row));
                }
            }
            EXPECT_EQ(ids, (std::vector<int32_t> {10000, 10001}));
            EXPECT_EQ(payloads, (std::vector<int64_t> {0, 20000}));
            EXPECT_GT(seeks, 0);
            EXPECT_GT(io_ctx->condition_cache_filtered_rows, 0);
        }
    }
}

TEST_F(NewOrcReaderTest, ConditionCacheSeekReturnsCleanEofWhenCancelled) {
    constexpr int64_t row_count = ConditionCacheContext::GRANULE_SIZE * 2;
    const auto file_path = (_test_dir / "condition_cache_cancelled_seek.orc").string();
    write_large_orc_int_file(file_path, row_count);

    auto io_ctx = std::make_shared<io::IOContext>();
    auto reader = create_reader_for_path(file_path, nullptr, io_ctx);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(
                    0, ConditionCacheContext::GRANULE_SIZE)));
    ASSERT_TRUE(reader->open(request).ok());

    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->filter_result =
            std::make_shared<std::vector<bool>>(std::vector<bool> {false, true, false});
    reader->set_condition_cache_context(ctx);

    int injection_count = 0;
    ScopedDebugPoint debug_point(
            "OrcReader._skip_condition_cache_false_granules.before_seek_to_row", [&]() {
                ++injection_count;
                io_ctx->should_stop = true;
                throw ::orc::ParseError("stop");
            });

    Block block = build_file_block(schema);
    size_t rows = 123;
    bool eof = false;
    auto status = reader->get_block(&block, &rows, &eof);
    EXPECT_EQ(injection_count, 1);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(block.rows(), 0);
}

TEST_F(NewOrcReaderTest, ConditionCacheHitHandlesSplitWithoutSelectedStripe) {
    const auto multi_stripe_file_path = (_test_dir / "condition_cache_empty_split.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);
    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_EQ(layout.size(), 2);

    const int64_t window_start =
            layout[0].offset > 0 ? static_cast<int64_t>(layout[0].offset) - 1 : 0;
    auto reader = create_reader_with_range(multi_stripe_file_path, window_start, 1);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 1)));
    ASSERT_TRUE(reader->open(request).ok());
    EXPECT_EQ(reader->get_total_rows(), 0);

    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->filter_result = std::make_shared<std::vector<bool>>(std::vector<bool> {false});
    reader->set_condition_cache_context(ctx);

    Block block = build_file_block({schema[0]});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
}

TEST_F(NewOrcReaderTest, ConditionCacheHitUsesSplitBaseGranule) {
    const auto multi_stripe_file_path = (_test_dir / "condition_cache_split_base.orc").string();
    std::vector<int64_t> first_values;
    for (int64_t stripe = 0; stripe < 24; ++stripe) {
        first_values.push_back(stripe * 1000 + 1);
    }
    write_multi_stripe_orc_int_only_file(multi_stripe_file_path, first_values);

    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_FALSE(layout.empty());
    size_t stripe_index = 0;
    uint64_t stripe_first_row = 0;
    uint64_t accumulated_rows = 0;
    for (size_t i = 0; i < layout.size(); ++i) {
        if (accumulated_rows / ConditionCacheContext::GRANULE_SIZE > 0) {
            stripe_index = i;
            stripe_first_row = accumulated_rows;
            break;
        }
        accumulated_rows += layout[i].rows;
    }
    ASSERT_GT(stripe_first_row / ConditionCacheContext::GRANULE_SIZE, 0);
    ASSERT_LT(stripe_index, layout.size());
    auto reader = create_reader_with_range(multi_stripe_file_path,
                                           static_cast<int64_t>(layout[stripe_index].offset),
                                           static_cast<int64_t>(layout[stripe_index].length));
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 0)));
    ASSERT_TRUE(reader->open(request).ok());
    EXPECT_EQ(reader->get_total_rows(), layout[stripe_index].rows);

    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    const auto base_granule = stripe_first_row / ConditionCacheContext::GRANULE_SIZE;
    ctx->base_granule = static_cast<int64_t>(base_granule);
    const auto last_granule = (stripe_first_row + layout[stripe_index].rows - 1) /
                              ConditionCacheContext::GRANULE_SIZE;
    ctx->filter_result = std::make_shared<std::vector<bool>>(last_granule - base_granule + 1, true);
    reader->set_condition_cache_context(ctx);
    EXPECT_EQ(ctx->base_granule, base_granule);

    Block block = build_file_block({schema[0]});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, layout[stripe_index].rows);

    const auto& ids = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    auto value_for_file_row = [](uint64_t file_row) {
        constexpr uint64_t ROWS_PER_BATCH = 200;
        return static_cast<int32_t>((file_row / ROWS_PER_BATCH) * 1000 + 1 +
                                    file_row % ROWS_PER_BATCH);
    };
    EXPECT_EQ(ids.get_element(0), value_for_file_row(stripe_first_row));
    EXPECT_EQ(ids.get_element(rows - 1), value_for_file_row(stripe_first_row + rows - 1));
}

TEST_F(NewOrcReaderTest, OrcLazySkipsNonPredicateColumnsWhenFilterEliminatesBatch) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32EqualsExpr>(0, 999)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(block.get_by_position(0).column->size(), 0);
    EXPECT_EQ(block.get_by_position(1).column->size(), 0);
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, ROW_COUNT);
}

TEST_F(NewOrcReaderTest, ConjunctFilterDoesNotDecodeDuplicateColumnsTwice) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block({schema[0]});

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 2)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 3);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    ASSERT_EQ(ids.size(), 3);
    EXPECT_EQ(ids.get_element(0), 3);
    EXPECT_EQ(ids.get_element(1), 4);
    EXPECT_EQ(ids.get_element(2), 5);
}

TEST_F(NewOrcReaderTest, OrcLazyDecodesSelectedComplexNonPredicateRows) {
    const auto complex_file_path = (_test_dir / "predicate_first_complex.orc").string();
    write_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block({schema[0], schema[1], schema[2]});

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1), field_projection(2)};
    request->local_positions = {{format::LocalColumnId(0), format::LocalIndex(0)},
                                {format::LocalColumnId(1), format::LocalIndex(1)},
                                {format::LocalColumnId(2), format::LocalIndex(2)}};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableStructChildInt32GreaterThanExpr>(0, schema[0].type, "a", 15)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 2);

    const auto& struct_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& struct_column =
            assert_cast<const ColumnStruct&>(struct_nullable.get_nested_column());
    const auto& struct_a = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(struct_column.get_column(0)).get_nested_column());
    ASSERT_EQ(struct_a.size(), 2);
    EXPECT_EQ(struct_a.get_element(0), 20);
    EXPECT_EQ(struct_a.get_element(1), 30);

    const auto& array_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& array_column = assert_cast<const ColumnArray&>(array_nullable.get_nested_column());
    ASSERT_EQ(array_column.get_offsets().size(), 2);
    EXPECT_EQ(array_column.get_offsets()[0], 0);
    EXPECT_EQ(array_column.get_offsets()[1], 2);
    const auto& array_values = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(array_column.get_data()).get_nested_column());
    ASSERT_EQ(array_values.size(), 2);
    EXPECT_EQ(array_values.get_element(0), 2);
    EXPECT_EQ(array_values.get_element(1), 3);

    const auto& map_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& map_column = assert_cast<const ColumnMap&>(map_nullable.get_nested_column());
    ASSERT_EQ(map_column.get_offsets().size(), 2);
    EXPECT_EQ(map_column.get_offsets()[0], 0);
    EXPECT_EQ(map_column.get_offsets()[1], 1);
    const auto& map_keys = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(map_column.get_keys()).get_nested_column());
    const auto& map_values = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(map_column.get_values()).get_nested_column());
    ASSERT_EQ(map_keys.size(), 1);
    ASSERT_EQ(map_values.size(), 1);
    EXPECT_EQ(map_keys.get_data_at(0).to_string(), "c");
    EXPECT_EQ(map_values.get_element(0), 300);
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 1);
}

TEST_F(NewOrcReaderTest, OrcLazySupportsNestedPredicateProjection) {
    const auto complex_file_path = (_test_dir / "predicate_nested_projection.orc").string();
    write_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    DataTypes projected_child_types {schema[0].children[0].type};
    Strings projected_child_names {schema[0].children[0].name};
    auto projected_struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(projected_child_types, projected_child_names));

    Block block;
    block.insert({projected_struct_type->create_column(), projected_struct_type, schema[0].name});
    block.insert({schema[1].type->create_column(), schema[1].type, schema[1].name});
    block.insert({schema[2].type->create_column(), schema[2].type, schema[2].name});

    auto request = std::make_shared<format::FileScanRequest>();
    auto struct_projection = make_projection(schema[0], false);
    struct_projection.children.push_back(make_projection(schema[0].children[0]));
    request->predicate_columns = {std::move(struct_projection)};
    request->non_predicate_columns = {field_projection(1), field_projection(2)};
    request->local_positions = {{format::LocalColumnId(0), format::LocalIndex(0)},
                                {format::LocalColumnId(1), format::LocalIndex(1)},
                                {format::LocalColumnId(2), format::LocalIndex(2)}};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableStructChildInt32GreaterThanExpr>(0, schema[0].type, "a", 15)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 2);

    const auto& struct_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& struct_column =
            assert_cast<const ColumnStruct&>(struct_nullable.get_nested_column());
    const auto& struct_a = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(struct_column.get_column(0)).get_nested_column());
    expect_int32_values(struct_a, {20, 30});

    const auto& map_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& map_column = assert_cast<const ColumnMap&>(map_nullable.get_nested_column());
    ASSERT_EQ(map_column.get_offsets().size(), 2);
    EXPECT_EQ(map_column.get_offsets()[0], 0);
    EXPECT_EQ(map_column.get_offsets()[1], 1);
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 1);
}

TEST_F(NewOrcReaderTest, OrcLazyDecodesSelectedDeepNestedComplexRows) {
    const auto complex_file_path = (_test_dir / "predicate_first_deep_complex.orc").string();
    write_deep_nested_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->local_positions = {{format::LocalColumnId(0), format::LocalIndex(0)},
                                {format::LocalColumnId(1), format::LocalIndex(1)}};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 2)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 2);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    expect_int32_values(ids, {3, 4});

    expect_deep_nested_column(*block.get_by_position(1).column, {false, false}, {2, 3},
                              {"row3_left", "row3_right", "row4"}, {1, 3, 4},
                              {"row3_left_key", "row3_right_a", "row3_right_empty", "row4_key"},
                              {1, 3, 3, 4}, {30, 31, 32, 40},
                              {"thirty", "thirty_one", "thirty_two", "forty"});
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 2);
}

TEST_F(NewOrcReaderTest, DeleteConjunctFiltersRows) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->delete_conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32EqualsExpr>(0, 3)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 4);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    const auto& values_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& values = assert_cast<const ColumnString&>(values_nullable.get_nested_column());
    EXPECT_EQ(ids.get_element(0), 1);
    EXPECT_EQ(ids.get_element(1), 2);
    EXPECT_EQ(ids.get_element(2), 4);
    EXPECT_EQ(ids.get_element(3), 5);
    EXPECT_EQ(values.get_data_at(0).to_string(), "one");
    EXPECT_EQ(values.get_data_at(2).to_string(), "four");
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 1);
}

TEST_F(NewOrcReaderTest, DeleteConjunctFallsBackWhenItReferencesNonDecodedColumn) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block = build_file_block(schema);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->local_positions = {{format::LocalColumnId(0), format::LocalIndex(0)},
                                {format::LocalColumnId(1), format::LocalIndex(1)}};
    request->delete_conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStringCastToStringGreaterThanExpr>(
                    1, remove_nullable(schema[1].type), "o", "value")));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 2);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    const auto& values_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& values = assert_cast<const ColumnString&>(values_nullable.get_nested_column());
    EXPECT_EQ(ids.get_element(0), 4);
    EXPECT_EQ(ids.get_element(1), 5);
    EXPECT_EQ(values.get_data_at(0).to_string(), "four");
    EXPECT_EQ(values.get_data_at(1).to_string(), "five");
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 0);
}

TEST_F(NewOrcReaderTest, DeletePredicateFiltersRowPositions) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    std::vector<format::ColumnDefinition> block_schema {
            schema[0], schema[1], format::orc::OrcReader::row_position_column_definition()};
    Block block = build_file_block(block_schema);

    static const std::vector<int64_t> deleted_rows {1, 3};
    auto delete_predicate = std::make_shared<format::DeletePredicate>(deleted_rows);
    delete_predicate->add_child(TableSlotRef::create_shared(
            2, 2, -1, std::make_shared<DataTypeInt64>(), format::ROW_POSITION_COLUMN_NAME));

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(row_position_column_id)};
    request->non_predicate_columns = {field_projection(0), field_projection(1)};
    request->local_positions = {
            {format::LocalColumnId(0), format::LocalIndex(0)},
            {format::LocalColumnId(1), format::LocalIndex(1)},
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(2)}};
    request->delete_conjuncts.push_back(VExprContext::create_shared(std::move(delete_predicate)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 3);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    const auto& values_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& values = assert_cast<const ColumnString&>(values_nullable.get_nested_column());
    const auto& row_positions = int64_data_column(*block.get_by_position(2).column);
    EXPECT_EQ(ids.get_element(0), 1);
    EXPECT_EQ(ids.get_element(1), 3);
    EXPECT_EQ(ids.get_element(2), 5);
    EXPECT_EQ(values.get_data_at(0).to_string(), "one");
    EXPECT_EQ(values.get_data_at(1).to_string(), "three");
    EXPECT_EQ(values.get_data_at(2).to_string(), "five");
    EXPECT_EQ(row_positions.get_element(0), 0);
    EXPECT_EQ(row_positions.get_element(1), 2);
    EXPECT_EQ(row_positions.get_element(2), 4);
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 0);
}

TEST_F(NewOrcReaderTest, SargConjunctPrunesStripesByStatistics) {
    const auto multi_stripe_file_path = (_test_dir / "multi_stripe.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }
    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

// A split window covering only the first stripe must return exactly that stripe's rows.
TEST_F(NewOrcReaderTest, SplitRangeSelectsOnlyFirstStripe) {
    const auto multi_stripe_file_path = (_test_dir / "split_first_stripe.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);
    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_EQ(layout.size(), 2);

    // Window [stripe0.offset, stripe1.offset) covers only the first stripe.
    auto reader =
            create_reader_with_range(multi_stripe_file_path, static_cast<int64_t>(layout[0].offset),
                                     static_cast<int64_t>(layout[1].offset - layout[0].offset));
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }
    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1);
    EXPECT_EQ(result_ids.back(), 200);
}

TEST_F(NewOrcReaderTest, SplitRangeSelectsOnlySecondStripe) {
    const auto multi_stripe_file_path = (_test_dir / "split_second_stripe.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);
    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_EQ(layout.size(), 2);

    // Window [stripe1.offset, stripe1.offset + stripe1.length) covers only the second stripe.
    auto reader =
            create_reader_with_range(multi_stripe_file_path, static_cast<int64_t>(layout[1].offset),
                                     static_cast<int64_t>(layout[1].length));
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }
    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
}

// A SARG that prunes the first stripe must not count the out-of-split first stripe in the
// filtered statistics: only the in-split stripe is considered, so nothing is pruned.
TEST_F(NewOrcReaderTest, SplitRangeWithSargStaysWithinSplit) {
    const auto multi_stripe_file_path = (_test_dir / "split_sarg_within.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);
    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_EQ(layout.size(), 2);

    // Restrict to the second stripe (ids 1000..1199). id > 500 keeps every in-split row.
    auto reader =
            create_reader_with_range(multi_stripe_file_path, static_cast<int64_t>(layout[1].offset),
                                     static_cast<int64_t>(layout[1].length));
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }
    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    // The out-of-split first stripe must not be counted as filtered.
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SplitRangeCoveringNoStripeReturnsNoRows) {
    const auto multi_stripe_file_path = (_test_dir / "split_no_stripe.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);
    const auto layout = get_orc_stripe_layout(multi_stripe_file_path);
    ASSERT_EQ(layout.size(), 2);

    // A one-byte window just before the first stripe covers no stripe offset.
    const int64_t window_start =
            layout[0].offset > 0 ? static_cast<int64_t>(layout[0].offset) - 1 : 0;
    auto reader = create_reader_with_range(multi_stripe_file_path, window_start, 1);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t total_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        total_rows += rows;
    }
    EXPECT_EQ(total_rows, 0);
    EXPECT_TRUE(eof);
}

TEST_F(NewOrcReaderTest, WholeFileWhenRangeSizeNegative) {
    const auto multi_stripe_file_path = (_test_dir / "split_whole_file.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    // range_size == -1 is the unset sentinel: the reader must scan the whole file.
    auto reader = create_reader_with_range(multi_stripe_file_path, 0, -1);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }
    ASSERT_EQ(result_ids.size(), 400);
    EXPECT_EQ(result_ids.front(), 1);
    EXPECT_EQ(result_ids.back(), 1199);
}

TEST_F(NewOrcReaderTest, ClosePublishesReaderStatisticsToRuntimeProfile) {
    const auto multi_stripe_file_path = (_test_dir / "profile_sarg_pruning.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path, {1, 1000, 2000});
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 3);

    RuntimeProfile profile("new_orc_reader_profile");
    io::FileReaderStats file_reader_stats;
    auto io_ctx = std::make_shared<io::IOContext>();
    io_ctx->file_reader_stats = &file_reader_stats;
    auto reader = create_reader_for_path(multi_stripe_file_path, &profile, io_ctx);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32LessThanExpr>(0, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }
    ASSERT_EQ(result_rows, 200);
    ASSERT_TRUE(reader->close().ok());

    ASSERT_NE(profile.get_counter("OrcRowGroupsFiltered"), nullptr);
    ASSERT_NE(profile.get_counter("OrcRowGroupsFilteredByMinMax"), nullptr);
    ASSERT_NE(profile.get_counter("OrcRowGroupsReadNum"), nullptr);
    ASSERT_NE(profile.get_counter("OrcFilteredRowsByGroup"), nullptr);
    ASSERT_NE(profile.get_counter("OrcFilteredRowsByLazyRead"), nullptr);
    ASSERT_NE(profile.get_counter("OrcFilteredBytes"), nullptr);
    ASSERT_NE(profile.get_counter("OrcFileNum"), nullptr);
    const std::array<std::string_view, 13> orc_reader_metric_counters {
            "ReaderCall",
            "ReaderInclusiveLatencyUs",
            "DecompressionCall",
            "DecompressionLatencyUs",
            "DecodingCall",
            "DecodingLatencyUs",
            "ByteDecodingCall",
            "ByteDecodingLatencyUs",
            "IOCount",
            "IOBlockingLatencyUs",
            "SelectedRowGroupCount",
            "EvaluatedRowGroupCount",
            "ReadRowCount",
    };
    for (const auto counter_name : orc_reader_metric_counters) {
        ASSERT_NE(profile.get_counter(std::string(counter_name)), nullptr) << counter_name;
    }
    EXPECT_EQ(profile.get_counter("OrcRowGroupsFiltered")->value(), 2);
    EXPECT_EQ(profile.get_counter("OrcRowGroupsFilteredByMinMax")->value(), 2);
    EXPECT_EQ(profile.get_counter("OrcRowGroupsReadNum")->value(), 1);
    EXPECT_EQ(profile.get_counter("SelectedRowGroupCount")->value(), 1);
    EXPECT_EQ(profile.get_counter("EvaluatedRowGroupCount")->value(), 3);
    EXPECT_EQ(profile.get_counter("OrcFilteredRowsByGroup")->value(), 400);
    EXPECT_EQ(profile.get_counter("OrcFilteredRowsByLazyRead")->value(), 0);
    EXPECT_GT(profile.get_counter("OrcFilteredBytes")->value(), 0);
    EXPECT_EQ(profile.get_counter("OrcFileNum")->value(), 1);
    EXPECT_EQ(profile.get_counter("ReadRowCount")->value(),
              static_cast<int64_t>(file_reader_stats.read_rows));
}

TEST_F(NewOrcReaderTest, ProfileKeepsPruningCountersBelowOrcReader) {
    RuntimeProfile profile("new_orc_reader_hierarchy_profile");
    auto reader = create_reader(&profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    TRuntimeProfileTree tree;
    profile.to_thrift(&tree, 3);
    ASSERT_FALSE(tree.nodes.empty());
    const auto& children = tree.nodes.front().child_counters_map;
    ASSERT_TRUE(children.contains("OrcReader"));
    EXPECT_TRUE(children.at("OrcReader").contains("OrcRowGroupsFiltered"));
    EXPECT_TRUE(children.at("OrcReader").contains("OrcRowGroupsReadNum"));
    EXPECT_TRUE(children.at("OrcReader").contains("OrcFilteredRowsByGroup"));
}

void expect_footer_counter_isolation(RuntimeProfile* profile, format::orc::OrcReader* orc_reader,
                                     const format::parquet::ParquetProfile& parquet_profile) {
    auto* orc_reads = orc_reader->_orc_profile.file_footer_read_calls;
    auto* orc_hits = orc_reader->_orc_profile.file_footer_cache_hits;
    EXPECT_NE(orc_reads, parquet_profile.file_footer_read_calls);
    EXPECT_NE(orc_hits, parquet_profile.file_footer_hit_cache);
    // A shared scanner profile must keep both formats' deltas regardless of registration order.
    COUNTER_UPDATE(orc_reads, 3);
    COUNTER_UPDATE(orc_hits, 5);
    COUNTER_UPDATE(parquet_profile.file_footer_read_calls, 7);
    COUNTER_UPDATE(parquet_profile.file_footer_hit_cache, 11);
    EXPECT_EQ(orc_reads->value(), 3);
    EXPECT_EQ(orc_hits->value(), 5);
    EXPECT_EQ(parquet_profile.file_footer_read_calls->value(), 7);
    EXPECT_EQ(parquet_profile.file_footer_hit_cache->value(), 11);
    TRuntimeProfileTree tree;
    profile->to_thrift(&tree, 3);
    ASSERT_FALSE(tree.nodes.empty());
    const auto& children = tree.nodes.front().child_counters_map;
    EXPECT_TRUE(children.at("OrcReader").contains("OrcFileFooterReadCalls"));
    EXPECT_TRUE(children.at("OrcReader").contains("OrcFileFooterHitCache"));
    EXPECT_TRUE(children.at("ParquetReader").contains("FileFooterReadCalls"));
    EXPECT_TRUE(children.at("ParquetReader").contains("FileFooterHitCache"));
}

TEST_F(NewOrcReaderTest, ProfileCountersStayIsolatedWhenParquetInitializesFirst) {
    RuntimeProfile profile("parquet_then_orc_profile");
    format::parquet::ParquetProfile parquet_profile;
    parquet_profile.init(&profile);
    auto reader = create_reader(&profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    ASSERT_NE(profile.get_counter("OrcRowGroupsFiltered"), nullptr);
    ASSERT_NE(profile.get_counter("RowGroupsFiltered"), nullptr);
    EXPECT_NE(profile.get_counter("OrcRowGroupsFiltered"),
              profile.get_counter("RowGroupsFiltered"));
    expect_footer_counter_isolation(&profile, reader.get(), parquet_profile);
}

TEST_F(NewOrcReaderTest, ProfileCountersStayIsolatedWhenOrcInitializesFirst) {
    RuntimeProfile profile("orc_then_parquet_profile");
    auto reader = create_reader(&profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    format::parquet::ParquetProfile parquet_profile;
    parquet_profile.init(&profile);

    ASSERT_NE(profile.get_counter("OrcRowGroupsFiltered"), nullptr);
    ASSERT_NE(profile.get_counter("RowGroupsFiltered"), nullptr);
    EXPECT_NE(profile.get_counter("OrcRowGroupsFiltered"),
              profile.get_counter("RowGroupsFiltered"));
    expect_footer_counter_isolation(&profile, reader.get(), parquet_profile);
}

TEST_F(NewOrcReaderTest, DisableOrcFilterByMinMaxKeepsRowGroupProfileZero) {
    const auto multi_stripe_file_path = (_test_dir / "profile_minmax_disabled.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path, {1, 1000, 2000});
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 3);

    RuntimeProfile profile("new_orc_reader_profile_minmax_disabled");
    auto reader = create_reader_for_path(multi_stripe_file_path, &profile);
    TQueryOptions query_options;
    query_options.__set_enable_orc_filter_by_min_max(false);
    query_options.__set_enable_orc_lazy_mat(false);
    RuntimeState state {query_options, TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32LessThanExpr>(0, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }
    ASSERT_EQ(result_rows, 200);
    ASSERT_TRUE(reader->close().ok());

    ASSERT_NE(profile.get_counter("SelectedRowGroupCount"), nullptr);
    ASSERT_NE(profile.get_counter("EvaluatedRowGroupCount"), nullptr);
    ASSERT_NE(profile.get_counter("OrcRowGroupsFilteredByMinMax"), nullptr);
    EXPECT_EQ(profile.get_counter("SelectedRowGroupCount")->value(), 0);
    EXPECT_EQ(profile.get_counter("EvaluatedRowGroupCount")->value(), 0);
    EXPECT_EQ(profile.get_counter("OrcRowGroupsFilteredByMinMax")->value(), 0);
}

TEST_F(NewOrcReaderTest, SargConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_conjunct_pruning.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    std::vector<format::ColumnDefinition> block_schema {schema[1], schema[0]};
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(1), field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(1, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block(block_schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargLiteralOnLeftConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_literal_on_left.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableGreaterThanExpr<TYPE_INT>>(
                    0, remove_nullable(schema[0].type), Field::create_field<TYPE_INT>(500), "id",
                    true)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargRuntimeFilterWrapperConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_runtime_filter_wrapper.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    auto impl = std::make_shared<NullableGreaterThanExpr<TYPE_INT>>(
            0, remove_nullable(schema[0].type), Field::create_field<TYPE_INT>(500), "id");
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<RuntimeFilterWrapperExpr>(std::move(impl))));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDirectInCompoundMaterializesLiteralsOnce) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_direct_in_prepared_once.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    constexpr int32_t in_list_size = 1024;
    for (const auto shape : {DirectInPredicateShape::AND, DirectInPredicateShape::OR}) {
        SCOPED_TRACE(shape == DirectInPredicateShape::AND ? "AND" : "OR");
        DirectInScanResult enabled;
        DirectInScanResult disabled;
        ASSERT_TRUE(scan_direct_in_filter(multi_stripe_file_path, in_list_size, true, in_list_size,
                                          shape, &enabled)
                            .ok());
        ASSERT_TRUE(scan_direct_in_filter(multi_stripe_file_path, in_list_size, false, in_list_size,
                                          shape, &disabled)
                            .ok());

        EXPECT_EQ(enabled.begin_calls, 1);
        EXPECT_EQ(enabled.prepare_literals_calls, 1);
        EXPECT_EQ(enabled.filtered_row_groups, 1);
        EXPECT_EQ(enabled.filtered_row_groups_by_min_max, 1);
        EXPECT_EQ(disabled.begin_calls, 0);
        EXPECT_EQ(disabled.prepare_literals_calls, 0);
        EXPECT_EQ(disabled.filtered_row_groups, 0);
        EXPECT_EQ(disabled.filtered_row_groups_by_min_max, 0);
        ASSERT_EQ(enabled.ids, disabled.ids);
        ASSERT_EQ(enabled.ids.size(), 200);
        EXPECT_EQ(enabled.ids.front(), 1000);
        EXPECT_EQ(enabled.ids.back(), 1199);
    }
}

TEST_F(NewOrcReaderTest, SargDirectInNullSafeOrFallsBackBeforeLiteralConversion) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_direct_in_null_safe_or.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    constexpr int32_t in_list_size = 1024;
    DirectInScanResult enabled;
    DirectInScanResult disabled;
    ASSERT_TRUE(scan_direct_in_filter(multi_stripe_file_path, in_list_size, true, in_list_size,
                                      DirectInPredicateShape::OR_WITH_NULL_SAFE_EQUAL, &enabled)
                        .ok());
    ASSERT_TRUE(scan_direct_in_filter(multi_stripe_file_path, in_list_size, false, in_list_size,
                                      DirectInPredicateShape::OR_WITH_NULL_SAFE_EQUAL, &disabled)
                        .ok());

    EXPECT_EQ(enabled.begin_calls, 1);
    EXPECT_EQ(enabled.prepare_literals_calls, 0);
    EXPECT_EQ(enabled.filtered_row_groups, 0);
    EXPECT_EQ(enabled.filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(disabled.begin_calls, 0);
    EXPECT_EQ(disabled.prepare_literals_calls, 0);
    EXPECT_EQ(disabled.filtered_row_groups, 0);
    EXPECT_EQ(disabled.filtered_row_groups_by_min_max, 0);
    ASSERT_EQ(enabled.ids, disabled.ids);
    ASSERT_EQ(enabled.ids.size(), 200);
    EXPECT_EQ(enabled.ids.front(), 1000);
    EXPECT_EQ(enabled.ids.back(), 1199);
}

TEST_F(NewOrcReaderTest, SargDirectInOverLimitFallsBackBeforeMaterialization) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_direct_in_over_limit.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    constexpr int32_t max_pushdown_conditions_per_column = 1024;
    constexpr int32_t in_list_size = max_pushdown_conditions_per_column + 1;
    DirectInScanResult enabled;
    DirectInScanResult disabled;
    ASSERT_TRUE(scan_direct_in_filter(multi_stripe_file_path, in_list_size, true,
                                      max_pushdown_conditions_per_column,
                                      DirectInPredicateShape::ROOT, &enabled)
                        .ok());
    ASSERT_TRUE(scan_direct_in_filter(multi_stripe_file_path, in_list_size, false,
                                      max_pushdown_conditions_per_column,
                                      DirectInPredicateShape::ROOT, &disabled)
                        .ok());

    EXPECT_EQ(enabled.begin_calls, 0);
    EXPECT_EQ(enabled.prepare_literals_calls, 0);
    EXPECT_EQ(enabled.filtered_row_groups, 0);
    EXPECT_EQ(enabled.filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(disabled.begin_calls, 0);
    EXPECT_EQ(disabled.prepare_literals_calls, 0);
    EXPECT_EQ(disabled.filtered_row_groups, 0);
    EXPECT_EQ(disabled.filtered_row_groups_by_min_max, 0);
    ASSERT_EQ(enabled.ids, disabled.ids);
    ASSERT_EQ(enabled.ids.size(), 200);
    EXPECT_EQ(enabled.ids.front(), 1000);
    EXPECT_EQ(enabled.ids.back(), 1199);
}

TEST_F(NewOrcReaderTest, SargNullAwareRuntimeFilterDoesNotPruneNullStripe) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_null_aware_runtime_filter.orc").string();
    write_two_stripe_orc_nullable_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    std::shared_ptr<HybridSetBase> filter(create_set(PrimitiveType::TYPE_INT, true));
    int32_t unmatched_value = 5000;
    filter->insert(&unmatched_value);

    auto node = make_filter_in_node(TExprNodeType::NULL_AWARE_IN_PRED);
    auto direct_in = VDirectInPredicate::create_shared(node, filter, true);
    direct_in->add_child(TableSlotRef::create_shared(0, 0, -1, schema[0].type, "id"));
    auto runtime_filter = RuntimeFilterExpr::create_shared(node, direct_in, 0.0, true, 7);
    auto runtime_filter_context = VExprContext::create_shared(std::move(runtime_filter));
    ASSERT_TRUE(runtime_filter_context->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(runtime_filter_context->open(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(std::move(runtime_filter_context));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_TRUE(ids_nullable.is_null_at(row));
        }
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
}

TEST_F(NewOrcReaderTest, SargNullSafeEqualNullConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_null_safe_equal_null.orc").string();
    write_two_stripe_orc_nullable_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32NullSafeEqualsNullExpr>(0, false)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_TRUE(ids_nullable.is_null_at(row));
        }
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargNullSafeEqualNullLiteralOnLeftConjunctPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_null_safe_equal_null_literal_on_left.orc").string();
    write_two_stripe_orc_nullable_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32NullSafeEqualsNullExpr>(0, true)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_TRUE(ids_nullable.is_null_at(row));
        }
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargIsNullConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_is_null.orc").string();
    write_two_stripe_orc_nullable_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32IsNullExpr>(0)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_TRUE(ids_nullable.is_null_at(row));
        }
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargNullSafeEqualLiteralConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_null_safe_equal_literal.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32NullSafeEqualsLiteralExpr>(0, 1000, false)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_FALSE(ids_nullable.is_null_at(row));
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 1);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargNullSafeEqualLiteralOnLeftConjunctPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_null_safe_equal_literal_on_left.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32NullSafeEqualsLiteralExpr>(0, 1000, true)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_FALSE(ids_nullable.is_null_at(row));
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 1);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargSlotToSlotNullSafeEqualDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_slot_to_slot_null_safe_equal.orc").string();
    write_multi_stripe_orc_pair_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);

    std::vector<format::ColumnDefinition> block_schema {schema[0], schema[1]};
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0), field_projection(1)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32NullSafeEqualsSlotExpr>(0, 1)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block(block_schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 400);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargPartialAndRespectsNegationContext) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_partial_and_not.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto partial_and = []() -> VExprSPtr {
        return std::make_shared<CompoundPredicateExpr>(
                TExprOpcode::COMPOUND_AND,
                VExprSPtrs {std::make_shared<NullableInt32GreaterThanExpr>(0, 500),
                            std::make_shared<NullableInt32CastToFloatGreaterThanExpr>(0, 1100.5F)});
    };
    auto verify = [&](const auto& conjunct_factory, const std::vector<int32_t>& expected_ids,
                      int64_t expected_filtered_row_groups) {
        std::array<std::vector<int32_t>, 2> result_ids;
        for (size_t run = 0; run < result_ids.size(); ++run) {
            const bool enable_filter_by_min_max = run == 0;
            auto reader = create_reader_for_path(multi_stripe_file_path);
            TQueryOptions query_options;
            query_options.__set_enable_orc_filter_by_min_max(enable_filter_by_min_max);
            RuntimeState state {query_options, TQueryGlobals()};
            ASSERT_TRUE(reader->init(&state).ok());

            std::vector<format::ColumnDefinition> schema;
            ASSERT_TRUE(reader->get_schema(&schema).ok());
            ASSERT_EQ(schema.size(), 2);

            auto request = std::make_shared<format::FileScanRequest>();
            request->predicate_columns = {field_projection(0)};
            request->conjuncts.push_back(VExprContext::create_shared(conjunct_factory()));
            ASSERT_TRUE(reader->open(request).ok());

            bool eof = false;
            while (!eof) {
                Block block = build_file_block({schema[0]});
                size_t rows = 0;
                ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                if (eof || rows == 0) {
                    continue;
                }
                const auto& ids_nullable =
                        assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
                const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
                for (size_t row = 0; row < rows; ++row) {
                    ASSERT_FALSE(ids_nullable.is_null_at(row));
                    result_ids[run].push_back(ids.get_element(row));
                }
            }

            const auto filtered_row_groups =
                    enable_filter_by_min_max ? expected_filtered_row_groups : 0;
            EXPECT_EQ(reader->reader_statistics().filtered_row_groups, filtered_row_groups);
            EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max,
                      filtered_row_groups);
            EXPECT_EQ(reader->reader_statistics().filtered_group_rows, filtered_row_groups * 200);
        }

        EXPECT_EQ(result_ids[0], expected_ids);
        EXPECT_EQ(result_ids[0], result_ids[1]);
    };

    std::vector<int32_t> expected_not_ids;
    for (int32_t id = 1; id <= 200; ++id) {
        expected_not_ids.push_back(id);
    }
    for (int32_t id = 1000; id <= 1100; ++id) {
        expected_not_ids.push_back(id);
    }
    verify(
            [&]() -> VExprSPtr {
                return std::make_shared<CompoundPredicateExpr>(TExprOpcode::COMPOUND_NOT,
                                                               VExprSPtrs {partial_and()});
            },
            expected_not_ids, 0);

    std::vector<int32_t> expected_and_ids;
    for (int32_t id = 1101; id <= 1199; ++id) {
        expected_and_ids.push_back(id);
    }
    verify(partial_and, expected_and_ids, 1);
    verify(
            [&]() -> VExprSPtr {
                auto inner_not = std::make_shared<CompoundPredicateExpr>(
                        TExprOpcode::COMPOUND_NOT, VExprSPtrs {partial_and()});
                return std::make_shared<CompoundPredicateExpr>(TExprOpcode::COMPOUND_NOT,
                                                               VExprSPtrs {std::move(inner_not)});
            },
            expected_and_ids, 1);

    std::vector<int32_t> expected_nested_ids;
    expected_nested_ids.insert(expected_nested_ids.end(), expected_not_ids.begin(),
                               expected_not_ids.begin() + 200);
    expected_nested_ids.insert(expected_nested_ids.end(), expected_and_ids.begin(),
                               expected_and_ids.end());
    verify(
            [&]() -> VExprSPtr {
                auto inner_not = std::make_shared<CompoundPredicateExpr>(
                        TExprOpcode::COMPOUND_NOT, VExprSPtrs {partial_and()});
                auto outer_and = std::make_shared<CompoundPredicateExpr>(
                        TExprOpcode::COMPOUND_AND,
                        VExprSPtrs {std::move(inner_not),
                                    std::make_shared<NullableInt32GreaterThanExpr>(0, 500)});
                return std::make_shared<CompoundPredicateExpr>(TExprOpcode::COMPOUND_NOT,
                                                               VExprSPtrs {std::move(outer_and)});
            },
            expected_nested_ids, 0);
}

TEST_F(NewOrcReaderTest, SargNullSafeEqualInsideOrDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_null_safe_equal_inside_or.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<CompoundPredicateExpr>(
                    TExprOpcode::COMPOUND_OR,
                    VExprSPtrs {std::make_shared<NullableInt32NullSafeEqualsLiteralExpr>(0, 1000,
                                                                                         false),
                                std::make_shared<NullableInt32NullSafeEqualsLiteralExpr>(0, 1001,
                                                                                         false)})));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_FALSE(ids_nullable.is_null_at(row));
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 2);
    EXPECT_EQ(result_ids[0], 1000);
    EXPECT_EQ(result_ids[1], 1001);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargNullSafeEqualInsideNestedNotDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_null_safe_equal_inside_nested_not.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    auto null_safe_equal = std::make_shared<NullableInt32NullSafeEqualsLiteralExpr>(0, 1000, false);
    auto inner_not = std::make_shared<CompoundPredicateExpr>(TExprOpcode::COMPOUND_NOT,
                                                             VExprSPtrs {null_safe_equal});
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<CompoundPredicateExpr>(
                    TExprOpcode::COMPOUND_NOT, VExprSPtrs {inner_not})));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_FALSE(ids_nullable.is_null_at(row));
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 1);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargVarcharCastToStringConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_varchar_cast_to_string.orc").string();
    write_multi_stripe_orc_varchar_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_VARCHAR);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStringCastToStringGreaterThanExpr>(
                    0, remove_nullable(schema[0].type), "m", "value")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, FooterCachePreservesLegacyFileIdentityAndAvoidsWarmReads) {
    FileMetaCache cache(1024);
    auto* env = ExecEnv::GetInstance();
    auto* previous = env->_file_meta_cache;
    env->_file_meta_cache = &cache;
    Defer restore([&] { env->_file_meta_cache = previous; });
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer stop_sync([&] { sp->disable_processing(); });
    size_t reads = 0;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "LocalFileReader::pread", [&](auto&&) { ++reads; }, &guard);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    const auto open = [&](int64_t version) {
        reads = 0;
        RuntimeProfile profile("footer-cache");
        auto reader = create_reader(&profile);
        reader->_file_description->mtime = version;
        auto status = reader->init(&state);
        EXPECT_TRUE(status.ok()) << status;
        EXPECT_EQ(reader->get_total_rows(), ROW_COUNT);
        EXPECT_TRUE(reader->close().ok());
        const auto read_calls = profile.get_counter("OrcFileFooterReadCalls")->value();
        const auto cache_hits = profile.get_counter("OrcFileFooterHitCache")->value();
        EXPECT_TRUE(reader->close().ok());
        EXPECT_EQ(profile.get_counter("OrcFileFooterReadCalls")->value(), read_calls);
        EXPECT_EQ(profile.get_counter("OrcFileFooterHitCache")->value(), cache_hits);
        return reads;
    };
    EXPECT_GT(open(1), 0);
    EXPECT_EQ(open(1), 0);
    EXPECT_GT(open(2), 0);
    EXPECT_EQ(open(2), 0);
    // V1 caches versionless files by path and size; migration preserves that existing behavior.
    EXPECT_GT(open(0), 0);
    EXPECT_EQ(open(0), 0);
    FileMetaCache disabled(0);
    env->_file_meta_cache = &disabled;
    EXPECT_GT(open(1), 0);
    EXPECT_GT(open(1), 0);
}

TEST_F(NewOrcReaderTest, DictionaryFiltersEncodedRowsBeforeExpandingLongStrings) {
    const auto path = (_test_dir / "selective_dictionary.orc").string();
    auto type = ::orc::Type::buildTypeFromString("struct<value:string,payload:bigint>");
    MemoryOutputStream stream(1024 * 1024);
    ::orc::WriterOptions writer_options;
    writer_options.setDictionaryKeySizeThreshold(1.0);
    writer_options.setRowIndexStride(1000);
    auto writer = ::orc::createWriter(*type, &stream, writer_options);
    constexpr size_t row_count = 4096;
    auto batch = writer->createRowBatch(row_count);
    auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& values = dynamic_cast<::orc::StringVectorBatch&>(*root.fields[0]);
    auto& payloads = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[1]);
    const std::string hit = "hit";
    const std::string miss(64 * 1024, 'z');
    for (size_t row = 0; row < row_count; ++row) {
        const auto& value = row % 1000 == 0 ? hit : miss;
        values.data[row] = const_cast<char*>(value.data());
        values.length[row] = value.size();
        payloads.data[row] = row;
    }
    root.numElements = values.numElements = payloads.numElements = row_count;
    writer->add(*batch);
    writer->close();
    {
        std::ofstream out(path, std::ios::binary);
        out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
    }
    for (int mode = 0; mode < 3; ++mode) {
        SCOPED_TRACE(mode);
        auto reader = create_reader_for_path(path);
        TQueryOptions options;
        options.__set_batch_size(row_count);
        options.__set_enable_orc_lazy_mat(mode == 0);
        RuntimeState state {options, TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        size_t materialized_bytes = 0;
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        if (mode != 2) {
            request->non_predicate_columns = {field_projection(1)};
        }
        request->conjuncts.push_back(VExprContext::create_shared(
                std::make_shared<NullableStringEqualsExpr>(0, remove_nullable(schema[0].type), hit,
                                                           "value", false, &materialized_bytes)));
        ASSERT_TRUE(reader->open(request).ok());
        if (mode == 2) {
            schema.resize(1);
        }
        auto cache_context = std::make_shared<ConditionCacheContext>();
        cache_context->is_hit = false;
        cache_context->filter_result = std::make_shared<std::vector<bool>>(3, false);
        reader->set_condition_cache_context(cache_context);
        bool eof = false;
        std::vector<int64_t> actual;
        while (!eof) {
            Block block = build_file_block(schema);
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            for (size_t row = 0; row < rows; ++row) {
                EXPECT_EQ(block.get_by_position(0).column->get_data_at(row).to_string(), hit);
                if (mode != 2) {
                    actual.push_back(
                            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                                    .get_nested_column()
                                    .get_int(row));
                } else {
                    actual.push_back(0);
                }
            }
        }
        EXPECT_EQ(actual, mode == 2 ? std::vector<int64_t>(5, 0)
                                    : std::vector<int64_t>({0, 1000, 2000, 3000, 4000}));
        // Evaluating two dictionary values is bounded; expanding 4091 rejected strings is not.
        EXPECT_LE(materialized_bytes, miss.size() + 1024);
        EXPECT_EQ(*cache_context->filter_result, (std::vector<bool> {true, true, false}));
    }
}

TEST_F(NewOrcReaderTest, DictionaryRejectsAbsentValuesWithoutRowDecoding) {
    const auto path = (_test_dir / "dictionary_absent.orc").string();
    write_string_filter_orc_file(path, true);
    auto reader = create_reader_for_path(path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    // 'mm' lies inside the stripe min/max ['aa', 'zz'], but outside its dictionary.
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStringEqualsExpr>(
                    0, remove_nullable(schema[0].type), "mm", "value")));
    ASSERT_TRUE(reader->open(request).ok());
    size_t decode_calls = 0;
    ScopedDebugPoint count_decode("OrcReader::_decode_column", [&] { ++decode_calls; });
    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(decode_calls, 0);
}

TEST_F(NewOrcReaderTest, DictionaryNamesPreservePhysicalColumnIdentity) {
    for (const bool nested_first : {false, true}) {
        for (const std::string root_name : {"a.b", "unambiguous.name"}) {
            SCOPED_TRACE(fmt::format("nested_first={}, root_name={}", nested_first, root_name));
            const auto path = (_test_dir / "dictionary_name_collision.orc").string();
            write_dictionary_name_collision_file(path, nested_first, root_name);
            RuntimeProfile profile("dictionary-name-identity");
            auto reader = create_reader_for_path(path, &profile);
            TQueryOptions options;
            options.__set_enable_orc_filter_by_min_max(false);
            options.__set_enable_orc_lazy_mat(false);
            RuntimeState state {options, TQueryGlobals()};
            ASSERT_TRUE(reader->init(&state).ok());
            std::vector<format::ColumnDefinition> schema;
            ASSERT_TRUE(reader->get_schema(&schema).ok());
            const int root_index = nested_first ? 1 : 0;
            const int parent_index = nested_first ? 0 : 1;
            auto request = std::make_shared<format::FileScanRequest>();
            request->predicate_columns = {field_projection(root_index)};
            request->non_predicate_columns = {field_projection(parent_index)};
            // Both roots must be projected: the SDK can otherwise omit the nested dictionary.
            request->conjuncts.push_back(
                    VExprContext::create_shared(std::make_shared<NullableStringEqualsExpr>(
                            0, remove_nullable(schema[root_index].type), "hit", root_name)));
            ASSERT_TRUE(reader->open(request).ok());
            size_t total_rows = 0;
            bool eof = false;
            while (!eof) {
                Block block = build_file_block({schema[root_index], schema[parent_index]});
                size_t rows = 0;
                ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                total_rows += rows;
                for (size_t row = 0; row < rows; ++row) {
                    const auto& values =
                            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
                    EXPECT_FALSE(values.is_null_at(row));
                    EXPECT_EQ(values.get_nested_column().get_data_at(row).to_string(), "hit");
                }
            }
            EXPECT_EQ(total_rows, 64);
            // Unambiguous dotted names must keep dictionary pruning available.
            if (root_name != "a.b" || nested_first) {
                EXPECT_GT(profile.get_counter("DictionaryValuesEvaluated")->value(), 0);
            }
        }
    }
}

TEST_F(NewOrcReaderTest, DictionaryRejectsMalformedOffsetsBeforePruning) {
    const auto path = (_test_dir / "dictionary_invalid_offsets.orc").string();
    write_string_filter_orc_file(path, true);
    const std::vector<std::vector<int64_t>> invalid_offsets {
            {},
            {-1},
            {1, 2},
            {0, 2, 1},
            {0, -1},
            {0, 1024 * 1024},
            {0, std::numeric_limits<int64_t>::max()}};
    for (const auto& offsets : invalid_offsets) {
        SCOPED_TRACE(testing::PrintToString(offsets));
        auto reader = create_reader_for_path(path);
        TQueryOptions options;
        options.__set_enable_orc_filter_by_min_max(false);
        options.__set_enable_orc_lazy_mat(false);
        RuntimeState state {options, TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        request->conjuncts.push_back(
                VExprContext::create_shared(std::make_shared<NullableStringEqualsExpr>(
                        0, remove_nullable(schema[0].type), "mm", "value")));
        ASSERT_TRUE(reader->open(request).ok());
        ScopedDebugPoint corrupt_dictionary(
                "OrcReader::dictionary_loaded", [&](::orc::StringDictionary* dictionary) {
                    dictionary->dictionaryOffset.resize(offsets.size());
                    std::ranges::copy(offsets, dictionary->dictionaryOffset.data());
                });
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        bool eof = false;
        const auto status = reader->get_block(&block, &rows, &eof);
        ASSERT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
        EXPECT_NE(status.to_string().find("dictionary offsets"), std::string::npos);
        EXPECT_EQ(rows, 0);
    }
}

TEST_F(NewOrcReaderTest, DictionaryKeepsNullSafeMatches) {
    const auto path = (_test_dir / "dictionary_nullable.orc").string();
    write_string_filter_orc_file(path, true, true);
    RuntimeProfile profile("nullable-dictionary");
    auto reader = create_reader_for_path(path, &profile);
    TQueryOptions options;
    options.__set_enable_orc_filter_by_min_max(false);
    RuntimeState state {options, TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    reader->set_batch_size(1);
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStringEqualsExpr>(
                    0, remove_nullable(schema[0].type), "", "value", true)));
    ASSERT_TRUE(reader->open(request).ok());
    bool eof = false;
    size_t total_rows = 0;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        total_rows += rows;
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_TRUE(block.get_by_position(0).column->is_null_at(row));
        }
    }
    EXPECT_EQ(total_rows, 1);
    EXPECT_EQ(profile.get_counter("DictionaryStripesFiltered")->value(), 0);
    EXPECT_EQ(profile.get_counter("DictionaryValuesEvaluated")->value(), 3);
}

TEST_F(NewOrcReaderTest, DictionaryPruningRespectsDirectEncodingAndPredicateFence) {
    for (const bool dictionary : {false, true}) {
        const auto path =
                (_test_dir / (dictionary ? "dictionary_fence.orc" : "direct.orc")).string();
        write_string_filter_orc_file(path, dictionary);
        auto reader = create_reader_for_path(path);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        request->non_predicate_columns = {field_projection(1)};
        request->metadata_pruning_safe_conjunct_count = dictionary ? 0 : 1;
        request->conjuncts.push_back(
                VExprContext::create_shared(std::make_shared<NullableStringEqualsExpr>(
                        0, remove_nullable(schema[0].type), "mm", "value")));
        ASSERT_TRUE(reader->open(request).ok());
        size_t decode_calls = 0;
        ScopedDebugPoint count_decode("OrcReader::_decode_column", [&] { ++decode_calls; });
        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        EXPECT_TRUE(eof);
        EXPECT_EQ(rows, 0);
        EXPECT_GT(decode_calls, 0);
    }
}

TEST_F(NewOrcReaderTest, LazyPredicateColumnsAreDecodedOncePerBatch) {
    const auto path = (_test_dir / "lazy_direct_strings.orc").string();
    write_string_filter_orc_file(path, false);
    auto reader = create_reader_for_path(path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    reader->set_batch_size(16);
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStringEqualsExpr>(
                    0, remove_nullable(schema[0].type), "aa", "value")));
    ASSERT_TRUE(reader->open(request).ok());
    size_t decode_calls = 0;
    ScopedDebugPoint count_decode("OrcReader::_decode_column", [&] { ++decode_calls; });
    size_t total_rows = 0;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        total_rows += rows;
        if (rows > 0) {
            const auto& payloads = assert_cast<const ColumnString&>(
                    assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                            .get_nested_column());
            EXPECT_EQ(payloads.get_data_at(0).to_string(), std::string(2048, 'p'));
        }
    }
    EXPECT_EQ(total_rows, 32);
    // Four physical batches, each converting one predicate and one follower column.
    EXPECT_EQ(decode_calls, 8);
}

TEST_F(NewOrcReaderTest, SargStringEqualsKeepsMatchingHiveDictRows) {
    const auto fixture_path = find_repo_file(
            "docker/thirdparties/docker-compose/hive/scripts/preinstalled_data/"
            "orc_table/test_string_dict_filter_orc/test_string_dict_filter.orc");
    ASSERT_TRUE(std::filesystem::exists(fixture_path));

    auto reader = create_reader_for_path(fixture_path.string());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 9);
    EXPECT_EQ(schema[2].name, "o_orderstatus");
    EXPECT_EQ(remove_nullable(schema[2].type)->get_primitive_type(), TYPE_STRING);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(2)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStringEqualsExpr>(
                    0, remove_nullable(schema[2].type), "F", schema[2].name)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<std::string> statuses;
    while (!eof) {
        Block block = build_file_block({schema[2]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& status_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& status_values =
                assert_cast<const ColumnString&>(status_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_FALSE(status_nullable.is_null_at(row));
            statuses.push_back(status_values.get_data_at(row).to_string());
        }
    }

    ASSERT_EQ(statuses.size(), 2);
    EXPECT_EQ(statuses[0], "F");
    EXPECT_EQ(statuses[1], "F");
}

TEST_F(NewOrcReaderTest, SargBinaryVarbinaryLiteralConjunctPrunesRowGroups) {
    const auto multi_stripe_file_path =
            (_test_dir / "binary_varbinary_literal_conjunct_sarg.orc").string();
    write_multi_stripe_orc_binary_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_VARBINARY);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<SargOnlyStringEqualsVarbinaryLiteralExpr>(
                    0, std::make_shared<DataTypeVarbinary>(), "zzz_1000", "value")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 50);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargExceptionsFallBackToResidualScan) {
    const auto valid_file_path = (_test_dir / "sarg_build_exception.orc").string();
    const auto corrupt_statistics_file_path = (_test_dir / "sarg_corrupt_statistics.orc").string();
    write_multi_stripe_orc_binary_file(valid_file_path);
    write_multi_stripe_orc_binary_file(corrupt_statistics_file_path);
    const auto valid_stripe_layout = get_orc_stripe_layout(valid_file_path);
    const auto corrupt_statistics_stripe_layout =
            get_orc_stripe_layout(corrupt_statistics_file_path);
    ASSERT_EQ(valid_stripe_layout.size(), 2);
    ASSERT_EQ(corrupt_statistics_stripe_layout.size(), 2);
    ASSERT_TRUE(corrupt_orc_stripe_statistics(corrupt_statistics_file_path));

    auto scan_first_stripe = [&](const std::string& file_path, const OrcStripeLayout& stripe,
                                 bool enable_filter_by_min_max, bool add_real_residual_filter,
                                 std::vector<std::string>* result_values, Status* open_status) {
        auto reader = create_reader_with_range(file_path, static_cast<int64_t>(stripe.offset),
                                               static_cast<int64_t>(stripe.length));
        TQueryOptions query_options;
        query_options.__set_enable_orc_filter_by_min_max(enable_filter_by_min_max);
        RuntimeState state {query_options, TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        ASSERT_EQ(schema.size(), 2);

        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        request->conjuncts.push_back(VExprContext::create_shared(
                std::make_shared<SargOnlyStringEqualsVarbinaryLiteralExpr>(
                        0, std::make_shared<DataTypeVarbinary>(), "zzz_1000", "value")));
        if (add_real_residual_filter) {
            request->conjuncts.push_back(
                    VExprContext::create_shared(std::make_shared<NullableStringEqualsExpr>(
                            0, remove_nullable(schema[0].type), "aaa_1050", "value")));
        }
        *open_status = reader->open(request);
        if (!open_status->ok()) {
            return;
        }

        bool eof = false;
        while (!eof) {
            Block block = build_file_block({schema[0]});
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            if (eof || rows == 0) {
                continue;
            }
            const auto& values_nullable =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
            const auto& values =
                    assert_cast<const ColumnVarbinary&>(values_nullable.get_nested_column());
            for (size_t row = 0; row < rows; ++row) {
                ASSERT_FALSE(values_nullable.is_null_at(row));
                result_values->push_back(values.get_data_at(row).to_string());
            }
        }

        EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
        EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
        EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
        ASSERT_TRUE(reader->close().ok());
    };

    std::vector<std::string> without_sarg;
    Status without_sarg_open_status;
    scan_first_stripe(corrupt_statistics_file_path, corrupt_statistics_stripe_layout[0], false,
                      false, &without_sarg, &without_sarg_open_status);
    ASSERT_TRUE(without_sarg_open_status.ok()) << without_sarg_open_status;
    ASSERT_EQ(without_sarg.size(), 200);
    EXPECT_EQ(without_sarg.front(), "aaa_1000");
    EXPECT_EQ(without_sarg.back(), "aaa_1199");

    int injection_count = 0;
    std::vector<std::string> after_build_failure;
    Status build_failure_open_status;
    {
        ScopedDebugPoint debug_point(
                "OrcReader._init_search_argument_from_local_filters.inject_failure", [&]() {
                    ++injection_count;
                    throw std::runtime_error("injected ORC SARG build failure");
                });
        scan_first_stripe(valid_file_path, valid_stripe_layout[0], true, false,
                          &after_build_failure, &build_failure_open_status);
    }
    EXPECT_EQ(injection_count, 1);
    ASSERT_TRUE(build_failure_open_status.ok()) << build_failure_open_status;
    EXPECT_EQ(after_build_failure, without_sarg);

    std::vector<std::string> after_evaluation_failure;
    Status evaluation_failure_open_status;
    scan_first_stripe(corrupt_statistics_file_path, corrupt_statistics_stripe_layout[0], true,
                      false, &after_evaluation_failure, &evaluation_failure_open_status);
    ASSERT_TRUE(evaluation_failure_open_status.ok()) << evaluation_failure_open_status;
    EXPECT_EQ(after_evaluation_failure, without_sarg);

    std::vector<std::string> residual_without_sarg;
    Status residual_without_sarg_open_status;
    scan_first_stripe(corrupt_statistics_file_path, corrupt_statistics_stripe_layout[0], false,
                      true, &residual_without_sarg, &residual_without_sarg_open_status);
    ASSERT_TRUE(residual_without_sarg_open_status.ok()) << residual_without_sarg_open_status;
    const std::vector<std::string> expected_residual_values = {"aaa_1050"};
    EXPECT_EQ(residual_without_sarg, expected_residual_values);

    std::vector<std::string> residual_after_evaluation_failure;
    Status residual_evaluation_failure_open_status;
    scan_first_stripe(corrupt_statistics_file_path, corrupt_statistics_stripe_layout[0], true, true,
                      &residual_after_evaluation_failure, &residual_evaluation_failure_open_status);
    ASSERT_TRUE(residual_evaluation_failure_open_status.ok())
            << residual_evaluation_failure_open_status;
    EXPECT_EQ(residual_after_evaluation_failure, expected_residual_values);

    int memory_failure_injection_count = 0;
    std::vector<std::string> after_memory_failure;
    Status memory_failure_open_status;
    {
        ScopedDebugPoint debug_point(
                "OrcReader._init_search_argument_from_local_filters.inject_failure", [&]() {
                    ++memory_failure_injection_count;
                    throw Exception(ErrorCode::MEM_ALLOC_FAILED,
                                    "injected ORC SARG allocation failure");
                });
        scan_first_stripe(valid_file_path, valid_stripe_layout[0], true, false,
                          &after_memory_failure, &memory_failure_open_status);
    }
    EXPECT_EQ(memory_failure_injection_count, 1);
    EXPECT_TRUE(memory_failure_open_status.is<ErrorCode::MEM_LIMIT_EXCEEDED>())
            << memory_failure_open_status;
    EXPECT_TRUE(after_memory_failure.empty());
}

TEST_F(NewOrcReaderTest, SargBinaryCastFromVarbinaryToStringConjunctPrunesRowGroups) {
    const auto multi_stripe_file_path =
            (_test_dir / "binary_varbinary_to_string_cast_sarg.orc").string();
    write_multi_stripe_orc_binary_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_VARBINARY);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<SargOnlyStringCastToStringEqualsExpr>(
                    0, std::make_shared<DataTypeVarbinary>(), "zzz_1000", "value")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 50);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargVarcharToCharThenStringCastDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_varchar_to_char_then_string_cast.orc").string();
    write_multi_stripe_orc_varchar_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_VARCHAR);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStringCastToStringGreaterThanExpr>(
                    0, std::make_shared<DataTypeString>(16, TYPE_CHAR), "m", "value")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargCharCastToStringDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_char_cast_to_string.orc").string();
    write_multi_stripe_orc_char_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_CHAR);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStringCastToStringGreaterThanExpr>(
                    0, remove_nullable(schema[0].type), "m", "value")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargIntegerWideningCastConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_integer_widening_cast.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32CastToInt64GreaterThanExpr>(0, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargIntegerWideningCastNullSafeEqualNullPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_integer_widening_cast_null_safe_equal_null.orc").string();
    write_two_stripe_orc_nullable_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32CastToInt64NullSafeEqualsNullExpr>(0)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_TRUE(ids_nullable.is_null_at(row));
        }
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargIntegerWideningCastNullSafeEqualLiteralOnLeftPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_integer_widening_cast_null_safe_equal_literal.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32CastToInt64NullSafeEqualsLiteralExpr>(0, 1000, true)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_FALSE(ids_nullable.is_null_at(row));
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 1);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargIntegerToDoubleCastConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_integer_to_double_cast.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32CastToDoubleGreaterThanExpr>(0, 500.5)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargIntegerToDoubleCastOutOfInt64BoundaryDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_integer_to_double_cast_out_of_int64_boundary.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32CastToDoubleLessThanExpr>(0, 9223372036854775808.0)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 400);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargIntegerToFloatCastDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_integer_to_float_cast.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt32CastToFloatGreaterThanExpr>(0, 500.5F)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargIntegerToFloatCastInDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_integer_to_float_cast_in.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32CastToFloatInExpr>(
                    0, std::vector<float> {1000.0F, 500.5F})));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 1);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargLongToDoubleCastDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_long_to_double_cast.orc").string();
    write_multi_stripe_orc_long_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt64CastToDoubleGreaterThanExpr>(0, 500.5)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int64_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt64&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargLongToIntCastDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_long_to_int_cast.orc").string();
    write_multi_stripe_orc_long_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt64CastToInt32GreaterThanExpr>(0, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int64_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt64&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargLongToDoubleNullSafeEqualDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_long_to_double_null_safe_equal.orc").string();
    write_multi_stripe_orc_long_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt64CastToDoubleNullSafeEqualsLiteralExpr>(0, 1000.0)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int64_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt64&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 1);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargLongToDoubleCastInDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_long_to_double_cast_in.orc").string();
    write_multi_stripe_orc_long_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt64CastToDoubleInExpr>(
                    0, std::vector<double> {1000.0, 500.5})));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int64_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt64&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 1);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargIntegerToDoubleCastInConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_integer_to_double_cast_in.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32CastToDoubleInExpr>(
                    0, std::vector<double> {1000.0, 500.5})));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 1);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargShortToFloatCastConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_short_to_float_cast.orc").string();
    write_multi_stripe_orc_short_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableInt16CastToFloatGreaterThanExpr>(0, 500.5F)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int16_t> result_ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt16&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST(NewOrcSearchArgumentTest, NullStructAncestorsAreInvisibleToChildStatistics) {
    auto type = ::orc::Type::buildTypeFromString("struct<s:struct<a:int>,v:int>");
    format::FileScanRequest request;
    request.local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request.local_positions.emplace(format::LocalColumnId(1), format::LocalIndex(1));
    auto pushed = [&](const VExprSPtr& expr) {
        auto builder = ::orc::SearchArgumentFactory::newBuilder();
        return format::orc::build_orc_search_argument(request, *type, cctz::utc_time_zone(), {},
                                                      expr, builder);
    };
    const auto boolean = std::make_shared<DataTypeUInt8>();
    const auto number = make_nullable(std::make_shared<DataTypeInt32>());
    const auto name = std::make_shared<DataTypeString>();
    const auto parent =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {number}, Strings {"a"}));
    auto child = function_expr("struct_element", number, {parent, name});
    child->add_child(TableSlotRef::create_shared(0, 0, -1, parent, "s"));
    child->add_child(
            TableLiteral::create_shared(name, Field::create_field<TYPE_STRING>(std::string("a"))));
    auto cast = format::Cast::create_shared(make_nullable(std::make_shared<DataTypeInt64>()));
    cast->add_child(child);
    auto check_null = [&](const VExprSPtr& source, const std::string& fn) {
        auto pred = function_expr(fn, boolean, {source->data_type()});
        pred->add_child(source);
        return pred;
    };
    EXPECT_TRUE(
            pushed(check_null(TableSlotRef::create_shared(1, 1, -1, number, "v"), "is_null_pred")));
    for (const auto& source : VExprSPtrs {child, cast}) {
        EXPECT_FALSE(pushed(check_null(source, "is_null_pred")));
        auto not_null = check_null(source, "is_not_null_pred");
        EXPECT_TRUE(pushed(not_null));
        auto negated = function_expr("not", boolean, {boolean}, TExprNodeType::COMPOUND_PRED,
                                     TExprOpcode::COMPOUND_NOT);
        negated->add_child(not_null);
        EXPECT_FALSE(pushed(negated));
        for (bool reversed : {false, true}) {
            const auto& data_type = source->data_type();
            auto eq =
                    function_expr("eq_for_null", boolean, {data_type, data_type},
                                  TExprNodeType::NULL_AWARE_BINARY_PRED, TExprOpcode::EQ_FOR_NULL);
            VExprSPtr null_value = TableLiteral::create_shared(data_type, Field());
            eq->add_child(reversed ? null_value : source);
            eq->add_child(reversed ? source : null_value);
            EXPECT_FALSE(pushed(eq));
        }
    }
}

TEST_F(NewOrcReaderTest, SargConjunctStructChildPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_conjunct_struct_child.orc").string();
    write_multi_stripe_orc_struct_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(schema[0].children.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableStructChildInt32GreaterThanExpr>(
                    0, schema[0].type, "a", 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargConjunctStructChildWideningCastPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_conjunct_struct_child_widening_cast.orc").string();
    write_multi_stripe_orc_struct_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(schema[0].children.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableStructChildInt32CastToInt64GreaterThanExpr>(0, schema[0].type,
                                                                                 "a", 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargConjunctStructChildNullSafeEqualPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_conjunct_struct_child_null_safe_equal.orc").string();
    write_multi_stripe_orc_struct_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(schema[0].children.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableStructChildInt32NullSafeEqualsLiteralExpr>(0, schema[0].type,
                                                                                "a", 1000)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargConjunctStructChildComplexNullSafeEqualDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_conjunct_struct_child_complex_null_safe_equal.orc").string();
    write_multi_stripe_orc_struct_array_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(schema[0].children.size(), 1);
    EXPECT_EQ(remove_nullable(schema[0].children[0].type)->get_primitive_type(), TYPE_ARRAY);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableStructChildArrayNullSafeEqualsLiteralExpr>(
                    0, schema[0].type, schema[0].children[0].type, "items", 1000)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargConjunctNestedStructChildPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_conjunct_nested_struct_child.orc").string();
    write_multi_stripe_orc_nested_struct_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(schema[0].children.size(), 2);
    ASSERT_EQ(schema[0].children[0].children.size(), 1);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableNestedStructChildInt32GreaterThanExpr>(
                    0, schema[0].type, schema[0].children[0].type, "nested", "a", 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargConjunctArrayPredicateDoesNotPruneStripes) {
    const auto complex_file_path = (_test_dir / "sarg_array_local_conjunct.orc").string();
    write_two_stripe_orc_array_map_file(complex_file_path);
    ASSERT_EQ(get_orc_stripe_count(complex_file_path), 2);

    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_ARRAY);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableArrayContainsInt32Expr>(0, schema[0].type, 2)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargConjunctMapPredicateDoesNotPruneStripes) {
    const auto complex_file_path = (_test_dir / "sarg_map_local_conjunct.orc").string();
    write_two_stripe_orc_array_map_file(complex_file_path);
    ASSERT_EQ(get_orc_stripe_count(complex_file_path), 2);

    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(), TYPE_MAP);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableMapContainsKeyExpr>(0, schema[1].type, "c")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[1]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargConjunctElementAtDoesNotPruneStripes) {
    const auto complex_file_path = (_test_dir / "sarg_map_element_at_local_conjunct.orc").string();
    write_two_stripe_orc_array_map_file(complex_file_path);
    ASSERT_EQ(get_orc_stripe_count(complex_file_path), 2);

    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(), TYPE_MAP);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableMapElementInt32GreaterThanExpr>(0, schema[1].type, "c", 200)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[1]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargConjunctMapKeysInDoesNotPruneStripes) {
    const auto complex_file_path = (_test_dir / "sarg_map_keys_in_local_conjunct.orc").string();
    write_two_stripe_orc_array_map_file(complex_file_path);
    ASSERT_EQ(get_orc_stripe_count(complex_file_path), 2);

    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(), TYPE_MAP);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableMapKeysInExpr>(0, schema[1].type, "c")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[1]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargConjunctArraySizeDoesNotPruneStripes) {
    const auto complex_file_path = (_test_dir / "sarg_array_size_local_conjunct.orc").string();
    write_two_stripe_orc_array_size_file(complex_file_path);
    ASSERT_EQ(get_orc_stripe_count(complex_file_path), 2);

    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_ARRAY);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableArraySizeGreaterThanExpr>(0, schema[0].type, 0)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargConjunctListStructChildDoesNotPruneStripes) {
    const auto complex_file_path =
            (_test_dir / "sarg_array_struct_child_local_conjunct.orc").string();
    write_two_stripe_orc_array_struct_file(complex_file_path);
    ASSERT_EQ(get_orc_stripe_count(complex_file_path), 2);

    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(schema[0].children.size(), 1);
    ASSERT_EQ(schema[0].children[0].children.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableArrayStructChildInt32GreaterThanExpr>(
                    0, schema[0].type, schema[0].children[0].type, "a", 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargFloatWideningCastConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_float_widening_cast.orc").string();
    write_multi_stripe_orc_float_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableFloatCastToDoubleGreaterThanExpr>(0, 500.5)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDateV2CastToDateConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_date_v2_cast_to_date.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    VecDateTimeValue literal;
    ASSERT_TRUE(literal.check_range_and_set_time(2020, 1, 1, 0, 0, 0, TIME_DATE));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableDateV2CastToDateGreaterThanExpr>(
                    0, make_date_v2(2020, 1, 1), literal)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDateV2CastToDateTimeV2MidnightConjunctPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_date_v2_cast_to_datetime_v2_midnight.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableDateV2CastToDateTimeV2GreaterThanExpr>(
                    0, make_date_v2(2020, 1, 1), make_datetime_v2(2020, 1, 1))));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDateV2CastToDateTimeV2NonMidnightGreaterEqualPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_date_v2_cast_to_datetime_v2_non_midnight_ge.orc").string();
    constexpr int64_t DAYS_TO_2020_01_01 = 18262;
    constexpr int64_t DAYS_TO_2021_01_01 = 18628;
    write_two_stripe_constant_date_file(multi_stripe_file_path, DAYS_TO_2020_01_01,
                                        DAYS_TO_2021_01_01);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableDateV2CastToDateTimeV2ComparisonExpr>(
                    0, TExprOpcode::GE, make_datetime_v2(2020, 1, 1, 12))));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDateV2CastToDateTimeV2NonMidnightLessThanPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_date_v2_cast_to_datetime_v2_non_midnight_lt.orc").string();
    constexpr int64_t DAYS_TO_2020_01_01 = 18262;
    constexpr int64_t DAYS_TO_2021_01_01 = 18628;
    write_two_stripe_constant_date_file(multi_stripe_file_path, DAYS_TO_2020_01_01,
                                        DAYS_TO_2021_01_01);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableDateV2CastToDateTimeV2ComparisonExpr>(
                    0, TExprOpcode::LT, make_datetime_v2(2020, 1, 1, 12))));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDateV2CastToDateTimeV2InPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_date_v2_cast_to_datetime_v2_in.orc").string();
    constexpr int64_t DAYS_TO_2020_01_01 = 18262;
    constexpr int64_t DAYS_TO_2021_01_01 = 18628;
    write_two_stripe_constant_date_file(multi_stripe_file_path, DAYS_TO_2020_01_01,
                                        DAYS_TO_2021_01_01);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableDateV2CastToDateTimeV2InExpr>(
                    0, std::vector<DateV2Value<DateTimeV2ValueType>> {
                               make_datetime_v2(2021, 1, 1), make_datetime_v2(2020, 1, 1, 12)})));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDateV2CastToDateTimeMidnightConjunctPrunesStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_date_v2_cast_to_datetime_midnight.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    VecDateTimeValue literal;
    ASSERT_TRUE(literal.check_range_and_set_time(2020, 1, 1, 0, 0, 0, TIME_DATETIME));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableDateV2CastToDateTimeGreaterThanExpr>(
                    0, make_date_v2(2020, 1, 1), literal)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDateConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_date.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    const auto literal = Field::create_field<TYPE_DATEV2>(make_date_v2(2020, 1, 1));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableGreaterThanExpr<TYPE_DATEV2>>(
                    0, remove_nullable(schema[0].type), literal, "date_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDateCastToStringDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_date_cast_to_string.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableDateV2CastToStringGreaterThanExpr>(
                    0, "2020-01-01", make_date_v2(2020, 1, 1))));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargTimestampConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_timestamp.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    const auto literal = Field::create_field<TYPE_DATETIMEV2>(make_datetime_v2(2020, 1, 1));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableGreaterThanExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[1].type), literal, "timestamp_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[1]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargPlainTimestampFixedOffsetUsesUtcWallClockLiteral) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_timestamp_session_timezone.orc").string();
    // Plain TIMESTAMP uses UTC coordinates for wall-clock statistics even when writer and session
    // timezones have a nonzero offset.
    write_two_stripe_constant_timestamp_file(multi_stripe_file_path, 0, 3600, "Asia/Shanghai");
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+08:00");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    const auto literal = Field::create_field<TYPE_DATETIMEV2>(make_datetime_v2(1970, 1, 1, 8, 30));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableGreaterThanExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type), literal, "timestamp_col", false,
                    TExprOpcode::LT)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargTimestampInstantConjunctUsesSessionTimezone) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_timestamp_instant_timezone.orc").string();
    write_multi_stripe_orc_timestamp_instant_sarg_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("Asia/Shanghai");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    const auto literal =
            Field::create_field<TYPE_DATETIMEV2>(make_datetime_v2(2021, 1, 1, 7, 59, 59));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableGreaterThanExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type), literal, "timestamp_instant_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    // Named timezones can map a local timestamp to multiple instants during a DST fold, so Doris
    // must leave timestamp stripe pruning disabled and apply the predicate after decoding.
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargTimestampInstantRepeatedCivilTimeDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_timestamp_instant_dst_rollback.orc").string();
    // These UTC instants both decode to 2021-11-07 01:30:00.123 in America/New_York,
    // once before and once after the UTC-04:00 to UTC-05:00 rollback.
    write_multi_stripe_orc_timestamp_instant_sarg_file(multi_stripe_file_path, 1636263000,
                                                       1636266600);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TimezoneUtils::load_timezones_to_cache();
    state.set_timezone("America/New_York");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    const auto literal =
            Field::create_field<TYPE_DATETIMEV2>(make_datetime_v2(2021, 11, 7, 1, 30, 0, 123000));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableEqualsExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type), literal, "timestamp_instant_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 2);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargTimestampLowerPrecisionCastDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_timestamp_lower_precision_cast.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableDateTimeV2LowerPrecisionCastGreaterThanExpr>(
                    0, remove_nullable(schema[1].type), make_datetime_v2(2020, 1, 1))));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[1]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargDecimalConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_decimal.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    const auto literal = Field::create_field<TYPE_DECIMAL128I>(Decimal128V3(50000));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(2)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableGreaterThanExpr<TYPE_DECIMAL128I>>(
                    0, remove_nullable(schema[2].type), literal, "decimal_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[2]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDecimalDifferentScaleConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_decimal_different_scale.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    const auto literal = Field::create_field<TYPE_DECIMAL128I>(Decimal128V3(5000000));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(2)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableDecimalGreaterThanExpr>(
                    0, remove_nullable(schema[2].type), std::make_shared<DataTypeDecimal128>(14, 4),
                    literal, Decimal128V3(50000), "decimal_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[2]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDecimalWideningCastConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_decimal_widening_cast.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    const auto cast_type = std::make_shared<DataTypeDecimal128>(14, 4);
    const auto literal = Field::create_field<TYPE_DECIMAL128I>(Decimal128V3(5000000));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(2)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableDecimalCastGreaterThanExpr>(
                    0, remove_nullable(schema[2].type), cast_type, literal, Decimal128V3(50000),
                    "decimal_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[2]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargDecimalScaleReducingCastDoesNotPruneStripes) {
    const auto multi_stripe_file_path =
            (_test_dir / "sarg_decimal_scale_reducing_cast.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    const auto cast_type = std::make_shared<DataTypeDecimal128>(12, 1);
    const auto literal = Field::create_field<TYPE_DECIMAL128I>(Decimal128V3(5000));
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(2)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableDecimalCastGreaterThanExpr>(
                    0, remove_nullable(schema[2].type), cast_type, literal, Decimal128V3(50000),
                    "decimal_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[2]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargDecimalCastToStringDoesNotPruneStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_decimal_cast_to_string.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(2)};
    request->conjuncts.push_back(VExprContext::create_shared(
            std::make_shared<NullableDecimalCastToStringGreaterThanExpr>(
                    0, remove_nullable(schema[2].type), "1.99", "decimal_col", 2)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[2]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargTimestampInListConjunctPrunesStripes) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_timestamp_in.orc").string();
    write_multi_stripe_orc_sarg_types_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[1].type),
                    std::vector<Field> {Field::create_field<TYPE_DATETIMEV2>(
                            make_datetime_v2(2021, 1, 1, 0, 0, 0, 123000))},
                    "timestamp_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[1]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, SargTimestampNotInListConjunctDoesNotUseUnsafeEnvelope) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_timestamp_not_in.orc").string();
    write_two_stripe_constant_timestamp_file(multi_stripe_file_path, 0, 1609459200);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type),
                    std::vector<Field> {Field::create_field<TYPE_DATETIMEV2>(
                            make_datetime_v2(1970, 1, 1, 0, 0, 0, 123000))},
                    "timestamp_col", true)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargTimestampNamedTimezoneFoldDoesNotPruneMatches) {
    const auto file_path = (_test_dir / "sarg_timestamp_dst_fold.orc").string();
    write_two_stripe_constant_timestamp_file(file_path, 1636273800, 1636277400,
                                             "America/Los_Angeles");
    ASSERT_EQ(get_orc_stripe_count(file_path), 2);

    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("America/Los_Angeles");
    int32_t offset_seconds = 0;
    ASSERT_FALSE(
            TimezoneUtils::try_get_fixed_offset_seconds(state.timezone_obj(), &offset_seconds));
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type),
                    std::vector<Field> {Field::create_field<TYPE_DATETIMEV2>(
                            make_datetime_v2(2021, 11, 7, 1, 30, 0, 123000))},
                    "timestamp_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 400);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, SargConjunctPruningPreservesRowPosition) {
    const auto multi_stripe_file_path = (_test_dir / "row_position_after_pruning.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    const auto row_position_column_id = format::ROW_POSITION_COLUMN_ID;
    std::vector<format::ColumnDefinition> block_schema {
            format::orc::OrcReader::row_position_column_definition(), schema[0]};
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(row_position_column_id)};
    request->local_positions = {
            {format::LocalColumnId(row_position_column_id), format::LocalIndex(0)},
            {format::LocalColumnId(0), format::LocalIndex(1)}};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(1, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int64_t> result_row_positions;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block(block_schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (eof || rows == 0) {
            continue;
        }
        const auto& row_positions = int64_data_column(*block.get_by_position(0).column);
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_row_positions.push_back(row_positions.get_element(row));
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_row_positions.size(), 200);
    ASSERT_EQ(result_ids.size(), 200);
    EXPECT_EQ(result_row_positions.front(), 200);
    EXPECT_EQ(result_row_positions.back(), 399);
    EXPECT_EQ(result_ids.front(), 1000);
    EXPECT_EQ(result_ids.back(), 1199);
}

TEST_F(NewOrcReaderTest, SargConjunctReadsNonAdjacentStripeRangesAfterPruning) {
    const auto multi_stripe_file_path = (_test_dir / "non_adjacent_stripes.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path, {1, 1000, 201});
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 3);

    constexpr int64_t TEST_MTIME = 848484;
    auto reader = create_reader_with_range(multi_stripe_file_path, 0, -1, nullptr, TEST_MTIME);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    reader->set_batch_size(32);

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32LessThanExpr>(0, 500)));
    ASSERT_TRUE(reader->open(request).ok());

    const auto plan = TEST_TRY(reader->build_physical_splits());
    ASSERT_TRUE(plan.has_value());
    const auto& splits = *plan;
    ASSERT_EQ(splits.size(), 2);
    EXPECT_EQ(splits[0].format_split_id, 0);
    EXPECT_EQ(splits[1].format_split_id, 2);

    bool eof = false;
    std::vector<int32_t> result_ids;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        EXPECT_LE(rows, 32);
        EXPECT_LE(block.bytes(), 32 * 2048 + 4096);
        if (eof || rows == 0) {
            continue;
        }
        const auto& ids_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            result_ids.push_back(ids.get_element(row));
        }
    }

    ASSERT_EQ(result_ids.size(), 400);
    EXPECT_EQ(result_ids.front(), 1);
    EXPECT_EQ(result_ids[199], 200);
    EXPECT_EQ(result_ids[200], 201);
    EXPECT_EQ(result_ids.back(), 400);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 200);
}

TEST_F(NewOrcReaderTest, ConditionCacheMissExtendsAcrossNonAdjacentStripeRanges) {
    constexpr int64_t ROWS_PER_STRIPE = 2500;
    const auto multi_stripe_file_path =
            (_test_dir / "condition_cache_non_adjacent_stripes.orc").string();
    write_multi_stripe_orc_int_only_file(multi_stripe_file_path, {1, 10000, 3000}, ROWS_PER_STRIPE);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 3);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32LessThanExpr>(0, 5000)));
    ASSERT_TRUE(reader->open(request).ok());
    EXPECT_EQ(reader->get_total_rows(), ROWS_PER_STRIPE);

    auto cache_ctx = std::make_shared<ConditionCacheContext>();
    cache_ctx->filter_result = std::make_shared<std::vector<bool>>(
            (reader->get_total_rows() + ConditionCacheContext::GRANULE_SIZE - 1) /
                            ConditionCacheContext::GRANULE_SIZE +
                    1,
            false);
    reader->set_condition_cache_context(cache_ctx);
    EXPECT_EQ(cache_ctx->base_granule, 0);
    EXPECT_EQ(cache_ctx->num_granules, 2);

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }

    EXPECT_EQ(result_rows, 4500);
    ASSERT_NE(cache_ctx->filter_result, nullptr);
    EXPECT_EQ(cache_ctx->num_granules, 4);
    ASSERT_EQ(cache_ctx->filter_result->size(), 4);
    EXPECT_TRUE((*cache_ctx->filter_result)[0]);
    EXPECT_TRUE((*cache_ctx->filter_result)[1]);
    EXPECT_TRUE((*cache_ctx->filter_result)[2]);
    EXPECT_TRUE((*cache_ctx->filter_result)[3]);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 1);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, ROWS_PER_STRIPE);
}

TEST_F(NewOrcReaderTest, SargConjunctReturnsEofWhenAllStripesArePruned) {
    const auto multi_stripe_file_path = (_test_dir / "all_pruned_stripes.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 5000)));
    ASSERT_TRUE(reader->open(request).ok());
    // NativeTableReader uses this value to decide whether a condition-cache MISS bitmap should be
    // created. When SARG pruning removes every stripe, there is no row-reader range to cache.
    EXPECT_EQ(reader->get_total_rows(), 0);

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 2);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 2);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 400);
}

TEST_F(NewOrcReaderTest, SargSafePrefixPreservesEarlierRowFilterError) {
    const auto multi_stripe_file_path = (_test_dir / "sarg_safe_prefix.orc").string();
    write_multi_stripe_orc_int_file(multi_stripe_file_path);
    ASSERT_EQ(get_orc_stripe_count(multi_stripe_file_path), 2);

    auto reader = create_reader_for_path(multi_stripe_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<FailingRowFilterExpr>()));
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 5000)));
    request->metadata_pruning_safe_conjunct_count = 0;
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    const Status status = reader->get_block(&block, &rows, &eof);
    EXPECT_NE(status.to_string().find("synthetic row filter failure"), std::string::npos) << status;
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
}

TEST_F(NewOrcReaderTest, CloseClearsFileLocalState) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_FALSE(schema.empty());

    ASSERT_TRUE(reader->close().ok());
    ASSERT_TRUE(reader->close().ok());

    schema.clear();
    EXPECT_FALSE(reader->get_schema(&schema).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    EXPECT_FALSE(reader->open(request).ok());
}

TEST_F(NewOrcReaderTest, SessionBatchSizeLimitsPhysicalReads) {
    auto reader = create_reader();
    TQueryOptions options;
    options.__set_batch_size(2);
    RuntimeState state {options, TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    std::vector<int32_t> ids;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        EXPECT_LE(rows, 2);
        const auto& column = assert_cast<const ColumnInt32&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(column.get_element(row));
        }
    }
    EXPECT_EQ(ids, std::vector<int32_t>({1, 2, 3, 4, 5}));
}

TEST_F(NewOrcReaderTest, BatchSizeChangesPreserveReadPosition) {
    auto reader = create_reader();
    const std::array<size_t, 3> batch_sizes {2, 1, 4};
    // NativeTableReader supplies its first adaptive cap before FileReader::init().
    reader->set_batch_size(batch_sizes[0]);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> ids;
    bool eof = false;
    for (size_t batch = 0; batch < batch_sizes.size(); ++batch) {
        if (batch > 0) {
            reader->set_batch_size(batch_sizes[batch]);
        }
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        ASSERT_LE(rows, batch_sizes[batch]);
        const auto& column = assert_cast<const ColumnInt32&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(column.get_element(row));
        }
    }
    EXPECT_EQ(ids, std::vector<int32_t>({1, 2, 3, 4, 5}));
}

TEST_F(NewOrcReaderTest, ReadsOnlyRequestedAbsoluteFileRows) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    reader->set_batch_size(128);

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    request->row_ids = {0, 2, 4};
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> ids;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        EXPECT_LE(rows, 1);
        if (rows == 0) {
            continue;
        }
        const auto& id_column = assert_cast<const ColumnInt32&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(id_column.get_element(row));
        }
    }

    EXPECT_EQ(ids, std::vector<int32_t>({1, 3, 5}));
}

TEST_F(NewOrcReaderTest, RowIdSeekFailureReturnsStatusAndAllowsRetry) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    request->row_ids = {0, 2, 4};
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block({schema[0]});
    size_t rows = 0;
    bool eof = false;
    {
        ScopedDebugPoint point("OrcReader::rowid_seek.inject_error", [] {});
        const auto status = reader->get_block(&block, &rows, &eof);
        ASSERT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("injected ORC RowID seek failure"), std::string::npos);
        EXPECT_EQ(rows, 0);
        EXPECT_EQ(block.rows(), 0);
    }
    // A failed seek must not consume the requested RowID or leave the reader at EOF.
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_GT(rows, 0);
    const auto& ids = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    EXPECT_EQ(ids.get_element(0), 1);
}

TEST_F(NewOrcReaderTest, ReadPrimitiveTypesWithNulls) {
    const auto primitive_file_path = (_test_dir / "primitive.orc").string();
    write_primitive_orc_file(primitive_file_path);
    auto reader = create_reader_for_path(primitive_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("UTC");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 16);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_BOOLEAN);
    EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(), TYPE_TINYINT);
    EXPECT_EQ(remove_nullable(schema[2].type)->get_primitive_type(), TYPE_SMALLINT);
    EXPECT_EQ(remove_nullable(schema[3].type)->get_primitive_type(), TYPE_INT);
    EXPECT_EQ(remove_nullable(schema[4].type)->get_primitive_type(), TYPE_BIGINT);
    EXPECT_EQ(remove_nullable(schema[5].type)->get_primitive_type(), TYPE_FLOAT);
    EXPECT_EQ(remove_nullable(schema[6].type)->get_primitive_type(), TYPE_DOUBLE);
    EXPECT_EQ(remove_nullable(schema[7].type)->get_primitive_type(), TYPE_STRING);
    EXPECT_EQ(remove_nullable(schema[8].type)->get_primitive_type(), TYPE_VARBINARY);
    EXPECT_EQ(remove_nullable(schema[9].type)->get_primitive_type(), TYPE_VARCHAR);
    EXPECT_EQ(remove_nullable(schema[10].type)->get_primitive_type(), TYPE_CHAR);
    EXPECT_EQ(remove_nullable(schema[11].type)->get_primitive_type(), TYPE_DATEV2);
    EXPECT_EQ(remove_nullable(schema[12].type)->get_primitive_type(), TYPE_DATETIMEV2);
    EXPECT_EQ(remove_nullable(schema[13].type)->get_primitive_type(), TYPE_DATETIMEV2);
    EXPECT_EQ(remove_nullable(schema[14].type)->get_primitive_type(), TYPE_DECIMAL128I);
    EXPECT_EQ(remove_nullable(schema[15].type)->get_primitive_type(), TYPE_DECIMAL128I);

    Block block = build_file_block(schema);
    auto request = std::make_shared<format::FileScanRequest>();
    for (size_t column_id = 0; column_id < schema.size(); ++column_id) {
        request->non_predicate_columns.push_back(field_projection(static_cast<int32_t>(column_id)));
    }
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, PRIMITIVE_ROW_COUNT);

    for (size_t column_id = 0; column_id < schema.size(); ++column_id) {
        const auto& nullable_column =
                assert_cast<const ColumnNullable&>(*block.get_by_position(column_id).column);
        ASSERT_EQ(nullable_column.size(), PRIMITIVE_ROW_COUNT);
        EXPECT_FALSE(nullable_column.is_null_at(0));
        EXPECT_TRUE(nullable_column.is_null_at(NULL_ROW));
        EXPECT_FALSE(nullable_column.is_null_at(2));
    }

    const auto& bool_values = assert_cast<const ColumnUInt8&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    const auto& byte_values = assert_cast<const ColumnInt8&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                    .get_nested_column());
    const auto& short_values = assert_cast<const ColumnInt16&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(2).column)
                    .get_nested_column());
    const auto& int_values = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(3).column)
                    .get_nested_column());
    const auto& long_values = assert_cast<const ColumnInt64&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(4).column)
                    .get_nested_column());
    const auto& float_values = assert_cast<const ColumnFloat32&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(5).column)
                    .get_nested_column());
    const auto& double_values = assert_cast<const ColumnFloat64&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(6).column)
                    .get_nested_column());
    const auto& string_values = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(7).column)
                    .get_nested_column());
    const auto& binary_values = assert_cast<const ColumnVarbinary&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(8).column)
                    .get_nested_column());
    const auto& varchar_values = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(9).column)
                    .get_nested_column());
    const auto& char_values = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(10).column)
                    .get_nested_column());

    EXPECT_EQ(bool_values.get_element(0), 1);
    EXPECT_EQ(bool_values.get_element(2), 0);
    EXPECT_EQ(byte_values.get_element(0), -7);
    EXPECT_EQ(byte_values.get_element(2), 8);
    EXPECT_EQ(short_values.get_element(0), -300);
    EXPECT_EQ(short_values.get_element(2), 301);
    EXPECT_EQ(int_values.get_element(0), -70000);
    EXPECT_EQ(int_values.get_element(2), 70001);
    EXPECT_EQ(long_values.get_element(0), -9000000000L);
    EXPECT_EQ(long_values.get_element(2), 9000000001L);
    EXPECT_FLOAT_EQ(float_values.get_element(0), 1.25F);
    EXPECT_FLOAT_EQ(float_values.get_element(2), -2.5F);
    EXPECT_DOUBLE_EQ(double_values.get_element(0), 10.5);
    EXPECT_DOUBLE_EQ(double_values.get_element(2), -20.25);
    EXPECT_EQ(string_values.get_data_at(0).to_string(), "alpha");
    EXPECT_EQ(string_values.get_data_at(2).to_string(), "gamma");
    EXPECT_EQ(binary_values.get_data_at(0).to_string(), "bin_a");
    EXPECT_EQ(binary_values.get_data_at(2).to_string(), "bin_c");
    EXPECT_EQ(varchar_values.get_data_at(0).to_string(), "varchar");
    EXPECT_EQ(varchar_values.get_data_at(2).to_string(), "tail");
    EXPECT_EQ(char_values.get_data_at(0).to_string(), "ab");
    EXPECT_EQ(char_values.get_data_at(2).to_string(), "xy");
    EXPECT_EQ(schema[11].type->to_string(*block.get_by_position(11).column, 0), "1970-01-01");
    EXPECT_EQ(schema[11].type->to_string(*block.get_by_position(11).column, 2), "2021-01-01");
    EXPECT_EQ(schema[12].type->to_string(*block.get_by_position(12).column, 0),
              "1970-01-02 00:00:01.234567");
    EXPECT_EQ(schema[12].type->to_string(*block.get_by_position(12).column, 2),
              "2021-01-01 00:00:00.123456");
    EXPECT_EQ(schema[13].type->to_string(*block.get_by_position(13).column, 0),
              "1970-01-01 00:00:02.345678");
    EXPECT_EQ(schema[13].type->to_string(*block.get_by_position(13).column, 2),
              "2021-01-01 00:00:01.654321");
    EXPECT_EQ(schema[14].type->to_string(*block.get_by_position(14).column, 0), "123.45");
    EXPECT_EQ(schema[14].type->to_string(*block.get_by_position(14).column, 2), "-67.00");
    EXPECT_EQ(schema[15].type->to_string(*block.get_by_position(15).column, 0),
              "123456789012.345678");
    EXPECT_EQ(schema[15].type->to_string(*block.get_by_position(15).column, 2),
              "-987654321.000000");
    EXPECT_EQ(schema[0].type->to_string(*block.get_by_position(0).column, NULL_ROW), "NULL");
    EXPECT_EQ(schema[11].type->to_string(*block.get_by_position(11).column, NULL_ROW), "NULL");
    EXPECT_EQ(schema[15].type->to_string(*block.get_by_position(15).column, NULL_ROW), "NULL");
}

TEST_F(NewOrcReaderTest, ReadTimestampNanosecondsRoundsToMicroseconds) {
    const auto file_path = (_test_dir / "timestamp_rounding.orc").string();
    write_timestamp_rounding_orc_file(file_path);
    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    Block block = build_file_block(schema);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, TIMESTAMP_ROUNDING_ROW_COUNT);

    static constexpr std::array<std::string_view, TIMESTAMP_ROUNDING_ROW_COUNT> expected {
            "1970-01-01 00:00:01.111002", "1970-01-01 00:00:02.345678",
            "2021-01-01 00:00:00.000000", "1969-12-31 23:59:58.999999"};
    for (size_t column_id = 0; column_id < schema.size(); ++column_id) {
        for (size_t row = 0; row < expected.size(); ++row) {
            EXPECT_EQ(schema[column_id].type->to_string(*block.get_by_position(column_id).column,
                                                        row),
                      expected[row]);
        }
    }
}

TEST_F(NewOrcReaderTest, NanosecondFilesPreserveNegativeFractionsAcrossWriterTimezones) {
    for (const auto& [writer_zone, offset] : std::vector<std::pair<std::string, int64_t>> {
                 {"GMT", 0}, {"Asia/Shanghai", 28800}, {"America/New_York", -18000}}) {
        SCOPED_TRACE(writer_zone);
        const auto file_path = (_test_dir / "timestamp_ns_writer_zone.orc").string();
        auto type = ::orc::createStructType();
        auto ns_type = ::orc::createPrimitiveType(::orc::TIMESTAMP);
        ns_type->setAttribute("iceberg.timestamp-unit", "NANOS");
        type->addStructField("ns", std::move(ns_type));
        type->addStructField("plain", ::orc::createPrimitiveType(::orc::TIMESTAMP));
        MemoryOutputStream stream(1024 * 1024);
        ::orc::WriterOptions options;
        options.setTimezoneName(writer_zone);
        options.setCompression(::orc::CompressionKind_NONE);
        auto writer = ::orc::createWriter(*type, &stream, options);
        constexpr std::array<int64_t, 6> fractions {0, 1, 999999, 1000000, 500000123, 999999999};
        constexpr size_t row_count = 3 * fractions.size();
        auto batch = writer->createRowBatch(row_count);
        auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        root.numElements = row_count;
        for (auto* field : root.fields) {
            auto& timestamps = dynamic_cast<::orc::TimestampVectorBatch&>(*field);
            timestamps.numElements = row_count;
            for (size_t row = 0; row < row_count; ++row) {
                // Use the external writer's epoch carrier, not Doris's UTC writer convention.
                timestamps.data[row] =
                        (static_cast<int64_t>(row / fractions.size()) - 1) * 2 - offset;
                timestamps.nanoseconds[row] = fractions[row % fractions.size()];
            }
        }
        writer->add(*batch);
        writer->close();
        {
            std::ofstream out(file_path, std::ios::binary);
            out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
        }
        for (bool sparse : {false, true}) {
            auto reader = create_reader_for_path(file_path);
            RuntimeState state {TQueryOptions(), TQueryGlobals()};
            state.set_timezone("+08:00");
            ASSERT_TRUE(reader->init(&state).ok());
            std::vector<format::ColumnDefinition> schema;
            ASSERT_TRUE(reader->get_schema(&schema).ok());
            Block block = build_file_block(schema);
            auto request = std::make_shared<format::FileScanRequest>();
            request->non_predicate_columns = {field_projection(0), field_projection(1)};
            std::vector<int64_t> source_rows;
            for (size_t row = 0; row < row_count; row += sparse ? 2 : 1) {
                source_rows.push_back(static_cast<int64_t>(row));
            }
            if (sparse) {
                request->row_ids = source_rows;
            }
            ASSERT_TRUE(reader->open(request).ok());
            const std::array<std::string, 3> seconds {"1969-12-31 23:59:58", "1970-01-01 00:00:00",
                                                      "1970-01-01 00:00:02"};
            const std::array<std::string, 3> carried_seconds {
                    "1969-12-31 23:59:59", "1970-01-01 00:00:01", "1970-01-01 00:00:03"};
            const std::array<std::string, 6> micros {"000000", "000000", "001000",
                                                     "001000", "500000", "000000"};
            bool eof = false;
            size_t output_row = 0;
            while (!eof) {
                size_t rows = 0;
                ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                for (size_t row = 0; row < rows; ++row) {
                    ASSERT_LT(output_row, source_rows.size());
                    const size_t source = static_cast<size_t>(source_rows[output_row++]);
                    const size_t second_index = source / fractions.size();
                    const size_t fraction_index = source % fractions.size();
                    EXPECT_EQ(schema[0].type->to_string(*block.get_by_position(0).column, row),
                              fmt::format("{}.{:09}", seconds[second_index],
                                          fractions[fraction_index]));
                    const auto& whole = fraction_index == 5 ? carried_seconds : seconds;
                    EXPECT_EQ(schema[1].type->to_string(*block.get_by_position(1).column, row),
                              whole[second_index] + "." + micros[fraction_index]);
                }
            }
            EXPECT_EQ(output_row, source_rows.size());
        }
    }
}

TEST_F(NewOrcReaderTest, AdjacentNanosStripesReuseOneRowReader) {
    const auto file = (_test_dir / "many_nanos_stripes.orc").string();
    auto type = ::orc::createStructType();
    auto ns = ::orc::createPrimitiveType(::orc::TIMESTAMP);
    ns->setAttribute("iceberg.timestamp-unit", "NANOS");
    type->addStructField("ns", std::move(ns));
    MemoryOutputStream stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setTimezoneName("UTC");
    options.setStripeSize(0);
    auto writer = ::orc::createWriter(*type, &stream, options);
    constexpr size_t STRIPES = 64;
    for (size_t i = 0; i < STRIPES; ++i) {
        auto batch = writer->createRowBatch(1);
        auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        root.numElements = 1;
        auto& ts = dynamic_cast<::orc::TimestampVectorBatch&>(*root.fields[0]);
        ts.numElements = 1;
        ts.data[0] = 0;
        ts.nanoseconds[0] = static_cast<int64_t>(i);
        writer->add(*batch);
    }
    writer->close();
    {
        std::ofstream out(file, std::ios::binary);
        out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
    }
    ASSERT_EQ(get_orc_stripe_count(file), STRIPES);
    RuntimeProfile profile("many_stripes");
    auto reader = create_reader_for_path(file, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());
    bool eof = false;
    size_t total = 0;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        const auto& values = assert_cast<const ColumnTimeStampNs&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        for (size_t i = 0; i < rows; ++i) {
            EXPECT_EQ(values.get_element(i).epoch_nanos(), total + i);
        }
        total += rows;
    }
    EXPECT_EQ(total, STRIPES);
    EXPECT_EQ(profile.get_counter("OrcRowReadersCreated")->value(), 1);
}

TEST_F(NewOrcReaderTest, PhysicalTimestampChildrenUseSharedRowPrefixes) {
    const auto path = (_test_dir / "timestamp_child_prefixes.orc").string();
    auto type = ::orc::createStructType();
    auto ns = ::orc::createPrimitiveType(::orc::TIMESTAMP);
    ns->setAttribute("iceberg.timestamp-unit", "NANOS");
    type->addStructField("ns", std::move(ns));
    MemoryOutputStream stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setTimezoneName("UTC");
    options.setStripeSize(0);
    auto writer = ::orc::createWriter(*type, &stream, options);
    constexpr size_t STRIPES = 32;
    size_t file_rows = 0;
    for (size_t i = 0; i < STRIPES; ++i) {
        const size_t rows = i % 3 + 1;
        auto batch = writer->createRowBatch(rows);
        auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        root.numElements = rows;
        auto& ts = dynamic_cast<::orc::TimestampVectorBatch&>(*root.fields[0]);
        ts.numElements = rows;
        for (size_t row = 0; row < rows; ++row) {
            ts.data[row] = 0;
            ts.nanoseconds[row] = cast_set<int64_t>(file_rows++);
        }
        writer->add(*batch);
    }
    writer->close();
    {
        std::ofstream out(path, std::ios::binary);
        out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
    }
    const auto layout = get_orc_stripe_layout(path);
    ASSERT_EQ(layout.size(), STRIPES);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto parent = create_reader_with_range(path, 0, -1, nullptr, 17);
    ASSERT_TRUE(parent->init(&state).ok());
    ASSERT_TRUE(parent->open(std::make_shared<format::FileScanRequest>()).ok());
    const auto plan = TEST_TRY(parent->build_physical_splits());
    ASSERT_TRUE(plan.has_value());
    const auto& splits = *plan;
    ASSERT_EQ(splits.size(), STRIPES);
    const auto context = splits[0].file_context;
    ASSERT_TRUE(parent->close().ok());
    for (const size_t group_size : {size_t {1}, size_t {4}}) {
        size_t directory_visits = 0;
        size_t timestamp_visits = 0;
        size_t total_rows = 0;
        for (size_t first = 0; first < STRIPES; first += group_size) {
            const auto last = first + group_size - 1;
            const auto offset = layout[first].offset;
            const auto size = layout[last].offset + layout[last].length - offset;
            auto reader = create_reader_with_range(
                    path, cast_set<int64_t>(offset), cast_set<int64_t>(size), nullptr, 17, context,
                    cast_set<int64_t>(first), cast_set<int64_t>(last));
            ASSERT_TRUE(reader->init(&state).ok());
            std::vector<format::ColumnDefinition> schema;
            ASSERT_TRUE(reader->get_schema(&schema).ok());
            schema.push_back(format::orc::OrcReader::row_position_column_definition());
            auto request = std::make_shared<format::FileScanRequest>();
            request->non_predicate_columns = {field_projection(0),
                                              field_projection(format::ROW_POSITION_COLUMN_ID)};
            request->local_positions = {
                    {format::LocalColumnId(0), format::LocalIndex(0)},
                    {format::LocalColumnId(format::ROW_POSITION_COLUMN_ID), format::LocalIndex(1)}};
            ASSERT_TRUE(reader->open(request).ok());
            directory_visits += reader->_stripe_ownership_visits;
            timestamp_visits += reader->_timestamp_stripe_visits;
            bool eof = false;
            while (!eof) {
                auto block = build_file_block(schema);
                size_t rows = 0;
                ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                const auto& values = assert_cast<const ColumnTimeStampNs&>(
                        assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                                .get_nested_column());
                const auto& positions = int64_data_column(*block.get_by_position(1).column);
                for (size_t row = 0; row < rows; ++row, ++total_rows) {
                    EXPECT_EQ(values.get_element(row).epoch_nanos(), total_rows);
                    EXPECT_EQ(positions.get_element(row), total_rows);
                }
            }
            ASSERT_TRUE(reader->close().ok());
        }
        EXPECT_EQ(total_rows, file_rows);
        EXPECT_EQ(directory_visits, STRIPES);
        EXPECT_EQ(timestamp_visits, STRIPES);
    }
}

TEST_F(NewOrcReaderTest, JavaNanosSiblingPreservesHistoricalCivilTime) {
    const auto file = find_repo_file("be/test/format_v2/orc/test_data/java_timestamp_nanos.orc");
    const std::array<std::string, 3> plain {"1800-01-01 00:00:00.123457",
                                            "1969-12-31 23:59:59.500000",
                                            "1970-01-01 00:00:00.000000"};
    const std::array<std::string, 3> nanos {"1800-01-01 00:00:00.123456789",
                                            "1969-12-31 23:59:59.500000123",
                                            "1970-01-01 00:00:00.000000001"};
    for (const auto& zone : {"UTC", "Asia/Shanghai", "America/New_York"}) {
        for (bool project_ns : {false, true}) {
            auto reader = create_reader_for_path(file);
            RuntimeState state {TQueryOptions(), TQueryGlobals()};
            state.set_timezone(zone);
            ASSERT_TRUE(reader->init(&state).ok());
            std::vector<format::ColumnDefinition> schema;
            ASSERT_TRUE(reader->get_schema(&schema).ok());
            auto request = std::make_shared<format::FileScanRequest>();
            request->non_predicate_columns = {field_projection(0)};
            if (project_ns) {
                request->non_predicate_columns.push_back(field_projection(1));
            } else {
                schema.resize(1);
            }
            ASSERT_TRUE(reader->open(request).ok());
            size_t row = 0;
            bool eof = false;
            while (!eof) {
                Block block = build_file_block(schema);
                size_t rows = 0;
                auto status = reader->get_block(&block, &rows, &eof);
                ASSERT_TRUE(status.ok()) << status;
                for (size_t i = 0; i < rows; ++i, ++row) {
                    ASSERT_LT(row, plain.size());
                    EXPECT_EQ(schema[0].type->to_string(*block.get_by_position(0).column, i),
                              plain[row]);
                    if (project_ns) {
                        EXPECT_EQ(schema[1].type->to_string(*block.get_by_position(1).column, i),
                                  nanos[row]);
                    }
                }
            }
            EXPECT_EQ(row, plain.size());
        }
    }
}

TEST_F(NewOrcReaderTest, NanosecondFilesPreserveHistoricalWriterCivilTime) {
    const auto file_path = (_test_dir / "timestamp_ns_historical.orc").string();
    auto type = ::orc::createStructType();
    type->addStructField("id", ::orc::createPrimitiveType(::orc::INT));
    auto ns_type = ::orc::createPrimitiveType(::orc::TIMESTAMP);
    ns_type->setAttribute("iceberg.timestamp-unit", "NANOS");
    type->addStructField("ns", std::move(ns_type));
    type->addStructField("plain", ::orc::createPrimitiveType(::orc::TIMESTAMP));
    type->addStructField("instant", ::orc::createPrimitiveType(::orc::TIMESTAMP_INSTANT));
    MemoryOutputStream stream(1024 * 1024);
    ::orc::WriterOptions options;
    options.setTimezoneName("America/New_York");
    options.setCompression(::orc::CompressionKind_NONE);
    // Flush each tiny batch even while all encoded values still fit in the RLE buffers.
    options.setStripeSize(0);
    auto writer = ::orc::createWriter(*type, &stream, options);
    // The SDK accepts UTC seconds. These cover the historical LMT offset, the second
    // preceding a DST fold, and different fractions at the same negative epoch second.
    const std::array<int64_t, 4> seconds {-5364644638, -5767201, 1, 1};
    const std::array<int64_t, 4> nanos {123456789, 500000000, 500000123, 1};
    const std::array<std::string, 4> expected_ns {
            "1800-01-01 00:00:00.123456789", "1969-10-26 01:59:59.500000000",
            "1969-12-31 19:00:01.500000123", "1969-12-31 19:00:01.000000001"};
    const std::array<std::string, 4> expected_plain {
            "1800-01-01 00:00:00.123457", "1969-10-26 01:59:59.500000",
            "1969-12-31 19:00:01.500000", "1969-12-31 19:00:01.000000"};
    const std::array<std::string, 4> expected_instant {
            "1800-01-01 12:56:02.123457", "1969-10-26 13:59:59.500000",
            "1970-01-01 08:00:01.500000", "1970-01-01 08:00:01.000000"};
    for (size_t start = 0; start < seconds.size(); start += 2) {
        auto batch = writer->createRowBatch(2);
        auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        root.numElements = 2;
        auto& ids = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[0]);
        ids.numElements = 2;
        for (size_t row = 0; row < 2; ++row) {
            ids.data[row] = static_cast<int64_t>(start + row);
            for (size_t field = 1; field < root.fields.size(); ++field) {
                auto& ts = dynamic_cast<::orc::TimestampVectorBatch&>(*root.fields[field]);
                ts.numElements = 2;
                ts.data[row] = seconds[start + row];
                ts.nanoseconds[row] = nanos[start + row];
            }
        }
        writer->add(*batch);
    }
    writer->close();
    {
        std::ofstream out(file_path, std::ios::binary);
        out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
    }
    ASSERT_EQ(get_orc_stripe_count(file_path), 2);
    TFileScanRangeParams params;
    params.__set_file_type(TFileType::FILE_S3);
    params.__set_format_type(TFileFormatType::FORMAT_ORC);
    TFileRangeDesc range;
    range.__set_file_type(TFileType::FILE_LOCAL);
    range.__set_path(file_path);
    std::vector<format::ColumnDefinition> tvf_schema;
    ASSERT_TRUE(format::fetch_file_schema(params, range, std::make_shared<io::IOContext>(), nullptr,
                                          &tvf_schema)
                        .ok());
    ASSERT_EQ(tvf_schema.size(), 4);
    EXPECT_EQ(tvf_schema[1].type->get_primitive_type(), TYPE_TIMESTAMP_NS);
    auto aggregate_reader = create_reader_for_path(file_path);
    RuntimeState aggregate_state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(aggregate_reader->init(&aggregate_state).ok());
    auto plain_request = std::make_shared<format::FileScanRequest>();
    plain_request->non_predicate_columns = {field_projection(2)};
    ASSERT_TRUE(aggregate_reader->open(plain_request).ok());
    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back({.projection = field_projection(2)});
    format::FileAggregateResult aggregate_result;
    EXPECT_TRUE(aggregate_reader->get_aggregate_result(aggregate_request, &aggregate_result)
                        .is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
    for (bool project_ns : {false, true}) {
        for (int mode : {0, 1, 2, 3}) {
            const bool lazy = mode == 1 || mode == 3;
            for (int threshold : {-1, 0, 2}) {
                RuntimeProfile profile("timestamp_stripe_ranges");
                auto reader = create_reader_for_path(file_path, &profile);
                TQueryOptions query_options;
                query_options.__set_enable_orc_lazy_mat(lazy);
                RuntimeState state {query_options, TQueryGlobals()};
                state.set_timezone("+08:00");
                ASSERT_TRUE(reader->init(&state).ok());
                std::vector<format::ColumnDefinition> schema;
                ASSERT_TRUE(reader->get_schema(&schema).ok());
                auto request = std::make_shared<format::FileScanRequest>();
                if (mode != 3) {
                    // Isolate the lazy callback from integer stripe pruning, then test both together.
                    request->metadata_pruning_safe_conjunct_count = 0;
                }
                request->predicate_columns = {field_projection(0)};
                request->non_predicate_columns =
                        project_ns ? decltype(request->non_predicate_columns) {field_projection(1),
                                                                               field_projection(2)}
                                   : decltype(request->non_predicate_columns) {field_projection(2)};
                request->non_predicate_columns.push_back(field_projection(3));
                request->local_positions = {
                        {format::LocalColumnId(0), format::LocalIndex(0)},
                        {format::LocalColumnId(2), format::LocalIndex(project_ns ? 2 : 1)}};
                request->local_positions.emplace(format::LocalColumnId(3),
                                                 format::LocalIndex(project_ns ? 3 : 2));
                if (project_ns) {
                    request->local_positions.emplace(format::LocalColumnId(1),
                                                     format::LocalIndex(1));
                }
                if (mode == 2) {
                    request->predicate_columns.clear();
                    request->non_predicate_columns.insert(request->non_predicate_columns.begin(),
                                                          field_projection(0));
                    request->row_ids = std::vector<int64_t> {};
                    for (int row = threshold + 1; row < static_cast<int>(seconds.size()); ++row) {
                        request->row_ids->push_back(row);
                    }
                } else {
                    request->conjuncts.push_back(VExprContext::create_shared(
                            std::make_shared<NullableInt32GreaterThanExpr>(0, threshold)));
                }
                ASSERT_TRUE(reader->open(request).ok());
                auto block_schema = project_ns ? schema
                                               : std::vector<format::ColumnDefinition> {
                                                         schema[0], schema[2], schema[3]};
                Block block = build_file_block(block_schema);
                bool eof = false;
                size_t output_row = static_cast<size_t>(threshold + 1);
                while (!eof) {
                    size_t rows = 0;
                    auto status = reader->get_block(&block, &rows, &eof);
                    ASSERT_TRUE(status.ok()) << status;
                    for (size_t row = 0; row < rows; ++row, ++output_row) {
                        ASSERT_LT(output_row, seconds.size());
                        if (project_ns) {
                            EXPECT_EQ(schema[1].type->to_string(*block.get_by_position(1).column,
                                                                row),
                                      expected_ns[output_row]);
                        }
                        EXPECT_EQ(schema[2].type->to_string(
                                          *block.get_by_position(project_ns ? 2 : 1).column, row),
                                  expected_plain[output_row]);
                        // An instant sibling must retain the session zone when plain values use the writer zone.
                        EXPECT_EQ(schema[3].type->to_string(
                                          *block.get_by_position(project_ns ? 3 : 2).column, row),
                                  expected_instant[output_row]);
                    }
                }
                EXPECT_EQ(output_row, seconds.size());
                EXPECT_EQ(profile.get_counter("OrcRowReadersCreated")->value(), 1);
                const auto& stats = reader->reader_statistics();
                EXPECT_EQ(stats.lazy_read_filtered_rows + (lazy ? stats.filtered_group_rows : 0),
                          lazy ? threshold + 1 : 0);
            }
        }
    }
}

Status decode_orc_timestamp_boundary(int64_t seconds, int64_t nanoseconds, bool file_is_instant,
                                     bool use_timestamp_tz,
                                     const cctz::time_zone& timezone = cctz::utc_time_zone(),
                                     std::string* decoded_value = nullptr) {
    auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
            file_is_instant ? "timestamp with local time zone" : "timestamp"));
    ::orc::TimestampVectorBatch batch(1, *::orc::getDefaultPool());
    batch.numElements = 1;
    batch.data[0] = seconds;
    batch.nanoseconds[0] = nanoseconds;
    const OrcTimestampDecodeContext timestamp_context(timezone);
    OrcDecodedColumnView view {.file_type = type.get(),
                               .selected_type = type.get(),
                               .batch = &batch,
                               .rows = 1,
                               .timestamp_context = &timestamp_context,
                               .enable_mapping_timestamp_tz = use_timestamp_tz};
    if (use_timestamp_tz) {
        DataTypeTimeStampTz data_type(6);
        auto column = data_type.create_column();
        auto status = data_type.get_serde()->read_column_from_orc(*column, view);
        if (status.ok() && decoded_value != nullptr) {
            *decoded_value = data_type.to_string(*column, 0);
        }
        return status;
    }
    DataTypeDateTimeV2 data_type(6);
    auto column = data_type.create_column();
    auto status = data_type.get_serde()->read_column_from_orc(*column, view);
    if (status.ok() && decoded_value != nullptr) {
        *decoded_value = data_type.to_string(*column, 0);
    }
    return status;
}

TEST_F(NewOrcReaderTest, PlainTimestampRoundsCarryInCivilTimeAcrossDstTransitions) {
    TimezoneUtils::load_timezones_to_cache();
    cctz::time_zone los_angeles;
    ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone("America/Los_Angeles", los_angeles));

    constexpr int64_t ROUNDING_CARRY_NANOS = 999999500;
    std::string decoded_value;
    ASSERT_TRUE(decode_orc_timestamp_boundary(1636275599, ROUNDING_CARRY_NANOS, false, false,
                                              los_angeles, &decoded_value)
                        .ok());
    EXPECT_EQ(decoded_value, "2021-11-07 02:00:00.000000");

    ASSERT_TRUE(decode_orc_timestamp_boundary(1615715999, ROUNDING_CARRY_NANOS, false, false,
                                              los_angeles, &decoded_value)
                        .ok());
    EXPECT_EQ(decoded_value, "2021-03-14 02:00:00.000000");
}

TEST_F(NewOrcReaderTest, TimestampInstantKeepsEpochCarryAcrossDstTransitions) {
    TimezoneUtils::load_timezones_to_cache();
    cctz::time_zone los_angeles;
    ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone("America/Los_Angeles", los_angeles));

    constexpr int64_t ROUNDING_CARRY_NANOS = 999999500;
    std::string decoded_value;
    ASSERT_TRUE(decode_orc_timestamp_boundary(1636275599, ROUNDING_CARRY_NANOS, true, true,
                                              los_angeles, &decoded_value)
                        .ok());
    EXPECT_EQ(decoded_value, "2021-11-07 09:00:00.000000+00:00");

    ASSERT_TRUE(decode_orc_timestamp_boundary(1615715999, ROUNDING_CARRY_NANOS, true, true,
                                              los_angeles, &decoded_value)
                        .ok());
    EXPECT_EQ(decoded_value, "2021-03-14 10:00:00.000000+00:00");
}

TEST_F(NewOrcReaderTest, PlainTimestampDstCarryMatchesStripeStatistics) {
    const auto file_path = (_test_dir / "timestamp_dst_carry_statistics.orc").string();
    constexpr int64_t BEFORE_DST_ROLLBACK = 1636275599;
    constexpr int64_t ROUNDING_CARRY_NANOS = 999999500;
    write_two_stripe_constant_timestamp_file(file_path, BEFORE_DST_ROLLBACK, BEFORE_DST_ROLLBACK,
                                             "America/Los_Angeles", ROUNDING_CARRY_NANOS);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("America/Los_Angeles");
    auto reader = create_reader_for_path(file_path);
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(0))});
    format::FileAggregateResult aggregate_result;
    ASSERT_TRUE(reader->get_aggregate_result(aggregate_request, &aggregate_result).ok());
    ASSERT_EQ(aggregate_result.columns.size(), 1);
    const auto expected = make_datetime_v2(2021, 11, 7, 2, 0, 0);
    EXPECT_EQ(aggregate_result.columns[0].min_value.get<TYPE_DATETIMEV2>(), expected);
    EXPECT_EQ(aggregate_result.columns[0].max_value.get<TYPE_DATETIMEV2>(), expected);
}

TEST_F(NewOrcReaderTest, TimestampAcceptsDorisYearZeroBoundary) {
    constexpr int64_t MIN_DORIS_EPOCH_SECOND = -62167219200LL;
    EXPECT_TRUE(decode_orc_timestamp_boundary(MIN_DORIS_EPOCH_SECOND, 0, false, false).ok());
    EXPECT_TRUE(decode_orc_timestamp_boundary(MIN_DORIS_EPOCH_SECOND, 0, true, true).ok());
}

TEST_F(NewOrcReaderTest, PlainTimestampAcceptsDorisBoundariesAcrossTimezones) {
    const auto plus_eight = cctz::fixed_time_zone(std::chrono::hours(8));
    const auto minus_eight = cctz::fixed_time_zone(std::chrono::hours(-8));
    constexpr int64_t YEAR_ZERO_IN_PLUS_EIGHT = -62167248000LL;
    constexpr int64_t YEAR_9999_END_IN_MINUS_EIGHT = 253402329599LL;
    EXPECT_TRUE(decode_orc_timestamp_boundary(YEAR_ZERO_IN_PLUS_EIGHT, 0, false, false, plus_eight)
                        .ok());
    EXPECT_TRUE(decode_orc_timestamp_boundary(YEAR_9999_END_IN_MINUS_EIGHT, 999999000, false, false,
                                              minus_eight)
                        .ok());
}

TEST_F(NewOrcReaderTest, TimestampRoundingRejectsUpperDorisBoundary) {
    // 253402300799 is 9999-12-31 23:59:59 UTC; rounding the fractional part carries
    // into year 10000, which neither Doris timestamp representation can store.
    constexpr int64_t MAX_DORIS_EPOCH_SECOND = 253402300799LL;
    constexpr int64_t ROUNDING_CARRY_NANOS = 999999500;
    EXPECT_FALSE(decode_orc_timestamp_boundary(MAX_DORIS_EPOCH_SECOND, ROUNDING_CARRY_NANOS, false,
                                               false)
                         .ok());
    EXPECT_FALSE(
            decode_orc_timestamp_boundary(MAX_DORIS_EPOCH_SECOND, ROUNDING_CARRY_NANOS, true, true)
                    .ok());
}

TEST_F(NewOrcReaderTest, TimestampRoundingRejectsSecondOverflow) {
    constexpr int64_t ROUNDING_CARRY_NANOS = 999999500;
    EXPECT_FALSE(decode_orc_timestamp_boundary(std::numeric_limits<int64_t>::max(),
                                               ROUNDING_CARRY_NANOS, false, false)
                         .ok());
    EXPECT_FALSE(decode_orc_timestamp_boundary(std::numeric_limits<int64_t>::max(),
                                               ROUNDING_CARRY_NANOS, true, true)
                         .ok());
}

TEST_F(NewOrcReaderTest, TimestampInstantMappedToDatetimeRoundsBeforeTimezoneConversion) {
    TimezoneUtils::load_timezones_to_cache();
    cctz::time_zone los_angeles;
    ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone("America/Los_Angeles", los_angeles));

    constexpr int64_t ROUNDING_CARRY_NANOS = 999999500;
    std::string decoded_value;
    ASSERT_TRUE(decode_orc_timestamp_boundary(1636275599, ROUNDING_CARRY_NANOS, true, false,
                                              los_angeles, &decoded_value)
                        .ok());
    EXPECT_EQ(decoded_value, "2021-11-07 01:00:00.000000");
}

TEST_F(NewOrcReaderTest, TimestampInstantRoundingCanEnterDorisRange) {
    constexpr int64_t MIN_DORIS_EPOCH_SECOND = -62167219200LL;
    constexpr int64_t ROUNDING_CARRY_NANOS = 999999500;
    std::string decoded_value;
    ASSERT_TRUE(decode_orc_timestamp_boundary(MIN_DORIS_EPOCH_SECOND - 1, ROUNDING_CARRY_NANOS,
                                              true, false, cctz::utc_time_zone(), &decoded_value)
                        .ok());
    EXPECT_EQ(decoded_value, "0000-01-01 00:00:00.000000");
}

TEST_F(NewOrcReaderTest, TimestampRejectsYearsBeforeNarrowingToPackedStorage) {
    const auto utc = cctz::utc_time_zone();
    for (int year : {-65536, 65536, 65537}) {
        const auto seconds =
                cctz::convert(cctz::civil_second(year, 1, 1), utc).time_since_epoch().count();
        for (bool file_is_instant : {false, true}) {
            // These years wrap into valid packed years if checked only after from_unixtime().
            EXPECT_EQ(decode_orc_timestamp_boundary(seconds, 0, file_is_instant, false).code(),
                      ErrorCode::DATA_QUALITY_ERROR);
        }
        EXPECT_EQ(decode_orc_timestamp_boundary(seconds, 0, true, true).code(),
                  ErrorCode::DATA_QUALITY_ERROR);
    }
}

TEST_F(NewOrcReaderTest, TimestampRejectsInvalidNanosecondsWithoutCrashing) {
    EXPECT_EQ(decode_orc_timestamp_boundary(0, -1, false, false).code(),
              ErrorCode::DATA_QUALITY_ERROR);
    EXPECT_EQ(decode_orc_timestamp_boundary(0, 1000000000, true, false).code(),
              ErrorCode::DATA_QUALITY_ERROR);
}

TEST_F(NewOrcReaderTest, TimestampSargMatchesRoundedMicroseconds) {
    const auto file_path = (_test_dir / "timestamp_rounding_sarg.orc").string();
    write_timestamp_rounding_orc_file(file_path, 1);
    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type),
                    std::vector<Field> {Field::create_field<TYPE_DATETIMEV2>(
                            make_datetime_v2(1970, 1, 1, 0, 0, 1, 111002))},
                    "timestamp_col")));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block({schema[0]});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(schema[0].type->to_string(*block.get_by_position(0).column, 0),
              "1970-01-01 00:00:01.111002");
}

TEST_F(NewOrcReaderTest, TimestampSargMillisecondBoundsNeverPruneMatches) {
    auto scan_rows = [&](std::string_view suffix, TExprOpcode::type comparison_op,
                         uint32_t literal_microseconds, bool not_in = false) {
        const auto file_path = (_test_dir / fmt::format("timestamp_sarg_{}.orc", suffix)).string();
        // The first stripe rounds 1.111001900 to 1.111002, while the second rounds the same
        // fractional part at second 10. Millisecond statistics must never make the SARG stricter
        // than Doris's exact microsecond row comparison.
        write_two_stripe_constant_timestamp_file(file_path, 1, 10, "GMT", 111001900);
        auto reader = create_reader_for_path(file_path);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        state.set_timezone("+00:00");
        EXPECT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        EXPECT_TRUE(reader->get_schema(&schema).ok());
        EXPECT_EQ(schema.size(), 2);

        const auto literal = Field::create_field<TYPE_DATETIMEV2>(
                make_datetime_v2(1970, 1, 1, 0, 0, 1, literal_microseconds));
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        if (not_in) {
            request->conjuncts.push_back(
                    VExprContext::create_shared(std::make_shared<NullableInExpr<TYPE_DATETIMEV2>>(
                            0, remove_nullable(schema[0].type), std::vector<Field> {literal},
                            "timestamp_col", true)));
        } else {
            request->conjuncts.push_back(VExprContext::create_shared(
                    std::make_shared<NullableGreaterThanExpr<TYPE_DATETIMEV2>>(
                            0, remove_nullable(schema[0].type), literal, "timestamp_col", false,
                            comparison_op)));
        }
        EXPECT_TRUE(reader->open(request).ok());

        bool eof = false;
        size_t result_rows = 0;
        while (!eof) {
            Block block = build_file_block({schema[0]});
            size_t rows = 0;
            EXPECT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            result_rows += rows;
        }
        return std::pair {result_rows, reader->reader_statistics().filtered_row_groups};
    };

    EXPECT_EQ(scan_rows("gt", TExprOpcode::GT, 111001).first, 400);
    EXPECT_EQ(scan_rows("lt", TExprOpcode::LT, 111003).first, 200);
    const auto not_equal = scan_rows("ne", TExprOpcode::NE, 111001);
    EXPECT_EQ(not_equal.first, 400);
    EXPECT_EQ(not_equal.second, 0);
    const auto not_in = scan_rows("not_in", TExprOpcode::INVALID_OPCODE, 111001, true);
    EXPECT_EQ(not_in.first, 400);
    EXPECT_EQ(not_in.second, 0);
}

TEST_F(NewOrcReaderTest, TimestampSargExactEpochBypassesUnsafeRoundingBounds) {
    const auto file_path = (_test_dir / "timestamp_sarg_exact_epoch.orc").string();
    // Values within half a microsecond of the epoch round to zero; its lower bound is negative.
    write_two_stripe_constant_timestamp_file(file_path, -2, 0, "GMT", 499);
    ASSERT_EQ(get_orc_stripe_count(file_path), 2);

    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type),
                    std::vector<Field> {
                            Field::create_field<TYPE_DATETIMEV2>(make_datetime_v2(1970, 1, 1))},
                    "timestamp_col")));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    size_t result_rows = 0;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        result_rows += rows;
    }
    EXPECT_EQ(result_rows, 200);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 0);
    EXPECT_EQ(reader->reader_statistics().filtered_group_rows, 0);
}

TEST_F(NewOrcReaderTest, NegativeTimestampRoundingBypassesUnsafeSarg) {
    const auto file_path = (_test_dir / "negative_timestamp_rounding_sarg.orc").string();
    write_timestamp_rounding_orc_file(file_path, 1, 3);
    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type),
                    std::vector<Field> {Field::create_field<TYPE_DATETIMEV2>(
                            make_datetime_v2(1969, 12, 31, 23, 59, 58, 999999))},
                    "timestamp_col")));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block({schema[0]});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(schema[0].type->to_string(*block.get_by_position(0).column, 0),
              "1969-12-31 23:59:58.999999");
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
}

TEST_F(NewOrcReaderTest, NegativeTimestampNotInEpochBypassesUnsafeSarg) {
    const auto file_path = (_test_dir / "negative_timestamp_not_in_epoch.orc").string();
    write_timestamp_rounding_orc_file(file_path, 1, 3);
    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("+00:00");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInExpr<TYPE_DATETIMEV2>>(
                    0, remove_nullable(schema[0].type),
                    std::vector<Field> {
                            Field::create_field<TYPE_DATETIMEV2>(make_datetime_v2(1970, 1, 1))},
                    "timestamp_col", true)));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block({schema[0]});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(schema[0].type->to_string(*block.get_by_position(0).column, 0),
              "1969-12-31 23:59:58.999999");
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups, 0);
}

TEST_F(NewOrcReaderTest, ReadHive11DecimalUsesBatchScale) {
    const auto file_path = find_repo_file(
            "contrib/apache-orc/java/core/src/test/resources/orc-file-11-format.orc");
    ASSERT_TRUE(std::filesystem::exists(file_path)) << file_path;
    auto reader = create_reader_for_path(file_path.string());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    const auto decimal_it = std::ranges::find_if(
            schema, [](const format::ColumnDefinition& field) { return field.name == "decimal1"; });
    ASSERT_NE(decimal_it, schema.end());

    Block block = build_file_block({*decimal_it});
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(decimal_it->file_local_id())};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_GE(rows, 1);
    EXPECT_EQ(decimal_it->type->to_string(*block.get_by_position(0).column, 0),
              "12345678.6547450000");
}

TEST_F(NewOrcReaderTest, TimestampInstantWithoutMappingUsesSessionTimezone) {
    const auto primitive_file_path = (_test_dir / "timestamp_instant_datetime.orc").string();
    write_primitive_orc_file(primitive_file_path);
    auto reader = create_reader_for_path(primitive_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("Asia/Shanghai");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 16);
    ASSERT_EQ(remove_nullable(schema[13].type)->get_primitive_type(), TYPE_DATETIMEV2);

    Block block = build_file_block({schema[13]});
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(13)};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, PRIMITIVE_ROW_COUNT);
    EXPECT_EQ(schema[13].type->to_string(*block.get_by_position(0).column, 0),
              "1970-01-01 08:00:02.345678");
    EXPECT_EQ(schema[13].type->to_string(*block.get_by_position(0).column, 2),
              "2021-01-01 08:00:01.654321");
}

TEST_F(NewOrcReaderTest, TimestampInstantWithMappingReadsTimestampTz) {
    const auto primitive_file_path = (_test_dir / "timestamp_instant_tz.orc").string();
    write_primitive_orc_file(primitive_file_path);
    auto reader = create_reader_for_path(primitive_file_path, nullptr, nullptr, std::nullopt, true);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("Asia/Shanghai");
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 16);
    ASSERT_EQ(remove_nullable(schema[13].type)->get_primitive_type(), TYPE_TIMESTAMPTZ);
    ASSERT_EQ(remove_nullable(schema[13].type)->get_scale(), 6);

    Block block = build_file_block({schema[13]});
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(13)};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, PRIMITIVE_ROW_COUNT);

    const auto& timestamp_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& timestamp_values =
            assert_cast<const ColumnTimeStampTz&>(timestamp_nullable.get_nested_column());
    EXPECT_FALSE(timestamp_nullable.is_null_at(0));
    EXPECT_TRUE(timestamp_nullable.is_null_at(NULL_ROW));
    EXPECT_EQ(timestamp_values.get_element(0).to_string(state.timezone_obj(), 6),
              "1970-01-01 08:00:02.345678+08:00");
    EXPECT_EQ(timestamp_values.get_element(2).to_string(state.timezone_obj(), 6),
              "2021-01-01 08:00:01.654321+08:00");
    EXPECT_EQ(timestamp_values.get_element(0).to_string(cctz::utc_time_zone(), 6),
              "1970-01-01 00:00:02.345678+00:00");
}

TEST_F(NewOrcReaderTest, ReadsProjectedColumnIntoRequestedBlockPosition) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    Block block;
    block.insert({schema[1].type->create_column(), schema[1].type, schema[1].name});

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(1)};
    request->local_positions.emplace(format::LocalColumnId(1), format::LocalIndex(0));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, ROW_COUNT);

    const auto& values_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& values = assert_cast<const ColumnString&>(values_nullable.get_nested_column());
    EXPECT_EQ(values.get_data_at(0).to_string(), "one");
    EXPECT_EQ(values.get_data_at(4).to_string(), "five");
}

TEST_F(NewOrcReaderTest, CountPlaceholderFollowsLazyPredicateSelection) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder builder(request.get());
    ASSERT_TRUE(builder.add_non_predicate_column(field_projection(0)).ok());
    ASSERT_TRUE(builder.add_non_predicate_column(field_projection(1)).ok());
    request->mark_count_star_placeholders();
    ASSERT_TRUE(builder.add_predicate_column(field_projection(0)).ok());
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 2)));
    ASSERT_TRUE(reader->open(request).ok());
    Block block;
    block.insert({schema[0].type, schema[0].name});
    block.insert({std::make_shared<DataTypeUInt8>(), "placeholder"});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(block.get_by_position(0).get_nullable_column().get_nested_column().get_int(0), 3);
    EXPECT_EQ(block.get_by_position(1).column->size(), rows);
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 2);
}

TEST_F(NewOrcReaderTest, ReadsIntoSparseBlockPositions) {
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->local_positions.emplace(format::LocalColumnId(1), format::LocalIndex(2));
    const auto status = reader->open(request);
    ASSERT_TRUE(status.ok()) << status;

    Block block;
    block.insert({schema[0].type, schema[0].name});
    block.insert({schema[0].type, "reserved"});
    block.insert({schema[1].type, schema[1].name});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, ROW_COUNT);
    EXPECT_EQ(block.get_by_position(0).get_nullable_column().get_nested_column().get_int(0), 1);
    EXPECT_EQ(block.get_by_position(1).column->size(), 0);
    EXPECT_EQ(block.get_by_position(2)
                      .get_nullable_column()
                      .get_nested_column()
                      .get_data_at(4)
                      .to_string(),
              "five");
}

TEST_F(NewOrcReaderTest, ChildlessPartialReadsWholeFieldsAndListElements) {
    const auto path = (_test_dir / "whole_fields.orc").string();
    write_complex_orc_file(path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto reader = create_reader_for_path(path);
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    for (const auto& field : schema) {
        request->non_predicate_columns.push_back(make_projection(field, false));
    }
    request->non_predicate_columns[3].children.push_back(
            make_projection(schema[3].children[0], false));
    const auto status = reader->open(request);
    ASSERT_TRUE(status.ok()) << status;
    auto block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, COMPLEX_ROW_COUNT);
    EXPECT_TRUE(block.check_type_and_column().ok());
    const auto& list = assert_cast<const ColumnArray&>(
            block.get_by_position(3).get_nullable_column().get_nested_column());
    const auto& elements = assert_cast<const ColumnNullable&>(list.get_data());
    EXPECT_EQ(assert_cast<const ColumnStruct&>(elements.get_nested_column()).tuple_size(), 2);
    EXPECT_EQ(elements.size(), 3);
}

TEST_F(NewOrcReaderTest, ReadComplexTypes) {
    const auto complex_file_path = (_test_dir / "complex.orc").string();
    write_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 5);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_STRUCT);
    EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(), TYPE_ARRAY);
    EXPECT_EQ(remove_nullable(schema[2].type)->get_primitive_type(), TYPE_MAP);
    EXPECT_EQ(remove_nullable(schema[3].type)->get_primitive_type(), TYPE_ARRAY);
    EXPECT_EQ(remove_nullable(schema[4].type)->get_primitive_type(), TYPE_MAP);
    ASSERT_EQ(schema[0].children.size(), 2);
    ASSERT_EQ(schema[1].children.size(), 1);
    ASSERT_EQ(schema[2].children.size(), 2);
    ASSERT_EQ(schema[3].children.size(), 1);
    ASSERT_EQ(schema[3].children[0].children.size(), 2);
    ASSERT_EQ(schema[4].children.size(), 2);
    ASSERT_EQ(schema[4].children[1].children.size(), 2);
    EXPECT_EQ(schema[0].children[0].local_id, 0);
    EXPECT_EQ(schema[1].children[0].local_id, 0);
    EXPECT_EQ(schema[2].children[0].local_id, 0);
    EXPECT_EQ(schema[2].children[1].local_id, 1);

    Block block = build_file_block(schema);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1), field_projection(2),
                                      field_projection(3), field_projection(4)};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, COMPLEX_ROW_COUNT);

    const auto& struct_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& struct_column =
            assert_cast<const ColumnStruct&>(struct_nullable.get_nested_column());
    ASSERT_EQ(struct_column.tuple_size(), 2);
    const auto& struct_a = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(struct_column.get_column(0)).get_nested_column());
    const auto& struct_b = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(struct_column.get_column(1)).get_nested_column());
    EXPECT_EQ(struct_a.get_element(0), 10);
    EXPECT_EQ(struct_a.get_element(2), 30);
    EXPECT_EQ(struct_b.get_data_at(0).to_string(), "ten");
    EXPECT_EQ(struct_b.get_data_at(2).to_string(), "thirty");

    const auto& array_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& array_column = assert_cast<const ColumnArray&>(array_nullable.get_nested_column());
    ASSERT_EQ(array_column.get_offsets().size(), COMPLEX_ROW_COUNT);
    EXPECT_EQ(array_column.get_offsets()[0], 1);
    EXPECT_EQ(array_column.get_offsets()[1], 1);
    EXPECT_EQ(array_column.get_offsets()[2], 3);
    const auto& array_values = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(array_column.get_data()).get_nested_column());
    ASSERT_EQ(array_values.size(), 3);
    EXPECT_EQ(array_values.get_element(0), 1);
    EXPECT_EQ(array_values.get_element(2), 3);

    const auto& map_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& map_column = assert_cast<const ColumnMap&>(map_nullable.get_nested_column());
    ASSERT_EQ(map_column.get_offsets().size(), COMPLEX_ROW_COUNT);
    EXPECT_EQ(map_column.get_offsets()[0], 2);
    EXPECT_EQ(map_column.get_offsets()[1], 2);
    EXPECT_EQ(map_column.get_offsets()[2], 3);
    const auto& map_keys = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(map_column.get_keys()).get_nested_column());
    const auto& map_values = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(map_column.get_values()).get_nested_column());
    EXPECT_EQ(map_keys.get_data_at(0).to_string(), "a");
    EXPECT_EQ(map_keys.get_data_at(2).to_string(), "c");
    EXPECT_EQ(map_values.get_element(0), 100);
    EXPECT_EQ(map_values.get_element(2), 300);
}

TEST_F(NewOrcReaderTest, ReadMapDecimalDateWithCenturyBoundary) {
    const auto file_path = (_test_dir / "map_decimal_date.orc").string();
    write_map_decimal_date_orc_file(file_path);
    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(remove_nullable(schema[1].type)->get_primitive_type(), TYPE_MAP);
    ASSERT_EQ(schema[1].children.size(), 2);

    Block block = build_file_block(schema);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 4);

    const auto& map_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& map_column = assert_cast<const ColumnMap&>(map_nullable.get_nested_column());
    ASSERT_EQ(map_column.get_offsets().size(), 4);
    ASSERT_EQ(map_column.get_values().size(), 4);
    EXPECT_EQ(schema[1].children[1].type->to_string(map_column.get_values(), 0), "0000-01-01");
    EXPECT_EQ(schema[1].children[1].type->to_string(map_column.get_values(), 1), "9999-12-31");
    EXPECT_EQ(schema[1].children[1].type->to_string(map_column.get_values(), 2), "0000-12-29");
    EXPECT_EQ(schema[1].children[1].type->to_string(map_column.get_values(), 3), "1000-10-16");
}

// ORC DATE is a proleptic Gregorian day ordinal, so year zero is the window where Doris's own
// MySQL-calendar day number disagrees with the file. Pin the decode there, including a null row
// whose payload must never be looked at.
TEST_F(NewOrcReaderTest, ReadDateYearZeroWindow) {
    const auto file_path = (_test_dir / "date_year_zero.orc").string();
    write_date_orc_file(file_path, {orc_date_offset(0, 1, 1), orc_date_offset(0, 2, 28),
                                    orc_date_offset(0, 3, 1), std::nullopt,
                                    orc_date_offset(1970, 1, 1), orc_date_offset(2024, 1, 1)});
    auto reader = create_reader_for_path(file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);

    Block block = build_file_block(schema);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 6);

    const auto& nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const std::vector<std::string> expected = {"0000-01-01", "0000-02-28", "0000-03-01",
                                               "",           "1970-01-01", "2024-01-01"};
    for (size_t row = 0; row < expected.size(); ++row) {
        if (expected[row].empty()) {
            EXPECT_TRUE(nullable.is_null_at(row)) << "row " << row;
            continue;
        }
        ASSERT_FALSE(nullable.is_null_at(row)) << "row " << row;
        EXPECT_EQ(expected[row], schema[1].type->to_string(nullable, row)) << "row " << row;
    }
}

TEST_F(NewOrcReaderTest, ReadDateRejectsUnrepresentableOrdinals) {
    // -719469 is 0000-02-29, which exists in the proleptic Gregorian calendar but not in Doris;
    // -719530 is below 0000-01-01. Both used to decode as 1900-01-01 through the day dictionary.
    for (const int64_t bad_offset : {int64_t {-719469}, int64_t {-719530}, int64_t {2932897}}) {
        const auto file_path = (_test_dir / fmt::format("date_bad_{}.orc", bad_offset)).string();
        write_date_orc_file(file_path, {orc_date_offset(2024, 1, 1), bad_offset});
        auto reader = create_reader_for_path(file_path);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        Block block = build_file_block(schema);
        auto request = std::make_shared<format::FileScanRequest>();
        request->non_predicate_columns = {field_projection(0), field_projection(1)};
        ASSERT_TRUE(reader->open(request).ok());

        size_t rows = 0;
        bool eof = false;
        const auto status = reader->get_block(&block, &rows, &eof);
        EXPECT_FALSE(status.ok()) << "offset " << bad_offset;
        // The message must name the column and the offending value, and must not claim a format
        // it did not come from: the helper is shared with Parquet.
        EXPECT_NE(std::string::npos, status.to_string().find("outside the Doris DATE range"))
                << status.to_string();
        EXPECT_NE(std::string::npos, status.to_string().find(std::to_string(bad_offset)))
                << status.to_string();
        EXPECT_NE(std::string::npos, status.to_string().find("'d'")) << status.to_string();
        EXPECT_EQ(std::string::npos, status.to_string().find("Parquet")) << status.to_string();
    }
}

// A pushed-down MIN/MAX is answered from stripe statistics without reading a row, so the
// statistics have to be decoded with exactly the same calendar as the rows. Decoding them through
// the day dictionary used to report 1900-01-01 as the minimum of a file whose smallest row is
// 0000-01-01 -- a value present in no row at all.
TEST_F(NewOrcReaderTest, AggregatePushdownDateMinMaxAgreesWithRowDecode) {
    const auto file_path = (_test_dir / "date_year_zero_minmax.orc").string();
    write_date_orc_file(file_path, {orc_date_offset(0, 1, 1), orc_date_offset(0, 2, 1),
                                    std::nullopt, orc_date_offset(0, 2, 28)});
    RuntimeState state {TQueryOptions(), TQueryGlobals()};

    auto reader = create_reader_for_path(file_path);
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(1))});
    format::FileAggregateResult aggregate_result;
    const auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(aggregate_result.columns.size(), 1);
    EXPECT_EQ(aggregate_result.count, 4);
    ASSERT_TRUE(aggregate_result.columns[0].has_min);
    ASSERT_TRUE(aggregate_result.columns[0].has_max);
    EXPECT_EQ(aggregate_result.columns[0].min_value.get<TYPE_DATEV2>(), make_date_v2(0, 1, 1));
    EXPECT_EQ(aggregate_result.columns[0].max_value.get<TYPE_DATEV2>(), make_date_v2(0, 2, 28));
}

TEST_F(NewOrcReaderTest, AggregatePushdownDateMinMaxFallsBackForUnrepresentableBound) {
    const auto file_path = (_test_dir / "date_minmax_fallback.orc").string();
    // The minimum is the proleptic-only 0000-02-29: no Doris DATE bounds this file, so the
    // statistics must be refused rather than silently rounded onto a neighbouring day.
    write_date_orc_file(file_path, {std::optional<int64_t> {-719469}, orc_date_offset(2024, 1, 1)});
    RuntimeState state {TQueryOptions(), TQueryGlobals()};

    auto reader = create_reader_for_path(file_path);
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::MINMAX;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(1))});
    format::FileAggregateResult aggregate_result;
    const auto status = reader->get_aggregate_result(aggregate_request, &aggregate_result);
    EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
}

TEST_F(NewOrcReaderTest, ReadDeepNestedComplexTypes) {
    const auto complex_file_path = (_test_dir / "deep_complex.orc").string();
    write_deep_nested_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_INT);
    EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(), TYPE_ARRAY);
    ASSERT_EQ(schema[1].children.size(), 1);
    ASSERT_EQ(schema[1].children[0].children.size(), 2);
    ASSERT_EQ(schema[1].children[0].children[1].children.size(), 2);
    ASSERT_EQ(schema[1].children[0].children[1].children[1].children.size(), 1);
    ASSERT_EQ(schema[1].children[0].children[1].children[1].children[0].children.size(), 2);

    Block block = build_file_block(schema);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, DEEP_NESTED_ROW_COUNT);

    const auto& ids_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& ids = assert_cast<const ColumnInt32&>(ids_nullable.get_nested_column());
    expect_int32_values(ids, {1, 2, 3, 4});

    expect_deep_nested_column(
            *block.get_by_position(1).column, {false, true, false, false}, {1, 1, 3, 4},
            {"row1", "row3_left", "row3_right", "row4"}, {1, 2, 4, 5},
            {"row1_key", "row3_left_key", "row3_right_a", "row3_right_empty", "row4_key"},
            {2, 3, 5, 5, 6}, {10, 11, 30, 31, 32, 40},
            {"ten", "eleven", "thirty", "thirty_one", "thirty_two", "forty"});
}

TEST_F(NewOrcReaderTest, ReadProjectedStructChildren) {
    const auto complex_file_path = (_test_dir / "complex_struct_projection.orc").string();
    write_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema[0].children.size(), 2);

    DataTypes child_types {schema[0].children[0].type};
    Strings child_names {schema[0].children[0].name};
    auto projected_type = make_nullable(std::make_shared<DataTypeStruct>(child_types, child_names));
    Block block;
    block.insert({projected_type->create_column(), projected_type, schema[0].name});

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    auto projection = make_projection(schema[0], false);
    projection.children.push_back(make_projection(schema[0].children[0]));
    request->non_predicate_columns[0] = std::move(projection);
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, COMPLEX_ROW_COUNT);

    const auto& struct_column = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    ASSERT_EQ(struct_column.tuple_size(), 1);
    const auto& struct_a = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(struct_column.get_column(0)).get_nested_column());
    EXPECT_EQ(struct_a.get_element(0), 10);
    EXPECT_EQ(struct_a.get_element(1), 20);
    EXPECT_EQ(struct_a.get_element(2), 30);
}

TEST_F(NewOrcReaderTest, ReadProjectedListElementStructChildren) {
    const auto complex_file_path = (_test_dir / "complex_list_projection.orc").string();
    write_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema[3].children.size(), 1);
    ASSERT_EQ(schema[3].children[0].children.size(), 2);

    DataTypes projected_element_child_types {schema[3].children[0].children[0].type};
    Strings projected_element_child_names {schema[3].children[0].children[0].name};
    auto projected_element_type = make_nullable(std::make_shared<DataTypeStruct>(
            projected_element_child_types, projected_element_child_names));
    auto projected_type = make_nullable(std::make_shared<DataTypeArray>(projected_element_type));
    Block block;
    block.insert({projected_type->create_column(), projected_type, schema[3].name});

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(3)};
    request->local_positions.emplace(format::LocalColumnId(3), format::LocalIndex(0));
    auto projection = make_projection(schema[3], false);
    auto element_projection = make_projection(schema[3].children[0], false);
    element_projection.children.push_back(make_projection(schema[3].children[0].children[0]));
    projection.children.push_back(std::move(element_projection));
    request->non_predicate_columns[0] = std::move(projection);
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, COMPLEX_ROW_COUNT);

    const auto& array_column = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    ASSERT_EQ(array_column.get_offsets().size(), COMPLEX_ROW_COUNT);
    EXPECT_EQ(array_column.get_offsets()[0], 1);
    EXPECT_EQ(array_column.get_offsets()[1], 3);
    EXPECT_EQ(array_column.get_offsets()[2], 3);

    const auto& element_nullable = assert_cast<const ColumnNullable&>(array_column.get_data());
    const auto& element_struct =
            assert_cast<const ColumnStruct&>(element_nullable.get_nested_column());
    ASSERT_EQ(element_struct.tuple_size(), 1);
    const auto& element_a = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(element_struct.get_column(0)).get_nested_column());
    ASSERT_EQ(element_a.size(), 3);
    EXPECT_EQ(element_a.get_element(0), 1);
    EXPECT_EQ(element_a.get_element(1), 2);
    EXPECT_EQ(element_a.get_element(2), 3);
}

void check_list_presence(const Block& block) {
    const auto& array_column = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    ASSERT_EQ(array_column.get_offsets().size(), COMPLEX_ROW_COUNT);
    EXPECT_EQ(array_column.get_offsets()[0], 1);
    EXPECT_EQ(array_column.get_offsets()[1], 3);
    EXPECT_EQ(array_column.get_offsets()[2], 3);

    const auto& element_nullable = assert_cast<const ColumnNullable&>(array_column.get_data());
    ASSERT_EQ(element_nullable.size(), 3);
    EXPECT_NE(check_and_get_column<ColumnUInt8>(element_nullable.get_nested_column()), nullptr);
    for (size_t i = 0; i < element_nullable.size(); ++i) {
        EXPECT_FALSE(element_nullable.is_null_at(i));
    }
}

TEST_F(NewOrcReaderTest, PhysicalEmptyStructRequiresExplicitPresenceProjection) {
    auto type = ::orc::createStructType();
    type->addStructField("empty", ::orc::createStructType());
    type->addStructField("id", ::orc::createPrimitiveType(::orc::INT));
    MemoryOutputStream stream(1024 * 1024);
    ::orc::WriterOptions options;
    auto writer = ::orc::createWriter(*type, &stream, options);
    auto batch = writer->createRowBatch(2);
    auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    root.numElements = 2;
    auto& empty = *root.fields[0];
    empty.numElements = 2;
    empty.hasNulls = true;
    empty.notNull[0] = 1;
    empty.notNull[1] = 0;
    auto& ids = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[1]);
    ids.numElements = 2;
    ids.data[0] = 1;
    ids.data[1] = 2;
    writer->add(*batch);
    writer->close();
    const auto path = (_test_dir / "empty_struct.orc").string();
    std::ofstream(path, std::ios::binary)
            .write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto reader = create_reader_for_path(path);
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_STRUCT);
    EXPECT_TRUE(schema[0].children.empty());
    auto full = std::make_shared<format::FileScanRequest>();
    full->non_predicate_columns = {field_projection(0)};
    EXPECT_TRUE(reader->open(full).is<ErrorCode::NOT_IMPLEMENTED_ERROR>());

    auto count_only = std::make_shared<format::FileScanRequest>();
    count_only->non_predicate_columns = {field_projection(0)};
    count_only->mark_count_star_placeholders();
    ASSERT_TRUE(reader->open(count_only).ok());
    format::FileAggregateRequest count;
    count.agg_type = TPushAggOp::type::COUNT;
    format::FileAggregateResult result;
    ASSERT_TRUE(reader->get_aggregate_result(count, &result).ok());
    EXPECT_EQ(result.count, 2);

    auto presence = std::make_shared<format::FileScanRequest>();
    presence->non_predicate_columns = {format::LocalColumnIndex::nullability_only(0)};
    ASSERT_TRUE(reader->open(presence).ok());
    Block block;
    block.insert({make_nullable(std::make_shared<DataTypeUInt8>()), "empty"});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    EXPECT_FALSE(block.get_by_position(0).column->is_null_at(0));
    EXPECT_TRUE(block.get_by_position(0).column->is_null_at(1));
}

TEST_F(NewOrcReaderTest, ReadListElementStructPresence) {
    const auto complex_file_path = (_test_dir / "list_presence.orc").string();
    ASSERT_NO_FATAL_FAILURE(write_complex_orc_file(complex_file_path));
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_GT(schema.size(), 3);

    auto projection = format::LocalColumnIndex::partial_local(3);
    projection.children.push_back(format::LocalColumnIndex::nullability_only(0));
    format::ColumnDefinition projected;
    ASSERT_TRUE(format::project_column_definition(schema[3], projection, &projected).ok());
    Block block;
    block.insert({projected.type, projected.name});
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {projection};
    request->local_positions.emplace(format::LocalColumnId(3), format::LocalIndex(0));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, COMPLEX_ROW_COUNT);

    ASSERT_NO_FATAL_FAILURE(check_list_presence(block));
}

TEST_F(NewOrcReaderTest, ValuePresenceProjectionIncludesImplicitMapKeys) {
    const auto path = (_test_dir / "map_presence.orc").string();
    write_complex_orc_file(path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto reader = create_reader_for_path(path);
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    auto projection = format::LocalColumnIndex::partial_local(4);
    projection.children.push_back(format::LocalColumnIndex::nullability_only(1));
    ASSERT_TRUE(format::FileScanRequestBuilder(request.get())
                        .add_non_predicate_column(projection)
                        .ok());
    const auto status = reader->open(request);
    ASSERT_TRUE(status.ok()) << status;
    const auto type = make_nullable(std::make_shared<DataTypeMap>(
            schema[4].children[0].type, make_nullable(std::make_shared<DataTypeUInt8>())));
    Block block;
    block.insert({type, schema[4].name});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, COMPLEX_ROW_COUNT);
    const auto& map = assert_cast<const ColumnMap&>(
            block.get_by_position(0).get_nullable_column().get_nested_column());
    ASSERT_EQ(map.get_values().size(), 2);
    EXPECT_FALSE(map.get_values().is_null_at(0));
    EXPECT_EQ(map.get_offsets()[1], 1);
    const auto& keys = assert_cast<const ColumnNullable&>(map.get_keys()).get_nested_column();
    EXPECT_EQ(keys.get_data_at(0).to_string(), "first");
    EXPECT_EQ(keys.get_data_at(1).to_string(), "second");
}

TEST_F(NewOrcReaderTest, ReadProjectedMapValueStructChildren) {
    const auto complex_file_path = (_test_dir / "complex_map_projection.orc").string();
    write_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema[4].children.size(), 2);
    ASSERT_EQ(schema[4].children[1].children.size(), 2);

    const auto& key_field = schema[4].children[0];
    const auto& value_field = schema[4].children[1];
    DataTypes projected_value_child_types {value_field.children[0].type};
    Strings projected_value_child_names {value_field.children[0].name};
    auto projected_value_type = make_nullable(std::make_shared<DataTypeStruct>(
            projected_value_child_types, projected_value_child_names));
    auto projected_type =
            make_nullable(std::make_shared<DataTypeMap>(key_field.type, projected_value_type));
    Block block;
    block.insert({projected_type->create_column(), projected_type, schema[4].name});

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(4)};
    request->local_positions.emplace(format::LocalColumnId(4), format::LocalIndex(0));
    auto projection = make_projection(schema[4], false);
    projection.children.push_back(make_projection(key_field));
    auto value_projection = make_projection(value_field, false);
    value_projection.children.push_back(make_projection(value_field.children[0]));
    projection.children.push_back(std::move(value_projection));
    request->non_predicate_columns[0] = std::move(projection);
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, COMPLEX_ROW_COUNT);

    const auto& map_column = assert_cast<const ColumnMap&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    ASSERT_EQ(map_column.get_offsets().size(), COMPLEX_ROW_COUNT);
    EXPECT_EQ(map_column.get_offsets()[0], 1);
    EXPECT_EQ(map_column.get_offsets()[1], 1);
    EXPECT_EQ(map_column.get_offsets()[2], 2);

    const auto& keys = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(map_column.get_keys()).get_nested_column());
    EXPECT_EQ(keys.get_data_at(0).to_string(), "first");
    EXPECT_EQ(keys.get_data_at(1).to_string(), "second");

    const auto& value_nullable = assert_cast<const ColumnNullable&>(map_column.get_values());
    const auto& value_struct = assert_cast<const ColumnStruct&>(value_nullable.get_nested_column());
    ASSERT_EQ(value_struct.tuple_size(), 1);
    const auto& value_a = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(value_struct.get_column(0)).get_nested_column());
    ASSERT_EQ(value_a.size(), 2);
    EXPECT_EQ(value_a.get_element(0), 7);
    EXPECT_EQ(value_a.get_element(1), 8);
}

TEST_F(NewOrcReaderTest, ReadProjectedNestedStructChildFromHiveOrcFixture) {
    const auto archive = find_repo_file(
            "docker/thirdparties/docker-compose/hive/scripts/data/multi_catalog/"
            "orc_nested_types/data.tar.gz");
    ASSERT_TRUE(std::filesystem::exists(archive)) << archive;
    const auto extract_dir = _test_dir / "orc_nested_types";
    std::filesystem::create_directories(extract_dir);
    // Restoring archived ownership requires CAP_CHOWN, which isolated test containers lack.
    const std::string extract_cmd =
            "tar --no-same-owner -xzf '" + archive.string() + "' -C '" + extract_dir.string() + "'";
    ASSERT_EQ(std::system(extract_cmd.c_str()), 0);
    const auto file_path =
            extract_dir /
            "data/nested_types1_orc/part-00001-af6ae8cd-ef39-4a9b-a809-bcbd8aec7ccb-c000."
            "snappy.orc";
    ASSERT_TRUE(std::filesystem::exists(file_path)) << file_path;

    auto reader = create_reader_for_path(file_path.string());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 9);
    const auto& complex_struct = schema[8];
    ASSERT_EQ(complex_struct.name, "complex_struct_col");
    ASSERT_EQ(complex_struct.children.size(), 3);
    const auto& c_field = complex_struct.children[2];
    ASSERT_EQ(c_field.name, "c");

    auto projected_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {c_field.type}, Strings {c_field.name}));
    Block block;
    block.insert({projected_type->create_column(), projected_type, complex_struct.name});

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(complex_struct.file_local_id())};
    request->local_positions.emplace(format::LocalColumnId(complex_struct.file_local_id()),
                                     format::LocalIndex(0));
    auto projection = make_projection(complex_struct, false);
    projection.children.push_back(make_projection(c_field));
    request->non_predicate_columns[0] = std::move(projection);
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 3);

    const auto& root_struct = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    ASSERT_EQ(root_struct.tuple_size(), 1);
    const auto& c_nullable = assert_cast<const ColumnNullable&>(root_struct.get_column(0));
    EXPECT_FALSE(c_nullable.is_null_at(0));
    const auto& c_struct = assert_cast<const ColumnStruct&>(c_nullable.get_nested_column());
    ASSERT_EQ(c_struct.tuple_size(), 2);
    const auto& y_nullable = assert_cast<const ColumnNullable&>(c_struct.get_column(1));
    const auto& y_values = assert_cast<const ColumnString&>(y_nullable.get_nested_column());
    EXPECT_FALSE(y_nullable.is_null_at(0));
    EXPECT_EQ(y_values.get_data_at(0).to_string(), "Hello");
}

TEST_F(NewOrcReaderTest, ReadLazyProjectedNestedStructChildFromHiveOrcFixture) {
    const auto archive = find_repo_file(
            "docker/thirdparties/docker-compose/hive/scripts/data/multi_catalog/"
            "orc_nested_types/data.tar.gz");
    ASSERT_TRUE(std::filesystem::exists(archive)) << archive;
    const auto extract_dir = _test_dir / "lazy_orc_nested_types";
    std::filesystem::create_directories(extract_dir);
    // Restoring archived ownership requires CAP_CHOWN, which isolated test containers lack.
    const std::string extract_cmd =
            "tar --no-same-owner -xzf '" + archive.string() + "' -C '" + extract_dir.string() + "'";
    ASSERT_EQ(std::system(extract_cmd.c_str()), 0);
    const auto file_path =
            extract_dir /
            "data/nested_types1_orc/part-00001-af6ae8cd-ef39-4a9b-a809-bcbd8aec7ccb-c000."
            "snappy.orc";
    ASSERT_TRUE(std::filesystem::exists(file_path)) << file_path;

    auto reader = create_reader_for_path(file_path.string());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 9);
    const auto& id_field = schema[0];
    const auto& complex_struct = schema[8];
    ASSERT_EQ(complex_struct.name, "complex_struct_col");
    ASSERT_EQ(complex_struct.children.size(), 3);
    const auto& c_field = complex_struct.children[2];
    ASSERT_EQ(c_field.name, "c");

    auto projected_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {c_field.type}, Strings {c_field.name}));
    Block block = build_file_block({id_field});
    block.insert({projected_type->create_column(), projected_type, complex_struct.name});

    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(id_field.file_local_id())};
    request->non_predicate_columns = {field_projection(complex_struct.file_local_id())};
    request->local_positions.emplace(format::LocalColumnId(id_field.file_local_id()),
                                     format::LocalIndex(0));
    request->local_positions.emplace(format::LocalColumnId(complex_struct.file_local_id()),
                                     format::LocalIndex(1));
    auto projection = make_projection(complex_struct, false);
    projection.children.push_back(make_projection(c_field));
    request->non_predicate_columns[0] = std::move(projection);
    request->conjuncts.push_back(
            VExprContext::create_shared(std::make_shared<NullableInt32EqualsExpr>(0, 3)));
    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, 1);

    const auto& root_struct = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                    .get_nested_column());
    ASSERT_EQ(root_struct.tuple_size(), 1);
    const auto& c_nullable = assert_cast<const ColumnNullable&>(root_struct.get_column(0));
    EXPECT_FALSE(c_nullable.is_null_at(0));
    const auto& c_struct = assert_cast<const ColumnStruct&>(c_nullable.get_nested_column());
    ASSERT_EQ(c_struct.tuple_size(), 2);
    const auto& y_nullable = assert_cast<const ColumnNullable&>(c_struct.get_column(1));
    const auto& y_values = assert_cast<const ColumnString&>(y_nullable.get_nested_column());
    EXPECT_FALSE(y_nullable.is_null_at(0));
    EXPECT_EQ(y_values.get_data_at(0).to_string(), "Hello");
    EXPECT_EQ(reader->reader_statistics().lazy_read_filtered_rows, 2);
}

TEST_F(NewOrcReaderTest, ReadProjectedComplexChildrenWithNulls) {
    const auto complex_file_path = (_test_dir / "nullable_complex_projection.orc").string();
    write_nullable_complex_orc_file(complex_file_path);
    auto reader = create_reader_for_path(complex_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    ASSERT_EQ(schema[0].children.size(), 2);
    ASSERT_EQ(schema[1].children.size(), 1);
    ASSERT_EQ(schema[1].children[0].children.size(), 2);
    ASSERT_EQ(schema[2].children.size(), 2);
    ASSERT_EQ(schema[2].children[1].children.size(), 2);

    DataTypes projected_struct_child_types {schema[0].children[1].type};
    Strings projected_struct_child_names {schema[0].children[1].name};
    auto projected_struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            projected_struct_child_types, projected_struct_child_names));

    DataTypes projected_element_child_types {schema[1].children[0].children[0].type};
    Strings projected_element_child_names {schema[1].children[0].children[0].name};
    auto projected_element_type = make_nullable(std::make_shared<DataTypeStruct>(
            projected_element_child_types, projected_element_child_names));
    auto projected_array_type =
            make_nullable(std::make_shared<DataTypeArray>(projected_element_type));

    const auto& key_field = schema[2].children[0];
    const auto& value_field = schema[2].children[1];
    DataTypes projected_value_child_types {value_field.children[0].type};
    Strings projected_value_child_names {value_field.children[0].name};
    auto projected_value_type = make_nullable(std::make_shared<DataTypeStruct>(
            projected_value_child_types, projected_value_child_names));
    auto projected_map_type =
            make_nullable(std::make_shared<DataTypeMap>(key_field.type, projected_value_type));

    Block block;
    block.insert({projected_struct_type->create_column(), projected_struct_type, schema[0].name});
    block.insert({projected_array_type->create_column(), projected_array_type, schema[1].name});
    block.insert({projected_map_type->create_column(), projected_map_type, schema[2].name});

    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1),
                                      field_projection(2)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->local_positions.emplace(format::LocalColumnId(1), format::LocalIndex(1));
    request->local_positions.emplace(format::LocalColumnId(2), format::LocalIndex(2));

    auto struct_projection = make_projection(schema[0], false);
    struct_projection.children.push_back(make_projection(schema[0].children[1]));
    request->non_predicate_columns[0] = std::move(struct_projection);

    auto array_projection = make_projection(schema[1], false);
    auto element_projection = make_projection(schema[1].children[0], false);
    element_projection.children.push_back(make_projection(schema[1].children[0].children[0]));
    array_projection.children.push_back(std::move(element_projection));
    request->non_predicate_columns[1] = std::move(array_projection);

    auto map_projection = make_projection(schema[2], false);
    map_projection.children.push_back(make_projection(key_field));
    auto value_projection = make_projection(value_field, false);
    value_projection.children.push_back(make_projection(value_field.children[0]));
    map_projection.children.push_back(std::move(value_projection));
    request->non_predicate_columns[2] = std::move(map_projection);

    ASSERT_TRUE(reader->open(request).ok());

    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_FALSE(eof);
    ASSERT_EQ(rows, COMPLEX_ROW_COUNT);

    const auto& struct_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    EXPECT_FALSE(struct_nullable.is_null_at(0));
    EXPECT_TRUE(struct_nullable.is_null_at(1));
    EXPECT_FALSE(struct_nullable.is_null_at(2));
    const auto& struct_column =
            assert_cast<const ColumnStruct&>(struct_nullable.get_nested_column());
    ASSERT_EQ(struct_column.tuple_size(), 1);
    const auto& struct_b = assert_cast<const ColumnNullable&>(struct_column.get_column(0));
    const auto& struct_b_values = assert_cast<const ColumnString&>(struct_b.get_nested_column());
    EXPECT_FALSE(struct_b.is_null_at(0));
    EXPECT_TRUE(struct_b.is_null_at(2));
    EXPECT_EQ(struct_b_values.get_data_at(0).to_string(), "ten");

    const auto& array_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    EXPECT_FALSE(array_nullable.is_null_at(0));
    EXPECT_TRUE(array_nullable.is_null_at(1));
    EXPECT_FALSE(array_nullable.is_null_at(2));
    const auto& array_column = assert_cast<const ColumnArray&>(array_nullable.get_nested_column());
    ASSERT_EQ(array_column.get_offsets().size(), COMPLEX_ROW_COUNT);
    EXPECT_EQ(array_column.get_offsets()[0], 1);
    EXPECT_EQ(array_column.get_offsets()[1], 1);
    EXPECT_EQ(array_column.get_offsets()[2], 2);
    const auto& element_struct = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(array_column.get_data()).get_nested_column());
    ASSERT_EQ(element_struct.tuple_size(), 1);
    const auto& element_a = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(element_struct.get_column(0)).get_nested_column());
    ASSERT_EQ(element_a.size(), 2);
    EXPECT_EQ(element_a.get_element(0), 11);
    EXPECT_EQ(element_a.get_element(1), 22);

    const auto& map_nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    EXPECT_FALSE(map_nullable.is_null_at(0));
    EXPECT_TRUE(map_nullable.is_null_at(1));
    EXPECT_FALSE(map_nullable.is_null_at(2));
    const auto& map_column = assert_cast<const ColumnMap&>(map_nullable.get_nested_column());
    ASSERT_EQ(map_column.get_offsets().size(), COMPLEX_ROW_COUNT);
    EXPECT_EQ(map_column.get_offsets()[0], 1);
    EXPECT_EQ(map_column.get_offsets()[1], 1);
    EXPECT_EQ(map_column.get_offsets()[2], 2);
    const auto& map_keys = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(map_column.get_keys()).get_nested_column());
    EXPECT_EQ(map_keys.get_data_at(0).to_string(), "left");
    EXPECT_EQ(map_keys.get_data_at(1).to_string(), "right");
    const auto& value_struct = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(map_column.get_values()).get_nested_column());
    ASSERT_EQ(value_struct.tuple_size(), 1);
    const auto& value_a = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(value_struct.get_column(0)).get_nested_column());
    ASSERT_EQ(value_a.size(), 2);
    EXPECT_EQ(value_a.get_element(0), 101);
    EXPECT_EQ(value_a.get_element(1), 202);
}

TEST_F(NewOrcReaderTest, DateInteriorLeapDayDisablesAggregateAndSarg) {
    const auto path = (_test_dir / "date_interior_leap_day.orc").string();
    write_date_orc_file(path, {-719528, -719469, -719468});
    for (bool pruning : {false, true}) {
        auto reader = create_reader_for_path(path);
        TQueryOptions options;
        options.__set_enable_orc_filter_by_min_max(pruning);
        RuntimeState state {options, TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(1)};
        request->conjuncts = {
                VExprContext::create_shared(std::make_shared<NullableGreaterThanExpr<TYPE_DATEV2>>(
                        0, remove_nullable(schema[1].type),
                        Field::create_field<TYPE_DATEV2>(make_date_v2(1, 1, 1)), "d"))};
        ASSERT_TRUE(reader->open(request).ok());
        Block block = build_file_block({schema[1]});
        size_t rows = 0;
        bool eof = false;
        const auto status = reader->get_block(&block, &rows, &eof);
        EXPECT_FALSE(status.ok()) << "pruning=" << pruning;
        EXPECT_NE(status.to_string().find("-719469"), std::string::npos);
    }
    auto reader = create_reader_for_path(path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());
    format::FileAggregateRequest aggregate;
    aggregate.agg_type = TPushAggOp::type::MINMAX;
    aggregate.columns.push_back({.projection = field_projection(1)});
    format::FileAggregateResult result;
    EXPECT_TRUE(reader->get_aggregate_result(aggregate, &result)
                        .is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Preserve the source PR test matrix.
TEST_F(NewOrcReaderTest, DateCountValidatesScalarAndNestedValues) {
    const std::vector<std::vector<std::optional<int64_t>>> cases = {
            {-719528, -719469, -719468},
            {-719530, 0, 1},
            {0, 1, 2932897},
            {-719528, -719470, -719470},
            {-719468, 0, 1},
            {std::nullopt, std::nullopt, std::nullopt}};
    for (size_t case_id = 0; case_id < cases.size(); ++case_id) {
        SCOPED_TRACE(case_id);
        const auto& days = cases[case_id];
        const auto path = (_test_dir / "count_nested_dates.orc").string();
        auto type = std::unique_ptr<::orc::Type>(::orc::Type::buildTypeFromString(
                "struct<d:date,a:array<date>,s:struct<d:date>,m:map<int,date>>"));
        MemoryOutputStream stream(1024 * 1024);
        auto writer = ::orc::createWriter(*type, &stream, ::orc::WriterOptions());
        auto batch = writer->createRowBatch(days.size());
        auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto fill = [&](auto&& self, ::orc::ColumnVectorBatch& column) -> void {
            column.numElements = days.size();
            if (auto* record = dynamic_cast<::orc::StructVectorBatch*>(&column)) {
                for (auto* field : record->fields) {
                    self(self, *field);
                }
            } else if (auto* list = dynamic_cast<::orc::ListVectorBatch*>(&column)) {
                for (size_t i = 0; i <= days.size(); ++i) {
                    list->offsets[i] = i;
                }
                self(self, *list->elements);
            } else if (auto* map = dynamic_cast<::orc::MapVectorBatch*>(&column)) {
                for (size_t i = 0; i <= days.size(); ++i) {
                    map->offsets[i] = i;
                }
                auto& keys = dynamic_cast<::orc::LongVectorBatch&>(*map->keys);
                keys.numElements = days.size();
                for (size_t i = 0; i < days.size(); ++i) {
                    keys.data[i] = i;
                }
                self(self, *map->elements);
            } else {
                auto& dates = dynamic_cast<::orc::LongVectorBatch&>(column);
                dates.hasNulls = true;
                for (size_t i = 0; i < days.size(); ++i) {
                    dates.notNull[i] = days[i].has_value();
                    dates.data[i] = days[i].value_or(0);
                }
            }
        };
        fill(fill, root);
        writer->add(*batch);
        writer->close();
        std::ofstream out(path, std::ios::binary);
        out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
        out.close();

        for (int column_id = 0; column_id < 4; ++column_id) {
            SCOPED_TRACE(column_id);
            auto reader = create_reader_for_path(path);
            RuntimeState state {TQueryOptions(), TQueryGlobals()};
            ASSERT_TRUE(reader->init(&state).ok());
            std::vector<format::ColumnDefinition> schema;
            ASSERT_TRUE(reader->get_schema(&schema).ok());
            auto request = std::make_shared<format::FileScanRequest>();
            request->non_predicate_columns = {field_projection(column_id)};
            ASSERT_TRUE(reader->open(request).ok());
            format::FileAggregateRequest aggregate;
            aggregate.agg_type = TPushAggOp::type::COUNT;
            format::FileAggregateResult result;
            ASSERT_TRUE(reader->get_aggregate_result(aggregate, &result).ok());
            EXPECT_EQ(result.count, 3);
            aggregate.columns.push_back({.projection = field_projection(column_id)});
            const auto status = reader->get_aggregate_result(aggregate, &result);
            const bool invalid = case_id < 3;
            if (invalid) {
                EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
            } else {
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_EQ(result.count, column_id == 0 && case_id == 5 ? 0 : 3);
            }
            auto block = build_file_block({schema[column_id]});
            size_t rows = 0;
            bool eof = false;
            const auto scan_status = reader->get_block(&block, &rows, &eof);
            if (invalid) {
                EXPECT_TRUE(scan_status.is<ErrorCode::DATA_QUALITY_ERROR>()) << scan_status;
                EXPECT_NE(scan_status.to_string().find("outside the Doris DATE range"),
                          std::string::npos);
            } else {
                ASSERT_TRUE(scan_status.ok()) << scan_status;
                EXPECT_EQ(rows, 3);
            }
        }
    }
}

TEST_F(NewOrcReaderTest, DateSargGuardIgnoresUnprojectedStructChild) {
    const auto path = (_test_dir / "partial_struct_date.orc").string();
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:int,s:struct<x:int,d:date>>"));
    MemoryOutputStream stream(1024 * 1024);
    auto writer = ::orc::createWriter(*type, &stream, ::orc::WriterOptions());
    auto batch = writer->createRowBatch(3);
    auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
    auto& ids = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[0]);
    auto& record = dynamic_cast<::orc::StructVectorBatch&>(*root.fields[1]);
    auto& values = dynamic_cast<::orc::LongVectorBatch&>(*record.fields[0]);
    auto& dates = dynamic_cast<::orc::LongVectorBatch&>(*record.fields[1]);
    root.numElements = ids.numElements = record.numElements = values.numElements =
            dates.numElements = 3;
    for (int row = 0; row < 3; ++row) {
        ids.data[row] = values.data[row] = row;
        dates.data[row] = -719469;
    }
    writer->add(*batch);
    writer->close();
    std::ofstream out(path, std::ios::binary);
    out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
    out.close();

    for (bool project_date : {false, true}) {
        SCOPED_TRACE(project_date);
        auto reader = create_reader_for_path(path);
        TQueryOptions options;
        options.__set_enable_orc_lazy_mat(false);
        RuntimeState state {options, TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        request->non_predicate_columns = {project_date ? field_projection(1)
                                                       : struct_child_projection(1, 0)};
        request->conjuncts = {
                VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 7))};
        ASSERT_TRUE(reader->open(request).ok());
        // Only a decoded DATE can require disabling SARG to preserve a conversion error.
        EXPECT_EQ(reader->get_total_rows(), project_date ? 3 : 0);
        EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, project_date ? 0 : 1);
        if (project_date) {
            auto block = build_file_block(schema);
            size_t rows = 0;
            bool eof = false;
            const auto status = reader->get_block(&block, &rows, &eof);
            EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
        }
    }
}

TEST_F(NewOrcReaderTest, DateSargRetainsUnsafeStripeWithoutDisablingSafeStripePruning) {
    const auto path = (_test_dir / "mixed_date_stripes.orc").string();
    auto type = std::unique_ptr<::orc::Type>(
            ::orc::Type::buildTypeFromString("struct<id:int,d:date,payload:string>"));
    MemoryOutputStream stream(4 * 1024 * 1024);
    ::orc::WriterOptions writer_options;
    writer_options.setStripeSize(1);
    writer_options.setCompression(::orc::CompressionKind_NONE);
    writer_options.setDictionaryKeySizeThreshold(0);
    auto writer = ::orc::createWriter(*type, &stream, writer_options);
    // The safe stripes cannot match id > 7, but the invalid middle stripe must be decoded.
    for (const int64_t day : {0, -719469, 1}) {
        auto batch = writer->createRowBatch(200);
        auto& root = dynamic_cast<::orc::StructVectorBatch&>(*batch);
        auto& ids = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[0]);
        auto& dates = dynamic_cast<::orc::LongVectorBatch&>(*root.fields[1]);
        auto& payload = dynamic_cast<::orc::StringVectorBatch&>(*root.fields[2]);
        std::vector<std::string> values;
        values.reserve(200);
        root.numElements = ids.numElements = dates.numElements = payload.numElements = 200;
        for (int row = 0; row < 200; ++row) {
            ids.data[row] = 0;
            dates.data[row] = day;
            values.emplace_back(2048, static_cast<char>('a' + row % 26));
            set_string_value(payload, row, values.back());
        }
        writer->add(*batch);
    }
    writer->close();
    std::ofstream out(path, std::ios::binary);
    out.write(stream.getData(), static_cast<std::streamsize>(stream.getLength()));
    out.close();
    ASSERT_EQ(get_orc_stripe_count(path), 3);

    for (bool pruning : {false, true}) {
        SCOPED_TRACE(pruning);
        auto reader = create_reader_for_path(path);
        TQueryOptions options;
        options.__set_enable_orc_filter_by_min_max(pruning);
        options.__set_enable_orc_lazy_mat(false);
        RuntimeState state {options, TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        request->non_predicate_columns = {field_projection(1)};
        request->conjuncts = {
                VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 7))};
        ASSERT_TRUE(reader->open(request).ok());
        EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, pruning ? 2 : 0);
        auto block = build_file_block({schema[0], schema[1]});
        bool eof = false;
        Status status;
        while (!eof && status.ok()) {
            block.clear_column_data();
            size_t rows = 0;
            status = reader->get_block(&block, &rows, &eof);
        }
        EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
        EXPECT_NE(status.to_string().find("-719469"), std::string::npos);
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Preserve the source PR test matrix.
TEST_F(NewOrcReaderTest, ReadExternalDateRejectsLargeOrdinal) {
    // This external file encoded YYYYMMDD as an ORC day ordinal; the old dictionary hid it
    // by substituting 1900-01-01. Reading other columns must remain possible.
    const auto path = find_repo_file("be/test/exec/test_data/orc_scanner/date_large_ordinal.orc");
    ASSERT_TRUE(std::filesystem::exists(path));
    for (bool project_date : {false, true}) {
        SCOPED_TRACE(project_date);
        auto reader = create_reader_for_path(path.string());
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        ASSERT_EQ(schema.size(), 9);
        ASSERT_EQ(remove_nullable(schema[3].type)->get_primitive_type(), TYPE_DATEV2);
        const int column_id = project_date ? 3 : 0;
        auto request = std::make_shared<format::FileScanRequest>();
        request->non_predicate_columns = {field_projection(column_id)};
        ASSERT_TRUE(reader->open(request).ok());
        auto block = build_file_block({schema[column_id]});
        size_t rows = 0;
        bool eof = false;
        const auto status = reader->get_block(&block, &rows, &eof);
        if (project_date) {
            EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
            EXPECT_NE(
                    status.to_string().find("DATE value 20191111 is outside the Doris DATE range"),
                    std::string::npos);
        } else {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(rows, 10);
        }
    }
}

TEST_F(NewOrcReaderTest, ReadExternalMapDateRejectsOutOfRangeOrdinal) {
    // Keep the external LZ4 fixture: the old offset dictionary silently replaced -719530
    // with 1900-01-01, hiding an unrepresentable DATE inside the map values.
    const auto path = find_repo_file("be/test/exec/test_data/orc_scanner/date_out_of_range.orc");
    ASSERT_TRUE(std::filesystem::exists(path));
    auto reader = create_reader_for_path(path.string());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    ASSERT_EQ(remove_nullable(schema[1].type)->get_primitive_type(), TYPE_MAP);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0), field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());
    auto block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    const auto status = reader->get_block(&block, &rows, &eof);
    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_NE(status.to_string().find("DATE value -719530 is outside the Doris DATE range"),
              std::string::npos);
}

TEST_F(NewOrcReaderTest, DatePreflightDoesNotReadPrunedStripeIndexes) {
    std::array<size_t, 2> io_calls {};
    std::array<size_t, 2> io_bytes {};
    for (bool project_date : {false, true}) {
        RuntimeProfile profile("date_preflight");
        const auto path = find_repo_file("be/test/exec/test_data/orc_scanner/date_preflight.orc");
        io::FileReaderStats stats;
        auto io_ctx = std::make_shared<io::IOContext>();
        io_ctx->file_reader_stats = &stats;
        auto reader = create_reader_for_path(path.string(), &profile, io_ctx);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        request->predicate_columns = {field_projection(0)};
        if (project_date) {
            request->non_predicate_columns = {field_projection(1)};
        }
        request->conjuncts = {
                VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 7))};
        ASSERT_TRUE(reader->open(request).ok());
        EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
        ASSERT_TRUE(reader->close().ok());
        io_calls[project_date] = stats.read_calls;
        io_bytes[project_date] = stats.read_bytes;
    }
    // Projecting DATE must only inspect the already loaded file-level stripe metadata.
    EXPECT_GT(io_calls[0], 0);
    EXPECT_EQ(io_calls[1], io_calls[0]);
    EXPECT_EQ(io_bytes[1], io_bytes[0]);
}

TEST_F(NewOrcReaderTest, DatePreflightSkipsMalformedIndexInPrunedStripe) {
    // Only the unused column's ROW_INDEX stream ID is changed from 3 to 100.
    const auto path =
            find_repo_file("be/test/exec/test_data/orc_scanner/date_preflight_bad_index.orc");
    auto reader = create_reader_for_path(path.string());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->predicate_columns = {field_projection(0)};
    request->non_predicate_columns = {field_projection(1)};
    request->conjuncts = {
            VExprContext::create_shared(std::make_shared<NullableInt32GreaterThanExpr>(0, 7))};
    ASSERT_TRUE(reader->open(request).ok());
    EXPECT_EQ(reader->reader_statistics().filtered_row_groups_by_min_max, 1);
}

TEST_F(NewOrcReaderTest, DateCountRejectsTruncatedNestedStatistics) {
    // The schema includes s.d (ID 3), but stripe statistics stop at its parent (ID 2).
    const auto path =
            find_repo_file("be/test/exec/test_data/orc_scanner/date_count_truncated_stats.orc");
    auto reader = create_reader_for_path(path.string());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(1)};
    ASSERT_TRUE(reader->open(request).ok());
    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::type::COUNT;
    aggregate_request.columns.push_back(
            {.projection = format::LocalColumnIndex::top_level(format::LocalColumnId(1))});
    format::FileAggregateResult result;
    const auto status = reader->get_aggregate_result(aggregate_request, &result);
    EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
    // Falling back still reads both struct values from the intact data streams.
    auto block = build_file_block({schema[1]});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_EQ(rows, 2);
}

} // namespace
} // namespace doris
