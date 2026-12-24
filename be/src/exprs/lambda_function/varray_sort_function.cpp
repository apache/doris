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

#include <glog/logging.h>

#include <algorithm>
#include <string>
#include <type_traits>
#include <variant>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/primitive_type.h"
#include "core/value/large_int_value.h"
#include "exec/common/util.hpp"
#include "exprs/lambda_function/lambda_execution_context.h"
#include "exprs/lambda_function/lambda_function.h"
#include "exprs/lambda_function/lambda_function_factory.h"
#include "exprs/vcolumn_ref.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vlambda_function_expr.h"
#include "util/untrusted_comparator_sort.h"

namespace doris {
#include "common/compile_check_begin.h"

using ConstColumnVariant = std::variant<
        const ColumnUInt8*, const ColumnInt8*, const ColumnInt16*, const ColumnInt32*,
        const ColumnInt64*, const ColumnInt128*, const ColumnFloat32*, const ColumnFloat64*,
        const ColumnString*, const ColumnVarbinary*, const ColumnArray*, const ColumnIPv4*,
        const ColumnIPv6*, const ColumnUUID*, const ColumnDecimal32*, const ColumnDecimal64*,
        const ColumnDecimal128V2*, const ColumnDecimal128V3*, const ColumnDecimal256*,
        const ColumnDate*, const ColumnDateTime*, const ColumnDateV2*, const ColumnDateTimeV2*,
        const ColumnTime*, const ColumnTimeStampNs*, const ColumnTimeV2*, const ColumnTimeStampTz*>;

template <typename T>
struct is_column_vector : std::false_type {};

template <PrimitiveType T>
struct is_column_vector<ColumnVector<T>> : std::true_type {};

template <typename T>
inline constexpr bool is_column_vector_v = is_column_vector<T>::value;

class ArraySortFunction : public LambdaFunction {
    ENABLE_FACTORY_CREATOR(ArraySortFunction);

public:
    ~ArraySortFunction() override = default;
    static constexpr auto name = "array_sort";

    static LambdaFunctionPtr create() { return std::make_shared<ArraySortFunction>(); }

    std::string get_name() const override { return name; }

    Status prepare(RuntimeState* state, const VExprSPtrs& children) override {
        RETURN_IF_ERROR(LambdaFunction::prepare(state, children));
        DCHECK_EQ(children.size(), 2);
        DORIS_CHECK_EQ(children[0]->node_type(), TExprNodeType::LAMBDA_FUNCTION_EXPR);
        const auto* lambda_expr = assert_cast<const VLambdaFunctionExpr*>(children[0].get());
        const std::vector<std::string>* argument_names =
                lambda_expr->has_argument_names() ? &lambda_expr->argument_names() : nullptr;
        RETURN_IF_ERROR(_set_comparator_argument_gap(children[0]->get_child(0), argument_names));
        return Status::OK();
    }

    Status execute( // NOLINT(readability-function-size)
            VExprContext* context, const Block* block, const Selector* expr_selector, size_t count,
            ColumnPtr& result_column, const DataTypePtr& result_type,
            const VExprSPtrs& children) const override {
        ///* array_sort(lambda, arg) *///

        DCHECK_EQ(children.size(), 2);

        // The comparator must return -1, 0 or 1. FE rejects a non-integer comparator, but an older
        // FE does not check it.
        const auto& comparator_type = children[0]->get_child(0)->data_type();
        const auto comparator_result_type = remove_nullable(comparator_type)->get_primitive_type();
        if (!is_int(comparator_result_type)) {
            return Status::InvalidArgument(
                    "array_sort comparator must return -1, 0 or 1, but it returns {}",
                    comparator_type->get_name());
        }

        // 1. get data, we need to obtain this actual data and type.
        ColumnPtr column_ptr;
        RETURN_IF_ERROR(
                children[1]->execute_column(context, block, expr_selector, count, column_ptr));
        DataTypePtr type_ptr = children[1]->execute_type(block);

        auto column = column_ptr->convert_to_full_column_if_const();

        auto input_rows = column->size();

        auto arg_type = type_ptr;
        auto arg_column = column;

        ColumnPtr outside_null_map = nullptr;

        if (arg_column->is_nullable()) {
            arg_column = assert_cast<const ColumnNullable*>(column.get())->get_nested_column_ptr();
            outside_null_map =
                    assert_cast<const ColumnNullable*>(column.get())->get_null_map_column_ptr();
            arg_type = assert_cast<const DataTypeNullable*>(type_ptr.get())->get_nested_type();
        }

        const auto& col_array = assert_cast<const ColumnArray&>(*arg_column);
        const auto& off_data = col_array.get_offsets_column().get_data();

        const auto& nested_nullable_column =
                assert_cast<const ColumnNullable&>(*col_array.get_data_ptr());

        auto pType = assert_cast<const DataTypeArray*>(arg_type.get())
                             ->get_nested_type()
                             ->get_primitive_type();

        // Get the actual type data based on PrimitiveType.
        ConstColumnVariant src_data;
        RETURN_IF_ERROR(
                get_data_from_type(pType, nested_nullable_column.get_nested_column(), src_data));

        const auto& src_nullmap = nested_nullable_column.get_null_map_column();

        const auto& col_type = assert_cast<const DataTypeArray&>(*arg_type);

        // 2. prepare a lambda_block for lambda execution
        auto element_size = nested_nullable_column.size();
        IColumn::Permutation permutation(element_size);
        for (size_t i = 0; i < element_size; ++i) {
            permutation[i] = i;
        }

        /**
         *  suppose the data_type is nullable(int). The first two rows are the parameter columns, and the
         *  last row is the result column(an integer type). every column's size is 1. the lambda_block is
         *  row  data  nullmap    type
         *   0    10      0    nullable(int)
         *   1    20      1    nullable(int)
         *   2   1/-1/0  ...     integer
         *  The size of a column is always 1; we only need to use it to store the specific values ​​in the array for comparison.
        */
        Block lambda_block;
        for (int i = 0; i < 2; i++) {
            lambda_block.insert(ColumnWithTypeAndName(nested_nullable_column.clone_empty(),
                                                      col_type.get_nested_type(), "temp"));
        }

        MutableColumnPtr temp_data[2];
        NullMap* temp_nullmap_data[2] = {nullptr, nullptr};
        for (int i = 0; i < 2; i++) {
            auto& lambda_column = lambda_block.get_by_position(i).column;
            auto mutable_lambda_column = IColumn::mutate(std::move(lambda_column));
            auto* temp_column = assert_cast<ColumnNullable*>(mutable_lambda_column.get());
            temp_data[i] = temp_column->get_nested_column_ptr();
            auto& null_map_col = temp_column->get_null_map_column();
            temp_nullmap_data[i] = &null_map_col.get_data();
            temp_data[i]->resize(1);
            temp_nullmap_data[i]->resize(1);
            lambda_column = std::move(mutable_lambda_column);
        };

        // array_sort's comparator arguments are represented by ColumnRef column ids 0 and 1.
        // They are position-based instead of name-based because FE may reuse the first
        // argument name for the second comparator ColumnRef and distinguish them only by id.
        LambdaExecutionContext::Frame lambda_frame;
        lambda_frame.bind_by_name = false;
        lambda_frame.parent_bindings_visible = false;
        LambdaExecutionContext::FrameGuard lambda_frame_guard(context->lambda_execution_context(),
                                                              std::move(lambda_frame));

        // 3. sort array by executing lambda function
        // During the sorting process, the parameter columns of lambda_block are first populated using prepare_lambda_input,
        // and then the lambda function is executed to obtain the result.
        std::visit(
                [&](auto* data) {
                    using ColumnType = std::decay_t<decltype(*data)>;
                    ColumnType* data_vec[2] = {assert_cast<ColumnType*>(temp_data[0].get()),
                                               assert_cast<ColumnType*>(temp_data[1].get())};

                    // If columnType is ColumnVector<T>, use `get_data()[0]`;
                    // otherwise, need to clear it first, and then use `insert_from`.
                    auto prepare_lambda_input = [&](size_t i, size_t cid) {
                        if (src_nullmap.get_data()[i]) {
                            (*temp_nullmap_data[cid])[0] = 1;
                        } else {
                            (*temp_nullmap_data[cid])[0] = 0;
                            if constexpr (is_column_vector_v<ColumnType>) {
                                data_vec[cid]->get_data()[0] = data->get_data()[i];
                            } else {
                                data_vec[cid]->clear();
                                data_vec[cid]->insert_from(*data, i);
                            }
                        }
                    };

                    const int lambda_result_base = static_cast<int>(lambda_block.columns());
                    // Returns true when element i sorts before element j according to the
                    // user's lambda.
                    auto less = [&](size_t i, size_t j) {
                        prepare_lambda_input(i, 0);
                        prepare_lambda_input(j, 1);
                        int lambda_res_id = lambda_result_base;
                        auto status = children[0]->execute(context, &lambda_block, &lambda_res_id);
                        if (!status.ok()) [[unlikely]] {
                            throw Exception(Status::InternalError(
                                    "when execute array_sort lambda function: {}",
                                    status.to_string()));
                        }

                        // raw_res_col maybe columnVector or ColumnConst
                        ColumnPtr raw_res_col = lambda_block.get_by_position(lambda_res_id).column;
                        ColumnPtr full_res_col = raw_res_col->convert_to_full_column_if_const();

                        bool is_less = _is_negative_comparator_result(*full_res_col,
                                                                      comparator_result_type);
                        lambda_block.erase_tail(lambda_result_base);

                        return is_less;
                    };

                    // The comparator is user SQL and may violate strict weak ordering, or
                    // even be non-deterministic. Standard library sorts rely on the comparator
                    // contract to keep their accesses in range, so a broken comparator crashes
                    // BE. sort_with_untrusted_comparator bounds every access by the range
                    // length; an inconsistent comparator yields an unspecified order instead.
                    DorisVector<size_t> scratch;
                    for (int row = 0; row < input_rows; ++row) {
                        // Hidden nested values of an outer-NULL array must not invoke the lambda.
                        if (outside_null_map.get() != nullptr &&
                            assert_cast<const ColumnUInt8&>(*outside_null_map).get_data()[row]) {
                            continue;
                        }
                        auto start = off_data[row - 1];
                        auto end = off_data[row];
                        sort_with_untrusted_comparator(permutation.data() + start,
                                                       permutation.data() + end, scratch, less);
                    }
                },
                src_data);

        // 4. set the result to result_column
        ColumnWithTypeAndName result_arr;
        if (result_type->is_nullable()) {
            result_column = ColumnNullable::create(
                    ColumnArray::create(nested_nullable_column.permute(permutation, 0),
                                        col_array.get_offsets_ptr()),
                    outside_null_map);

        } else {
            DCHECK(!column->is_nullable());
            result_column = ColumnArray::create(nested_nullable_column.permute(permutation, 0),
                                                col_array.get_offsets_ptr());
        }

        return Status::OK();
    }

private:
    // Returns whether the comparator result in the first row is -1. Any value other than -1, 0 or 1
    // fails the query.
    static bool _is_negative_comparator_result(const IColumn& column, PrimitiveType type) {
        const IColumn* values = &column;
        if (const auto* nullable = check_and_get_column<ColumnNullable>(&column)) {
            if (nullable->is_null_at(0)) {
                throw Exception(Status::InvalidArgument(
                        "array_sort comparator returns NULL, but it must return -1, 0 or 1"));
            }
            values = &nullable->get_nested_column();
        }
        Int128 result = 0;
        switch (type) {
        case TYPE_TINYINT:
            result = assert_cast<const ColumnInt8&>(*values).get_element(0);
            break;
        case TYPE_SMALLINT:
            result = assert_cast<const ColumnInt16&>(*values).get_element(0);
            break;
        case TYPE_INT:
            result = assert_cast<const ColumnInt32&>(*values).get_element(0);
            break;
        case TYPE_BIGINT:
            result = assert_cast<const ColumnInt64&>(*values).get_element(0);
            break;
        case TYPE_LARGEINT:
            result = assert_cast<const ColumnInt128&>(*values).get_element(0);
            break;
        default:
            DORIS_CHECK(false) << "array_sort comparator must return -1, 0 or 1";
        }
        if (result != -1 && result != 0 && result != 1) {
            throw Exception(Status::InvalidArgument(
                    "array_sort comparator returns {}, but it must return -1, 0 or 1",
                    LargeIntValue::to_string(result)));
        }
        return result < 0;
    }

    Status _set_comparator_argument_gap(const VExprSPtr& expr,
                                        const std::vector<std::string>* argument_names) const {
        if (expr->is_column_ref()) {
            auto* ref = static_cast<VColumnRef*>(expr.get());
            RETURN_IF_ERROR(_validate_comparator_argument_ref(*ref, argument_names));
            ref->set_gap(0);
            return Status::OK();
        }

        if (expr->is_slot_ref() || expr->is_virtual_slot_ref()) {
            return Status::NotSupported(
                    "array_sort comparator only supports its own lambda arguments, but found "
                    "captured slot ref '{}'",
                    expr->expr_name());
        }

        if (_is_lambda_call_with_lambda_expr(expr)) {
            // array_sort comparator arguments live in a position-based, comparator-local frame
            // that is invisible to nested lambda frames. Reject unsupported nested captures during
            // prepare, otherwise execution would later fail with an internal missing-column error.
            // For example, array_sort((x, y) -> array_map(z -> z + x, nested_arr), arr) is
            // rejected because the inner array_map lambda captures the comparator-local x; while
            // array_sort((x, y) -> array_map(x -> x + 1, nested_arr), arr) is still valid because
            // the inner x is array_map's own argument and shadows the comparator argument.
            RETURN_IF_ERROR(_reject_nested_lambda_capture_of_comparator_argument(
                    assert_cast<const VLambdaFunctionExpr*>(expr->children()[0].get()),
                    argument_names));
            for (int i = 1; i < expr->children().size(); ++i) {
                RETURN_IF_ERROR(_set_comparator_argument_gap(expr->children()[i], argument_names));
            }
            return Status::OK();
        }

        for (const auto& child : expr->children()) {
            RETURN_IF_ERROR(_set_comparator_argument_gap(child, argument_names));
        }
        return Status::OK();
    }

    Status _reject_nested_lambda_capture_of_comparator_argument(
            const VLambdaFunctionExpr* lambda_expr,
            const std::vector<std::string>* comparator_argument_names) const {
        if (!lambda_expr->has_argument_names()) {
            return Status::InternalError(
                    "Cannot validate nested lambda capture in array_sort comparator without lambda "
                    "metadata");
        }
        return _reject_nested_lambda_capture_of_comparator_argument(lambda_expr->get_child(0),
                                                                    comparator_argument_names,
                                                                    lambda_expr->argument_names());
    }

    Status _reject_nested_lambda_capture_of_comparator_argument(
            const VExprSPtr& expr, const std::vector<std::string>* comparator_argument_names,
            const std::vector<std::string>& in_scope_lambda_argument_names) const {
        // Names in in_scope_lambda_argument_names are declared by the nested lambda scopes that
        // enclose expr. They can legally shadow array_sort comparator argument names, so a
        // ColumnRef matching one of these names should be treated as a local nested-lambda
        // argument instead of an unsupported capture from the array_sort comparator.
        if (expr->is_column_ref()) {
            if (std::ranges::find(in_scope_lambda_argument_names, expr->expr_name()) !=
                in_scope_lambda_argument_names.end()) {
                return Status::OK();
            }
            if (comparator_argument_names != nullptr &&
                std::ranges::find(*comparator_argument_names, expr->expr_name()) !=
                        comparator_argument_names->end()) {
                return Status::NotSupported(
                        "array_sort comparator does not support nested lambda capturing comparator "
                        "argument '{}'",
                        expr->expr_name());
            }
            return Status::NotSupported(
                    "array_sort comparator only supports nested lambda arguments inside nested "
                    "lambda bodies, but found captured column ref '{}'",
                    expr->expr_name());
        }

        if (expr->is_slot_ref() || expr->is_virtual_slot_ref()) {
            return Status::NotSupported(
                    "array_sort comparator only supports nested lambda arguments inside nested "
                    "lambda bodies, but found captured slot ref '{}'",
                    expr->expr_name());
        }

        if (_is_lambda_call_with_lambda_expr(expr)) {
            const auto* lambda_expr =
                    assert_cast<const VLambdaFunctionExpr*>(expr->children()[0].get());
            if (!lambda_expr->has_argument_names()) {
                return Status::InternalError(
                        "Cannot validate nested lambda capture in array_sort comparator without "
                        "lambda metadata");
            }
            auto nested_in_scope_lambda_argument_names = in_scope_lambda_argument_names;
            nested_in_scope_lambda_argument_names.insert(
                    nested_in_scope_lambda_argument_names.end(),
                    lambda_expr->argument_names().begin(), lambda_expr->argument_names().end());
            RETURN_IF_ERROR(_reject_nested_lambda_capture_of_comparator_argument(
                    lambda_expr->get_child(0), comparator_argument_names,
                    nested_in_scope_lambda_argument_names));
            for (int i = 1; i < expr->children().size(); ++i) {
                RETURN_IF_ERROR(_reject_nested_lambda_capture_of_comparator_argument(
                        expr->children()[i], comparator_argument_names,
                        in_scope_lambda_argument_names));
            }
            return Status::OK();
        }

        for (const auto& child : expr->children()) {
            RETURN_IF_ERROR(_reject_nested_lambda_capture_of_comparator_argument(
                    child, comparator_argument_names, in_scope_lambda_argument_names));
        }
        return Status::OK();
    }

    Status _validate_comparator_argument_ref(const VColumnRef& ref,
                                             const std::vector<std::string>* argument_names) const {
        if (ref.column_id() < 0 || ref.column_id() >= 2) {
            return Status::NotSupported(
                    "array_sort comparator only supports its own lambda arguments, but found "
                    "column ref '{}' with invalid column id {}",
                    ref.expr_name(), ref.column_id());
        }
        if (argument_names != nullptr &&
            std::ranges::find(*argument_names, ref.expr_name()) == argument_names->end()) {
            return Status::NotSupported(
                    "array_sort comparator only supports its own lambda arguments, but found "
                    "captured column ref '{}'",
                    ref.expr_name());
        }
        return Status::OK();
    }

    bool _is_lambda_call_with_lambda_expr(const VExprSPtr& expr) const {
        return expr->node_type() == TExprNodeType::LAMBDA_FUNCTION_CALL_EXPR &&
               !expr->children().empty() &&
               expr->children()[0]->node_type() == TExprNodeType::LAMBDA_FUNCTION_EXPR;
    }

#define DISPATCH_PRIMITIVE_TYPE(TYPE, COLUMN_CLASS)                 \
    case TYPE:                                                      \
        column_variant = &assert_cast<const COLUMN_CLASS&>(column); \
        break;

    Status get_data_from_type(PrimitiveType pType, const IColumn& column,
                              ConstColumnVariant& column_variant) const {
        switch (pType) {
            DISPATCH_PRIMITIVE_TYPE(TYPE_BOOLEAN, ColumnUInt8)
            DISPATCH_PRIMITIVE_TYPE(TYPE_TINYINT, ColumnInt8)
            DISPATCH_PRIMITIVE_TYPE(TYPE_SMALLINT, ColumnInt16)
            DISPATCH_PRIMITIVE_TYPE(TYPE_INT, ColumnInt32)
            DISPATCH_PRIMITIVE_TYPE(TYPE_BIGINT, ColumnInt64)
            DISPATCH_PRIMITIVE_TYPE(TYPE_LARGEINT, ColumnInt128)
            DISPATCH_PRIMITIVE_TYPE(TYPE_FLOAT, ColumnFloat32)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DOUBLE, ColumnFloat64)
            DISPATCH_PRIMITIVE_TYPE(TYPE_CHAR, ColumnString)
            DISPATCH_PRIMITIVE_TYPE(TYPE_STRING, ColumnString)
            DISPATCH_PRIMITIVE_TYPE(TYPE_VARCHAR, ColumnString)
            DISPATCH_PRIMITIVE_TYPE(TYPE_VARBINARY, ColumnVarbinary)
            DISPATCH_PRIMITIVE_TYPE(TYPE_ARRAY, ColumnArray)
            DISPATCH_PRIMITIVE_TYPE(TYPE_IPV4, ColumnIPv4)
            DISPATCH_PRIMITIVE_TYPE(TYPE_IPV6, ColumnIPv6)
            DISPATCH_PRIMITIVE_TYPE(TYPE_UUID, ColumnUUID)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DECIMAL32, ColumnDecimal32)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DECIMAL64, ColumnDecimal64)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DECIMAL128I, ColumnDecimal128V3)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DECIMALV2, ColumnDecimal128V2)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DECIMAL256, ColumnDecimal256)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DATE, ColumnDate)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DATETIME, ColumnDateTime)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DATEV2, ColumnDateV2)
            DISPATCH_PRIMITIVE_TYPE(TYPE_DATETIMEV2, ColumnDateTimeV2)
            DISPATCH_PRIMITIVE_TYPE(TYPE_TIME, ColumnTime)
            DISPATCH_PRIMITIVE_TYPE(TYPE_TIMESTAMP_NS, ColumnTimeStampNs)
            DISPATCH_PRIMITIVE_TYPE(TYPE_TIMESTAMPTZ, ColumnTimeStampTz)
            DISPATCH_PRIMITIVE_TYPE(TYPE_TIMEV2, ColumnTimeV2)
        default:
            return Status::InternalError("Unsupported type in array_sort");
        }
        return Status::OK();
    }

#undef DISPATCH_PRIMITIVE_TYPE
};

void register_function_array_sort(doris::LambdaFunctionFactory& factory) {
    factory.register_function<ArraySortFunction>();
}

#include "common/compile_check_end.h"
} // namespace doris
