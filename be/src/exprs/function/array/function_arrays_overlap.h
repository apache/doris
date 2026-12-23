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

#include <fmt/format.h>
#include <glog/logging.h>
#include <sys/types.h>

#include <boost/iterator/iterator_facade.hpp>
#include <cmath>
#include <memory>
#include <ostream>
#include <utility>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_array_view.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "exec/common/hash_table/hash.h"
#include "exec/common/hash_table/phmap_fwd_decl.h"
#include "exprs/function/array/function_array_index.h"
#include "exprs/function/array/function_array_utils.h"
#include "exprs/function/function.h"
#include "exprs/function/function_helpers.h"

namespace doris {
class FunctionContext;
} // namespace doris
template <typename, typename>
struct DefaultHash;

namespace doris {

template <typename T>
class ColumnStr;
using ColumnString = ColumnStr<UInt32>;

template <typename T>
using OverlapHashSet = flat_hash_set<T, DefaultHash<T>>;

template <PrimitiveType PType>
struct OverlapSetImpl {
    using ArrayView = ArrayDataView<PType>;
    using ElementNativeType =
            typename NativeType<typename PrimitiveTypeTraits<PType>::ColumnType::value_type>::Type;
    using Set = OverlapHashSet<ElementNativeType>;
    Set set;
    bool has_null = false;

    void insert_array(const ArrayView& array) {
        for (size_t i = 0; i < array.size(); ++i) {
            if (array.is_null_at(i)) {
                has_null = true;
                continue;
            }
            const auto& value = array.value_at(i);
            if constexpr (is_float_or_double(PType)) {
                // NaNs never overlap, even with themselves. Keep them out of the
                // set rather than using a non-reflexive key comparison.
                if (std::isnan(value)) {
                    continue;
                }
            }
            set.insert(value);
        }
    }

    bool find_any(const ArrayView& array) const {
        for (size_t i = 0; i < array.size(); ++i) {
            if (array.is_null_at(i)) {
                if (has_null) {
                    return true;
                } else {
                    continue;
                }
            }

            if (set.contains(array.value_at(i))) {
                return true;
            }
        }
        return false;
    }
};

template <>
struct OverlapSetImpl<TYPE_DECIMALV2> {
    using ArrayView = ArrayDataView<TYPE_DECIMALV2>;
    using ElementNativeType = Int128;
    using Set = OverlapHashSet<ElementNativeType>;
    Set set;
    bool has_null = false;

    void insert_array(const ArrayView& array) {
        for (size_t i = 0; i < array.size(); ++i) {
            if (array.is_null_at(i)) {
                has_null = true;
                continue;
            }
            set.insert(array.value_at(i).value());
        }
    }

    bool find_any(const ArrayView& array) const {
        for (size_t i = 0; i < array.size(); ++i) {
            if (array.is_null_at(i)) {
                if (has_null) {
                    return true;
                } else {
                    continue;
                }
            }

            if (set.contains(array.value_at(i).value())) {
                return true;
            }
        }
        return false;
    }
};

template <>
struct OverlapSetImpl<TYPE_STRING> {
    using ArrayView = ArrayDataView<TYPE_STRING>;
    using Set = OverlapHashSet<StringRef>;
    Set set;
    bool has_null = false;

    void insert_array(const ArrayView& array) {
        for (size_t i = 0; i < array.size(); ++i) {
            if (array.is_null_at(i)) {
                has_null = true;
                continue;
            }
            set.insert(array.value_at(i));
        }
    }

    bool find_any(const ArrayView& array) const {
        for (size_t i = 0; i < array.size(); ++i) {
            if (array.is_null_at(i)) {
                if (has_null) {
                    return true;
                } else {
                    continue;
                }
            }

            if (set.contains(array.value_at(i))) {
                return true;
            }
        }
        return false;
    }
};

class FunctionArraysOverlap : public IFunction {
public:
    static constexpr auto name = "arrays_overlap";
    static FunctionPtr create() { return std::make_shared<FunctionArraysOverlap>(); }

    /// Get function name.
    String get_name() const override { return name; }

    bool use_default_implementation_for_nulls() const override { return false; }

    bool is_variadic() const override { return false; }

    size_t get_number_of_arguments() const override { return 2; }

    Status open(FunctionContext* context, FunctionContext::FunctionStateScope scope) override;

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        auto left_data_type = remove_nullable(arguments[0]);
        auto right_data_type = remove_nullable(arguments[1]);
        DCHECK(left_data_type->get_primitive_type() == TYPE_ARRAY) << arguments[0]->get_name();
        DCHECK(right_data_type->get_primitive_type() == TYPE_ARRAY) << arguments[1]->get_name();
        auto left_nested_type = remove_nullable(
                assert_cast<const DataTypeArray&>(*left_data_type).get_nested_type());
        auto right_nested_type = remove_nullable(
                assert_cast<const DataTypeArray&>(*right_data_type).get_nested_type());
        DCHECK(left_nested_type->equals_ignore_precision(*right_nested_type))
                << "data type " << arguments[0]->get_name() << " not equal with "
                << arguments[1]->get_name();
        return make_nullable(std::make_shared<DataTypeUInt8>());
    }

    /**
     * eval inverted index. we can filter array rows with inverted index iter
     * array_overlap(array, []) -> array_overlap(array, const value)
     */
    Status evaluate_inverted_index(
            const ColumnsWithTypeAndName& arguments,
            const std::vector<IndexFieldNameAndTypePair>& data_type_with_names,
            std::vector<segment_v2::IndexIterator*> iterators, uint32_t num_rows,
            const InvertedIndexAnalyzerCtx* analyzer_ctx,
            segment_v2::InvertedIndexResultBitmap& bitmap_result) const override {
        DCHECK(arguments.size() == 1);
        DCHECK(data_type_with_names.size() == 1);
        DCHECK(iterators.size() == 1);
        auto* iter = iterators[0];
        if (iter == nullptr) {
            return Status::OK();
        }
        auto data_type_with_name = data_type_with_names[0];
        if (!segment_v2::IndexReaderHelper::has_string_or_bkd_index(iter)) {
            return Status::Error<ErrorCode::INVERTED_INDEX_EVALUATE_SKIPPED>(
                    "Inverted index evaluate skipped, no inverted index reader can not support "
                    "array_overlap");
        }
        // in arrays_overlap param is array Field and const Field
        ColumnPtr arg_column = arguments[0].column;
        DataTypePtr arg_type = arguments[0].type;
        if ((is_column_nullable(*arg_column) && !is_column_const(*remove_nullable(arg_column))) ||
            (!is_column_nullable(*arg_column) && !is_column_const(*arg_column))) {
            // if not we should skip inverted index and evaluate in expression
            return Status::Error<ErrorCode::INVERTED_INDEX_EVALUATE_SKIPPED>(
                    "Inverted index evaluate skipped, array_overlap only support const value");
        }

        Field param_value;
        arguments[0].column->get(0, param_value);
        DCHECK(arguments[0].type->get_primitive_type() == TYPE_ARRAY);
        // The current implementation for the inverted index of arrays cannot handle cases where the array contains null values,
        // meaning an item in the array is null.
        if (param_value.is_null()) {
            return Status::OK();
        }
        std::shared_ptr<roaring::Roaring> roaring = std::make_shared<roaring::Roaring>();
        std::shared_ptr<roaring::Roaring> null_bitmap = std::make_shared<roaring::Roaring>();
        if (iter->has_null()) {
            segment_v2::InvertedIndexQueryCacheHandle null_bitmap_cache_handle;
            RETURN_IF_ERROR(iter->read_null_bitmap(&null_bitmap_cache_handle));
            null_bitmap = null_bitmap_cache_handle.get_bitmap();
        }
        const Array& query_val = param_value.get<TYPE_ARRAY>();

        InvertedIndexParam param;
        param.column_name = data_type_with_name.first;
        param.column_type = data_type_with_name.second;
        param.query_type = segment_v2::InvertedIndexQueryType::EQUAL_QUERY;
        param.num_rows = num_rows;
        for (auto nested_query_val : query_val) {
            // any element inside array is NULL, return NULL
            // by current arrays_overlap execute logic.
            if (nested_query_val.is_null()) {
                return Status::OK();
            }
            param.query_value = nested_query_val;
            param.roaring = std::make_shared<roaring::Roaring>();
            param.analyzer_ctx = analyzer_ctx;
            RETURN_IF_ERROR(iter->read_from_index(segment_v2::IndexParam {&param}));
            *roaring |= *param.roaring;
        }

        segment_v2::InvertedIndexResultBitmap result(roaring, null_bitmap);
        bitmap_result = result;
        bitmap_result.mask_out_null();

        return Status::OK();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        DBUG_EXECUTE_IF("array_func.arrays_overlap", {
            auto req_id = DebugPoints::instance()->get_debug_param_or_default<int32_t>(
                    "array_func.arrays_overlap", "req_id", 0);
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "{} has already execute inverted index req_id {} , should not execute expr "
                    "with rows: {}",
                    get_name(), req_id, input_rows_count);
        });
        Status ret = Status::InvalidArgument(
                "execute failed, unsupported types for function {}({}, {})", get_name(),
                block.get_by_position(arguments[0]).type->get_name(),
                block.get_by_position(arguments[1]).type->get_name());
        // prepare return column
        auto dst_nested_col = ColumnUInt8::create(input_rows_count, 0);
        auto dst_null_map = ColumnUInt8::create(input_rows_count, 0);
        UInt8* dst_null_map_data = dst_null_map->get_data().data();

        // execute overlap check
        auto array_type = remove_nullable(block.get_by_position(arguments[0]).type);
        auto left_element_type = remove_nullable(
                assert_cast<const DataTypeArray*>(array_type.get())->get_nested_type());

        auto call = [&](const auto& type) -> bool {
            using DispatchType = std::decay_t<decltype(type)>;
            constexpr PrimitiveType PType = DispatchType::PType;
            auto left_view =
                    ColumnArrayView<PType>::create(block.get_by_position(arguments[0]).column);
            auto right_view =
                    ColumnArrayView<PType>::create(block.get_by_position(arguments[1]).column);
            const auto* prepared =
                    static_cast<const PreparedSet<PType>*>(context->get_function_state(
                            FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
            ret = _execute_internal<PType>(left_view, right_view, dst_null_map_data,
                                           dst_nested_col->get_data().data(), prepared);
            return true;
        };
        if (!dispatch_switch_all(left_element_type->get_primitive_type(), call)) {
            ret = Status::InvalidArgument("execute failed, not support type {} in function {}",
                                          left_element_type->get_name(), get_name());
        }

        RETURN_IF_ERROR(ret);

        block.replace_by_position(
                result, ColumnNullable::create(std::move(dst_nested_col), std::move(dst_null_map)));

        return Status::OK();
    }

private:
    template <PrimitiveType PType>
    struct PreparedSet {
        explicit PreparedSet(int arg) : const_arg(arg) {}

        const int const_arg;
        OverlapSetImpl<PType> set;
    };

    template <PrimitiveType PType>
    static Status _execute_nullable(const ColumnArrayView<PType>& data, UInt8* dst_nullmap_data) {
        for (ssize_t row = 0; row < data.size(); ++row) {
            if (dst_nullmap_data[row]) {
                continue;
            }

            if (data.is_null_at(row)) {
                dst_nullmap_data[row] = 1;
                continue;
            }
        }
        return Status::OK();
    }

    template <PrimitiveType PType>
    Status _execute_internal(const ColumnArrayView<PType>& left_data,
                             const ColumnArrayView<PType>& right_data, UInt8* dst_nullmap_data,
                             UInt8* dst_data, const PreparedSet<PType>* prepared) const {
        using ExecutorImpl = OverlapSetImpl<PType>;
        RETURN_IF_ERROR(_execute_nullable(left_data, dst_nullmap_data));
        RETURN_IF_ERROR(_execute_nullable(right_data, dst_nullmap_data));
        for (ssize_t row = 0; row < left_data.size(); ++row) {
            // arrays_overlap(null, null) -> null
            if (dst_nullmap_data[row]) {
                continue;
            }
            dst_nullmap_data[row] = 0;
            const auto left_array = left_data[row];
            const auto right_array = right_data[row];
            if (left_array.size() == 0 || right_array.size() == 0) {
                dst_data[row] = 0;
                continue;
            }

            if (prepared != nullptr) {
                dst_data[row] =
                        prepared->set.find_any(prepared->const_arg == 0 ? right_array : left_array);
                continue;
            }

            const auto& small_data =
                    right_array.size() < left_array.size() ? right_array : left_array;
            const auto& large_data =
                    right_array.size() < left_array.size() ? left_array : right_array;

            ExecutorImpl impl;
            impl.insert_array(small_data);
            dst_data[row] = impl.find_any(large_data);
        }
        return Status::OK();
    }
};

} // namespace doris
