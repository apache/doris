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

#include <algorithm>
#include <limits>

#include "core/column/column_decimal.h"
#include "core/data_type/data_type_decimal.h"
#include "core/types.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/helpers.h"
#include "util/coding.h"

namespace doris {

// Repartitioning can put large values of the same sign in one partial group.
// For example, two 10^38 - 1 inputs overflow Int128 even if negatives in
// another partition cancel them. Keep the narrow fast path up to its first carry.
struct PromotingDecimalSum {
    Int128 narrow {};
    wide::Int256 wide_sum {};
    bool promoted = false;

    void add(Int128 x) {
        if (!promoted) {
            Int128 next;
            if (!__builtin_add_overflow(narrow, x, &next)) {
                narrow = next;
                return;
            }
            wide_sum = wide::Int256(narrow);
            promoted = true;
        }
        add_wide(wide::Int256(x));
    }

    wide::Int256 exact() const { return promoted ? wide_sum : wide::Int256(narrow); }

    static bool fits_int128(wide::Int256 value) {
        return value >= wide::Int256(std::numeric_limits<Int128>::min()) &&
               value <= wide::Int256(std::numeric_limits<Int128>::max());
    }

    void assign(wide::Int256 x) {
        if (fits_int128(x)) {
            narrow = static_cast<Int128>(x);
            promoted = false;
        } else {
            wide_sum = x;
            promoted = true;
        }
    }

    void merge(const PromotingDecimalSum& rhs) {
        if (!rhs.promoted) {
            add(rhs.narrow);
        } else {
            if (!promoted) {
                wide_sum = wide::Int256(narrow);
                promoted = true;
            }
            add_wide(rhs.wide_sum);
        }
    }

private:
    void add_wide(wide::Int256 x) {
        if ((x > 0 && wide_sum > std::numeric_limits<wide::Int256>::max() - x) ||
            (x < 0 && wide_sum < std::numeric_limits<wide::Int256>::min() - x)) {
            throw Exception(ErrorCode::ARITHMETIC_OVERFLOW_ERRROR,
                            "Decimal aggregate exceeds Int256");
        }
        wide_sum += x;
    }
};

template <bool Average>
struct PromotingDecimalState {
    PromotingDecimalSum sum;
};

template <>
struct PromotingDecimalState<true> {
    PromotingDecimalSum sum;
    UInt64 count {};

    UInt64 checked_count(UInt64 n) const {
        UInt64 next;
        if (__builtin_add_overflow(count, n, &next)) {
            throw Exception(ErrorCode::ARITHMETIC_OVERFLOW_ERRROR,
                            "Decimal average count overflow");
        }
        return next;
    }
};

template <PrimitiveType Input, bool Average>
class AggregateFunctionPromotingDecimal final
        : public IAggregateFunctionDataHelper<PromotingDecimalState<Average>,
                                              AggregateFunctionPromotingDecimal<Input, Average>>,
          UnaryExpression,
          NullableAggregateFunction {
    using Base = IAggregateFunctionDataHelper<PromotingDecimalState<Average>,
                                              AggregateFunctionPromotingDecimal<Input, Average>>;
    using InputColumn = typename PrimitiveTypeTraits<Input>::ColumnType;

public:
    explicit AggregateFunctionPromotingDecimal(const DataTypes& args)
            : Base(args),
              output_scale(result_scale(get_decimal_scale(*args[0]))),
              multiplier(common::exp10_i128(output_scale - get_decimal_scale(*args[0]))) {}

    static UInt32 result_scale(UInt32 scale) {
        return Average ? std::max(UInt32(4), scale) : scale;
    }

    String get_name() const override {
        return Average ? "__doris_adaptive_decimal_avg" : "__doris_adaptive_decimal_sum";
    }

    DataTypePtr get_return_type() const override {
        return std::make_shared<DataTypeDecimal128>(38, output_scale);
    }

    void add(AggregateDataPtr place, const IColumn** columns, ssize_t row, Arena&) const override {
        const auto& src = assert_cast<const InputColumn&, TypeCheckOnRelease::DISABLE>(*columns[0]);
        auto& state = this->data(place);
        if constexpr (Average) {
            auto count = state.checked_count(1);
            state.sum.add(static_cast<Int128>(src.get_data()[row].value));
            state.count = count;
        } else {
            state.sum.add(static_cast<Int128>(src.get_data()[row].value));
        }
    }

    void merge(AggregateDataPtr place, ConstAggregateDataPtr rhs, Arena&) const override {
        auto& dst = this->data(place);
        const auto& src = this->data(rhs);
        if constexpr (Average) {
            auto count = dst.checked_count(src.count);
            dst.sum.merge(src.sum);
            dst.count = count;
        } else {
            dst.sum.merge(src.sum);
        }
    }

    void serialize(ConstAggregateDataPtr place, BufferWritable& buf) const override {
        const auto& state = this->data(place);
        // V1 payload has no tag or padding. Both narrow and promoted states use
        // the same signed little-endian sum and, for AVG, a little-endian count.
        UInt8 bytes[WIRE_SIZE];
        const auto bits = wide::UInt256(state.sum.exact());
        encode_fixed128_le(bytes, static_cast<uint128_t>(bits));
        encode_fixed128_le(bytes + sizeof(uint128_t), static_cast<uint128_t>(bits >> 128));
        if constexpr (Average) {
            encode_fixed64_le(bytes + SUM_SIZE, state.count);
        }
        buf.write(reinterpret_cast<const char*>(bytes), WIRE_SIZE);
    }

    void deserialize(AggregateDataPtr place, BufferReadable& buf, Arena&) const override {
        const auto* bytes = reinterpret_cast<const UInt8*>(buf.read(WIRE_SIZE).data);
        auto bits = wide::UInt256(decode_fixed128_le(bytes + sizeof(uint128_t))) << 128;
        bits |= wide::UInt256(decode_fixed128_le(bytes));
        auto& state = this->data(place);
        state.sum.assign(wide::Int256(bits));
        if constexpr (Average) {
            state.count = decode_fixed64_le(bytes + SUM_SIZE);
        }
    }

    void insert_result_into(ConstAggregateDataPtr place, IColumn& to) const override {
        const auto& state = this->data(place);
        auto result = state.sum.exact();
        if constexpr (Average) {
            // At most UInt64::max() values of <=38 digits and <=4 extra scale
            // digits, so the scaled numerator fits Int256. Divide before narrowing.
            if (state.count != 0) {
                result = result * wide::Int256(multiplier) / wide::Int256(state.count);
            }
        }
        // Ordinary Decimal128 SUM/AVG emit the native Int128 value without a
        // decimal precision check. Preserve that behavior for representable
        // results and reject a physical overflow before narrowing.
        if (!PromotingDecimalSum::fits_int128(result)) {
            throw Exception(ErrorCode::ARITHMETIC_OVERFLOW_ERRROR,
                            "Decimal aggregate result exceeds Int128");
        }
        assert_cast<ColumnDecimal<TYPE_DECIMAL128I>&, TypeCheckOnRelease::DISABLE>(to)
                .get_data()
                .push_back(Decimal128V3(static_cast<Int128>(result)));
    }

private:
    static constexpr size_t SUM_SIZE = 32;
    static constexpr size_t WIRE_SIZE = SUM_SIZE + (Average ? sizeof(UInt64) : 0);
    UInt32 output_scale;
    Int128 multiplier;
};

// Only an explicitly marked partial/merge pair can select this state format.
template <bool Average>
struct PromotingDecimalFactory {
    template <PrimitiveType Input>
    using Function = AggregateFunctionPromotingDecimal<Input, Average>;

    static AggregateFunctionPtr create(const std::string& name, const DataTypes& args,
                                       const DataTypePtr& result, bool nullable,
                                       const AggregateFunctionAttr& attr) {
        if (args.size() != 1 || !result || attr.is_window_function || attr.is_foreach) {
            return nullptr;
        }
        const auto output = remove_nullable(result);
        const auto input = remove_nullable(args[0]);
        const auto scale = Function<TYPE_DECIMAL128I>::result_scale(get_decimal_scale(*input));
        if (output->get_primitive_type() != TYPE_DECIMAL128I ||
            output->get_precision() != DataTypeDecimal128::max_precision() ||
            output->get_scale() != scale) {
            return nullptr;
        }
        return creator_with_type_list<TYPE_DECIMAL32, TYPE_DECIMAL64,
                                      TYPE_DECIMAL128I>::template creator<Function>(name, args,
                                                                                    result,
                                                                                    nullable, attr);
    }
};

} // namespace doris
