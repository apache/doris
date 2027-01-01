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

#include <gen_cpp/Metrics_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <glog/logging.h>
#include <stddef.h>

#include <boost/container/detail/std_fwd.hpp>
#include <boost/lexical_cast.hpp>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "common/compare.h"
#include "common/status.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "core/type_limit.h"
#include "core/types.h"
#include "core/value/ipv4_value.h"
#include "core/value/ipv6_value.h"
#include "core/value/time_value.h"
#include "core/value/vdatetime_value.h"
#include "exprs/function/cast/cast_to_string.h"
#include "runtime/runtime_profile.h"
#include "storage/key_range.h"
#include "storage/olap_common.h"
#include "storage/olap_tuple.h"
#include "storage/olap_utils.h"
#include "storage/predicate/filter_olap_param.h"

namespace doris {

/**
 * @brief Column's value range
 **/
template <PrimitiveType primitive_type>
class ColumnValueRange {
public:
    using CppType = typename PrimitiveTypeTraits<primitive_type>::CppType;
    using SetType = std::set<CppType, doris::Less<CppType>>;
    using IteratorType = typename SetType::iterator;

    ColumnValueRange();

    ColumnValueRange(std::string col_name, bool is_nullable_col, int precision, int scale);

    // should add fixed value before add range
    Status add_fixed_value(const CppType& value);

    // should remove fixed value after add fixed value
    void remove_fixed_value(const CppType& value);

    Status add_range(SQLFilterOp op, CppType value);

    bool is_fixed_value_range() const;

    bool is_scope_value_range() const;

    bool is_empty_value_range() const;

    bool is_fixed_value_convertible() const;

    bool is_range_value_convertible() const;

    bool convert_to_avg_range_value(std::vector<KeyRange>& key_ranges, int32_t max_scan_key_num,
                                    bool* eos) const;

    constexpr bool is_reject_split_type() const { return _is_reject_split_type; }

    void intersection(ColumnValueRange<primitive_type>& range);

    void set_empty_value_range() {
        _fixed_values.clear();
        _low_value = TYPE_MAX;
        _high_value = TYPE_MIN;
        _contain_null = false;
    }

    const SetType& get_fixed_value_set() const { return _fixed_values; }

    CppType get_range_max_value() const { return _high_value; }

    CppType get_range_min_value() const { return _low_value; }

    SQLFilterOp get_range_high_op() const { return _high_op; }

    SQLFilterOp get_range_low_op() const { return _low_op; }

    bool is_low_value_minimum() const { return Compare::equal(_low_value, TYPE_MIN); }

    bool is_high_value_maximum() const { return Compare::equal(_high_value, TYPE_MAX); }

    bool is_begin_include() const { return _low_op == SQLFilterOp::FILTER_LARGER_OR_EQUAL; }

    bool is_end_include() const { return _high_op == SQLFilterOp::FILTER_LESS_OR_EQUAL; }

    PrimitiveType type() const { return _column_type; }

    const std::string& column_name() const { return _column_name; }

    bool is_nullable_col() const { return _is_nullable_col; }

    bool contain_null() const { return _contain_null; }

    size_t get_fixed_value_size() const { return _fixed_values.size(); }

    void set_whole_value_range() {
        _fixed_values.clear();
        _low_value = TYPE_MIN;
        _high_value = TYPE_MAX;
        _low_op = SQLFilterOp::FILTER_LARGER_OR_EQUAL;
        _high_op = SQLFilterOp::FILTER_LESS_OR_EQUAL;
        _contain_null = _is_nullable_col;
    }

    bool is_whole_value_range() const {
        DCHECK(_is_nullable_col || !contain_null())
                << "Non-nullable column cannot contains null value";

        return _fixed_values.empty() && Compare::equal(_low_value, TYPE_MIN) &&
               Compare::equal(_high_value, TYPE_MAX) &&
               _low_op == SQLFilterOp::FILTER_LARGER_OR_EQUAL &&
               _high_op == SQLFilterOp::FILTER_LESS_OR_EQUAL && _is_nullable_col == contain_null();
    }

    // only two case will set range contain null, call by temp_range in olap scan node
    // 'is null' and 'is not null'
    // 1. if the pred is 'is null' means the range should be
    // empty in fixed_range and _high_value < _low_value
    // 2. if the pred is 'is not null' means the range should be whole range and
    // 'is not null' be effective
    void set_contain_null(bool contain_null) {
        if (contain_null) {
            set_empty_value_range();
        } else {
            set_whole_value_range();
        }
        _contain_null = _is_nullable_col && contain_null;
    }

    int precision() const { return _precision; }

    int scale() const { return _scale; }

    static void add_fixed_value_range(ColumnValueRange<primitive_type>& range, SQLFilterOp op,
                                      const CppType& value) {
        static_cast<void>(range.add_fixed_value(value));
    }

    static void remove_fixed_value_range(ColumnValueRange<primitive_type>& range, SQLFilterOp op,
                                         const CppType& value) {
        range.remove_fixed_value(value);
    }

    static void empty_function(ColumnValueRange<primitive_type>& range, SQLFilterOp op,
                               const CppType& value) {}

    static void add_value_range(ColumnValueRange<primitive_type>& range, SQLFilterOp op,
                                const CppType& value) {
        static_cast<void>(range.add_range(op, value));
    }

    static ColumnValueRange<primitive_type> create_empty_column_value_range(bool is_nullable_col,
                                                                            int precision,
                                                                            int scale) {
        return ColumnValueRange<primitive_type>("", TYPE_MAX, TYPE_MIN, is_nullable_col, false,
                                                precision, scale);
    }

protected:
    bool is_in_range(const CppType& value);

private:
    ColumnValueRange(std::string col_name, const CppType& min, const CppType& max,
                     bool is_nullable_col, bool contain_null, int precision, int scale);

    const static CppType TYPE_MIN; // Column type's min value
    const static CppType TYPE_MAX; // Column type's max value

    std::string _column_name;
    PrimitiveType _column_type; // Column type (eg: TINYINT,SMALLINT,INT,BIGINT)
    CppType _low_value;         // Column's low value, closed interval at left
    CppType _high_value;        // Column's high value, open interval at right
    SQLFilterOp _low_op;
    SQLFilterOp _high_op;
    SetType _fixed_values; // Column's fixed int value

    bool _is_nullable_col;
    bool _contain_null;
    int _precision;
    int _scale;

    static constexpr bool _is_reject_split_type =
            primitive_type == PrimitiveType::TYPE_FLOAT ||
            primitive_type == PrimitiveType::TYPE_DOUBLE ||
            primitive_type == PrimitiveType::TYPE_LARGEINT ||
            primitive_type == PrimitiveType::TYPE_DECIMALV2 ||
            primitive_type == PrimitiveType::TYPE_VARCHAR ||
            primitive_type == PrimitiveType::TYPE_CHAR ||
            primitive_type == PrimitiveType::TYPE_STRING ||
            primitive_type == PrimitiveType::TYPE_BOOLEAN ||
            primitive_type == PrimitiveType::TYPE_DATETIME ||
            primitive_type == PrimitiveType::TYPE_DATETIMEV2 ||
            primitive_type == PrimitiveType::TYPE_TIMESTAMP_NS ||
            primitive_type == PrimitiveType::TYPE_TIMESTAMPTZ ||
            primitive_type == PrimitiveType::TYPE_DECIMAL256;
};
template <>
const typename ColumnValueRange<TYPE_DATE>::CppType ColumnValueRange<TYPE_DATE>::TYPE_MIN;
template <>
const typename ColumnValueRange<TYPE_FLOAT>::CppType ColumnValueRange<TYPE_FLOAT>::TYPE_MIN;
template <>
const typename ColumnValueRange<TYPE_FLOAT>::CppType ColumnValueRange<TYPE_FLOAT>::TYPE_MAX;
template <>
const typename ColumnValueRange<TYPE_DOUBLE>::CppType ColumnValueRange<TYPE_DOUBLE>::TYPE_MIN;
template <>
const typename ColumnValueRange<TYPE_DOUBLE>::CppType ColumnValueRange<TYPE_DOUBLE>::TYPE_MAX;

/// OlapScanKeys accumulates multi-column prefix scan keys from per-column ColumnValueRange
/// constraints into unified KeyRange intervals for the storage layer.
class OlapScanKeys {
public:
    template <PrimitiveType primitive_type>
    Status extend_scan_key(const ColumnValueRange<primitive_type>& range, int32_t max_scan_key_num,
                           bool* exact_value, bool* eos, bool* should_break);

    const std::vector<KeyRange>& key_ranges() const { return _key_ranges; }

    bool has_range_value() const { return _has_range_value; }

    void clear() {
        _has_range_value = false;
        _key_ranges.clear();
    }

    std::string debug_string() const {
        std::stringstream ss;
        ss << "ScanKeys:";
        for (const auto& range : _key_ranges) {
            ss << "ScanKey=" << range.debug_string();
        }
        return ss.str();
    }

    size_t size() const { return _key_ranges.size(); }

    void set_is_convertible(bool is_convertible) { _is_convertible = is_convertible; }

private:
    std::vector<KeyRange> _key_ranges;
    bool _has_range_value = false;
    bool _is_convertible = false;
};

using ColumnValueRangeType = std::variant<
        ColumnValueRange<TYPE_TINYINT>, ColumnValueRange<TYPE_SMALLINT>, ColumnValueRange<TYPE_INT>,
        ColumnValueRange<TYPE_BIGINT>, ColumnValueRange<TYPE_LARGEINT>,
        ColumnValueRange<TYPE_FLOAT>, ColumnValueRange<TYPE_DOUBLE>, ColumnValueRange<TYPE_IPV4>,
        ColumnValueRange<TYPE_IPV6>, ColumnValueRange<TYPE_CHAR>, ColumnValueRange<TYPE_VARCHAR>,
        ColumnValueRange<TYPE_STRING>, ColumnValueRange<TYPE_DATE>, ColumnValueRange<TYPE_DATEV2>,
        ColumnValueRange<TYPE_DATETIME>, ColumnValueRange<TYPE_DATETIMEV2>,
        ColumnValueRange<TYPE_TIMESTAMP_NS>, ColumnValueRange<TYPE_TIMESTAMPTZ>,
        ColumnValueRange<TYPE_UUID>, ColumnValueRange<TYPE_DECIMALV2>,
        ColumnValueRange<TYPE_BOOLEAN>, ColumnValueRange<TYPE_DECIMAL32>,
        ColumnValueRange<TYPE_DECIMAL64>, ColumnValueRange<TYPE_DECIMAL128I>,
        ColumnValueRange<TYPE_DECIMAL256>>;

template <PrimitiveType primitive_type>
const typename ColumnValueRange<primitive_type>::CppType
        ColumnValueRange<primitive_type>::TYPE_MIN =
                type_limit<typename ColumnValueRange<primitive_type>::CppType>::min();
template <PrimitiveType primitive_type>
const typename ColumnValueRange<primitive_type>::CppType
        ColumnValueRange<primitive_type>::TYPE_MAX =
                type_limit<typename ColumnValueRange<primitive_type>::CppType>::max();

template <PrimitiveType primitive_type>
ColumnValueRange<primitive_type>::ColumnValueRange()
        : _column_type(INVALID_TYPE), _precision(-1), _scale(-1) {}

template <PrimitiveType primitive_type>
ColumnValueRange<primitive_type>::ColumnValueRange(std::string col_name, const CppType& min,
                                                   const CppType& max, bool is_nullable_col,
                                                   bool contain_null, int precision, int scale)
        : _column_name(std::move(col_name)),
          _column_type(primitive_type),
          _low_value(min),
          _high_value(max),
          _low_op(SQLFilterOp::FILTER_LARGER_OR_EQUAL),
          _high_op(SQLFilterOp::FILTER_LESS_OR_EQUAL),
          _is_nullable_col(is_nullable_col),
          _contain_null(is_nullable_col && contain_null),
          _precision(precision),
          _scale(scale) {}

template <PrimitiveType primitive_type>
ColumnValueRange<primitive_type>::ColumnValueRange(std::string col_name, bool is_nullable_col,
                                                   int precision, int scale)
        : ColumnValueRange(std::move(col_name), TYPE_MIN, TYPE_MAX, is_nullable_col,
                           is_nullable_col, precision, scale) {}

template <PrimitiveType primitive_type>
Status ColumnValueRange<primitive_type>::add_fixed_value(const CppType& value) {
    if (INVALID_TYPE == _column_type) {
        return Status::InternalError("AddFixedValue failed, Invalid type");
    }

    _fixed_values.insert(value);
    _contain_null = false;

    _high_value = TYPE_MIN;
    _low_value = TYPE_MAX;

    return Status::OK();
}

template <PrimitiveType primitive_type>
void ColumnValueRange<primitive_type>::remove_fixed_value(const CppType& value) {
    _fixed_values.erase(value);
}

template <PrimitiveType primitive_type>
bool ColumnValueRange<primitive_type>::is_fixed_value_range() const {
    return _fixed_values.size() != 0;
}

template <PrimitiveType primitive_type>
bool ColumnValueRange<primitive_type>::is_scope_value_range() const {
    return Compare::greater(_high_value, _low_value);
}

template <PrimitiveType primitive_type>
bool ColumnValueRange<primitive_type>::is_empty_value_range() const {
    if (INVALID_TYPE == _column_type) {
        return true;
    }

    return (!is_fixed_value_range() && !is_scope_value_range() && !contain_null());
}

template <PrimitiveType primitive_type>
bool ColumnValueRange<primitive_type>::is_fixed_value_convertible() const {
    if (is_fixed_value_range()) {
        return false;
    }

    if (!is_enumeration_type(_column_type)) {
        return false;
    }

    return true;
}

template <PrimitiveType primitive_type>
bool ColumnValueRange<primitive_type>::is_range_value_convertible() const {
    if (!is_fixed_value_range()) {
        return false;
    }

    if (TYPE_NULL == _column_type || TYPE_BOOLEAN == _column_type) {
        return false;
    }

    return true;
}

// The return value indicates whether the split result is range or fixed value.
// Sets *eos = true if the closed range is provably empty (and does not contain null).
template <PrimitiveType primitive_type>
bool ColumnValueRange<primitive_type>::convert_to_avg_range_value(std::vector<KeyRange>& key_ranges,
                                                                  int32_t max_scan_key_num,
                                                                  bool* eos) const {
    if constexpr (!_is_reject_split_type) {
        CppType min_value = _low_value;
        CppType max_value = _high_value;
        bool is_empty = false;

        if (!is_begin_include()) {
            if (Compare::equal(min_value, TYPE_MAX)) {
                is_empty = true;
            } else {
                ++min_value;
            }
        }
        if (!is_end_include()) {
            if (Compare::equal(max_value, TYPE_MIN)) {
                is_empty = true;
            } else {
                --max_value;
            }
        }
        if (Compare::less(max_value, min_value)) {
            is_empty = true;
        }
        if (is_empty && !contain_null()) {
            key_ranges.clear();
            *eos = true;
            return false;
        }

        if constexpr (primitive_type == PrimitiveType::TYPE_DATE) {
            min_value.set_type(TimeType::TIME_DATE);
            max_value.set_type(TimeType::TIME_DATE);
        }
        auto empty_range_only_null = Compare::greater(min_value, max_value);
        if (empty_range_only_null) {
            DCHECK(contain_null());
        }

        auto push_closed_range = [&](OlapTuple lo, OlapTuple hi) {
            key_ranges.push_back(KeyRange {
                    .lower = std::move(lo),
                    .upper = std::move(hi),
                    .include_lower = true,
                    .include_upper = true,
            });
        };

        auto no_split = [&]() -> bool {
            OlapTuple lo;
            if (contain_null()) {
                lo.add_null();
            } else {
                lo.add_field(Field::create_field<primitive_type>(min_value));
            }
            OlapTuple hi;
            if (empty_range_only_null) {
                hi.add_null();
            } else {
                hi.add_field(Field::create_field<primitive_type>(max_value));
            }
            push_closed_range(std::move(lo), std::move(hi));
            return true;
        };
        if (empty_range_only_null || max_scan_key_num == 1) {
            return no_split();
        }

        auto cast = [](const CppType& value) {
            if constexpr (primitive_type == PrimitiveType::TYPE_DATE ||
                          primitive_type == PrimitiveType::TYPE_DATEV2) {
                return value;
            } else {
                return (int128_t)value;
            }
        };

        // When CppType is date, we can not convert it to integer number and calculate distance.
        // In other case, we convert element to int128 to avoid overflow.
        int128_t step_size_may_overflow = (cast(max_value) - min_value) / max_scan_key_num;

        constexpr size_t MAX_STEP_SIZE = 1 << 20;
        // When the step size is too large, the range is easy to not really contain data.
        if (step_size_may_overflow > MAX_STEP_SIZE) {
            return no_split();
        }
        int step_size = cast_set<int>(step_size_may_overflow);
        int real_step_size = 0;

        // Add null key if contain null, must do after no_split check
        if (contain_null()) {
            OlapTuple null_tuple;
            null_tuple.add_null();
            push_closed_range(null_tuple, null_tuple);
        }
        while (true) {
            OlapTuple lo;
            lo.add_field(Field::create_field<primitive_type>(min_value));

            if (cast(max_value) - min_value < step_size) {
                min_value = max_value;
            } else {
                min_value += step_size;
            }

            OlapTuple hi;
            hi.add_field(Field::create_field<primitive_type>(min_value));
            push_closed_range(std::move(lo), std::move(hi));

            if (Compare::equal(min_value, max_value)) {
                break;
            }
            ++min_value;
            ++real_step_size;
            if (real_step_size > MAX_STEP_SIZE) {
                throw Exception(Status::InternalError(
                        "convert_to_avg_range_value meet error. type={}, step_size={}",
                        int(primitive_type), step_size));
            }
        }

        return step_size != 0;
    }
    return false;
}

template <PrimitiveType primitive_type>
Status ColumnValueRange<primitive_type>::add_range(SQLFilterOp op, const CppType value) {
    if (INVALID_TYPE == _column_type) {
        return Status::InternalError("AddRange failed, Invalid type");
    }

    // add range means range should not contain null
    _contain_null = false;

    if (is_fixed_value_range()) {
        std::pair<IteratorType, IteratorType> bound_pair = _fixed_values.equal_range(value);

        switch (op) {
        case SQLFilterOp::FILTER_LARGER: {
            _fixed_values.erase(_fixed_values.begin(), bound_pair.second);
            break;
        }

        case SQLFilterOp::FILTER_LARGER_OR_EQUAL: {
            _fixed_values.erase(_fixed_values.begin(), bound_pair.first);
            break;
        }

        case SQLFilterOp::FILTER_LESS: {
            if (bound_pair.first == _fixed_values.find(value)) {
                _fixed_values.erase(bound_pair.first, _fixed_values.end());
            } else {
                _fixed_values.erase(bound_pair.second, _fixed_values.end());
            }

            break;
        }

        case SQLFilterOp::FILTER_LESS_OR_EQUAL: {
            _fixed_values.erase(bound_pair.second, _fixed_values.end());
            break;
        }

        default: {
            return Status::InternalError("Add Range fail! Unsupported SQLFilterOp.");
        }
        }

        _high_value = TYPE_MIN;
        _low_value = TYPE_MAX;
    } else {
        if (Compare::greater(_high_value, _low_value)) {
            switch (op) {
            case SQLFilterOp::FILTER_LARGER: {
                if (Compare::greater_equal(value, _low_value)) {
                    _low_value = value;
                    _low_op = op;
                }

                break;
            }

            case SQLFilterOp::FILTER_LARGER_OR_EQUAL: {
                if (Compare::greater(value, _low_value)) {
                    _low_value = value;
                    _low_op = op;
                }

                break;
            }

            case SQLFilterOp::FILTER_LESS: {
                if (Compare::less_equal(value, _high_value)) {
                    _high_value = value;
                    _high_op = op;
                }

                break;
            }

            case SQLFilterOp::FILTER_LESS_OR_EQUAL: {
                if (Compare::less(value, _high_value)) {
                    _high_value = value;
                    _high_op = op;
                }

                break;
            }

            default: {
                return Status::InternalError("Add Range fail! Unsupported SQLFilterOp.");
            }
            }
        }

        if (SQLFilterOp::FILTER_LARGER_OR_EQUAL == _low_op &&
            SQLFilterOp::FILTER_LESS_OR_EQUAL == _high_op &&
            Compare::equal(_high_value, _low_value)) {
            RETURN_IF_ERROR(add_fixed_value(_high_value));
            _high_value = TYPE_MIN;
            _low_value = TYPE_MAX;
        }
    }

    return Status::OK();
}

template <PrimitiveType primitive_type>
bool ColumnValueRange<primitive_type>::is_in_range(const CppType& value) {
    switch (_high_op) {
    case SQLFilterOp::FILTER_LESS: {
        switch (_low_op) {
        case SQLFilterOp::FILTER_LARGER: {
            return Compare::less(value, _high_value) && Compare::greater(value, _low_value);
        }

        case SQLFilterOp::FILTER_LARGER_OR_EQUAL: {
            return Compare::less(value, _high_value) && Compare::greater_equal(value, _low_value);
        }

        default: {
            DCHECK(false);
        }
        }

        break;
    }

    case SQLFilterOp::FILTER_LESS_OR_EQUAL: {
        switch (_low_op) {
        case SQLFilterOp::FILTER_LARGER: {
            return Compare::less_equal(value, _high_value) && Compare::greater(value, _low_value);
        }

        case SQLFilterOp::FILTER_LARGER_OR_EQUAL: {
            return Compare::less_equal(value, _high_value) &&
                   Compare::greater_equal(value, _low_value);
        }

        default: {
            DCHECK(false);
        }
        }
    }

    default: {
        DCHECK(false);
    }
    }

    return false;
}

template <PrimitiveType primitive_type>
void ColumnValueRange<primitive_type>::intersection(ColumnValueRange<primitive_type>& range) {
    // 1. clear if column type not match
    if (_column_type != range._column_type) {
        set_empty_value_range();
    }

    // 2. clear if any range is empty
    if (is_empty_value_range() || range.is_empty_value_range()) {
        set_empty_value_range();
    }

    SetType result_values;
    // 3. fixed_value intersection, fixed value range do not contain null
    if (is_fixed_value_range() || range.is_fixed_value_range()) {
        if (is_fixed_value_range() && range.is_fixed_value_range()) {
            set_intersection(_fixed_values.begin(), _fixed_values.end(),
                             range._fixed_values.begin(), range._fixed_values.end(),
                             std::inserter(result_values, result_values.begin()));
        } else if (is_fixed_value_range() && !range.is_fixed_value_range()) {
            IteratorType iter = _fixed_values.begin();

            while (iter != _fixed_values.end()) {
                if (range.is_in_range(*iter)) {
                    result_values.insert(*iter);
                }
                ++iter;
            }
        } else if (!is_fixed_value_range() && range.is_fixed_value_range()) {
            IteratorType iter = range._fixed_values.begin();
            while (iter != range._fixed_values.end()) {
                if (this->is_in_range(*iter)) {
                    result_values.insert(*iter);
                }
                ++iter;
            }
        }

        if (!result_values.empty()) {
            _fixed_values = std::move(result_values);
            _contain_null = false;
            _high_value = TYPE_MIN;
            _low_value = TYPE_MAX;
        } else {
            set_empty_value_range();
        }
    } else {
        if (contain_null() && range.contain_null()) {
            // if both is_whole_range to keep the same, else set_contain_null
            if (!is_whole_value_range() || !range.is_whole_value_range()) {
                set_contain_null(true);
            }
        } else {
            static_cast<void>(add_range(range._high_op, range._high_value));
            static_cast<void>(add_range(range._low_op, range._low_value));
        }
    }
}

/// Extend the accumulated scan key intervals (_key_ranges) by appending one more key column's
/// ColumnValueRange.
template <PrimitiveType primitive_type>
Status OlapScanKeys::extend_scan_key(const ColumnValueRange<primitive_type>& range,
                                     int32_t max_scan_key_num, bool* exact_value, bool* eos,
                                     bool* should_break) {
    // 1. If the column's value range is empty (contradictory predicates, e.g. k1 > 10 AND k1 < 5),
    //    clear all accumulated keys and signal eos — no rows can match.
    if (range.is_empty_value_range()) {
        clear();
        *eos = true;
        return Status::OK();
    }

    // 2. Once a previous column was extended as a scope range, we cannot append more columns,
    //    because the lower/upper keys would have different semantics per pair.
    if (_has_range_value) {
        return Status::OK();
    }

    // 3. Overflow check: if fixed_value_count * existing_key_count > max_scan_key_num,
    //    Cartesian product would be too large.
    auto scan_keys_size = _key_ranges.empty() ? 1 : _key_ranges.size();
    bool degraded_to_range = false;
    if (range.is_fixed_value_range()) {
        if (range.get_fixed_value_size() > max_scan_key_num / scan_keys_size) {
            // Over budget: the scan keys no longer carry every value of this column, so its
            // predicate must remain for residual row filtering (including un-convertible BOOLEAN).
            *exact_value = false;
            if (range.is_range_value_convertible()) {
                degraded_to_range = true;
            } else {
                *should_break = true;
                return Status::OK();
            }
        }
    } else {
        // 4. Range-splitting optimization for splittable integer/date first key columns.
        if (_key_ranges.empty() && range.is_fixed_value_convertible() && _is_convertible &&
            !range.is_reject_split_type()) {
            bool split_eos = false;
            const bool is_range =
                    range.convert_to_avg_range_value(_key_ranges, max_scan_key_num, &split_eos);
            *eos |= split_eos;
            if (!(*eos) && is_range) {
                _has_range_value = true;
            }
            return Status::OK();
        }

        // A whole-column range that was not split in step 4 imposes no bound on this column
        // (for example `WHERE s != 'a'` on a non-null VARCHAR key, or an IN list exceeding
        // max_pushdown_conditions_per_column on a non-splittable or trailing key column).
        // Emitting [TYPE_MIN, TYPE_MAX] here would pay wasted index seeks on a full/prefix scan
        // and, for strings longer than 16 `0xFF` bytes, wrongly clip the upper end at TYPE_MAX.
        if (range.is_whole_value_range()) {
            *exact_value = false;
            *should_break = true;
            return Status::OK();
        }
    }

    // 5. Actually extend scan keys with this column's values.
    if (range.is_fixed_value_range() && !degraded_to_range) {
        // ---- 5a. Fixed values (IN / =): point lookup, lower == upper per value. ----
        const auto& fixed_value_set = range.get_fixed_value_set();
        if (_key_ranges.empty()) {
            _key_ranges.reserve(fixed_value_set.size() + (range.contain_null() ? 1 : 0));
            for (const auto& val : fixed_value_set) {
                OlapTuple tuple;
                tuple.add_field(Field::create_field<primitive_type>(val));
                _key_ranges.push_back(KeyRange {
                        .lower = tuple,
                        .upper = std::move(tuple),
                        .include_lower = true,
                        .include_upper = true,
                });
            }
            if (range.contain_null()) {
                OlapTuple null_tuple;
                null_tuple.add_null();
                _key_ranges.push_back(KeyRange {
                        .lower = null_tuple,
                        .upper = std::move(null_tuple),
                        .include_lower = true,
                        .include_upper = true,
                });
            }
        } else if (fixed_value_set.size() == 1 && !range.contain_null()) {
            const auto& val = *fixed_value_set.begin();
            for (auto& key_range : _key_ranges) {
                Field field = Field::create_field<primitive_type>(val);
                key_range.lower->add_field(field);
                key_range.upper->add_field(std::move(field));
                key_range.include_lower = true;
                key_range.include_upper = true;
            }
        } else {
            const size_t original_size = _key_ranges.size();
            const size_t per_base = fixed_value_set.size() + (range.contain_null() ? 1 : 0);
            _key_ranges.reserve(original_size * per_base);
            for (size_t i = 0; i < original_size; ++i) {
                KeyRange base_range = _key_ranges[i];
                bool first = true;
                for (const auto& val : fixed_value_set) {
                    Field field = Field::create_field<primitive_type>(val);
                    if (first) {
                        _key_ranges[i].lower->add_field(field);
                        _key_ranges[i].upper->add_field(std::move(field));
                        _key_ranges[i].include_lower = true;
                        _key_ranges[i].include_upper = true;
                        first = false;
                    } else {
                        KeyRange copy = base_range;
                        copy.lower->add_field(field);
                        copy.upper->add_field(std::move(field));
                        copy.include_lower = true;
                        copy.include_upper = true;
                        _key_ranges.push_back(std::move(copy));
                    }
                }
                if (range.contain_null()) {
                    if (first) {
                        _key_ranges[i].lower->add_null();
                        _key_ranges[i].upper->add_null();
                        _key_ranges[i].include_lower = true;
                        _key_ranges[i].include_upper = true;
                    } else {
                        KeyRange copy = std::move(base_range);
                        copy.lower->add_null();
                        copy.upper->add_null();
                        copy.include_lower = true;
                        copy.include_upper = true;
                        _key_ranges.push_back(std::move(copy));
                    }
                }
            }
        }
    } else {
        // ---- 5b. Scope range (> / >= / < / <=) or degraded fixed-set [min, max]. ----
        _has_range_value = true;
        const auto min_val = degraded_to_range ? *range.get_fixed_value_set().begin()
                                               : range.get_range_min_value();
        const auto max_val = degraded_to_range ? *range.get_fixed_value_set().rbegin()
                                               : range.get_range_max_value();
        const bool only_null = !degraded_to_range && Compare::less(max_val, min_val);
        if (only_null) {
            CHECK(range.contain_null());
            if (_key_ranges.empty()) {
                OlapTuple null_tuple;
                null_tuple.add_null();
                _key_ranges.push_back(KeyRange {
                        .lower = null_tuple,
                        .upper = std::move(null_tuple),
                        .include_lower = true,
                        .include_upper = true,
                });
            } else {
                for (auto& key_range : _key_ranges) {
                    key_range.lower->add_null();
                    key_range.upper->add_null();
                    key_range.include_lower = true;
                    key_range.include_upper = true;
                }
            }
        } else {
            const bool include_lower =
                    (degraded_to_range || range.contain_null()) ? true : range.is_begin_include();
            const bool include_upper = degraded_to_range ? true : range.is_end_include();
            if (_key_ranges.empty()) {
                OlapTuple lower;
                if (range.contain_null()) {
                    lower.add_null();
                } else {
                    lower.add_field(Field::create_field<primitive_type>(min_val));
                }
                OlapTuple upper;
                upper.add_field(Field::create_field<primitive_type>(max_val));
                _key_ranges.push_back(KeyRange {
                        .lower = std::move(lower),
                        .upper = std::move(upper),
                        .include_lower = include_lower,
                        .include_upper = include_upper,
                });
            } else {
                for (auto& key_range : _key_ranges) {
                    if (range.contain_null()) {
                        key_range.lower->add_null();
                    } else {
                        key_range.lower->add_field(Field::create_field<primitive_type>(min_val));
                    }
                    key_range.upper->add_field(Field::create_field<primitive_type>(max_val));
                    key_range.include_lower = include_lower;
                    key_range.include_upper = include_upper;
                }
            }
        }
    }

    return Status::OK();
}

} // namespace doris
