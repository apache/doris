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

#include "exprs/function/complex_hash_map_dictionary.h" // for ComplexHashMapDictionary

#include <type_traits>
#include <vector>

#include "common/status.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h" // IWYU pragma: keep
#include "exec/common/key_input.h"
#include "exprs/function/dictionary.h"

namespace doris {
ComplexHashMapDictionary::~ComplexHashMapDictionary() {
    if (_mem_tracker) {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(_mem_tracker);
        _index.context.emplace<std::monostate>();
        ColumnPtrs {}.swap(_key_columns);
    }
}

size_t ComplexHashMapDictionary::allocated_bytes() const {
    size_t bytes = 0;
    std::visit(Overload {[&](const std::monostate& arg) { bytes = 0; },
                         [&](const auto& context) {
                             // Serialized StringRefs borrow the one-shot build arena for
                             // the lifetime of the index, including shared lookup contexts.
                             bytes = context.table().get_buffer_size_in_bytes() +
                                     context.key_buffer_bytes();
                         }},
               _index.context);

    for (const auto& column : _key_columns) {
        bytes += column->allocated_bytes();
    }
    return bytes + IDictionary::allocated_bytes();
}
void ComplexHashMapDictionary::load_data(const ColumnPtrs& key_columns, const DataTypes& key_types,
                                         const std::vector<ColumnPtr>& values_column) {
    // load key column
    THROW_IF_ERROR(init_hash_table_context(&_index, key_types));

    // save key columns
    _key_columns = key_columns;

    std::visit(
            Overload {[&](std::monostate& arg) {
                          throw doris::Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                      },
                      [&](auto&& context) {
                          ColumnRawPtrs key_raw_columns;
                          for (const auto& column : key_columns) {
                              key_raw_columns.push_back(column.get());
                          }

                          auto rows = uint32_t(key_columns[0]->size());
                          const KeyInput columns(key_raw_columns);
                          const auto keys = context.prepare_keys(columns);
                          size_t input_rows = 0;
                          for (int i = 0; i < rows; i++) {
                              auto creator = [&](const auto& ctor, auto& key, auto& origin) {
                                  ctor(key, i);
                                  input_rows++;
                              };

                              auto creator_for_null_key = [&](auto& mapped) {
                                  throw doris::Exception(ErrorCode::INTERNAL_ERROR, "no null key");
                              };
                              keys.lazy_emplace(context.table(), i, creator, creator_for_null_key);
                          }
                          if (input_rows < rows) {
                              throw doris::Exception(
                                      ErrorCode::INVALID_ARGUMENT,
                                      DICT_DATA_ERROR_TAG +
                                              "The key has duplicate data in HashMapDictionary");
                          }
                      }},
            _index.context);

    // load value column
    load_values(values_column);
}

void ComplexHashMapDictionary::init_lookup_data(DictionaryDataVariants& lookup_data,
                                                const DataTypes& key_types) const {
    THROW_IF_ERROR(init_hash_table_context(&lookup_data, key_types));

    std::visit(Overload {[&](const std::monostate& arg) {
                             throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                                                    "uninited hash table");
                         },
                         [&](auto&& context) {
                             using Context = std::remove_cvref_t<decltype(context)>;
                             if (!std::holds_alternative<Context>(lookup_data.context)) {
                                 throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                                                        "key column not match");
                             }
                             auto& lookup_context = std::get<Context>(lookup_data.context);
                             lookup_context.share_table_from(context);
                         }},
               _index.context);
}

ColumnPtrs ComplexHashMapDictionary::get_tuple_columns(
        const std::vector<std::string>& attribute_names, const DataTypes& attribute_types,
        const ColumnPtrs& key_columns, const DataTypes& key_types) const {
    if (have_nullable(attribute_types) || have_nullable(key_types)) {
        throw doris::Exception(
                ErrorCode::INTERNAL_ERROR,
                "ComplexHashMapDictionary get_column attribute_type or key_type must "
                "not nullable type");
    }

    auto rows = uint32_t(key_columns[0]->size());
    IColumn::Selector value_index = IColumn::Selector(rows);
    // if key is not found, or key is null , wiil set true
    NullMap key_not_found = NullMap(rows, false);

    DictionaryDataVariants lookup_data;
    // In init_lookup_data, hashtable will be shared, similar to shared_hashtable in join
    init_lookup_data(lookup_data, key_types);

    bool key_hash_nullable = false;

    ColumnRawPtrs key_raw_columns;

    std::vector<const ColumnNullable*> nullable_key_raw_columns;
    for (const auto& column : key_columns) {
        key_raw_columns.push_back(remove_nullable(column).get());
        if (is_column_nullable(*column)) {
            key_hash_nullable = true;
            nullable_key_raw_columns.push_back(assert_cast<const ColumnNullable*>(column.get()));
        }
    }

    auto has_null_key = [&](size_t i) {
        for (const auto* nullable_column : nullable_key_raw_columns) {
            if (nullable_column->is_null_at(i)) {
                return true;
            }
        }
        return false;
    };

    std::visit(Overload {

                       [&](std::monostate& arg, auto key_hash_nullable) {
                           throw doris::Exception(ErrorCode::INTERNAL_ERROR, "uninited hash table");
                       },
                       [&](auto&& context, auto key_hash_nullable) {
                           const KeyInput columns(key_raw_columns);
                           const auto keys = context.prepare_keys(columns);
                           for (size_t i = 0; i < rows; ++i) {
                               if constexpr (key_hash_nullable) {
                                   // if any key is null, we will not find it in the hash table
                                   if (has_null_key(i)) {
                                       key_not_found[i] = true;
                                       continue;
                                   }
                               }
                               const auto* found = keys.find(context.table(), i);
                               if (found) {
                                   value_index[i] = *found;
                               } else {
                                   key_not_found[i] = true;
                               }
                           }
                       }},
               lookup_data.context, make_bool_variant(key_hash_nullable));

    ColumnPtrs columns;
    for (size_t i = 0; i < attribute_names.size(); ++i) {
        columns.push_back(get_single_value_column(value_index, key_not_found, attribute_names[i],
                                                  attribute_types[i]));
    }
    return columns;
}

ColumnPtr ComplexHashMapDictionary::get_single_value_column(
        const IColumn::Selector& value_index, const NullMap& key_not_found,
        const std::string& attribute_name, const DataTypePtr& attribute_type) const {
    const auto rows = value_index.size();
    MutableColumnPtr res_column = attribute_type->create_column();
    ColumnUInt8::MutablePtr res_null = ColumnUInt8::create(rows, false);
    auto& res_null_map = res_null->get_data();
    const auto& value_data = _values_data[attribute_index(attribute_name)];
    std::visit(
            [&](auto&& arg, auto value_is_nullable) {
                using ValueDataType = std::decay_t<decltype(arg)>;
                using OutputColumnType = ValueDataType::OutputColumnType;
                auto* res_real_column = assert_cast<OutputColumnType*>(res_column.get());
                const auto* value_column = arg.get();
                const auto* value_null_map = arg.get_null_map();
                for (size_t i = 0; i < rows; i++) {
                    if (key_not_found[i]) {
                        // if input key is not found, set the result column to null
                        res_real_column->insert_default();
                        res_null_map[i] = true;
                    } else {
                        set_value_data<value_is_nullable>(res_real_column, res_null_map[i],
                                                          value_column, value_null_map,
                                                          value_index[i]);
                    }
                }
            },
            value_data, attribute_nullable_variant(attribute_index(attribute_name)));

    return ColumnNullable::create(std::move(res_column), std::move(res_null));
}
} // namespace doris
