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

#include "exprs/function/function_hash.h"

#include <stdint.h>
#include <xxhash.h>

#include <bit>
#include <cstring>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_ipv4.h"
#include "core/data_type/data_type_ipv6.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_time.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/types.h"
#include "core/value/large_int_value.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "gtest/gtest_pred_impl.h"
#include "testutil/any_type.h"
#include "util/hash/murmur_hash3.h"

namespace doris {
using namespace ut_type;

namespace {

__int128_t pack_murmur_hash3_128_for_test(uint64_t h1, uint64_t h2) {
    static_assert(sizeof(__int128_t) == sizeof(uint64_t) * 2);
    const auto value =
            (static_cast<unsigned __int128>(h2) << 64) | static_cast<unsigned __int128>(h1);
    return static_cast<__int128_t>(value);
}

__int128_t murmur_hash3_128_for_test(const std::vector<std::string>& values) {
    uint64_t h1 = 0;
    uint64_t h2 = 0;
    for (const std::string& value : values) {
        murmur_hash3_x64_process(value.data(), value.size(), h1, h2);
    }
    return pack_murmur_hash3_128_for_test(h1, h2);
}

std::string murmur_hash3_u128_for_test(const std::vector<std::string>& values) {
    return LargeIntValue::to_string(static_cast<__uint128_t>(murmur_hash3_128_for_test(values)));
}

} // namespace

TEST(HashFunctionTest, murmur_hash_3_test) {
    std::string func_name = "murmur_hash3_32";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{Null()}, Null()}, {{std::string("hello")}, (int32_t)1321743225}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world")}, (int32_t)984713481},
                            {{std::string("hello"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world"), std::string("!")},
                             (int32_t)-666935433},
                            {{std::string("hello"), std::string("world"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };
}

TEST(HashFunctionTest, murmur_hash_3_64_test) {
    std::string func_name = "murmur_hash3_64";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{Null()}, Null()},
                            {{std::string("hello")}, (int64_t)-3215607508166160593}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {
                {{std::string("hello"), std::string("world")}, (int64_t)3583109472027628045},
                {{std::string("hello"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world"), std::string("!")},
                             (int64_t)1887828212617890932},
                            {{std::string("hello"), std::string("world"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };
}

TEST(HashFunctionTest, murmur_hash_3_64_v2_test) {
    std::string func_name = "murmur_hash3_64_v2";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("1000209601_1756808272")}, (int64_t)4038800892574899471},
                            {{std::string("hello world")}, (int64_t)5998619086395760910},
                            {{std::string("apache doris")}, (int64_t)3669213779466221743}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };
}

TEST(HashFunctionTest, murmur_hash_3_128_test) {
    std::string func_name = "murmur_hash3_128";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {
                {{Null()}, Null()},
                {{std::string("hello world")},
                 pack_murmur_hash3_128_for_test(5998619086395760910ULL, 12364428806279881649ULL)}};

        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
        check_function_all_arg_comb<DataTypeInt128, true>(func_name, input_types, data_set);
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world")},
                             murmur_hash3_128_for_test({"hello", "world"})},
                            {{std::string("hello"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
        check_function_all_arg_comb<DataTypeInt128, true>(func_name, input_types, data_set);
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world"), std::string("!")},
                             murmur_hash3_128_for_test({"hello", "world", "!"})},
                            {{std::string("hello"), std::string("world"), Null()}, Null()}};

        check_function_all_arg_comb<DataTypeInt128, true>(func_name, input_types, data_set);
    };
}

TEST(HashFunctionTest, murmur_hash_3_128_empty_arguments_test) {
    auto check_empty_arguments = [](const std::string& func_name, const DataTypePtr& return_type) {
        Block block;
        FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
                func_name, block.get_columns_with_type_and_name(), return_type);
        ASSERT_TRUE(func != nullptr);

        FunctionUtils fn_utils(return_type, {}, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        ASSERT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
        ASSERT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());

        block.insert({nullptr, return_type, "result"});
        const auto st = func->execute(fn_ctx, block, {}, 0, 1);
        EXPECT_FALSE(st.ok());
        EXPECT_NE(st.to_string().find("requires at least one argument"), std::string::npos);

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    };

    check_empty_arguments("murmur_hash3_128", std::make_shared<DataTypeInt128>());
    check_empty_arguments("murmur_hash3_u128", std::make_shared<DataTypeString>());
    check_empty_arguments("hash_128", std::make_shared<DataTypeInt128>());
}

TEST(HashFunctionTest, murmur_hash_3_u128_test) {
    std::string func_name = "murmur_hash3_u128";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {
                {{Null()}, Null()},
                {{std::string("")}, std::string("0")},
                {{std::string("hello world")}, murmur_hash3_u128_for_test({"hello world"})}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
        check_function_all_arg_comb<DataTypeString, true>(func_name, input_types, data_set);
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world")},
                             murmur_hash3_u128_for_test({"hello", "world"})},
                            {{std::string("hello"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
        check_function_all_arg_comb<DataTypeString, true>(func_name, input_types, data_set);
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world"), std::string("!")},
                             murmur_hash3_u128_for_test({"hello", "world", "!"})},
                            {{std::string("hello"), std::string("world"), Null()}, Null()}};

        check_function_all_arg_comb<DataTypeString, true>(func_name, input_types, data_set);
    };
}

TEST(HashFunctionTest, murmur_hash_3_u128_unsigned_range_test) {
    std::string func_name = "murmur_hash3_u128";

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};
    DataSet data_set = {
            {{std::string("hello world")}, std::string("228083453807047072434243676435732455694")}};

    static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
}

TEST(HashFunctionTest, murmur_hash_get_name_test) {
    EXPECT_STREQ(murmur_hash3_get_name_type_int_for_test(), "murmur_hash3_32");
    EXPECT_STREQ(murmur_hash3_get_name_type_bigint_for_test(), "murmur_hash3_64");
    EXPECT_STREQ(murmur_hash3_get_name_type_bigint_v2_for_test(), "murmur_hash3_64_v2");
}

TEST(HashFunctionTest, xxhash_32_test) {
    std::string func_name = "xxhash_32";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{Null()}, Null()}, {{std::string("hello")}, (int32_t)-83855367}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world")}, (int32_t)-920844969},
                            {{std::string("hello"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world"), std::string("!")},
                             (int32_t)352087701},
                            {{std::string("hello"), std::string("world"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARBINARY};

        DataSet data_set = {{{Null()}, Null()}, {{VARBINARY("hello")}, (int32_t)-83855367}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARBINARY, PrimitiveType::TYPE_VARBINARY};

        DataSet data_set = {{{VARBINARY("hello"), VARBINARY("world")}, (int32_t)-920844969},
                            {{VARBINARY("hello"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARBINARY, PrimitiveType::TYPE_VARBINARY,
                                    PrimitiveType::TYPE_VARBINARY};

        DataSet data_set = {
                {{VARBINARY("hello"), VARBINARY("world"), VARBINARY("!")}, (int32_t)352087701},
                {{VARBINARY("hello"), VARBINARY("world"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    };
}

TEST(HashFunctionTest, xxhash_64_test) {
    std::string func_name = "xxhash_64";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{Null()}, Null()},
                            {{std::string("hello")}, (int64_t)-7685981735718036227}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {
                {{std::string("hello"), std::string("world")}, (int64_t)7001965798170371843},
                {{std::string("hello"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_VARCHAR};

        DataSet data_set = {{{std::string("hello"), std::string("world"), std::string("!")},
                             (int64_t)6796829678999971400},
                            {{std::string("hello"), std::string("world"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARBINARY};

        DataSet data_set = {{{Null()}, Null()},
                            {{VARBINARY("hello")}, (int64_t)-7685981735718036227}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARBINARY, PrimitiveType::TYPE_VARBINARY};

        DataSet data_set = {
                {{VARBINARY("hello"), VARBINARY("world")}, (int64_t)7001965798170371843},
                {{VARBINARY("hello"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARBINARY, PrimitiveType::TYPE_VARBINARY,
                                    PrimitiveType::TYPE_VARBINARY};

        DataSet data_set = {{{VARBINARY("hello"), VARBINARY("world"), VARBINARY("!")},
                             (int64_t)6796829678999971400},
                            {{VARBINARY("hello"), VARBINARY("world"), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    };
}

TEST(HashFunctionTest, murmur_hash3_helper_functions_test) {
    {
        std::string input = "hello world";
        uint64_t h1 = 0;
        uint64_t h2 = 0;
        murmur_hash3_x64_process(input.data(), input.size(), h1, h2);
        EXPECT_EQ(h1, 5998619086395760910ULL);
        EXPECT_EQ(h2, 12364428806279881649ULL);
    }

    {
        std::string input = "hello world";
        uint64_t out[2] = {0, 0};
        murmur_hash3_x64_128(input.data(), input.size(), 0, out);
        EXPECT_TRUE(out[0] == 5998619086395760910ULL && out[1] == 12364428806279881649ULL);
    }

    {
        std::string input = "hello world";
        uint64_t out = 0;
        murmur_hash3_x64_64_shared(input.data(), input.size(), 0, &out);
        EXPECT_EQ(out, 5998619086395760910ULL);
    }

    {
        std::string input = "hello";
        uint64_t out = 0;
        murmur_hash3_x64_64(input.data(), input.size(), 0, &out);
        EXPECT_EQ(out, static_cast<uint64_t>(-3215607508166160593LL));
    }

    {
        std::string input = "";
        uint64_t h1 = 0, h2 = 0;
        murmur_hash3_x64_process(input.data(), input.size(), h1, h2);
        EXPECT_EQ(h1, 0ULL);
        EXPECT_EQ(h2, 0ULL);
    }
}

namespace {

Status run_hash_128(const ColumnsWithTypeAndName& args, size_t num_rows,
                    std::vector<__int128_t>* out) {
    Block block;
    ColumnNumbers arg_nums;
    DataTypes arg_types;
    for (size_t i = 0; i < args.size(); ++i) {
        block.insert(args[i]);
        arg_nums.push_back(static_cast<uint32_t>(i));
        arg_types.push_back(args[i].type);
    }
    const DataTypePtr return_type = std::make_shared<DataTypeInt128>();
    FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
            "hash_128", block.get_columns_with_type_and_name(), return_type);
    if (func == nullptr) {
        return Status::InternalError("Failed to get function hash_128");
    }

    FunctionUtils fn_utils(return_type, arg_types, false);
    auto* fn_ctx = fn_utils.get_fn_ctx();
    RETURN_IF_ERROR(func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    RETURN_IF_ERROR(func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));

    const uint32_t result_pos = static_cast<uint32_t>(block.columns());
    block.insert({nullptr, return_type, "result"});
    Status st = func->execute(fn_ctx, block, arg_nums, result_pos, num_rows);

    static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
    static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    if (!st.ok()) {
        return st;
    }

    const IColumn* res_col = block.get_by_position(result_pos).column.get();
    EXPECT_FALSE(res_col->is_nullable());
    const auto full_col = res_col->convert_to_full_column_if_const();
    const auto& int128_col = assert_cast<const ColumnInt128&>(*full_col);
    EXPECT_EQ(int128_col.size(), num_rows);
    out->assign(int128_col.get_data().begin(), int128_col.get_data().end());
    return Status::OK();
}

std::vector<__int128_t> eval_hash_128(const ColumnsWithTypeAndName& args, size_t num_rows) {
    std::vector<__int128_t> res;
    const Status st = run_hash_128(args, num_rows, &res);
    EXPECT_TRUE(st.ok()) << st.to_string();
    return res;
}

ColumnWithTypeAndName make_str_col(const std::vector<std::string>& vals,
                                   const std::string& name = "s") {
    auto col = ColumnString::create();
    for (const auto& v : vals) {
        col->insert_data(v.data(), v.size());
    }
    return {std::move(col), std::make_shared<DataTypeString>(), name};
}

ColumnWithTypeAndName make_nullable_str_col(const std::vector<std::optional<std::string>>& vals,
                                            const std::string& name = "ns") {
    auto nested = ColumnString::create();
    auto null_map = ColumnUInt8::create();
    for (const auto& v : vals) {
        if (v.has_value()) {
            nested->insert_data(v->data(), v->size());
            null_map->insert_value(0);
        } else {
            // Deliberately insert non-empty garbage under NULL to verify NULL rows ignore payload.
            const std::string garbage = "garbage_under_null";
            nested->insert_data(garbage.data(), garbage.size());
            null_map->insert_value(1);
        }
    }
    return {ColumnNullable::create(std::move(nested), std::move(null_map)),
            make_nullable(std::make_shared<DataTypeString>()), name};
}

template <PrimitiveType PType, typename DataTypeT, typename ValT>
ColumnWithTypeAndName make_vec_col(const std::vector<ValT>& vals, const DataTypePtr& dt,
                                   const std::string& name = "v") {
    auto col = ColumnVector<PType>::create();
    for (const auto& v : vals) {
        col->insert_value(v);
    }
    return {std::move(col), dt, name};
}

} // namespace

TEST(HashFunctionTest, hash_128_null_semantics_and_nullable_equivalence_test) {
    // Compare (NULL, 'x'), ('x', NULL), ('', 'x'), ('x', ''), (NULL, ''), ('', NULL), (NULL, NULL)
    auto c0 = make_nullable_str_col({std::nullopt, "x", "", "x", std::nullopt, "", std::nullopt},
                                    "c0");
    auto c1 = make_nullable_str_col({"x", std::nullopt, "x", "", "", std::nullopt, std::nullopt},
                                    "c1");
    auto hashes = eval_hash_128({c0, c1}, 7);
    ASSERT_EQ(hashes.size(), 7);
    for (size_t i = 0; i < hashes.size(); ++i) {
        for (size_t j = i + 1; j < hashes.size(); ++j) {
            EXPECT_NE(hashes[i], hashes[j]) << "Unexpected collision at rows " << i << " and " << j;
        }
    }

    // Single NULL vs (NULL, NULL) vs '' vs 0 vs false must all differ.
    auto single_null = eval_hash_128({make_nullable_str_col({std::nullopt})}, 1)[0];
    auto single_empty = eval_hash_128({make_str_col({""})}, 1)[0];
    auto single_zero = eval_hash_128(
            {make_vec_col<TYPE_INT, DataTypeInt32, Int32>({0}, std::make_shared<DataTypeInt32>())},
            1)[0];
    auto single_false = eval_hash_128({make_vec_col<TYPE_BOOLEAN, DataTypeBool, UInt8>(
                                              {0}, std::make_shared<DataTypeBool>())},
                                      1)[0];
    EXPECT_NE(single_null, hashes[6]); // (NULL) vs (NULL, NULL)
    EXPECT_NE(single_null, single_empty);
    EXPECT_NE(single_null, single_zero);
    EXPECT_NE(single_null, single_false);
    EXPECT_NE(single_empty, single_zero);

    // Nullable column without NULLs (and with mixed NULLs) must match Non-Nullable column bit-for-bit.
    auto non_null_int = make_vec_col<TYPE_INT, DataTypeInt32, Int32>(
            {1, -42, 100}, std::make_shared<DataTypeInt32>());
    auto non_null_str = make_str_col({"alpha", "beta", "gamma"});
    auto expected = eval_hash_128({non_null_int, non_null_str}, 3);

    auto nullable_no_null_str = make_nullable_str_col({"alpha", "beta", "gamma"});
    auto actual_no_nulls = eval_hash_128({non_null_int, nullable_no_null_str}, 3);
    EXPECT_EQ(expected, actual_no_nulls);

    auto nullable_with_null_str = make_nullable_str_col({"alpha", std::nullopt, "gamma"});
    auto actual_mixed = eval_hash_128({non_null_int, nullable_with_null_str}, 3);
    EXPECT_EQ(expected[0], actual_mixed[0]);
    EXPECT_NE(expected[1], actual_mixed[1]);
    EXPECT_EQ(expected[2], actual_mixed[2]);

    // TYPE_NULL / ColumnNothing (const and non-const) and only_null() ColumnNullable must match
    // the exact same hash as a row-level NULL at the same position.
    auto nothing_const = ColumnConst::create(
            ColumnNullable::create(ColumnNothing::create(1), ColumnUInt8::create(1, 1)), 3);
    ColumnWithTypeAndName type_null_const {
            std::move(nothing_const), make_nullable(std::make_shared<DataTypeNothing>()), "nc"};
    auto only_null_str = make_nullable_str_col({std::nullopt, std::nullopt, std::nullopt});
    auto typed_const_null = ColumnConst::create(
            ColumnNullable::create(ColumnInt32::create(1, 999), ColumnUInt8::create(1, 1)), 3);
    ColumnWithTypeAndName typed_const_null_arg {
            std::move(typed_const_null), make_nullable(std::make_shared<DataTypeInt32>()), "tcn"};

    auto h_type_null = eval_hash_128({non_null_int, type_null_const}, 3);
    auto h_only_null = eval_hash_128({non_null_int, only_null_str}, 3);
    auto h_typed_const_null = eval_hash_128({non_null_int, typed_const_null_arg}, 3);
    EXPECT_EQ(h_type_null, h_only_null);
    EXPECT_EQ(h_type_null, h_typed_const_null);
    EXPECT_EQ(h_type_null[1], actual_mixed[1]);
}

TEST(HashFunctionTest, hash_128_integer_and_decimal_width_equivalence_test) {
    // Signed integer widths represent the same mathematical value via int128 sign extension.
    auto h_i8 = eval_hash_128({make_vec_col<TYPE_TINYINT, DataTypeInt8, Int8>(
                                      {-5, 0, 127}, std::make_shared<DataTypeInt8>())},
                              3);
    auto h_i16 = eval_hash_128({make_vec_col<TYPE_SMALLINT, DataTypeInt16, Int16>(
                                       {-5, 0, 127}, std::make_shared<DataTypeInt16>())},
                               3);
    auto h_i32 = eval_hash_128({make_vec_col<TYPE_INT, DataTypeInt32, Int32>(
                                       {-5, 0, 127}, std::make_shared<DataTypeInt32>())},
                               3);
    auto h_i64 = eval_hash_128({make_vec_col<TYPE_BIGINT, DataTypeInt64, Int64>(
                                       {-5, 0, 127}, std::make_shared<DataTypeInt64>())},
                               3);
    auto h_i128 = eval_hash_128({make_vec_col<TYPE_LARGEINT, DataTypeInt128, Int128>(
                                        {-5, 0, 127}, std::make_shared<DataTypeInt128>())},
                                3);
    EXPECT_EQ(h_i8, h_i16);
    EXPECT_EQ(h_i16, h_i32);
    EXPECT_EQ(h_i32, h_i64);
    EXPECT_EQ(h_i64, h_i128);

    // Decimal32 / Decimal64 / Decimal128I / DecimalV2 sign-extend their unscaled integer to int128.
    auto col_d32 = ColumnDecimal32::create(0, 2);
    col_d32->insert_value(Decimal32(-12345));
    col_d32->insert_value(Decimal32(67890));
    auto col_d64 = ColumnDecimal64::create(0, 2);
    col_d64->insert_value(Decimal64(-12345));
    col_d64->insert_value(Decimal64(67890));
    auto col_d128 = ColumnDecimal128V3::create(0, 2);
    col_d128->insert_value(Decimal128V3(-12345));
    col_d128->insert_value(Decimal128V3(67890));
    auto col_dv2 = ColumnDecimal128V2::create(0, 9);
    col_dv2->insert_value(DecimalV2Value(-12345));
    col_dv2->insert_value(DecimalV2Value(67890));

    auto h_d32 = eval_hash_128(
            {{std::move(col_d32), std::make_shared<DataTypeDecimal32>(9, 2), "d"}}, 2);
    auto h_d64 = eval_hash_128(
            {{std::move(col_d64), std::make_shared<DataTypeDecimal64>(18, 2), "d"}}, 2);
    auto h_d128 = eval_hash_128(
            {{std::move(col_d128), std::make_shared<DataTypeDecimal128>(38, 2), "d"}}, 2);
    auto h_dv2 = eval_hash_128(
            {{std::move(col_dv2), std::make_shared<DataTypeDecimalV2>(27, 9), "d"}}, 2);
    EXPECT_EQ(h_d32, h_d64);
    EXPECT_EQ(h_d64, h_d128);
    EXPECT_EQ(h_d128, h_dv2);

    // Decimal256: distinct values (including high limbs) produce distinct hashes; const matches non-const.
    auto col_d256 = ColumnDecimal256::create(0, 4);
    wide::Int256 v0 = 0;
    v0.items[0] = 1;
    v0.items[3] = 0;
    wide::Int256 v1 = 0;
    v1.items[0] = 1;
    v1.items[3] = 1;
    col_d256->insert_value(Decimal256(v0));
    col_d256->insert_value(Decimal256(v1));
    auto h_d256 = eval_hash_128(
            {{col_d256->get_ptr(), std::make_shared<DataTypeDecimal256>(76, 4), "d256"}}, 2);
    EXPECT_NE(h_d256[0], h_d256[1]);

    auto single_d256 = ColumnDecimal256::create(0, 4);
    single_d256->insert_value(Decimal256(v1));
    auto const_d256 = ColumnConst::create(std::move(single_d256), 2);
    auto h_d256_const = eval_hash_128(
            {{std::move(const_d256), std::make_shared<DataTypeDecimal256>(76, 4), "cd256"}}, 2);
    EXPECT_EQ(h_d256_const[0], h_d256[1]);
    EXPECT_EQ(h_d256_const[1], h_d256[1]);
}

TEST(HashFunctionTest, hash_128_float_normalized_and_all_supported_types_test) {
    // FLOAT / DOUBLE / TIMEV2 normalize -0.0 -> +0.0 and NaNs -> canonical quiet NaN via
    // NormalizeFloat (matching Doris GROUP BY semantics).
    const float f_pos_zero = 0.0f;
    const float f_neg_zero = -0.0f;
    const float f_pos_nan = std::bit_cast<float>(uint32_t(0x7fc00000U));
    const float f_neg_nan = std::bit_cast<float>(uint32_t(0xffc00000U));
    const float f_sig_nan = std::bit_cast<float>(uint32_t(0x7fc00001U));
    auto h_f = eval_hash_128({make_vec_col<TYPE_FLOAT, DataTypeFloat32, Float32>(
                                     {f_pos_zero, f_neg_zero, f_pos_nan, f_neg_nan, f_sig_nan},
                                     std::make_shared<DataTypeFloat32>())},
                             5);
    EXPECT_EQ(h_f[0], h_f[1]);
    EXPECT_EQ(h_f[2], h_f[3]);
    EXPECT_EQ(h_f[2], h_f[4]);
    EXPECT_NE(h_f[0], h_f[2]);

    const double d_pos_zero = 0.0;
    const double d_neg_zero = -0.0;
    const double d_pos_nan = std::bit_cast<double>(uint64_t(0x7ff8000000000000ULL));
    const double d_neg_nan = std::bit_cast<double>(uint64_t(0xfff8000000000000ULL));
    const double d_payload_nan = std::bit_cast<double>(uint64_t(0x7ff8000000000001ULL));
    auto h_d = eval_hash_128({make_vec_col<TYPE_DOUBLE, DataTypeFloat64, Float64>(
                                     {d_pos_zero, d_neg_zero, d_pos_nan, d_neg_nan, d_payload_nan},
                                     std::make_shared<DataTypeFloat64>())},
                             5);
    EXPECT_EQ(h_d[0], h_d[1]);
    EXPECT_EQ(h_d[2], h_d[3]);
    EXPECT_EQ(h_d[2], h_d[4]);
    EXPECT_NE(h_d[0], h_d[2]);

    auto h_t = eval_hash_128({make_vec_col<TYPE_TIMEV2, DataTypeTimeV2, Float64>(
                                     {d_pos_zero, d_neg_zero}, std::make_shared<DataTypeTimeV2>())},
                             2);
    EXPECT_EQ(h_t[0], h_t[1]);
    EXPECT_NE(h_t[0], h_d[0]);

    // BOOLEAN normalizes any non-zero byte to 1.
    auto h_bool = eval_hash_128({make_vec_col<TYPE_BOOLEAN, DataTypeBool, UInt8>(
                                        {0, 1, 2}, std::make_shared<DataTypeBool>())},
                                3);
    EXPECT_NE(h_bool[0], h_bool[1]);
    EXPECT_EQ(h_bool[1], h_bool[2]);

    // DATEV2, DATETIMEV2, TIMESTAMPTZ, TIMESTAMP_NS, IPV4, IPV6, UUID
    DateV2Value<DateV2ValueType> dv2_a;
    dv2_a.unchecked_set_time(2026, 5, 28, 0, 0, 0);
    DateV2Value<DateV2ValueType> dv2_b;
    dv2_b.unchecked_set_time(2026, 5, 29, 0, 0, 0);
    auto h_dv2 =
            eval_hash_128({make_vec_col<TYPE_DATEV2, DataTypeDateV2, DateV2Value<DateV2ValueType>>(
                                  {dv2_a, dv2_b}, std::make_shared<DataTypeDateV2>())},
                          2);
    EXPECT_NE(h_dv2[0], h_dv2[1]);

    DateV2Value<DateTimeV2ValueType> dtv2_a;
    dtv2_a.unchecked_set_time(2026, 5, 28, 12, 30, 45, 123456);
    DateV2Value<DateTimeV2ValueType> dtv2_b;
    dtv2_b.unchecked_set_time(2026, 5, 28, 12, 30, 45, 123457);
    auto h_dtv2 = eval_hash_128(
            {make_vec_col<TYPE_DATETIMEV2, DataTypeDateTimeV2, DateV2Value<DateTimeV2ValueType>>(
                    {dtv2_a, dtv2_b}, std::make_shared<DataTypeDateTimeV2>(6))},
            2);
    EXPECT_NE(h_dtv2[0], h_dtv2[1]);

    TimestampTzValue tz_a(dtv2_a.to_date_int_val());
    TimestampTzValue tz_b(dtv2_b.to_date_int_val());
    auto h_tz =
            eval_hash_128({make_vec_col<TYPE_TIMESTAMPTZ, DataTypeTimeStampTz, TimestampTzValue>(
                                  {tz_a, tz_b}, std::make_shared<DataTypeTimeStampTz>(6))},
                          2);
    EXPECT_NE(h_tz[0], h_tz[1]);

    TimeStampNsValue ns_a(1000000001LL);
    TimeStampNsValue ns_b(-1000000001LL);
    auto h_ns =
            eval_hash_128({make_vec_col<TYPE_TIMESTAMP_NS, DataTypeTimeStampNs, TimeStampNsValue>(
                                  {ns_a, ns_b}, std::make_shared<DataTypeTimeStampNs>())},
                          2);
    EXPECT_NE(h_ns[0], h_ns[1]);

    auto h_ip4 =
            eval_hash_128({make_vec_col<TYPE_IPV4, DataTypeIPv4, IPv4>(
                                  {0x7f000001U, 0x0a000001U}, std::make_shared<DataTypeIPv4>())},
                          2);
    EXPECT_NE(h_ip4[0], h_ip4[1]);

    const IPv6 ip6_a = (static_cast<uint128_t>(0x20010db8ULL) << 96) | 1ULL;
    const IPv6 ip6_b = (static_cast<uint128_t>(0x20010db8ULL) << 96) | 2ULL;
    auto h_ip6 = eval_hash_128({make_vec_col<TYPE_IPV6, DataTypeIPv6, IPv6>(
                                       {ip6_a, ip6_b}, std::make_shared<DataTypeIPv6>())},
                               2);
    EXPECT_NE(h_ip6[0], h_ip6[1]);

    const UUIDValueType uuid_a = (static_cast<uint128_t>(0x123456789abcdef0ULL) << 64) | 0x1111ULL;
    const UUIDValueType uuid_b = (static_cast<uint128_t>(0x123456789abcdef0ULL) << 64) | 0x2222ULL;
    auto h_uuid = eval_hash_128({make_vec_col<TYPE_UUID, DataTypeUUID, UUIDValueType>(
                                        {uuid_a, uuid_b}, std::make_shared<DataTypeUUID>())},
                                2);
    EXPECT_NE(h_uuid[0], h_uuid[1]);

    // String boundary separation, ColumnString64, ColumnVarbinary, and ColumnConst string.
    auto h_bound = eval_hash_128(
            {make_str_col({"ab", "a", "", "a"}), make_str_col({"c", "bc", "a", ""})}, 4);
    EXPECT_NE(h_bound[0], h_bound[1]);
    EXPECT_NE(h_bound[2], h_bound[3]);

    auto col_str64 = ColumnString64::create();
    col_str64->insert_data("hello", 5);
    col_str64->insert_data("world", 5);
    auto h_str64 =
            eval_hash_128({{std::move(col_str64), std::make_shared<DataTypeString>(), "s64"}}, 2);
    auto h_str32 = eval_hash_128({make_str_col({"hello", "world"})}, 2);
    EXPECT_EQ(h_str64, h_str32);

    auto col_vb = ColumnVarbinary::create();
    col_vb->insert_data("hello", 5);
    col_vb->insert_data("world", 5);
    auto h_vb =
            eval_hash_128({{std::move(col_vb), std::make_shared<DataTypeVarbinary>(), "vb"}}, 2);
    EXPECT_EQ(h_vb, h_str32);

    auto const_str_data = ColumnString::create();
    const_str_data->insert_data("world", 5);
    auto const_str = ColumnConst::create(std::move(const_str_data), 2);
    auto h_const_str =
            eval_hash_128({make_str_col({"hello", "hello"}),
                           {std::move(const_str), std::make_shared<DataTypeString>(), "cs"}},
                          2);
    auto h_full_str =
            eval_hash_128({make_str_col({"hello", "hello"}), make_str_col({"world", "world"})}, 2);
    EXPECT_EQ(h_const_str, h_full_str);
}

TEST(HashFunctionTest, hash_128_wide_arity_over_64_and_edge_cases_test) {
    // 70 columns (spans 2 null-bitmap words: bits 0..63 and bits 64..69).
    constexpr size_t kArity = 70;
    constexpr size_t kRows = 5;
    ColumnsWithTypeAndName args;
    args.reserve(kArity);
    for (size_t c = 0; c < kArity; ++c) {
        auto nested = ColumnInt32::create();
        auto null_map = ColumnUInt8::create();
        for (size_t r = 0; r < kRows; ++r) {
            bool is_null = (r == 1 && c == 0) || (r == 2 && c == 63) || (r == 3 && c == 64) ||
                           (r == 4 && c == 69);
            nested->insert_value(static_cast<Int32>(c));
            null_map->insert_value(is_null ? 1 : 0);
        }
        args.push_back({ColumnNullable::create(std::move(nested), std::move(null_map)),
                        make_nullable(std::make_shared<DataTypeInt32>()), "c" + std::to_string(c)});
    }
    auto hashes = eval_hash_128(args, kRows);
    ASSERT_EQ(hashes.size(), kRows);
    for (size_t i = 0; i < kRows; ++i) {
        for (size_t j = i + 1; j < kRows; ++j) {
            EXPECT_NE(hashes[i], hashes[j]) << "Row " << i << " collided with row " << j;
        }
    }

    // High-arity mixed-null regression (256 columns spanning 4 null-bitmap words across 64 rows)
    // exercising tracked DorisVector scratch buffers for both states and null_words.
    constexpr size_t kHighArity = 256;
    constexpr size_t kHighRows = 64;
    ColumnsWithTypeAndName wide_args;
    wide_args.reserve(kHighArity);
    for (size_t c = 0; c < kHighArity; ++c) {
        auto nested = ColumnInt32::create();
        auto null_map = ColumnUInt8::create();
        nested->reserve(kHighRows);
        null_map->reserve(kHighRows);
        for (size_t r = 0; r < kHighRows; ++r) {
            nested->insert_value(static_cast<Int32>(c));
            null_map->insert_value(((r * 4 == c) || ((r + c) % 97 == 0)) ? 1 : 0);
        }
        wide_args.push_back({ColumnNullable::create(std::move(nested), std::move(null_map)),
                             make_nullable(std::make_shared<DataTypeInt32>()),
                             "w" + std::to_string(c)});
    }
    auto wide_hashes = eval_hash_128(wide_args, kHighRows);
    ASSERT_EQ(wide_hashes.size(), kHighRows);
    std::unordered_set<uint64_t> wide_low_set;
    for (const auto h : wide_hashes) {
        wide_low_set.insert(static_cast<uint64_t>(static_cast<unsigned __int128>(h)));
    }
    EXPECT_EQ(wide_low_set.size(), kHighRows);

    // Empty block (0 rows) returns empty non-null ColumnInt128.
    auto empty_res = eval_hash_128({make_str_col({})}, 0);
    EXPECT_TRUE(empty_res.empty());

    // Unsupported type (legacy DATE V1) returns Status::NotSupported.
    auto date_v1 = ColumnDate::create();
    date_v1->insert_default();
    std::vector<__int128_t> ignored;
    Status st = run_hash_128({{std::move(date_v1), std::make_shared<DataTypeDate>(), "d1"}}, 1,
                             &ignored);
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.is<ErrorCode::NOT_IMPLEMENTED_ERROR>() ||
                st.to_string().find("Unsupported type") != std::string::npos)
            << st.to_string();
}

TEST(HashFunctionTest, hash_128_golden_vectors_test) {
    // Golden vectors lock the persisted 128-bit binary format of hash_128.
    // Do NOT alter these expected values without introducing a new versioned function.
    auto to_str = [](__int128_t v) { return LargeIntValue::to_string(v); };

    auto h_int = eval_hash_128({make_vec_col<TYPE_INT, DataTypeInt32, Int32>(
                                       {42, -5}, std::make_shared<DataTypeInt32>())},
                               2);
    auto h_str = eval_hash_128({make_str_col({"", "hello"})}, 2);
    auto h_null = eval_hash_128({make_nullable_str_col({std::nullopt})}, 1);
    auto h_tuple = eval_hash_128(
            {make_vec_col<TYPE_INT, DataTypeInt32, Int32>({42}, std::make_shared<DataTypeInt32>()),
             make_str_col({"world"}), make_nullable_str_col({std::nullopt})},
            1);

    // Reference computation matching hash_128 v1 specification.
    auto rotl64 = [](uint64_t x, int r) { return (x << r) | (x >> (64 - r)); };
    auto fmix64 = [](uint64_t k) {
        k ^= k >> 33;
        k *= 0xff51afd7ed558ccdULL;
        k ^= k >> 33;
        k *= 0xc4ceb9fe1a85ec53ULL;
        k ^= k >> 33;
        return k;
    };
    auto absorb = [&](uint64_t& h1, uint64_t& h2, uint64_t k1, uint64_t k2) {
        constexpr uint64_t C1 = 0x87c37b91114253d5ULL;
        constexpr uint64_t C2 = 0x4cf5ad432745937fULL;
        k1 *= C1;
        k1 = rotl64(k1, 31);
        k1 *= C2;
        h1 ^= k1;
        h1 = rotl64(h1, 27);
        h1 += h2;
        h1 = h1 * 5 + 0x52dce729ULL;
        k2 *= C2;
        k2 = rotl64(k2, 33);
        k2 *= C1;
        h2 ^= k2;
        h2 = rotl64(h2, 31);
        h2 += h1;
        h2 = h2 * 5 + 0x38495ab5ULL;
    };
    auto finish = [&](uint64_t h1, uint64_t h2, uint64_t null_mask, uint64_t arity) {
        absorb(h1, h2, null_mask, 0);
        absorb(h1, h2, arity, 0x6a09e667f3bcc908ULL);
        h1 += h2;
        h2 += h1;
        h1 = fmix64(h1);
        h2 = fmix64(h2);
        h1 += h2;
        h2 += h1;
        return pack_murmur_hash3_128_for_test(h1, h2);
    };

    {
        uint64_t h1 = 0x9e3779b97f4a7c15ULL;
        uint64_t h2 = 0xbf58476d1ce4e5b9ULL;
        absorb(h1, h2, 0x13198a2e03707344ULL, 0ULL);
        absorb(h1, h2, 42ULL, 0ULL);
        EXPECT_EQ(h_int[0], finish(h1, h2, 0ULL, 1ULL));
        EXPECT_EQ(to_str(h_int[0]), "3362878347734217178766369220194571075");
    }
    {
        uint64_t h1 = 0x9e3779b97f4a7c15ULL;
        uint64_t h2 = 0xbf58476d1ce4e5b9ULL;
        const auto u = static_cast<unsigned __int128>(static_cast<__int128_t>(-5));
        absorb(h1, h2, 0x13198a2e03707344ULL, 0ULL);
        absorb(h1, h2, static_cast<uint64_t>(u), static_cast<uint64_t>(u >> 64));
        EXPECT_EQ(h_int[1], finish(h1, h2, 0ULL, 1ULL));
        EXPECT_EQ(to_str(h_int[1]), "30828891634828829763345576843826351634");
    }
    {
        uint64_t h1 = 0x9e3779b97f4a7c15ULL;
        uint64_t h2 = 0xbf58476d1ce4e5b9ULL;
        const XXH128_hash_t c = XXH3_128bits("hello", 5);
        absorb(h1, h2, 0x0801f2e2858efc16ULL, 0ULL);
        absorb(h1, h2, c.low64, c.high64);
        EXPECT_EQ(h_str[1], finish(h1, h2, 0ULL, 1ULL));
        EXPECT_EQ(to_str(h_str[1]), "-135964796072678240030157463854493890983");
    }
    {
        uint64_t h1 = 0x9e3779b97f4a7c15ULL;
        uint64_t h2 = 0xbf58476d1ce4e5b9ULL;
        EXPECT_EQ(h_null[0], finish(h1, h2, 1ULL, 1ULL));
        EXPECT_EQ(to_str(h_null[0]), "160330314191670880707556042905930266646");
    }
    {
        uint64_t h1 = 0x9e3779b97f4a7c15ULL;
        uint64_t h2 = 0xbf58476d1ce4e5b9ULL;
        absorb(h1, h2, 0x13198a2e03707344ULL, 0ULL);
        absorb(h1, h2, 42ULL, 0ULL);
        const XXH128_hash_t c = XXH3_128bits("world", 5);
        absorb(h1, h2, 0x0801f2e2858efc16ULL, 1ULL);
        absorb(h1, h2, c.low64, c.high64);
        EXPECT_EQ(h_tuple[0], finish(h1, h2, 4ULL, 3ULL));
        EXPECT_EQ(to_str(h_tuple[0]), "113083016958665691247550626265286214403");
    }
    EXPECT_NE(h_str[0], h_null[0]);
}

TEST(HashFunctionTest, hash_128_domain_tag_non_cancellation_test) {
    // Regression: domain tags are absorbed as a dedicated block, not XORed into payload words,
    // so crafted high-word payloads matching (TAG_A ^ TAG_B) cannot cancel domain separation.
    constexpr uint64_t kTagBool = 0x243f6a8885a308d3ULL;
    constexpr uint64_t kTagSignedInt = 0x13198a2e03707344ULL;
    constexpr uint64_t kTagDecimal256 = 0x2ffd72dbd01adfb7ULL;
    const auto crafted_int128 =
            static_cast<Int128>(static_cast<unsigned __int128>(kTagBool ^ kTagSignedInt) << 64);

    auto col_v = make_vec_col<TYPE_LARGEINT, DataTypeInt128, Int128>(
            {crafted_int128}, std::make_shared<DataTypeInt128>());
    auto col_false =
            make_vec_col<TYPE_BOOLEAN, DataTypeBool, UInt8>({0}, std::make_shared<DataTypeBool>());
    EXPECT_NE(eval_hash_128({col_v}, 1)[0], eval_hash_128({col_false}, 1)[0]);
    EXPECT_NE(eval_hash_128({col_v, col_false}, 1)[0], eval_hash_128({col_false, col_v}, 1)[0]);

    // Same regression on Decimal256's highest 64-bit limb.
    auto col_d256_crafted = ColumnDecimal256::create(0, 4);
    wide::Int256 crafted_d256 = 0;
    crafted_d256.items[3] = kTagDecimal256 ^ kTagBool;
    col_d256_crafted->insert_value(Decimal256(crafted_d256));
    auto col_d256_zero = ColumnDecimal256::create(0, 4);
    col_d256_zero->insert_value(Decimal256(wide::Int256(0)));
    ColumnWithTypeAndName arg_d256_crafted {std::move(col_d256_crafted),
                                            std::make_shared<DataTypeDecimal256>(76, 4), "d256_c"};
    ColumnWithTypeAndName arg_d256_zero {std::move(col_d256_zero),
                                         std::make_shared<DataTypeDecimal256>(76, 4), "d256_0"};
    EXPECT_NE(eval_hash_128({arg_d256_crafted}, 1)[0], eval_hash_128({col_false}, 1)[0]);
    EXPECT_NE(eval_hash_128({arg_d256_crafted, arg_d256_zero}, 1)[0],
              eval_hash_128({arg_d256_zero, arg_d256_crafted}, 1)[0]);
}

TEST(HashFunctionTest, hash_128_domain_separation_dispersion_and_avalanche_test) {
    // 1. Cross-type zero / default / empty / NULL values must all produce distinct hashes.
    auto col_d32_zero = ColumnDecimal32::create(0, 2);
    col_d32_zero->insert_value(Decimal32(0));
    auto col_d256_zero = ColumnDecimal256::create(0, 4);
    col_d256_zero->insert_value(Decimal256(wide::Int256(0)));

    const std::vector<__int128_t> zero_hashes = {
            eval_hash_128({make_nullable_str_col({std::nullopt})}, 1)[0],
            eval_hash_128({make_str_col({""})}, 1)[0],
            eval_hash_128({make_vec_col<TYPE_BOOLEAN, DataTypeBool, UInt8>(
                                  {0}, std::make_shared<DataTypeBool>())},
                          1)[0],
            eval_hash_128({make_vec_col<TYPE_INT, DataTypeInt32, Int32>(
                                  {0}, std::make_shared<DataTypeInt32>())},
                          1)[0],
            eval_hash_128({make_vec_col<TYPE_FLOAT, DataTypeFloat32, Float32>(
                                  {0.0f}, std::make_shared<DataTypeFloat32>())},
                          1)[0],
            eval_hash_128({make_vec_col<TYPE_DOUBLE, DataTypeFloat64, Float64>(
                                  {0.0}, std::make_shared<DataTypeFloat64>())},
                          1)[0],
            eval_hash_128({make_vec_col<TYPE_TIMEV2, DataTypeTimeV2, Float64>(
                                  {0.0}, std::make_shared<DataTypeTimeV2>())},
                          1)[0],
            eval_hash_128(
                    {make_vec_col<TYPE_DATEV2, DataTypeDateV2, DateV2Value<DateV2ValueType>>(
                            {DateV2Value<DateV2ValueType>()}, std::make_shared<DataTypeDateV2>())},
                    1)[0],
            eval_hash_128({make_vec_col<TYPE_DATETIMEV2, DataTypeDateTimeV2,
                                        DateV2Value<DateTimeV2ValueType>>(
                                  {DateV2Value<DateTimeV2ValueType>()},
                                  std::make_shared<DataTypeDateTimeV2>(0))},
                          1)[0],
            eval_hash_128({make_vec_col<TYPE_TIMESTAMPTZ, DataTypeTimeStampTz, TimestampTzValue>(
                                  {TimestampTzValue(0)}, std::make_shared<DataTypeTimeStampTz>(0))},
                          1)[0],
            eval_hash_128({make_vec_col<TYPE_TIMESTAMP_NS, DataTypeTimeStampNs, TimeStampNsValue>(
                                  {TimeStampNsValue(0)}, std::make_shared<DataTypeTimeStampNs>())},
                          1)[0],
            eval_hash_128(
                    {{std::move(col_d32_zero), std::make_shared<DataTypeDecimal32>(9, 2), "d"}},
                    1)[0],
            eval_hash_128(
                    {{std::move(col_d256_zero), std::make_shared<DataTypeDecimal256>(76, 4), "d2"}},
                    1)[0],
            eval_hash_128({make_vec_col<TYPE_IPV4, DataTypeIPv4, IPv4>(
                                  {0U}, std::make_shared<DataTypeIPv4>())},
                          1)[0],
            eval_hash_128({make_vec_col<TYPE_IPV6, DataTypeIPv6, IPv6>(
                                  {static_cast<uint128_t>(0)}, std::make_shared<DataTypeIPv6>())},
                          1)[0],
            eval_hash_128({make_vec_col<TYPE_UUID, DataTypeUUID, UUIDValueType>(
                                  {static_cast<uint128_t>(0)}, std::make_shared<DataTypeUUID>())},
                          1)[0],
    };
    for (size_t i = 0; i < zero_hashes.size(); ++i) {
        for (size_t j = i + 1; j < zero_hashes.size(); ++j) {
            EXPECT_NE(zero_hashes[i], zero_hashes[j])
                    << "Cross-type zero collision at indices " << i << " and " << j;
        }
    }

    // 2. Avalanche dispersion: flipping any single input bit flips ~64 of 128 output bits.
    constexpr uint64_t kBaseVal = 0x0123456789abcdefULL;
    auto base_col = ColumnInt64::create();
    base_col->insert_value(static_cast<Int64>(kBaseVal));
    for (int b = 0; b < 64; ++b) {
        base_col->insert_value(static_cast<Int64>(kBaseVal ^ (uint64_t(1) << b)));
    }
    auto av_hashes =
            eval_hash_128({{std::move(base_col), std::make_shared<DataTypeInt64>(), "x"}}, 65);
    const auto base_u = static_cast<unsigned __int128>(av_hashes[0]);
    size_t total_flipped = 0;
    for (int b = 0; b < 64; ++b) {
        const auto diff = base_u ^ static_cast<unsigned __int128>(av_hashes[b + 1]);
        const int flipped = std::popcount(static_cast<uint64_t>(diff)) +
                            std::popcount(static_cast<uint64_t>(diff >> 64));
        EXPECT_GE(flipped, 40) << "Weak avalanche for bit " << b << ": only " << flipped << " bits";
        total_flipped += static_cast<size_t>(flipped);
    }
    const double avg_flipped = static_cast<double>(total_flipped) / 64.0;
    EXPECT_GE(avg_flipped, 56.0);
    EXPECT_LE(avg_flipped, 72.0);

    // 3. Collision freedom on 50,000 structured multi-column tuples (both low64 and high64 distinct).
    constexpr size_t kNumTuples = 50000;
    auto k0 = ColumnInt64::create();
    auto k1 = ColumnInt32::create();
    auto k2 = ColumnString::create();
    k0->reserve(kNumTuples);
    k1->reserve(kNumTuples);
    for (size_t i = 0; i < kNumTuples; ++i) {
        k0->insert_value(static_cast<Int64>(i));
        k1->insert_value(static_cast<Int32>(i % 100));
        const std::string s = "row_" + std::to_string(i);
        k2->insert_data(s.data(), s.size());
    }
    auto bulk = eval_hash_128({{std::move(k0), std::make_shared<DataTypeInt64>(), "k0"},
                               {std::move(k1), std::make_shared<DataTypeInt32>(), "k1"},
                               {std::move(k2), std::make_shared<DataTypeString>(), "k2"}},
                              kNumTuples);
    std::unordered_set<uint64_t> low_set;
    std::unordered_set<uint64_t> high_set;
    low_set.reserve(kNumTuples);
    high_set.reserve(kNumTuples);
    for (const auto h : bulk) {
        const auto u = static_cast<unsigned __int128>(h);
        low_set.insert(static_cast<uint64_t>(u));
        high_set.insert(static_cast<uint64_t>(u >> 64));
    }
    EXPECT_EQ(low_set.size(), kNumTuples);
    EXPECT_EQ(high_set.size(), kNumTuples);
}

} // namespace doris
