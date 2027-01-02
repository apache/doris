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

#include <gtest/gtest.h>

#include <array>
#include <cmath>
#include <memory>
#include <new>
#include <set>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "common/config.h"
#include "core/assert_cast.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "exec/common/agg_utils.h"
#include "exec/common/columns_hashing.h"
#include "exec/common/hash_table/hash.h"
#include "exec/common/hash_table/hash_map_context.h"
#include "exec/common/hash_table/hash_map_util.h"
#include "exec/common/hash_table/ph_hash_map.h"
#include "exec/common/hash_table/ph_hash_set.h"
#include "exec/common/join_utils.h"
#include "exec/common/key_input.h"
#include "testutil/column_helper.h"
#include "testutil/test_config.h"
#include "util/unaligned.h"

namespace doris {

namespace hash_table_context_test {

template <typename Table>
concept CanFind = requires(const PreparedKeys<Table>& keys, Table& table) { keys.find(table, 0); };

template <typename Table>
concept CanFindBatch = requires(const PreparedKeys<Table>& keys, Table& table) {
    keys.find_batch(table, [](uint32_t, auto*) {});
};

using Map = PHHashMap<UInt32, IColumn::ColumnIndex>;
using Set = PHHashSet<UInt32>;
using MapContext = SingleFixedKeyContext<Map>;
template <typename Context, typename Columns = const KeyInput&>
concept CanPrepareBatch = requires(Context&& ctx, Columns&& columns) {
    std::forward<Context>(ctx).prepare_keys(std::forward<Columns>(columns));
};

template <typename Context, typename Columns = const KeyInput&>
concept CanPrepareJoin = requires(Context&& ctx, Columns&& columns) {
    std::forward<Context>(ctx).begin_probe(std::forward<Columns>(columns));
};

static_assert(CanPrepareBatch<MapContext&> && !CanPrepareJoin<MapContext&>);
static_assert(CanPrepareJoin<StringJoinContext&> && !CanPrepareBatch<StringJoinContext&>);
static_assert(!CanPrepareBatch<MapContext&, const ColumnRawPtrs&>);
static_assert(!CanPrepareJoin<StringJoinContext&, const ColumnRawPtrs&>);
static_assert(!CanPrepareBatch<MapContext&, KeyInput>);
static_assert(!CanPrepareJoin<StringJoinContext&, KeyInput>);
static_assert(!CanPrepareBatch<MapContext>);
static_assert(!CanPrepareJoin<StringJoinContext>);
static_assert(CanFind<Map> && CanFindBatch<Map>);
static_assert(!CanFind<Set> && !CanFindBatch<Set>);
static_assert(!std::is_aggregate_v<PreparedKeys<Map>>);

} // namespace hash_table_context_test

template <typename Context>
void test_insert(Context& context, Columns column) {
    ColumnRawPtrs key_raw_columns;
    for (auto column : column) {
        key_raw_columns.push_back(column.get());
    }
    const KeyInput key_columns(key_raw_columns);
    const size_t rows = key_columns.front()->size();
    const auto batch = context.prepare_keys(key_columns);

    for (int i = 0; i < rows; i++) {
        auto creator = [&](const auto& ctor, auto& key, auto& origin) { ctor(key, i); };

        auto creator_for_null_key = [&](auto& mapped) {
            throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                                   "no null key"); // NOLINT
        };
        batch.lazy_emplace(context.table(), i, creator, creator_for_null_key);
    }
}

template <typename Context>
void test_find(Context& context, Columns column, const std::vector<int64_t>& except_result) {
    ColumnRawPtrs key_raw_columns;
    for (auto column : column) {
        key_raw_columns.push_back(column.get());
    }
    const KeyInput key_columns(key_raw_columns);
    const size_t rows = key_columns.front()->size();
    const auto batch = context.prepare_keys(key_columns);
    for (size_t i = 0; i < rows; ++i) {
        auto find_result = batch.find(context.table(), i);
        if (find_result != nullptr) {
            EXPECT_EQ(except_result[i], *find_result);
        } else {
            EXPECT_EQ(except_result[i], -1); // not found
        }
    }
}

TEST(HashTableContextTest, OutputIteratorBelongsToCurrentTable) {
    using hash_table_context_test::MapContext;
    MapContext ctx;
    test_insert(ctx, {ColumnHelper::create_column<DataTypeInt32>({11, 12})});
    auto& it = ctx.output_iterator();
    ASSERT_NE(it, ctx.table().end());
    ++it;
    ASSERT_NE(it, ctx.table().end());
    const auto remaining = it.get_first();
    EXPECT_EQ(ctx.output_iterator().get_first(), remaining);

    auto fresh = std::make_shared<MapContext::TableType>();
    fresh->insert(7, 42);
    ctx.replace_table(std::move(fresh));
    ASSERT_FALSE(ctx.output_started());
    ASSERT_NE(ctx.output_iterator(), ctx.table().end());
    EXPECT_EQ(ctx.output_iterator().get_first(), 7);
    EXPECT_EQ(ctx.output_iterator().get_second(), 42);
    ++ctx.output_iterator();
    EXPECT_EQ(ctx.output_iterator(), ctx.table().end());

    MapContext reader;
    auto& old = reader.output_iterator();
    ASSERT_EQ(old, reader.table().end());
    reader.share_table_from(ctx);
    ASSERT_FALSE(reader.output_started());
    EXPECT_EQ(&reader.table(), &ctx.table());
    ASSERT_NE(reader.output_iterator(), reader.table().end());
    EXPECT_EQ(reader.output_iterator().get_first(), 7);
    EXPECT_EQ(ctx.output_iterator(), ctx.table().end());
}

TEST(HashTableContextTest, PackedKeysClearNullBitsAcrossBatches) {
    // Two INTs plus one NULL bitmap byte. Both fields are unaligned.
    PackedKeyContext<AggData<UInt72>> ctx(
            PackedFields {{.width = sizeof(Int32), .type = TYPE_INT},
                          {.width = sizeof(Int32), .type = TYPE_INT}});
    auto first = ColumnHelper::create_nullable_column<DataTypeInt32>({90, 2, 91}, {1, 0, 1});
    auto second = ColumnHelper::create_nullable_column<DataTypeInt32>({3, 92, 93}, {0, 1, 1});
    {
        const KeyInput columns({first.get(), second.get()});
        const auto batch = ctx.prepare_keys(columns);
        ASSERT_EQ(batch.size(), 3);
        for (size_t i = 0; i < batch.size(); ++i) {
            const auto* key = reinterpret_cast<const char*>(&batch.key_at(i));
            EXPECT_EQ(static_cast<size_t>(key[0]), i + 1);
            EXPECT_EQ(unaligned_load<Int32>(key + 1), i == 1 ? 2 : 0);
            EXPECT_EQ(unaligned_load<Int32>(key + 5), i == 0 ? 3 : 0);
        }
    }

    auto left = ColumnHelper::create_nullable_column<DataTypeInt32>({7, 8, 7}, {0, 0, 0});
    auto right = ColumnHelper::create_nullable_column<DataTypeInt32>({12, 12, 12}, {0, 0, 0});
    const KeyInput columns({left.get(), right.get()});
    const auto batch = ctx.prepare_keys(columns);
    std::vector<UInt72> keys;
    for (size_t row = 0; row < batch.size(); ++row) {
        keys.push_back(batch.key_at(row));
    }
    MutableColumns output;
    output.emplace_back(left->clone_empty());
    output.emplace_back(right->clone_empty());
    ctx.insert_keys_into_columns(keys, output, batch.size());
    EXPECT_TRUE(ColumnHelper::column_equal(std::move(output[0]), left));
    EXPECT_TRUE(ColumnHelper::column_equal(std::move(output[1]), right));
}

TEST(HashTableContextTest, DirectJoinUsesOnlySingleFixedKeys) {
    using Packed = PackedJoinContext<UInt64>;
    JoinDataVariants state;
    const DataTypes types {std::make_shared<DataTypeInt64>()};
    // The sentinel and the hidden NULL payload must not widen the range [7, 9].
    const auto column = ColumnHelper::create_column<DataTypeInt64>({0, 7, 1000, 9});
    const uint8_t build_nulls[] {0, 0, 1, 0};
    const KeyInput build_keys({column.get()}, build_nulls);
    state.build(KeyLayoutSpec(types), build_keys,
                {.op = TJoinOp::INNER_JOIN, .batch_size = 8, .has_null = true, .keep_null = true});
    ASSERT_TRUE(std::holds_alternative<DirectJoinContext<UInt64>>(state.context));
    auto& direct = std::get<DirectJoinContext<UInt64>>(state.context);
    EXPECT_EQ(direct.direct_mapping_range(), 4);
    auto probe = ColumnHelper::create_column<DataTypeInt64>({6, 7, 9, 10, 8});
    const uint8_t nulls[] {0, 0, 0, 0, 1};
    const KeyInput probe_keys({probe.get()}, nulls);
    direct.begin_probe(probe_keys);
    // Out-of-range and absent keys hit row zero. NULL matches build row two.
    EXPECT_TRUE(std::ranges::equal(direct.candidates(), std::array {0U, 1U, 3U, 0U, 2U}));

    const uint8_t all_null[] {0, 1, 1, 1};
    state.build(KeyLayoutSpec(types), KeyInput({column.get()}, all_null),
                {.op = TJoinOp::INNER_JOIN, .batch_size = 8, .has_null = true, .keep_null = true});
    ASSERT_TRUE(std::holds_alternative<DirectJoinContext<UInt64>>(state.context));
    auto& compact = std::get<DirectJoinContext<UInt64>>(state.context);
    EXPECT_EQ(compact.direct_mapping_range(), 2U);
    compact.begin_probe(probe_keys);
    EXPECT_TRUE(std::ranges::equal(compact.candidates(), std::array {0U, 0U, 0U, 0U, 3U}));

    auto left = ColumnHelper::create_column<DataTypeInt32>({0, 7, 8});
    auto right = ColumnHelper::create_column<DataTypeInt32>({0, 12, 12});
    const auto integer = std::make_shared<DataTypeInt32>();
    const KeyInput packed_keys({left.get(), right.get()});
    state.build(
            KeyLayoutSpec({integer, integer}), packed_keys,
            {.op = TJoinOp::INNER_JOIN, .batch_size = 8, .has_null = false, .keep_null = false});
    EXPECT_TRUE(std::holds_alternative<Packed>(state.context));
}

TEST(HashTableContextTest, DirectJoinKeepsNormalizedCopiesAcrossProbeBatches) {
    JoinDataVariants probe_state;
    {
        JoinDataVariants state;
        // Both signs of zero must participate in range selection as one key.
        const auto input = ColumnHelper::create_column<DataTypeFloat64>({0.0, -0.0, 0.0});
        const KeyInput columns({input.get()});
        const KeyLayoutSpec spec({std::make_shared<DataTypeFloat64>()});
        const auto result = state.build(spec, columns,
                                        {.op = TJoinOp::INNER_JOIN,
                                         .batch_size = 8,
                                         .has_null = false,
                                         .keep_null = false});
        ASSERT_TRUE(std::holds_alternative<DirectJoinContext<UInt64>>(state.context));
        auto& builder = std::get<DirectJoinContext<UInt64>>(state.context);
        ASSERT_EQ(builder.direct_mapping_range(), 2);
        EXPECT_EQ(result.key_bytes, spec.fixed_copy_bytes(3, false));
        EXPECT_GE(result.key_bytes, 3 * sizeof(double));
        EXPECT_TRUE(result.asof_buckets.empty());
        EXPECT_EQ(builder.table().get_first()[1], 2);
        EXPECT_EQ(builder.table().get_next()[2], 1);
        EXPECT_TRUE(std::signbit(assert_cast<const ColumnFloat64&>(*input).get_data()[1]));
        ASSERT_TRUE(probe_state.init_probe(state));
    }
    // Both the key range and normalized data must outlive the builder.
    auto& reader = std::get<DirectJoinContext<UInt64>>(probe_state.context);
    ASSERT_EQ(reader.direct_mapping_range(), 2);
    {
        const auto probe = ColumnHelper::create_column<DataTypeFloat64>({-0.0, 1.0});
        const KeyInput columns({probe.get()});
        reader.begin_probe(columns);
    }
    EXPECT_TRUE(std::ranges::equal(reader.candidates(), std::array {2U, 0U}));
    EXPECT_EQ(reader.probe_keys()[0], 0);
    EXPECT_EQ(reader.table().build_keys[1], 0);
    const auto another = ColumnHelper::create_column<DataTypeFloat64>({3.0, 0.0});
    {
        const KeyInput next({another.get()});
        EXPECT_EQ(reader.begin_probe(next), 0);
    }
    // An unchanged probe column must remain available for zero-copy output.
    EXPECT_TRUE(another->is_exclusive());
    EXPECT_TRUE(std::ranges::equal(reader.candidates(), std::array {0U, 2U}));
    EXPECT_EQ(reader.probe_keys()[1], reader.table().build_keys[1]);
}

TEST(HashTableContextTest, NullSafeJoinReplacesOnlyHiddenPayloadsOnPrivateKeys) {
    const auto input = ColumnHelper::create_column<DataTypeInt64>({42, 12, -7});
    const uint8_t nulls[] {1, 0, 0};
    FixedKeyBuffer buffer;
    const auto* keys = buffer.prepare(*input, nulls);
    EXPECT_NE(keys, input.get());
    EXPECT_EQ(buffer.owner.get(), keys);
    EXPECT_EQ(input->get_int(0), 42);
    EXPECT_EQ(keys->get_int(0), 0);
    EXPECT_EQ(keys->get_int(1), 12);
    EXPECT_EQ(keys->get_int(2), -7);
    const KeyLayoutSpec spec({std::make_shared<DataTypeInt64>()});
    EXPECT_EQ(buffer.bytes(), spec.fixed_copy_bytes(3, true));
    EXPECT_GE(buffer.bytes(), input->byte_size());
    const uint8_t valid[] {0, 0, 0};
    EXPECT_EQ(buffer.prepare(*input, valid), input.get());
    EXPECT_EQ(buffer.owner.get(), nullptr);
    EXPECT_EQ(buffer.bytes(), 0);
    EXPECT_EQ(spec.fixed_copy_bytes(3, false), 0);
}

TEST(HashTableContextTest, LayoutBudgetDistinguishesEqualWidths) {
    const auto fp = std::make_shared<DataTypeFloat64>();
    const auto id = std::make_shared<DataTypeInt64>();
    constexpr size_t rows = 1 << 20;
    EXPECT_EQ(KeyLayoutSpec({fp}).fixed_copy_bytes(rows, false), 16U << 20);
    EXPECT_EQ(KeyLayoutSpec({id}).fixed_copy_bytes(rows, false), 0);
    EXPECT_EQ(KeyLayoutSpec({id}).fixed_copy_bytes(rows, true), 16U << 20);
    EXPECT_EQ(KeyLayoutSpec({fp, id}).key_bytes(rows, 0, false), rows * sizeof(UInt128));
}

TEST(HashTableContextTest, AppendSelectedKeepsExternalNullPosition) {
    SingleFixedKeyContext<DataWithNullKey<AggData<UInt64>>> ctx;
    auto col = ColumnHelper::create_nullable_column<DataTypeFloat64>({-0.0, 44.0, 2.0}, {0, 1, 0});
    const KeyInput input({col.get()});
    const auto batch = ctx.prepare_keys(input);
    MutableColumns out;
    out.push_back(col->clone_empty());
    const std::array<uint32_t, 3> rows {2, 1, 0};
    ctx.append_selected(batch, std::span(rows).first(1), out);
    ctx.append_selected(batch, std::span(rows).subspan(1), out);
    ASSERT_EQ(out[0]->size(), 3);
    EXPECT_TRUE(out[0]->is_null_at(1));
    EXPECT_FALSE(out[0]->is_null_at(2));
    const auto& values = assert_cast<const ColumnNullable&>(*out[0]).get_nested_column();
    EXPECT_EQ(assert_cast<const ColumnFloat64&>(values).get_element(0), 2.0);
    EXPECT_FALSE(std::signbit(assert_cast<const ColumnFloat64&>(values).get_element(2)));
}

TEST(HashTableContextTest, PackedFloatFieldsAppendWithoutChangingInput) {
    auto id = ColumnHelper::create_column<DataTypeInt32>({7, 7});
    auto value = ColumnHelper::create_column<DataTypeFloat64>({-0.0, 0.0});
    KeyLayoutSpec spec({std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeFloat64>()});
    ASSERT_EQ(spec.kind(), HashKeyType::fixed96);
    PackedKeyContext<AggData<UInt96>> ctx(spec.packed_fields());
    const KeyInput input({id.get(), value.get()});
    const auto batch = ctx.prepare_keys(input);
    EXPECT_EQ(batch.key_at(0), batch.key_at(1));
    EXPECT_TRUE(std::signbit(assert_cast<const ColumnFloat64&>(*value).get_element(0)));
    MutableColumns out;
    out.push_back(id->clone_empty());
    out.push_back(value->clone_empty());
    const std::array<uint32_t, 1> first {0};
    ctx.append_selected(batch, first, out);
    ctx.append_selected(batch, first, out);
    ASSERT_EQ(out[1]->size(), 2);
    EXPECT_FALSE(std::signbit(assert_cast<const ColumnFloat64&>(*out[1]).get_element(1)));
}

TEST(HashTableContextTest, NullSafeSerializedJoinIgnoresHiddenFields) {
    // A single nullable STRUCT has an external NULL map. Build row zero is the sentinel.
    const auto build_values = ColumnHelper::create_column<DataTypeInt32>({0, 42, 7});
    const auto probe_values = ColumnHelper::create_column<DataTypeInt32>({99, 7, 42});
    const auto build = ColumnStruct::create(Columns {build_values});
    const auto probe = ColumnStruct::create(Columns {probe_values});
    const uint8_t build_nulls[] {0, 1, 0};
    const uint8_t probe_nulls[] {1, 0, 0};
    const auto build_keys = KeyInput({build.get()}, build_nulls);
    const auto probe_keys = KeyInput({probe.get()}, probe_nulls);

    SerializedJoinContext context;
    auto& table = context.table();
    // Use different serialization paths on the two sides.
    test::set_config(config::pre_serialize_keys_limit_bytes, int64_t {4096});
    context.build(
            build_keys,
            {.op = TJoinOp::INNER_JOIN, .batch_size = 8, .has_null = true, .keep_null = true});
    test::set_config(config::pre_serialize_keys_limit_bytes, int64_t {1});
    context.begin_probe(probe_keys);

    uint32_t probe_rows[8] {};
    uint32_t build_rows[8] {};
    bool visited = false;
    const auto matches = table.find_batch<TJoinOp::INNER_JOIN>(
            context.probe_keys().data(), context.candidates().data(), 0, 0, 3, probe_rows, visited,
            build_rows, probe_nulls, false, false, false);
    ASSERT_EQ(std::get<2>(matches), 2);
    EXPECT_EQ(probe_rows[0], 0);
    EXPECT_EQ(build_rows[0], 1);
    EXPECT_EQ(probe_rows[1], 1);
    EXPECT_EQ(build_rows[1], 2);
}

TEST(HashTableContextTest, SerializedJoinRetainsBuildKeysAcrossProbes) {
    SerializedJoinContext builder;
    auto& table = builder.table();
    {
        const auto ids = ColumnHelper::create_column<DataTypeInt32>({0, 7, 8});
        const auto names = ColumnHelper::create_column<DataTypeString>({"", "red", "blue"});
        const KeyInput build_keys({ids.get(), names.get()});
        builder.build(build_keys, {.op = TJoinOp::INNER_JOIN,
                                   .batch_size = 8,
                                   .has_null = false,
                                   .keep_null = false});
    }
    const auto expected = table.build_keys[1].to_string();
    SerializedJoinContext reader(SerializedJoinContext::ProbeFrom {builder});
    const auto probe = ColumnHelper::create_column<DataTypeInt32>({8, 7});
    const auto names = ColumnHelper::create_column<DataTypeString>({"blue", "red"});
    const KeyInput reader_keys({probe.get(), names.get()});
    reader.begin_probe(reader_keys);
    const auto other = ColumnHelper::create_column<DataTypeString>({"cyan", "green"});
    const KeyInput builder_keys({probe.get(), other.get()});
    builder.begin_probe(builder_keys);
    EXPECT_NE(builder.probe_keys()[1].to_string(), expected);
    EXPECT_EQ(reader.probe_keys()[1].to_string(), expected);
    EXPECT_EQ(reader.table().build_keys[1].to_string(), expected);
    EXPECT_EQ(reader.probe_keys()[0], table.build_keys[2]);
}

TEST(HashTableContextTest, testSingleFixedKeyContext) {
    SingleFixedKeyContext<PHHashMap<UInt32, IColumn::ColumnIndex, HashCRC32<UInt32>>> context;

    test_insert(context, {ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4, 5})});

    test_find(context, {ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4, 5})},
              {0, 1, 2, 3, 4});

    test_find(context, {ColumnHelper::create_column<DataTypeInt32>({1, 2, 7, 4, 6, 5})},
              {0, 1, -1, 3, -1, 4});
}

TEST(HashTableContextTest, PackedKeysInsertAndFind) {
    PackedKeyContext<PHHashMap<UInt64, IColumn::ColumnIndex, HashCRC32<UInt64>>> context(
            PackedFields {{.width = sizeof(int), .type = TYPE_INT},
                          {.width = sizeof(int), .type = TYPE_INT}});

    test_insert(context, {ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4, 5}),
                          ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4, 5})});

    test_find(context,
              {ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4, 5}),
               ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4, 5})},
              {0, 1, 2, 3, 4});

    test_find(context,
              {ColumnHelper::create_column<DataTypeInt32>({1, 2, 7, 4, 6, 5}),
               ColumnHelper::create_column<DataTypeInt32>({1, 2, 7, 4, 6, 5})},
              {0, 1, -1, 3, -1, 4});
}

TEST(HashTableContextTest, FixedKeysPreserveSharedPayload) {
    PackedKeyContext<PHHashMap<UInt64, IColumn::ColumnIndex, HashCRC32<UInt64>>> context(
            PackedFields {{.width = sizeof(int16_t), .type = TYPE_SMALLINT},
                          {.width = sizeof(int16_t), .type = TYPE_SMALLINT}});
    auto values = ColumnHelper::create_column<DataTypeInt16>({7, 9, 7, 0});
    auto nulls = ColumnHelper::create_column<DataTypeUInt8>({1, 1, 0, 0});
    test_insert(context, {ColumnNullable::create(values, nulls), values});
    EXPECT_EQ(values->get_int(0), 7);
    EXPECT_EQ(values->get_int(1), 9);

    auto probe = ColumnHelper::create_column<DataTypeInt16>({55, 55, 7, 0});
    test_find(context, {ColumnNullable::create(probe, nulls), values}, {0, 1, 2, 3});
    EXPECT_EQ(probe->get_int(0), 55);
}

TEST(HashTableContextTest, testSerializedKeyContext) {
    SerializedKeyContext<StringHashMap<IColumn::ColumnIndex>> context;

    test_insert(context, {ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4, 5}),
                          ColumnHelper::create_column<DataTypeString>({"1", "2", "3", "4", "5"})});

    test_find(context,
              {ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4, 5}),
               ColumnHelper::create_column<DataTypeString>({"1", "2", "3", "4", "5"})},
              {0, 1, 2, 3, 4});

    test_find(context,
              {ColumnHelper::create_column<DataTypeInt32>({1, 2, 7, 4, 6, 5}),
               ColumnHelper::create_column<DataTypeString>({"1", "2", "7", "4", "6", "5"})},
              {0, 1, -1, 3, -1, 4});
}

TEST(HashTableContextTest, SerializedDictionarySkipsGroupingForPointLookups) {
    using Context = SerializedKeyContext<StringHashMap<IColumn::ColumnIndex>>;
    const Columns data {
            ColumnHelper::create_column<DataTypeInt32>({3, 2, 1}),
            ColumnHelper::create_column<DataTypeString>({"a", "a long dictionary key", "c"})};
    Context index;
    test_insert(index, data);
    Context lookup;
    lookup.share_table_from(index);
    test_find(lookup, data, {0, 1, 2});
    for (const auto* ctx : {&index, &lookup}) {
        for (const auto& rows : ctx->_string_scratch.group_row_indices) {
            EXPECT_EQ(rows.capacity(), 0);
        }
    }

    // The same table still supports visiting all subtables when requested.
    const KeyInput columns({data[0].get(), data[1].get()});
    const auto keys = lookup.prepare_keys(columns);
    uint32_t visited = 0;
    keys.find_batch(lookup.table(), [&](uint32_t row, const auto* found) {
        ASSERT_NE(found, nullptr);
        EXPECT_EQ(*found, row);
        ++visited;
    });
    EXPECT_EQ(visited, keys.size());
}

TEST(HashTableContextTest, testStringKeyContext) {
    StringKeyContext<StringHashMap<IColumn::ColumnIndex>> context;

    test_insert(context, {ColumnHelper::create_column<DataTypeString>({"1", "2", "3", "4", "5"})});

    test_find(context, {ColumnHelper::create_column<DataTypeString>({"1", "2", "3", "4", "5"})},
              {0, 1, 2, 3, 4});

    test_find(context,
              {ColumnHelper::create_column<DataTypeString>({"1", "2", "7", "4", "6", "5"})},
              {0, 1, -1, 3, -1, 4});
}

TEST(HashTableContextTest, StringKeysRespectFirstRowAndBothOffsetWidths) {
    auto check = []<typename Column>() {
        StringKeyContext<PHHashMap<StringRef, UInt32>> ctx;
        auto strings = Column::create();
        strings->insert_data("first", 5);
        strings->insert_data("", 0);
        strings->insert_data("a\0", 2);
        const KeyInput columns({strings.get()});
        const auto batch = ctx.prepare_keys(columns);
        ASSERT_EQ(batch.size(), 3);
        EXPECT_EQ(batch.key_at(0), StringRef("first", 5));
        EXPECT_EQ(batch.key_at(1), StringRef {});
        EXPECT_EQ(batch.key_at(2), StringRef("a\0", 2));
    };
    check.template operator()<ColumnString>();
    check.template operator()<ColumnString64>();
}

// For join, null keys are routed to a dedicated null bucket and matched by raw key
// comparison. The nested column of a null row may hold residual bytes left by expression
// evaluation, so begin_probe must normalize null keys to a canonical empty
// StringRef to make null keys equal (e.g. single-column null-safe equal join).
TEST(HashTableContextTest, NullSafeStringJoinNormalizesNullPayloads) {
    StringJoinContext context;

    // Row 1 is null but its nested data holds residual bytes, row 2 is a real empty string.
    auto column =
            ColumnHelper::create_nullable_column<DataTypeString>({"a", "residual", ""}, {0, 1, 0});
    const auto& null_map = assert_cast<const ColumnNullable&>(*column).get_null_map_data();
    const KeyInput key_columns({column.get()}, null_map.data());
    context.build(
            key_columns,
            {.op = TJoinOp::INNER_JOIN, .batch_size = 8, .has_null = true, .keep_null = true});
    context.begin_probe(key_columns);

    // Null key is normalized to a canonical empty StringRef instead of the residual bytes.
    EXPECT_TRUE(context.probe_keys()[1] == StringRef());
    // Non-null rows keep their real bytes, including the real empty string.
    EXPECT_TRUE(context.probe_keys()[0] == StringRef("a", 1));
    EXPECT_TRUE(context.probe_keys()[2] == StringRef("", 0));
    // Null row is routed to the dedicated null bucket, real rows to normal hash buckets.
    EXPECT_EQ(context.candidates()[1], 1);
    EXPECT_NE(context.candidates()[0], 1);
    EXPECT_EQ(context.candidates()[2], 2);
}

// The output iterator visits ordinary entries. The NULL key has its own slot.
TEST(HashTableContextTest, testNullableIteratorSkipsNullKey) {
    using NullableContext = SingleFixedKeyContext<
            DataWithNullKey<PHHashMap<UInt32, IColumn::ColumnIndex, HashCRC32<UInt32>>>>;
    NullableContext context;

    // data: {1, 0(null), 2, 0(null), 3}
    // null_map: {0, 1, 0, 1, 0} — positions 1 and 3 are null
    auto nullable_col =
            ColumnHelper::create_nullable_column<DataTypeInt32>({1, 0, 2, 0, 3}, {0, 1, 0, 1, 0});

    // Insert all rows including nulls
    {
        const KeyInput key_columns({nullable_col.get()});
        const size_t rows = nullable_col->size();
        const auto batch = context.prepare_keys(key_columns);

        for (size_t i = 0; i < rows; i++) {
            IColumn::ColumnIndex mapped_value = i;
            auto creator = [&](const auto& ctor, auto& key, auto& origin) {
                ctor(key, mapped_value);
            };
            auto creator_for_null_key = [&](auto& mapped) { mapped = mapped_value; };
            batch.lazy_emplace(context.table(), i, creator, creator_for_null_key);
        }
    }

    // hash_table->size() includes null key: 3 non-null + 1 null = 4
    EXPECT_EQ(context.table().size(), 4);

    // The underlying hash map (excluding null) has 3 entries
    EXPECT_TRUE(context.table().has_null_key_data());

    // Output iteration excludes the separately stored NULL key.
    size_t iter_count = 0;
    std::set<IColumn::ColumnIndex> visited_values;
    auto& iter = context.output_iterator();
    while (iter != context.table().end()) {
        visited_values.insert(iter.get_second());
        ++iter;
        ++iter_count;
    }

    // Iterator must visit exactly 3 entries (the non-null keys: 1, 2, 3)
    EXPECT_EQ(iter_count, 3);
    // Mapped values for non-null rows are 0 (key=1), 2 (key=2), 4 (key=3)
    EXPECT_TRUE(visited_values.count(0)); // row 0: key=1
    EXPECT_TRUE(visited_values.count(2)); // row 2: key=2
    EXPECT_TRUE(visited_values.count(4)); // row 4: key=3
    // The null key's mapped value (1, from the first null row) must NOT appear in iteration
    EXPECT_FALSE(visited_values.count(1));

    // Null key must be accessible separately
    auto null_mapped = context.table().template get_null_key_data<IColumn::ColumnIndex>();
    EXPECT_EQ(null_mapped, 1); // first null insertion at row 1

    // find should locate null keys correctly
    {
        // Search: {1, null, 99, 2}
        auto search_col =
                ColumnHelper::create_nullable_column<DataTypeInt32>({1, 0, 99, 2}, {0, 1, 0, 0});
        const KeyInput key_columns({search_col.get()});
        const auto batch = context.prepare_keys(key_columns);

        // key=1 found
        auto r0 = batch.find(context.table(), 0);
        EXPECT_NE(r0, nullptr);
        EXPECT_EQ(*r0, 0);

        // null found
        auto r1 = batch.find(context.table(), 1);
        EXPECT_NE(r1, nullptr);
        EXPECT_EQ(*r1, 1);

        // key=99 not found
        auto r2 = batch.find(context.table(), 2);
        EXPECT_EQ(r2, nullptr);

        // key=2 found
        auto r3 = batch.find(context.table(), 3);
        EXPECT_NE(r3, nullptr);
        EXPECT_EQ(*r3, 2);
    }
}

// Helper: create distinguishable AggregateDataPtr values for testing
static AggregateDataPtr make_mapped(size_t val) {
    return reinterpret_cast<AggregateDataPtr>(val);
}

struct TrackedNullAggregateState {
    explicit TrackedNullAggregateState(size_t& destroy_count_) : destroy_count(destroy_count_) {}
    ~TrackedNullAggregateState() { ++destroy_count; }

    size_t& destroy_count;
};

static void create_null_state_then_fail(AggregateDataPtr& mapped, void* storage,
                                        size_t& destroy_count) {
    auto* new_state = new (storage) TrackedNullAggregateState(destroy_count);
    commit_aggregate_state(
            mapped, reinterpret_cast<AggregateDataPtr>(new_state),
            [] {
                throw Exception(ErrorCode::INTERNAL_ERROR,
                                "post-construction null key creation failed");
            },
            [](AggregateDataPtr state) {
                reinterpret_cast<TrackedNullAggregateState*>(state)->~TrackedNullAggregateState();
            });
}

TEST(HashTableContextTest, testNullableNullKeyCreationExceptionSafety) {
    using NullableContext = SingleFixedKeyContext<AggDataNullable<UInt32>>;
    NullableContext context;

    auto col = ColumnHelper::create_nullable_column<DataTypeInt32>({0}, {1});
    const KeyInput key_columns({col.get()});
    const auto batch = context.prepare_keys(key_columns);

    EXPECT_THROW(batch.lazy_emplace(
                         context.table(), 0, [](const auto&, auto&, auto&) {},
                         [](auto&) {
                             throw Exception(ErrorCode::INTERNAL_ERROR, "null key creation failed");
                         }),
                 Exception);
    EXPECT_FALSE(context.table().has_null_key_data());
    EXPECT_TRUE(context.table().empty());
    EXPECT_EQ(batch.find(context.table(), 0), nullptr);

    alignas(TrackedNullAggregateState) char state_storage[sizeof(TrackedNullAggregateState)];
    size_t destroy_count = 0;
    EXPECT_THROW(batch.lazy_emplace(
                         context.table(), 0, [](const auto&, auto&, auto&) {},
                         [&](auto& null_mapped) {
                             create_null_state_then_fail(null_mapped, state_storage, destroy_count);
                         }),
                 Exception);
    EXPECT_EQ(destroy_count, 1);
    EXPECT_FALSE(context.table().has_null_key_data());
    EXPECT_EQ(context.table().get_null_key_data<AggregateDataPtr>(), nullptr);
    EXPECT_TRUE(context.table().empty());
    EXPECT_EQ(batch.find(context.table(), 0), nullptr);

    auto* mapped = batch.lazy_emplace(
            context.table(), 0, [](const auto&, auto&, auto&) {},
            [](auto& null_mapped) { null_mapped = make_mapped(123); });
    ASSERT_NE(mapped, nullptr);
    EXPECT_EQ(*mapped, make_mapped(123));
    EXPECT_TRUE(context.table().has_null_key_data());
    EXPECT_EQ(context.table().size(), 1);
}

TEST(HashTableContextTest, testNullableVoidNullKeyCreationExceptionSafety) {
    using NullableContext =
            SingleFixedKeyContext<DataWithNullKey<PHHashSet<UInt32, HashCRC32<UInt32>>>>;
    NullableContext context;

    auto col = ColumnHelper::create_nullable_column<DataTypeInt32>({0}, {1});
    const KeyInput key_columns({col.get()});
    const auto batch = context.prepare_keys(key_columns);

    EXPECT_THROW(
            batch.lazy_emplace(
                    context.table(), 0, [](const auto&, auto&, auto&) {},
                    [] { throw Exception(ErrorCode::INTERNAL_ERROR, "null key creation failed"); }),
            Exception);
    EXPECT_FALSE(context.table().has_null_key_data());
    EXPECT_TRUE(context.table().empty());

    batch.lazy_emplace(
            context.table(), 0, [](const auto&, auto&, auto&) {}, [] {});
    EXPECT_TRUE(context.table().has_null_key_data());
    EXPECT_EQ(context.table().size(), 1);
}

TEST(HashTableContextTest, testNullableStringBatchNullKeyCreationExceptionSafety) {
    using NullableContext = StringKeyContext<AggregatedDataWithNullableShortStringKey>;
    NullableContext context;

    auto col = ColumnHelper::create_nullable_column<DataTypeString>({""}, {1});
    const KeyInput key_columns({col.get()});
    const auto batch = context.prepare_keys(key_columns);

    auto try_insert = [&](auto&& create_null) {
        batch.for_each_key(context.table(), [&](uint32_t row, auto insert) {
            EXPECT_EQ(row, 0);
            auto* mapped = insert([](const auto&, auto&, auto&) { FAIL(); }, create_null);
            EXPECT_EQ(*mapped, make_mapped(456));
        });
    };
    EXPECT_THROW(try_insert([](auto&) {
                     throw Exception(ErrorCode::INTERNAL_ERROR, "null key creation failed");
                 }),
                 Exception);
    EXPECT_FALSE(context.table().has_null_key_data());
    EXPECT_TRUE(context.table().empty());

    alignas(TrackedNullAggregateState) char state_storage[sizeof(TrackedNullAggregateState)];
    size_t destroy_count = 0;
    EXPECT_THROW(try_insert([&](auto& null_mapped) {
                     create_null_state_then_fail(null_mapped, state_storage, destroy_count);
                 }),
                 Exception);
    EXPECT_EQ(destroy_count, 1);
    EXPECT_FALSE(context.table().has_null_key_data());
    EXPECT_EQ(context.table().get_null_key_data<AggregateDataPtr>(), nullptr);
    EXPECT_TRUE(context.table().empty());

    bool result_handled = false;
    try_insert([&](auto& null_mapped) {
        null_mapped = make_mapped(456);
        result_handled = true;
    });
    EXPECT_TRUE(result_handled);
    EXPECT_TRUE(context.table().has_null_key_data());
    EXPECT_EQ(context.table().size(), 1);
}

// ========== SingleFixedKeyContext<AggData<UInt32>> ==========
// AggData<UInt32> = PHHashMap<UInt32, AggregateDataPtr, HashCRC32<UInt32>>
TEST(HashTableContextTest, testSingleFixedKeyContextAggInsertFindForEach) {
    SingleFixedKeyContext<AggData<UInt32>> context;

    auto col = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30, 40, 50});
    const KeyInput key_columns({col.get()});
    const size_t rows = 5;

    // Insert
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            batch.lazy_emplace(
                    context.table(), i,
                    [&](const auto& ctor, auto& key, auto& origin) {
                        ctor(key, make_mapped(i + 1));
                    },
                    [](auto& mapped) { FAIL() << "unexpected null"; });
        }
    }

    // Find existing keys
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            auto result = batch.find(context.table(), i);
            ASSERT_NE(result, nullptr);
            EXPECT_EQ(*result, make_mapped(i + 1));
        }
    }

    // Find non-existing key
    {
        auto miss_col = ColumnHelper::create_column<DataTypeInt32>({999});
        const KeyInput miss_columns({miss_col.get()});
        const auto batch = context.prepare_keys(miss_columns);
        auto result = batch.find(context.table(), 0);
        EXPECT_EQ(result, nullptr);
    }

    // for_each
    {
        size_t count = 0;
        context.table().for_each([&](const auto& key, auto& mapped) {
            EXPECT_NE(mapped, nullptr);
            count++;
        });
        EXPECT_EQ(count, 5);
    }

    // for_each_mapped
    {
        size_t count = 0;
        context.table().for_each_mapped([&](auto& mapped) {
            EXPECT_NE(mapped, nullptr);
            count++;
        });
        EXPECT_EQ(count, 5);
    }
}

// ========== SingleFixedKeyContext Phase2 (HashMixWrapper) ==========
TEST(HashTableContextTest, testSingleFixedKeyContextPhase2AggInsertFindForEach) {
    SingleFixedKeyContext<AggData<UInt32, HashMixWrapper<UInt32>>> context;

    auto col = ColumnHelper::create_column<DataTypeInt32>({100, 200, 300});
    const KeyInput key_columns({col.get()});
    const size_t rows = 3;

    // Insert
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            batch.lazy_emplace(
                    context.table(), i,
                    [&](const auto& ctor, auto& key, auto& origin) {
                        ctor(key, make_mapped(i + 100));
                    },
                    [](auto& mapped) { FAIL(); });
        }
    }

    // Find
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            auto result = batch.find(context.table(), i);
            ASSERT_NE(result, nullptr);
            EXPECT_EQ(*result, make_mapped(i + 100));
        }
    }

    // for_each + for_each_mapped
    {
        size_t count = 0;
        context.table().for_each([&](const auto& key, auto& mapped) { count++; });
        EXPECT_EQ(count, 3);
    }
    {
        size_t count = 0;
        context.table().for_each_mapped([&](auto& mapped) { count++; });
        EXPECT_EQ(count, 3);
    }
}

// ========== StringKeyContext<AggregatedDataWithShortStringKey> ==========
// AggregatedDataWithShortStringKey = StringHashMap<AggregateDataPtr>
TEST(HashTableContextTest, testStringKeyContextAggInsertFindForEach) {
    StringKeyContext<AggregatedDataWithShortStringKey> context;

    // Include strings of varying lengths to exercise different StringHashMap sub-maps
    auto col = ColumnHelper::create_column<DataTypeString>(
            {"hello", "world", "foo", "bar", "longstring_exceeding_16_bytes"});
    const KeyInput key_columns({col.get()});
    const size_t rows = 5;

    // Insert
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            batch.lazy_emplace(
                    context.table(), i,
                    [&](const auto& ctor, auto& key, auto& origin) {
                        ctor(key, make_mapped(i + 10));
                    },
                    [](auto& mapped) { FAIL(); });
        }
    }

    // Find
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            auto result = batch.find(context.table(), i);
            ASSERT_NE(result, nullptr);
            EXPECT_EQ(*result, make_mapped(i + 10));
        }
    }

    // for_each
    {
        size_t count = 0;
        context.table().for_each([&](const auto& key, auto& mapped) {
            EXPECT_NE(mapped, nullptr);
            count++;
        });
        EXPECT_EQ(count, 5);
    }

    // for_each_mapped
    {
        size_t count = 0;
        context.table().for_each_mapped([&](auto& mapped) { count++; });
        EXPECT_EQ(count, 5);
    }
}

// ========== SerializedKeyContext<AggregatedDataWithStringKey> ==========
// AggregatedDataWithStringKey = PHHashMap<StringRef, AggregateDataPtr>
// StringRef keys require arena persistence to survive across prepare_keys calls.
TEST(HashTableContextTest, testSerializedKeyContextAggInsertFindForEach) {
    SerializedKeyContext<AggregatedDataWithStringKey> context;

    auto col1 = ColumnHelper::create_column<DataTypeInt32>({1, 2, 3});
    auto col2 = ColumnHelper::create_column<DataTypeString>({"a", "bb", "ccc"});
    const KeyInput key_columns({col1.get(), col2.get()});
    const size_t rows = 3;

    // Use a separate arena to persist StringRef key data
    Arena persist_arena;

    // Insert
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            batch.lazy_emplace(
                    context.table(), i,
                    [&](const auto& ctor, auto key, auto&) {
                        persist_key(key, persist_arena);
                        ctor(key, make_mapped(i + 50));
                    },
                    [](auto& mapped) { FAIL(); });
        }
    }

    // for_each (keys backed by persist_arena)
    {
        size_t count = 0;
        context.table().for_each([&](const auto& key, auto& mapped) {
            EXPECT_GT(key.size, 0);
            EXPECT_NE(mapped, nullptr);
            count++;
        });
        EXPECT_EQ(count, 3);
    }

    // for_each_mapped
    {
        size_t count = 0;
        context.table().for_each_mapped([&](auto& mapped) {
            EXPECT_NE(mapped, nullptr);
            count++;
        });
        EXPECT_EQ(count, 3);
    }

    // Find (re-init serialized keys for lookup)
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            auto result = batch.find(context.table(), i);
            ASSERT_NE(result, nullptr);
            EXPECT_EQ(*result, make_mapped(i + 50));
        }
    }
}

// ========== PackedKeyContext<AggData<UInt64>> ==========
// Fixed-width multi-column keys packed into UInt64
TEST(HashTableContextTest, testPackedKeyContextAggInsertFindForEach) {
    PackedKeyContext<AggData<UInt64>> context(
            PackedFields {{.width = sizeof(int32_t), .type = TYPE_INT},
                          {.width = sizeof(int32_t), .type = TYPE_INT}});

    auto col1 = ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4});
    auto col2 = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30, 40});
    const KeyInput key_columns({col1.get(), col2.get()});
    const size_t rows = 4;

    // Insert
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            batch.lazy_emplace(
                    context.table(), i,
                    [&](const auto& ctor, auto& key, auto& origin) {
                        ctor(key, make_mapped(i + 200));
                    },
                    [](auto& mapped) { FAIL(); });
        }
    }

    // Find
    {
        const auto batch = context.prepare_keys(key_columns);
        for (size_t i = 0; i < rows; i++) {
            auto result = batch.find(context.table(), i);
            ASSERT_NE(result, nullptr);
            EXPECT_EQ(*result, make_mapped(i + 200));
        }
    }

    // for_each
    {
        size_t count = 0;
        context.table().for_each([&](const auto& key, auto& mapped) {
            EXPECT_NE(mapped, nullptr);
            count++;
        });
        EXPECT_EQ(count, 4);
    }
}

// ========== Nullable SingleFixedKeyContext (DataWithNullKey) ==========
// AggDataNullable<UInt32> = DataWithNullKey<PHHashMap<UInt32, AggregateDataPtr, HashCRC32<UInt32>>>
// Tests null key insertion, find, and for_each (which excludes null from PHHashMap::for_each).
TEST(HashTableContextTest, testNullableSingleFixedKeyContextAggInsertFindForEach) {
    using NullableContext = SingleFixedKeyContext<AggDataNullable<UInt32>>;
    NullableContext context;

    // values: {10, 20, 30, 40, 50}, null at rows 1 and 3
    auto col = ColumnHelper::create_nullable_column<DataTypeInt32>({10, 20, 30, 40, 50},
                                                                   {0, 1, 0, 1, 0});
    const KeyInput key_columns({col.get()});
    const size_t rows = 5;

    // Insert
    size_t null_create_count = 0;
    {
        const auto batch = context.prepare_keys(key_columns);
        // Bucketed aggregation routes rows by hash before looking up the NULL slot.
        EXPECT_EQ(batch.hash_at(1), batch.hash_at(3));
        for (size_t i = 0; i < rows; i++) {
            batch.lazy_emplace(
                    context.table(), i,
                    [&](const auto& ctor, auto& key, auto& origin) {
                        ctor(key, make_mapped(i + 1));
                    },
                    [&](auto& mapped) {
                        null_create_count++;
                        mapped = make_mapped(999);
                    });
        }
    }

    // null_creator called once for first null row (index 1); second null (index 3) is deduplicated
    EXPECT_EQ(null_create_count, 1);

    auto& ht = context.table();
    EXPECT_TRUE(ht.has_null_key_data());
    EXPECT_EQ(ht.get_null_key_data<AggregateDataPtr>(), make_mapped(999));

    // Find
    {
        const auto batch = context.prepare_keys(key_columns);

        // row 0: key=10, non-null
        auto r0 = batch.find(context.table(), 0);
        ASSERT_NE(r0, nullptr);
        EXPECT_EQ(*r0, make_mapped(1));

        // row 1: null → returns null key data
        auto r1 = batch.find(context.table(), 1);
        ASSERT_NE(r1, nullptr);
        EXPECT_EQ(*r1, make_mapped(999));

        // row 2: key=30, non-null
        auto r2 = batch.find(context.table(), 2);
        ASSERT_NE(r2, nullptr);
        EXPECT_EQ(*r2, make_mapped(3));

        // row 4: key=50, non-null
        auto r4 = batch.find(context.table(), 4);
        ASSERT_NE(r4, nullptr);
        EXPECT_EQ(*r4, make_mapped(5));
    }

    // for_each_mapped: PHHashMap::for_each_mapped iterates only non-null keys
    {
        size_t count = 0;
        ht.for_each_mapped([&](auto& mapped) { count++; });
        EXPECT_EQ(count, 3); // keys 10, 30, 50
    }

    // DataWithNullKey::size() includes null key
    EXPECT_EQ(ht.size(), 4); // 3 non-null + 1 null
}

// ========== Nullable StringKeyContext ==========
// AggregatedDataWithNullableShortStringKey = DataWithNullKey<StringHashMap<AggregateDataPtr>>
TEST(HashTableContextTest, testNullableStringKeyContextAggInsertFindForEach) {
    using NullableContext = StringKeyContext<AggregatedDataWithNullableShortStringKey>;
    NullableContext context;

    // values: {"hello", <null>, "world", <null>}
    auto col = ColumnHelper::create_nullable_column<DataTypeString>(
            {"hello", "x", "world", "residual"}, {0, 1, 0, 1});
    const KeyInput key_columns({col.get()});
    const size_t rows = 4;

    // Insert
    size_t null_create_count = 0;
    {
        const auto batch = context.prepare_keys(key_columns);
        EXPECT_EQ(batch.hash_at(1), batch.hash_at(3));
        for (size_t i = 0; i < rows; i++) {
            batch.lazy_emplace(
                    context.table(), i,
                    [&](const auto& ctor, auto& key, auto& origin) {
                        ctor(key, make_mapped(i + 1));
                    },
                    [&](auto& mapped) {
                        null_create_count++;
                        mapped = make_mapped(888);
                    });
        }
    }

    EXPECT_EQ(null_create_count, 1);

    auto& ht = context.table();
    EXPECT_TRUE(ht.has_null_key_data());
    EXPECT_EQ(ht.get_null_key_data<AggregateDataPtr>(), make_mapped(888));

    // Find
    {
        const auto batch = context.prepare_keys(key_columns);

        // row 0: "hello"
        auto r0 = batch.find(context.table(), 0);
        ASSERT_NE(r0, nullptr);
        EXPECT_EQ(*r0, make_mapped(1));

        // row 1: null
        auto r1 = batch.find(context.table(), 1);
        ASSERT_NE(r1, nullptr);
        EXPECT_EQ(*r1, make_mapped(888));

        // row 2: "world"
        auto r2 = batch.find(context.table(), 2);
        ASSERT_NE(r2, nullptr);
        EXPECT_EQ(*r2, make_mapped(3));
    }

    // for_each: StringHashMap::for_each iterates only non-null keys
    {
        size_t count = 0;
        ht.for_each([&](const auto& key, auto& mapped) { count++; });
        EXPECT_EQ(count, 2); // "hello" and "world"
    }

    // DataWithNullKey::size() includes null key
    EXPECT_EQ(ht.size(), 3); // 2 non-null + 1 null
}

// ========== PHHashMap iterator: traverse, sort, verify, assignment ==========
TEST(HashTableContextTest, testPHHashMapIterator) {
    SingleFixedKeyContext<AggData<UInt32>> context;

    auto col = ColumnHelper::create_column<DataTypeInt32>({50, 10, 40, 20, 30});
    const KeyInput key_columns({col.get()});
    const size_t rows = 5;

    const auto batch = context.prepare_keys(key_columns);
    for (size_t i = 0; i < rows; i++) {
        batch.lazy_emplace(
                context.table(), i,
                [&](const auto& ctor, auto& key, auto& origin) { ctor(key, make_mapped(i + 1)); },
                [](auto& mapped) { FAIL(); });
    }

    auto& ht = context.table();

    // Collect all (key, mapped) pairs via iterator
    std::vector<std::pair<UInt32, AggregateDataPtr>> entries;
    for (auto it = ht.begin(); it != ht.end(); ++it) {
        entries.emplace_back(it->get_first(), it->get_second());
    }
    ASSERT_EQ(entries.size(), 5);

    // Sort by key and verify
    std::sort(entries.begin(), entries.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    // Inserted: {50→1, 10→2, 40→3, 20→4, 30→5}
    EXPECT_EQ(entries[0].first, 10);
    EXPECT_EQ(entries[0].second, make_mapped(2));
    EXPECT_EQ(entries[1].first, 20);
    EXPECT_EQ(entries[1].second, make_mapped(4));
    EXPECT_EQ(entries[2].first, 30);
    EXPECT_EQ(entries[2].second, make_mapped(5));
    EXPECT_EQ(entries[3].first, 40);
    EXPECT_EQ(entries[3].second, make_mapped(3));
    EXPECT_EQ(entries[4].first, 50);
    EXPECT_EQ(entries[4].second, make_mapped(1));

    // Iterator assignment: it = begin(), it2 = it
    auto it = ht.begin();
    auto it2 = it; // copy
    EXPECT_TRUE(it == it2);
    EXPECT_EQ(it->get_first(), it2->get_first());
    EXPECT_EQ(it->get_second(), it2->get_second());

    ++it;
    EXPECT_TRUE(it != it2); // diverged after increment

    it2 = it; // reassignment
    EXPECT_TRUE(it == it2);
    EXPECT_EQ(it->get_first(), it2->get_first());

    // Empty hash table: begin == end
    SingleFixedKeyContext<AggData<UInt32>> empty_context;
    EXPECT_TRUE(empty_context.table().begin() == empty_context.table().end());
}

// ========== StringHashMap iterator: traverse, sort, verify, assignment ==========
TEST(HashTableContextTest, testStringHashMapIterator) {
    StringKeyContext<AggregatedDataWithShortStringKey> context;

    // Different lengths to hit different sub-maps (m1: <=8, m2: <=16, m3: <=24, ms: >24)
    auto col = ColumnHelper::create_column<DataTypeString>(
            {"z", "ab", "hello_world_12345", "tiny", "a_very_long_string_over_24_chars"});
    const KeyInput key_columns({col.get()});
    const size_t rows = 5;

    const auto batch = context.prepare_keys(key_columns);
    for (size_t i = 0; i < rows; i++) {
        batch.lazy_emplace(
                context.table(), i,
                [&](const auto& ctor, auto& key, auto& origin) { ctor(key, make_mapped(i + 1)); },
                [](auto& mapped) { FAIL(); });
    }

    auto& ht = context.table();

    // Collect all (key_string, mapped) pairs via iterator
    std::vector<std::pair<std::string, AggregateDataPtr>> entries;
    for (auto it = ht.begin(); it != ht.end(); ++it) {
        auto key = it.get_first();
        entries.emplace_back(std::string(key.data, key.size), it.get_second());
    }
    ASSERT_EQ(entries.size(), 5);

    // Sort by key string and verify
    std::sort(entries.begin(), entries.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    // Sorted: "a_very_long...", "ab", "hello_world_12345", "tiny", "z"
    EXPECT_EQ(entries[0].first, "a_very_long_string_over_24_chars");
    EXPECT_EQ(entries[0].second, make_mapped(5));
    EXPECT_EQ(entries[1].first, "ab");
    EXPECT_EQ(entries[1].second, make_mapped(2));
    EXPECT_EQ(entries[2].first, "hello_world_12345");
    EXPECT_EQ(entries[2].second, make_mapped(3));
    EXPECT_EQ(entries[3].first, "tiny");
    EXPECT_EQ(entries[3].second, make_mapped(4));
    EXPECT_EQ(entries[4].first, "z");
    EXPECT_EQ(entries[4].second, make_mapped(1));

    // Iterator assignment: copy and reassign
    auto it = ht.begin();
    auto it2 = it;
    EXPECT_TRUE(it == it2);

    auto key1 = it.get_first();
    auto key2 = it2.get_first();
    EXPECT_EQ(key1, key2);

    ++it;
    EXPECT_TRUE(it != it2);

    it2 = it; // reassignment
    EXPECT_TRUE(it == it2);

    // Empty StringHashMap: begin == end
    StringKeyContext<AggregatedDataWithShortStringKey> empty_context;
    EXPECT_TRUE(empty_context.table().begin() == empty_context.table().end());
}

// ========== DataWithNullKey iterator: only non-null entries, null key accessed separately ==========
TEST(HashTableContextTest, testDataWithNullKeyIterator) {
    using NullableContext = SingleFixedKeyContext<AggDataNullable<UInt32>>;
    NullableContext context;

    // values: {10, 20, 30}, null at row 1
    auto col = ColumnHelper::create_nullable_column<DataTypeInt32>({10, 20, 30}, {0, 1, 0});
    const KeyInput key_columns({col.get()});
    const size_t rows = 3;

    const auto batch = context.prepare_keys(key_columns);
    for (size_t i = 0; i < rows; i++) {
        batch.lazy_emplace(
                context.table(), i,
                [&](const auto& ctor, auto& key, auto& origin) { ctor(key, make_mapped(i + 1)); },
                [&](auto& mapped) { mapped = make_mapped(999); });
    }

    auto& ht = context.table();

    // Null key is present and must be accessed separately (not via iterator)
    EXPECT_TRUE(ht.has_null_key_data());
    EXPECT_EQ(ht.get_null_key_data<AggregateDataPtr>(), make_mapped(999));

    // DataWithNullKey::size() includes null key
    EXPECT_EQ(ht.size(), 3); // 2 non-null + 1 null

    // Iterator only visits non-null entries
    std::vector<std::pair<UInt32, AggregateDataPtr>> non_null_entries;
    for (auto it = ht.begin(); it != ht.end(); ++it) {
        non_null_entries.emplace_back(it->get_first(), it->get_second());
    }

    // Only 2 non-null entries in iteration (null key excluded)
    ASSERT_EQ(non_null_entries.size(), 2);
    std::sort(non_null_entries.begin(), non_null_entries.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    // Inserted: row0=10→1, row2=30→3
    EXPECT_EQ(non_null_entries[0].first, 10);
    EXPECT_EQ(non_null_entries[0].second, make_mapped(1));
    EXPECT_EQ(non_null_entries[1].first, 30);
    EXPECT_EQ(non_null_entries[1].second, make_mapped(3));

    // Iterator assignment
    auto it = ht.begin();
    auto it2 = it;
    EXPECT_TRUE(it == it2);
    EXPECT_EQ(it.get_second(), it2.get_second());

    ++it;
    EXPECT_TRUE(it != it2);

    it2 = it;
    EXPECT_TRUE(it == it2);
}
} // namespace doris
