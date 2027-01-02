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

#include "exec/common/grouping_keys.h"

#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exec/common/aggregate_groups.h"
#include "exec/common/key_input.h"
#include "exec/partitioner/partitioner.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_agg_fn_evaluator.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/test_config.h"

namespace doris {

TEST(GroupingKeysTest, FullKeysResolveCollisionsAcrossSerializationModes) {
    struct ConstantHash {
        size_t operator()(const StringRef&) const { return 0; }
    };
    // [-0, NULL], [+0, NULL], [NULL, +0], []. The hidden NULL payload differs.
    const auto values = ColumnHelper::create_nullable_column<DataTypeFloat64>(
            {-0.0, 3.0, 0.0, 4.0, 5.0, 0.0}, {false, true, false, true, true, false});
    auto ends = ColumnArray::ColumnOffsets::create();
    for (auto offset : {2, 4, 6, 6}) {
        ends->insert_value(offset);
    }
    const ColumnPtr offsets = std::move(ends);
    const auto array = ColumnArray::create(values, offsets);
    const KeyInput columns({array.get()});
    Arena arena;
    SerializedKeyContext<PHHashMap<StringRef, uint32_t, ConstantHash>> context;
    test::set_config(config::pre_serialize_keys_limit_bytes, int64_t {4096});
    {
        const auto batch = context.prepare_keys(columns);
        for (uint32_t row = 0; row < batch.size(); ++row) {
            batch.lazy_emplace(
                    context.table(), row,
                    [&](const auto& ctor, auto key, auto&) {
                        persist_key(key, arena);
                        ctor(key, row);
                    },
                    [](auto&) { FAIL(); });
        }
        EXPECT_EQ(context.table().size(), 3);
    }
    test::set_config(config::pre_serialize_keys_limit_bytes, int64_t {1});
    const auto probe = context.prepare_keys(columns);
    const uint32_t expected[] {0, 0, 2, 3};
    for (size_t row = 0; row < std::size(expected); ++row) {
        auto* group = probe.find(context.table(), row);
        ASSERT_NE(group, nullptr);
        EXPECT_EQ(*group, expected[row]);
    }
}

static void check_grouped_elements(const IColumn& input, const IColumn& grouped) {
    const auto& before = assert_cast<const ColumnNullable&>(input);
    const auto& after = assert_cast<const ColumnNullable&>(grouped);
    EXPECT_EQ(before.get_null_map_column_ptr().get(), after.get_null_map_column_ptr().get());
    const auto& raw = assert_cast<const ColumnFloat64&>(before.get_nested_column()).get_data();
    const auto& normalized =
            assert_cast<const ColumnFloat64&>(after.get_nested_column()).get_data();
    EXPECT_TRUE(std::signbit(raw[1]));
    EXPECT_FALSE(std::signbit(normalized[1]));
    EXPECT_EQ(normalized[0], 3.5);
    EXPECT_EQ(std::bit_cast<uint64_t>(normalized[2]),
              std::bit_cast<uint64_t>(std::numeric_limits<double>::quiet_NaN()));
}

TEST(GroupingKeysTest, NestedKeysNormalizeFloatsAndShareUnchangedBranches) {
    auto floats = ColumnFloat64::create();
    for (auto value : {3.5, -0.0, std::nan("123"), -1.0}) {
        floats->insert_value(value);
    }
    auto null_map = ColumnUInt8::create(4, 0);
    null_map->get_data()[3] = 1;
    ColumnPtr elements = ColumnNullable::create(std::move(floats), std::move(null_map));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(1);
    offsets->insert_value(4);
    const ColumnPtr ends = std::move(offsets);
    const ColumnPtr array = ColumnArray::create(elements, ends);
    const ColumnPtr keys = ColumnHelper::create_nullable_column<DataTypeInt32>(
            {1, 2, 3, 4}, {false, false, false, false});
    const ColumnPtr map = ColumnMap::create(keys, elements, ends);
    const ColumnPtr unchanged = ColumnHelper::create_column<DataTypeInt32>({1, 2});
    const ColumnPtr input = ColumnStruct::create(Columns {array, map, unchanged});

    const auto view = input->as_equality_key_column();
    const auto* grouped = view.get();
    for (size_t row = 0; row < input->size(); ++row) {
        std::string key(input->serialize_size_at(row), 0);
        std::string expected(key.size(), 0);
        ASSERT_EQ(input->serialize_key(key.data(), row), key.size());
        ASSERT_EQ(grouped->serialize_impl(expected.data(), row), expected.size());
        EXPECT_EQ(key, expected);
    }
    ASSERT_NE(grouped, input.get());
    EXPECT_EQ(grouped->as_equality_key_column().get(), grouped);
    const auto& fields = assert_cast<const ColumnStruct&>(*grouped);
    const auto& grouped_array = assert_cast<const ColumnArray&>(fields.get_column(0));
    const auto& grouped_map = assert_cast<const ColumnMap&>(fields.get_column(1));
    EXPECT_EQ(grouped_array.get_offsets_ptr().get(), ends.get());
    EXPECT_EQ(grouped_map.get_offsets_ptr().get(), ends.get());
    EXPECT_EQ(grouped_map.get_keys_ptr().get(), keys.get());
    EXPECT_EQ(fields.get_column_ptr(2).get(), unchanged.get());
    ASSERT_NO_FATAL_FAILURE(check_grouped_elements(*elements, grouped_array.get_data()));
    ASSERT_NO_FATAL_FAILURE(check_grouped_elements(*elements, grouped_map.get_values()));
}

TEST(GroupingKeysTest, CopyAccountingExcludesUnchangedFieldsAndNullMaps) {
    const auto values = ColumnHelper::create_nullable_column<DataTypeFloat64>({-0.0, 2.0}, {0, 1});
    const auto ids = ColumnHelper::create_column<DataTypeInt32>({5, 6});
    const ColumnPtr input = ColumnStruct::create(Columns {values, ids});
    size_t copied = 0;
    auto normalized = input->as_equality_key_column(&copied);
    const auto& fields = assert_cast<const ColumnStruct&>(*normalized);
    const auto& changed = assert_cast<const ColumnNullable&>(fields.get_column(0));
    EXPECT_EQ(copied, changed.get_nested_column().allocated_bytes());
    copied = 0;
    EXPECT_EQ(normalized->as_equality_key_column(&copied).get(), normalized.get());
    EXPECT_EQ(copied, 0);
}

TEST(GroupingKeysTest, NestedFloatsAgreeAcrossShuffleHashes) {
    auto values = ColumnHelper::create_nullable_column<DataTypeFloat64>(
            {-0.0, 0.0, std::nan("1"), std::nan("2")}, {false, false, false, false});
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (auto offset : {1, 2, 3, 4}) {
        offsets->insert_value(offset);
    }
    const ColumnPtr ends = std::move(offsets);
    const ColumnPtr array = ColumnArray::create(values, ends);
    const ColumnPtr structure = ColumnStruct::create(Columns {values});
    // ARRAY hashes a range of elements. STRUCT hashes each field in a batch.
    auto check_hashes = [](const IColumn& column, PrimitiveType type) {
        std::array<uint32_t, 4> hashes {};
        column.update_crcs_with_value(hashes.data(), type, hashes.size());
        EXPECT_EQ(hashes[0], hashes[1]);
        EXPECT_EQ(hashes[2], hashes[3]);
        hashes.fill(0);
        column.update_crc32c_batch(hashes.data(), nullptr);
        EXPECT_EQ(hashes[0], hashes[1]);
        EXPECT_EQ(hashes[2], hashes[3]);
    };
    check_hashes(*array, TYPE_ARRAY);
    check_hashes(*structure, TYPE_STRUCT);
    // Shuffle must leave the input bytes available to other expressions.
    std::string negative(array->serialize_size_at(0), '\0');
    std::string positive(array->serialize_size_at(1), '\0');
    array->serialize_impl(negative.data(), 0);
    array->serialize_impl(positive.data(), 1);
    EXPECT_NE(negative, positive);
}

TEST(GroupingKeysTest, FilterRebindsRepeatedSlotsAndPreservesAggregateArguments) {
    auto type = std::make_shared<DataTypeFloat64>();
    const ColumnPtr input = ColumnHelper::create_column<DataTypeFloat64>({4.0, -0.0, 2.0});
    Block block {ColumnHelper::create_column_with_name<DataTypeInt32>({10, 20, 30}),
                 {input, type, "key"}};
    auto ctx = MockSlotRef::create_mock_context(1, type);
    std::vector<int> slots;
    ASSERT_TRUE(evaluate_grouping_exprs(block, {ctx, ctx}, slots).ok());
    EXPECT_EQ(slots, (std::vector<int> {1, 1}));
    GroupingLimit top(1, {1, 1}, {1, 1});
    MutableColumns boundary;
    boundary.emplace_back(ColumnFloat64::create(1, 2.0));
    boundary.emplace_back(ColumnFloat64::create(1, 2.0));
    top._build_heap(std::move(boundary));
    ASSERT_TRUE(top.filter(block, slots));
    ASSERT_EQ(block.rows(), 2);
    EXPECT_EQ(block.get_by_position(0).column->get_int(0), 20);
    const auto columns = materialize_grouping_columns(block, slots);
    ASSERT_EQ(columns.size(), 2);
    EXPECT_EQ(columns[0], columns[1]);
    const auto& original = assert_cast<const ColumnFloat64&>(*block.get_by_position(1).column);
    const auto& grouped = assert_cast<const ColumnFloat64&>(*columns[0]);
    EXPECT_TRUE(std::signbit(original.get_data()[0]));
    EXPECT_FALSE(std::signbit(grouped.get_data()[0]));
    EXPECT_EQ(grouped.get_data()[1], 2.0);
    block.clear();
    EXPECT_EQ(columns.front()->size(), 2);
    EXPECT_EQ(grouped.get_data()[1], 2.0);
}

TEST(GroupingKeysTest, OnlyExecutionShuffleCollapsesSignedZeros) {
    MockRuntimeState state;
    auto type = std::make_shared<DataTypeFloat64>();
    auto values = ColumnFloat64::create();
    for (double value : {-0.0, +0.0, std::nan("1"), std::nan("2")}) {
        values->insert_value(value);
    }
    Block input {{std::move(values), type, "key"}};

    Crc32ShufflePartitioner shuffle(3);
    shuffle._partition_expr_ctxs = MockSlotRef::create_mock_contexts(type);
    ASSERT_TRUE(shuffle.do_partitioning(&state, &input).ok());
    const auto& targets = shuffle.get_channel_ids();
    ASSERT_EQ(targets.size(), 4);
    EXPECT_EQ(targets[0], targets[1]);
    EXPECT_EQ(targets[2], targets[3]);

    std::unique_ptr<PartitionerBase> cloned;
    ASSERT_TRUE(shuffle.clone(&state, cloned).ok());
    ASSERT_TRUE(cloned->do_partitioning(&state, &input).ok());
    EXPECT_EQ(cloned->get_channel_ids(), targets);

    // Storage CRC uses the original bytes. This also catches an in-place
    // rewrite by either of the execution partitioners above.
    Crc32HashPartitioner<ShuffleChannelIds> buckets(3);
    buckets._partition_expr_ctxs = MockSlotRef::create_mock_contexts(type);
    ASSERT_TRUE(buckets.do_partitioning(&state, &input).ok());
    EXPECT_NE(buckets.get_channel_ids()[0], buckets.get_channel_ids()[1]);
    EXPECT_EQ(targets[1], buckets.get_channel_ids()[1]);
}

static void check_spill_routing(auto& partitioner) {
    MockRuntimeState state;
    auto type = std::make_shared<DataTypeFloat64>();
    const ColumnPtr values =
            ColumnHelper::create_column<DataTypeFloat64>({-0.0, 0.0, std::nan("1"), std::nan("2")});
    Block input {{values, type, "key"}};
    partitioner._partition_expr_ctxs = MockSlotRef::create_mock_contexts(type);
    ASSERT_TRUE(partitioner.do_partitioning(&state, &input).ok());
    const auto& ids = partitioner.get_channel_ids();
    ASSERT_EQ(ids.size(), 4);
    EXPECT_EQ(ids[0], ids[1]);
    EXPECT_EQ(ids[2], ids[3]);
    EXPECT_TRUE(std::signbit(assert_cast<const ColumnFloat64&>(*values).get_data()[0]));
}

TEST(GroupingKeysTest, EqualFloatsStayTogetherAtBothSpillLevels) {
    Crc32HashPartitioner<SpillPartitionChannelIds> spill(16);
    Crc32HashPartitioner<SpillRePartitionChannelIds> repartition(4);
    ASSERT_NO_FATAL_FAILURE(check_spill_routing(spill));
    ASSERT_NO_FATAL_FAILURE(check_spill_routing(repartition));
}

namespace {

class TrackedGroupingFunction final
        : public IAggregateFunctionDataHelper<UInt64, TrackedGroupingFunction> {
public:
    explicit TrackedGroupingFunction(bool fail)
            : IAggregateFunctionDataHelper({std::make_shared<DataTypeInt64>()}), _fail(fail) {}

    void create(AggregateDataPtr place) const override {
        if (_fail) {
            throw Exception(ErrorCode::MEM_ALLOC_FAILED, "group state creation");
        }
        IAggregateFunctionDataHelper::create(place);
        ++created;
    }
    void destroy(AggregateDataPtr place) const noexcept override {
        IAggregateFunctionDataHelper::destroy(place);
        ++destroyed;
    }
    String get_name() const override { return "tracked_grouping"; }
    DataTypePtr get_return_type() const override { return std::make_shared<DataTypeInt64>(); }
    void add(AggregateDataPtr, const IColumn**, ssize_t, Arena&) const override {}
    void merge(AggregateDataPtr, ConstAggregateDataPtr, Arena&) const override {}
    void serialize(ConstAggregateDataPtr, BufferWritable&) const override {}
    void deserialize(AggregateDataPtr, BufferReadable&, Arena&) const override {}
    void insert_result_into(ConstAggregateDataPtr, IColumn&) const override {}

    mutable int created = 0;
    mutable int destroyed = 0;

private:
    const bool _fail;
};

class GroupCreationTest : public ::testing::Test {
protected:
    void SetUp() override {
        first._function = tracked;
        second._function = tracked;
    }

    void check_failed_insertion() {
        SingleFixedKeyContext<AggData<UInt32>> context;
        const auto batch = context.prepare_keys(columns);
        EXPECT_THROW(batch.for_each_key(context.table(),
                                        [&](uint32_t row, auto insert) {
                                            groups.get_or_create<UInt32>(columns, row, insert);
                                        }),
                     Exception);
        auto* slot = batch.find(context.table(), 0);
        ASSERT_NE(slot, nullptr);
        EXPECT_EQ(*slot, nullptr);
    }

    Arena arena;
    MockAggFnEvaluator first {false, false};
    MockAggFnEvaluator second {false, false};
    std::shared_ptr<TrackedGroupingFunction> tracked =
            std::make_shared<TrackedGroupingFunction>(false);
    std::vector<AggFnEvaluator*> evaluators {&first, &second};
    std::vector<size_t> offsets {0, sizeof(UInt64)};
    AggregateDataContainer container {sizeof(UInt32), sizeof(UInt64) * 2};
    AggregateGroups groups {.arena = arena,
                            .evaluators = evaluators,
                            .offsets = offsets,
                            .state_size = 2 * sizeof(UInt64),
                            .alignment = alignof(UInt64),
                            .container = &container,
                            .limit = nullptr};
    ColumnPtr column = ColumnHelper::create_column<DataTypeInt32>({42});
    const KeyInput columns {ColumnRawPtrs {column.get()}};
};

TEST_F(GroupCreationTest, NoStateBeforeSubtableResizeCompletes) {
    // A string subtable can resize after the constructor but before returning a slot.
    auto fail_resize = [](auto create, auto) -> AggregateDataPtr* {
        UInt32 key = 42;
        create([](UInt32, AggregateDataPtr) {}, key, key);
        throw std::bad_alloc();
    };
    EXPECT_THROW(groups.get_or_create<UInt32>(columns, 0, fail_resize), std::bad_alloc);
    EXPECT_EQ(tracked->created, 0);
    EXPECT_EQ(container.total_count(), 0);
}

TEST_F(GroupCreationTest, FailedKeyCopyLeavesNoBorrowedBytesOrLiveState) {
    // Bucketed aggregation keeps the string in the table. Reserve its slot
    // before injecting the failure so the first allocation is the arena copy.
    StringKeyContext<AggregatedDataWithStringKey> context;
    context.table().reserve(4);
    groups.container = nullptr;
    auto input = ColumnString::create();
    input->insert_data("key", 3);
    const KeyInput strings({input.get()});
    const auto batch = context.prepare_keys(strings);
    auto insert_key = [&] {
        batch.for_each_key(context.table(), [&](uint32_t row, auto insert) {
            groups.get_or_create<StringRef>(strings, row, insert);
        });
    };
    Status status;
    test::set_config(config::mem_alloc_fault_probability, 1.0);
    ASSIGN_STATUS_IF_CATCH_EXCEPTION(insert_key(), status);
    test::set_config(config::mem_alloc_fault_probability, 0.0);
    EXPECT_EQ(status.code(), ErrorCode::MEM_LIMIT_EXCEEDED);
    EXPECT_EQ(tracked->created, 0);
    EXPECT_EQ(arena.size(), 0);
    context.table().for_each([](const auto& key, auto& mapped) {
        EXPECT_EQ(key.size, 0);
        EXPECT_EQ(mapped, nullptr);
    });
}

TEST_F(GroupCreationTest, SecondEvaluatorThrows) {
    second._function = std::make_shared<TrackedGroupingFunction>(true);
    ASSERT_NO_FATAL_FAILURE(check_failed_insertion());
    EXPECT_EQ(tracked->created, 1);
    EXPECT_EQ(tracked->destroyed, 1);
}

TEST_F(GroupCreationTest, BoundaryUpdateThrowsAfterBothStatesAreCreated) {
    // ColumnConst rejects insertion of a non-constant key.
    GroupingLimit limit(1, {1}, {1});
    MutableColumns boundary;
    boundary.emplace_back(ColumnConst::create(column, 1));
    limit._build_heap(std::move(boundary));
    groups.limit = &limit;
    ASSERT_NO_FATAL_FAILURE(check_failed_insertion());
    EXPECT_EQ(tracked->created, 2);
    EXPECT_EQ(tracked->destroyed, 2);
}

} // namespace

TEST(GroupingKeysTest, InlineCountSerializesAndMergesAcrossANullBoundary) {
    ObjectPool pool;
    const auto bigint = std::make_shared<DataTypeInt64>();
    const auto type = make_nullable(bigint);
    auto exprs = MockSlotRef::create_mock_contexts(type);
    std::vector<AggFnEvaluator*> evaluators {create_agg_fn(pool, "count", {}, bigint, false)};
    const std::vector<size_t> offsets {0};
    std::vector<AggregateDataPtr> values;
    RuntimeProfile::Counter timer(TUnit::TIME_NS);
    RuntimeProfile::Counter rows(TUnit::UNIT);
    Arena arena;
    AggregatedDataVariants local;
    AggregatedDataVariants global;
    ASSERT_TRUE(init_hash_table_context(&local, {type}, grouping_hash_for_phase(true)).ok());
    ASSERT_TRUE(init_hash_table_context(&global, {type}, grouping_hash_for_phase(false)).ok());

    auto lookup = [&](AggregatedDataVariants& data) {
        return AggregateLookup {.data = data,
                                .compute_timer = &timer,
                                .emplace_timer = &timer,
                                .input_counter = &rows};
    };
    auto reader = [&](AggregatedDataVariants& data) {
        return AggregateGroupReader {.data = data,
                                     .source = AggregateGroupReader::Source::inline_count(),
                                     .key_exprs = exprs,
                                     .evaluators = evaluators,
                                     .offsets = offsets,
                                     .values = values,
                                     .iterate_timer = &timer,
                                     .insert_keys_timer = &timer,
                                     .insert_values_timer = &timer};
    };
    const auto input = ColumnHelper::create_nullable_column<DataTypeInt64>({4, 91, 4, 92, 93},
                                                                           {0, 1, 0, 1, 1});
    lookup(local).count(KeyInput({input.get()}), arena);
    const auto partial = reader(local);
    const auto merge = lookup(global);
    Block block;
    for (int batch = 0; batch < 2; ++batch) {
        EXPECT_EQ(partial.read(block, 1, block.mem_reuse(), nullptr), batch == 1);
        ASSERT_EQ(block.rows(), 1);
        const auto* key = block.get_by_position(0).column.get();
        const auto* counts = block.get_by_position(1).column.get();
        {
            const KeyInput columns({key});
            merge.count(columns, arena, counts);
            merge.count(columns, arena, counts);
        }
        block.clear_column_data();
    }

    MockRowDescriptor schema {{type, bigint}, &pool};
    Block output;
    EXPECT_TRUE(reader(global).read(output, 2, false, &schema));
    EXPECT_TRUE(ColumnHelper::block_equal(
            output,
            Block {ColumnHelper::create_nullable_column_with_name<DataTypeInt64>({4, 0}, {0, 1}),
                   ColumnHelper::create_column_with_name<DataTypeInt64>({4, 6})}));
}

TEST(GroupingKeysTest, StringSubtablesKeepOutputAndRowOrderAcrossBatches) {
    const std::vector<std::string> values {
            "12345678901234567", "a", "", "abc", "12345678", "123456789", std::string("a\0", 2)};
    Arena arena;
    StringKeyContext<AggregatedDataWithShortStringKey> context;
    AggregateDataContainer container(sizeof(StringRef), sizeof(UInt64));
    const std::vector<AggFnEvaluator*> evaluators;
    const std::vector<size_t> offsets;
    AggregateGroups groups {.arena = arena,
                            .evaluators = evaluators,
                            .offsets = offsets,
                            .state_size = sizeof(UInt64),
                            .alignment = alignof(UInt64),
                            .container = &container,
                            .limit = nullptr};
    {
        auto input = ColumnString::create();
        for (const auto& value : values) {
            input->insert_data(value.data(), value.size());
        }
        const KeyInput columns({input.get()});
        auto batch = context.prepare_keys(columns);
        batch.for_each_key(context.table(), [&](uint32_t row, auto insert) {
            auto* state = groups.get_or_create<StringRef>(columns, row, insert);
            *reinterpret_cast<UInt64*>(state) = row;
        });
    }
    ASSERT_EQ(container.total_count(), values.size());
    for (auto i = container.begin(); i != container.end(); ++i) {
        const auto row = *reinterpret_cast<const UInt64*>(i.get_aggregate_data());
        EXPECT_EQ(i.get_key<StringRef>().to_string(), values.at(row));
    }
    auto probe = ColumnString::create();
    for (const auto& value : values) {
        probe->insert_data(value.data(), value.size());
    }
    const KeyInput columns({probe.get()});
    const auto batch = context.prepare_keys(columns);
    batch.find_batch(context.table(), [&](uint32_t row, auto* slot) {
        ASSERT_NE(slot, nullptr);
        EXPECT_EQ(*reinterpret_cast<const UInt64*>(*slot), row);
        EXPECT_EQ(slot, batch.find(context.table(), row));
    });
}

} // namespace doris
