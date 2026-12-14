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

#include "storage/segment/cast_column_reader.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_relation.h"
#include "core/data_type/data_type_string.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/null_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/segment/cast_column_iterator.h"

namespace doris::segment_v2 {
namespace {

class TestZoneMapColumnReader final : public ColumnReader {
public:
    TestZoneMapColumnReader(DataTypePtr data_type, ZoneMap segment_zone_map,
                            std::vector<ZoneMap> page_zone_maps)
            : _data_type(std::move(data_type)), _segment_zone_map(std::move(segment_zone_map)) {
        _page_zone_maps.reserve(page_zone_maps.size());
        for (const auto& zone_map : page_zone_maps) {
            ZoneMapPB proto;
            zone_map.to_proto(&proto, _data_type);
            _page_zone_maps.emplace_back(std::move(proto));
        }
    }

    bool has_zone_map() const override { return true; }

    Status get_segment_zone_map(ZoneMap* zone_map) const override {
        *zone_map = _segment_zone_map;
        return Status::OK();
    }

    Status get_page_zone_map_count(const ColumnIteratorOptions& /*iter_opts*/,
                                   size_t* count) override {
        ++_page_zone_map_reads;
        *count = _page_zone_maps.size();
        return Status::OK();
    }

    Status get_page_zone_map(size_t page_index, RowRange* rows, ZoneMap* zone_map) override {
        constexpr rowid_t kRowsPerPage = 10;
        *rows = RowRange(cast_set<rowid_t>(page_index) * kRowsPerPage,
                         cast_set<rowid_t>(page_index + 1) * kRowsPerPage);
        return ZoneMap::from_proto(_page_zone_maps.at(page_index), _data_type, *zone_map);
    }

    size_t page_zone_map_reads() const { return _page_zone_map_reads; }

private:
    DataTypePtr _data_type;
    ZoneMap _segment_zone_map;
    std::vector<ZoneMapPB> _page_zone_maps;
    size_t _page_zone_map_reads = 0;
};

class DummyColumnIterator final : public ColumnIterator {
public:
    Status seek_to_ordinal(ordinal_t) override { return Status::OK(); }
    ordinal_t get_current_ordinal() const override { return 0; }
};

template <PrimitiveType Type>
ZoneMap make_zone_map(typename PrimitiveTypeTraits<Type>::CppType min_value,
                      typename PrimitiveTypeTraits<Type>::CppType max_value) {
    ZoneMap zone_map;
    zone_map.min_value = Field::create_field<Type>(min_value);
    zone_map.max_value = Field::create_field<Type>(max_value);
    zone_map.has_not_null = true;
    return zone_map;
}

template <PredicateType Predicate>
std::shared_ptr<ColumnPredicate> make_int_column_predicate(Int32 value, bool opposite = false) {
    return create_comparison_predicate<Predicate>(0, "c", std::make_shared<DataTypeInt32>(),
                                                  Field::create_field<TYPE_INT>(value), opposite);
}

template <PredicateType Predicate>
std::shared_ptr<AndBlockColumnPredicate> make_int_predicate(Int32 value, bool opposite = false) {
    auto compound = AndBlockColumnPredicate::create_shared();
    compound->add_column_predicate(SingleColumnBlockPredicate::create_unique(
            make_int_column_predicate<Predicate>(value, opposite)));
    return compound;
}

template <PrimitiveType Type, PredicateType Predicate>
std::shared_ptr<ColumnPredicate> make_numeric_column_predicate(
        const DataTypePtr& data_type, typename PrimitiveTypeTraits<Type>::CppType value,
        bool opposite = false) {
    return create_comparison_predicate<Predicate>(
            0, "c", data_type, Field::create_field<Type>(std::move(value)), opposite);
}

template <PrimitiveType Type, PredicateType Predicate>
std::shared_ptr<AndBlockColumnPredicate> make_numeric_predicate(
        const DataTypePtr& data_type, typename PrimitiveTypeTraits<Type>::CppType value,
        bool opposite = false) {
    auto compound = AndBlockColumnPredicate::create_shared();
    compound->add_column_predicate(SingleColumnBlockPredicate::create_unique(
            make_numeric_column_predicate<Type, Predicate>(data_type, std::move(value), opposite)));
    return compound;
}

Status evaluate_page_row_ranges(
        ColumnReader* reader, const AndBlockColumnPredicate* col_predicates,
        const std::vector<std::shared_ptr<const ColumnPredicate>>* delete_predicates,
        RowRanges* row_ranges) {
    size_t num_pages = 0;
    RETURN_IF_ERROR(reader->get_page_zone_map_count({}, &num_pages));
    if (num_pages == 0) {
        return Status::OK();
    }
    RowRanges kept;
    for (size_t i = 0; i < num_pages; ++i) {
        RowRange page_range;
        ZoneMap zone_map;
        RETURN_IF_ERROR(reader->get_page_zone_map(i, &page_range, &zone_map));
        const auto result = col_predicates->evaluate_zonemap_filter(zone_map);
        if (result == ZoneMapFilterResult::kNoMatch) {
            continue;
        }
        bool deleted = false;
        if (delete_predicates != nullptr) {
            for (const auto& del_pred : *delete_predicates) {
                if (del_pred->evaluate_zonemap_filter(zone_map) == ZoneMapFilterResult::kNoMatch) {
                    deleted = true;
                    break;
                }
            }
        }
        if (!deleted) {
            kept.add(page_range);
        }
    }
    RowRanges::ranges_intersection(*row_ranges, kept, row_ranges);
    return Status::OK();
}

void expect_pages(const RowRanges& ranges, const std::vector<uint32_t>& page_indexes) {
    constexpr rowid_t kRowsPerPage = 10;
    RowRanges expected;
    for (uint32_t page_index : page_indexes) {
        expected.add(RowRange(page_index * kRowsPerPage, (page_index + 1) * kRowsPerPage));
    }
    ASSERT_EQ(ranges.range_size(), expected.range_size());
    for (size_t i = 0; i < expected.range_size(); ++i) {
        EXPECT_EQ(ranges.get_range_from(i), expected.get_range_from(i));
        EXPECT_EQ(ranges.get_range_to(i), expected.get_range_to(i));
    }
}

TEST(CastColumnReaderTest, TinyIntToIntUsesTargetTypedSegmentAndPageZoneMaps) {
    auto storage_type = std::make_shared<DataTypeInt8>();
    auto target_type = std::make_shared<DataTypeInt32>();
    auto inner = std::make_shared<TestZoneMapColumnReader>(
            storage_type, make_zone_map<TYPE_TINYINT>(-5, 5),
            std::vector<ZoneMap> {make_zone_map<TYPE_TINYINT>(-5, -1),
                                  make_zone_map<TYPE_TINYINT>(2, 5)});
    auto reader = std::make_shared<CastColumnReader>(inner, storage_type, target_type);

    ZoneMap segment_zone_map;
    ASSERT_TRUE(reader->get_segment_zone_map(&segment_zone_map).ok());
    EXPECT_EQ(segment_zone_map.min_value.get_type(), TYPE_INT);
    EXPECT_EQ(segment_zone_map.max_value.get_type(), TYPE_INT);
    EXPECT_EQ(segment_zone_map.min_value.get<TYPE_INT>(), -5);
    EXPECT_EQ(segment_zone_map.max_value.get<TYPE_INT>(), 5);

    auto eq_two = make_int_predicate<PredicateType::EQ>(2);
    EXPECT_EQ(eq_two->evaluate_zonemap_filter(segment_zone_map), ZoneMapFilterResult::kMayMatch);

    auto eq_one_hundred = make_int_predicate<PredicateType::EQ>(100);
    EXPECT_EQ(eq_one_hundred->evaluate_zonemap_filter(segment_zone_map),
              ZoneMapFilterResult::kNoMatch);

    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(reader.get(), eq_two.get(), nullptr, &ranges).ok());
    ASSERT_EQ(ranges.range_size(), 1);
    EXPECT_EQ(ranges.get_range_from(0), 10);
    EXPECT_EQ(ranges.get_range_to(0), 20);

    auto lt_one_hundred = make_int_column_predicate<PredicateType::LT>(100);
    EXPECT_EQ(lt_one_hundred->evaluate_zonemap_filter(segment_zone_map),
              ZoneMapFilterResult::kAllMatch);

    // CastColumnIterator forwards page ZoneMap count and converted envelopes to CastColumnReader.
    CastColumnIterator cast_iter(std::make_unique<DummyColumnIterator>(), storage_type, target_type,
                                 reader);
    ASSERT_TRUE(cast_iter.init({}).ok());
    size_t page_count = 0;
    ASSERT_TRUE(cast_iter.get_page_zone_map_count(&page_count).ok());
    ASSERT_EQ(page_count, 2);
    RowRange second_page_rows;
    ZoneMap second_page_zm;
    ASSERT_TRUE(cast_iter.get_page_zone_map(1, &second_page_rows, &second_page_zm).ok());
    EXPECT_EQ(second_page_rows.from(), 10);
    EXPECT_EQ(second_page_rows.to(), 20);
    EXPECT_EQ(second_page_zm.min_value.get<TYPE_INT>(), 2);
    EXPECT_EQ(second_page_zm.max_value.get<TYPE_INT>(), 5);

    const size_t reads_before = inner->page_zone_map_reads();
    CastColumnIterator uncastable_iter(std::make_unique<DummyColumnIterator>(), storage_type,
                                       target_type, nullptr);
    ASSERT_TRUE(uncastable_iter.init({}).ok());
    ASSERT_TRUE(uncastable_iter.get_page_zone_map_count(&page_count).ok());
    EXPECT_EQ(page_count, 0);
    EXPECT_EQ(inner->page_zone_map_reads(), reads_before);
}

TEST(CastColumnReaderTest, CastedZoneMapPrunesImpossibleRangesAndEvaluatesOppositePredicates) {
    auto storage_type = std::make_shared<DataTypeInt16>();
    auto target_type = std::make_shared<DataTypeInt32>();
    auto segment_zone_map = make_zone_map<TYPE_SMALLINT>(20001, 30000);
    segment_zone_map.has_null = true;
    ZoneMap all_null_page;
    all_null_page.has_null = true;
    auto inner = std::make_shared<TestZoneMapColumnReader>(
            storage_type, std::move(segment_zone_map),
            std::vector<ZoneMap> {std::move(all_null_page),
                                  make_zone_map<TYPE_SMALLINT>(25001, 30000)});
    CastColumnReader reader(inner, storage_type, target_type);

    ZoneMap casted_segment_zm;
    ASSERT_TRUE(reader.get_segment_zone_map(&casted_segment_zm).ok());

    // 200000 exceeds the SMALLINT storage domain; only the widened envelope can express it.
    auto impossible = make_int_predicate<PredicateType::GT>(200000);
    EXPECT_EQ(impossible->evaluate_zonemap_filter(casted_segment_zm),
              ZoneMapFilterResult::kNoMatch);

    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(&reader, impossible.get(), nullptr, &ranges).ok());
    EXPECT_TRUE(ranges.is_empty());

    auto universal = make_int_predicate<PredicateType::LT>(200000);
    EXPECT_EQ(universal->evaluate_zonemap_filter(casted_segment_zm),
              ZoneMapFilterResult::kMayMatch);

    // Delete predicates carry opposite=true (keeping rows that do not satisfy DELETE WHERE).
    // Here DELETE WHERE c > 0 covers every non-null value on page 1, and page 0 is all-NULL so it
    // fails the query predicate c < 200000; nothing survives.
    std::vector<std::shared_ptr<const ColumnPredicate>> delete_predicates {
            make_int_column_predicate<PredicateType::GT>(0, true)};
    ranges = RowRanges::create_single(20);
    ASSERT_TRUE(
            evaluate_page_row_ranges(&reader, universal.get(), &delete_predicates, &ranges).ok());
    EXPECT_TRUE(ranges.is_empty());

    auto may_match = make_int_predicate<PredicateType::GT>(20000);
    EXPECT_EQ(may_match->evaluate_zonemap_filter(casted_segment_zm),
              ZoneMapFilterResult::kMayMatch);

    ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(&reader, may_match.get(), nullptr, &ranges).ok());
    EXPECT_EQ(ranges.count(), 10);

    // NOT (c > 200000) holds for every row in [20001, 30000] U {NULL}, so both the segment and
    // every page match.
    auto opposite = make_int_predicate<PredicateType::GT>(200000, true);
    EXPECT_EQ(opposite->evaluate_zonemap_filter(casted_segment_zm), ZoneMapFilterResult::kAllMatch);

    ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(&reader, opposite.get(), nullptr, &ranges).ok());
    EXPECT_EQ(ranges.count(), 20);
}

TEST(CastColumnReaderTest, WideningComparisonsPruneThroughCastedPageZoneMaps) {
    auto storage_type = std::make_shared<DataTypeInt16>();
    auto target_type = std::make_shared<DataTypeInt32>();
    ZoneMap segment_zone_map = make_zone_map<TYPE_SMALLINT>(-20, 20);
    segment_zone_map.has_null = true;
    ZoneMap all_null_page;
    all_null_page.has_null = true;
    auto inner = std::make_shared<TestZoneMapColumnReader>(
            storage_type, std::move(segment_zone_map),
            std::vector<ZoneMap> {make_zone_map<TYPE_SMALLINT>(-20, -1),
                                  make_zone_map<TYPE_SMALLINT>(0, 0),
                                  make_zone_map<TYPE_SMALLINT>(1, 20), std::move(all_null_page)});
    CastColumnReader reader(inner, storage_type, target_type);

    const auto expect_comparison_pages = [&](const auto& predicate,
                                             const std::vector<uint32_t>& page_indexes) {
        RowRanges ranges = RowRanges::create_single(40);
        ASSERT_TRUE(evaluate_page_row_ranges(&reader, predicate.get(), nullptr, &ranges).ok());
        expect_pages(ranges, page_indexes);
    };

    expect_comparison_pages(make_int_predicate<PredicateType::EQ>(0), {1});
    expect_comparison_pages(make_int_predicate<PredicateType::NE>(0), {0, 2});
    expect_comparison_pages(make_int_predicate<PredicateType::LT>(0), {0});
    expect_comparison_pages(make_int_predicate<PredicateType::LE>(0), {0, 1});
    expect_comparison_pages(make_int_predicate<PredicateType::GT>(0), {2});
    expect_comparison_pages(make_int_predicate<PredicateType::GE>(0), {1, 2});
}

TEST(CastColumnReaderTest, NullPredicateEvaluatesAgainstCastedZoneMap) {
    auto storage_type = std::make_shared<DataTypeInt16>();
    auto target_type = std::make_shared<DataTypeInt32>();
    ZoneMap segment_zone_map = make_zone_map<TYPE_SMALLINT>(1, 10);
    segment_zone_map.has_null = true;
    ZoneMap nullable_page = make_zone_map<TYPE_SMALLINT>(1, 10);
    nullable_page.has_null = true;
    auto inner = std::make_shared<TestZoneMapColumnReader>(
            storage_type, std::move(segment_zone_map),
            std::vector<ZoneMap> {std::move(nullable_page), make_zone_map<TYPE_SMALLINT>(1, 10)});
    CastColumnReader reader(inner, storage_type, target_type);
    const size_t initial_cast_count = reader.zone_map_cast_count_for_test();

    auto is_null = AndBlockColumnPredicate::create_shared();
    is_null->add_column_predicate(SingleColumnBlockPredicate::create_unique(
            NullPredicate::create_shared(0, "c", true, TYPE_INT)));

    ZoneMap casted_segment_zm;
    ASSERT_TRUE(reader.get_segment_zone_map(&casted_segment_zm).ok());
    EXPECT_EQ(is_null->evaluate_zonemap_filter(casted_segment_zm), ZoneMapFilterResult::kMayMatch);
    EXPECT_GT(reader.zone_map_cast_count_for_test(), initial_cast_count);

    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(&reader, is_null.get(), nullptr, &ranges).ok());
    expect_pages(ranges, {0});
    EXPECT_GT(reader.zone_map_cast_count_for_test(), initial_cast_count + 1);
}

TEST(CastColumnReaderTest, RejectsNonMonotonicStringToIntZoneMapCast) {
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeString>(),
                                                     std::make_shared<DataTypeInt32>()));
}

TEST(CastColumnReaderTest, SupportsWrapperWideningAndCastsWithinNumericFamilies) {
    // A wrapper-only difference keeps the endpoint values and is always convertible, for
    // non-numeric value types too. The reverse direction removes nullability and refuses.
    EXPECT_TRUE(CastColumnReader::can_cast_zone_map(
            std::make_shared<DataTypeInt32>(), make_nullable(std::make_shared<DataTypeInt32>())));
    EXPECT_TRUE(CastColumnReader::can_cast_zone_map(
            std::make_shared<DataTypeString>(), make_nullable(std::make_shared<DataTypeString>())));
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(
            make_nullable(std::make_shared<DataTypeInt32>()), std::make_shared<DataTypeInt32>()));

    // Only a scalar has an ordered [min, max] to convert. A complex type is refused even when
    // just its wrapper differs, which the type relation alone would still allow.
    const auto int32_array =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>()));
    EXPECT_EQ(classify_type_relation(int32_array, make_nullable(int32_array)),
              TypeRelation::kNullableWidened);
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(int32_array, make_nullable(int32_array)));

    auto decimal32 = std::make_shared<DataTypeDecimal32>(9, 2);
    auto decimal64 = std::make_shared<DataTypeDecimal64>(18, 4);
    auto decimal128 = std::make_shared<DataTypeDecimal128>(38, 6);
    auto decimal256 = std::make_shared<DataTypeDecimal256>(76, 8);

    EXPECT_TRUE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeInt16>(),
                                                    std::make_shared<DataTypeInt64>()));
    EXPECT_TRUE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeFloat32>(),
                                                    std::make_shared<DataTypeFloat64>()));
    EXPECT_TRUE(CastColumnReader::can_cast_zone_map(decimal32, decimal64));
    EXPECT_TRUE(CastColumnReader::can_cast_zone_map(decimal128, decimal256));

    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeInt16>(),
                                                     std::make_shared<DataTypeFloat32>()));
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeFloat64>(),
                                                     std::make_shared<DataTypeInt32>()));
    EXPECT_FALSE(
            CastColumnReader::can_cast_zone_map(decimal64, std::make_shared<DataTypeFloat64>()));
    EXPECT_FALSE(
            CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeFloat64>(), decimal64));
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeInt64>(), decimal64));
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(decimal64, std::make_shared<DataTypeInt64>()));

    // Narrowing directions cannot produce a sound envelope and refuse zone-map casting; the
    // data path still narrows for narrowed variant subpaths through the generic cast.
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeInt64>(),
                                                     std::make_shared<DataTypeInt16>()));
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeFloat64>(),
                                                     std::make_shared<DataTypeFloat32>()));
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(decimal64, decimal32));
    // A scale or integer-digit shrink refuses even when the physical width grows.
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeDecimal64>(18, 4),
                                                     std::make_shared<DataTypeDecimal128>(20, 3)));
    EXPECT_FALSE(CastColumnReader::can_cast_zone_map(std::make_shared<DataTypeDecimal64>(18, 4),
                                                     std::make_shared<DataTypeDecimal128>(10, 6)));
}

TEST(CastColumnReaderTest, FloatAndDoubleCastsUseTargetTypedZoneMaps) {
    auto float_type = std::make_shared<DataTypeFloat32>();
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto widening_inner = std::make_shared<TestZoneMapColumnReader>(
            float_type, make_zone_map<TYPE_FLOAT>(-5.0F, 5.0F),
            std::vector<ZoneMap> {make_zone_map<TYPE_FLOAT>(-5.0F, -1.0F),
                                  make_zone_map<TYPE_FLOAT>(2.0F, 5.0F)});
    CastColumnReader widening_reader(widening_inner, float_type, double_type);

    ZoneMap widening_zone_map;
    ASSERT_TRUE(widening_reader.get_segment_zone_map(&widening_zone_map).ok());
    EXPECT_EQ(widening_zone_map.min_value.get_type(), TYPE_DOUBLE);
    EXPECT_EQ(widening_zone_map.max_value.get_type(), TYPE_DOUBLE);
    EXPECT_DOUBLE_EQ(widening_zone_map.min_value.get<TYPE_DOUBLE>(), -5.0);
    EXPECT_DOUBLE_EQ(widening_zone_map.max_value.get<TYPE_DOUBLE>(), 5.0);

    RowRanges ranges = RowRanges::create_single(20);
    auto eq_two = make_numeric_predicate<TYPE_DOUBLE, PredicateType::EQ>(double_type, 2.0);
    ASSERT_TRUE(evaluate_page_row_ranges(&widening_reader, eq_two.get(), nullptr, &ranges).ok());
    expect_pages(ranges, {1});
}

TEST(CastColumnReaderTest, DecimalWideningRescalesEndpoints) {
    auto storage_type = std::make_shared<DataTypeDecimal32>(5, 1);
    auto target_type = std::make_shared<DataTypeDecimal64>(10, 2);
    auto inner = std::make_shared<TestZoneMapColumnReader>(
            storage_type, make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(23)),
            std::vector<ZoneMap> {make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(12)),
                                  make_zone_map<TYPE_DECIMAL32>(Decimal32(23), Decimal32(23))});
    CastColumnReader reader(inner, storage_type, target_type);

    // 1.2 and 2.3 at scale 1 become 120 and 230 at scale 2.
    ZoneMap segment_zone_map;
    ASSERT_TRUE(reader.get_segment_zone_map(&segment_zone_map).ok());
    EXPECT_EQ(segment_zone_map.min_value.get_type(), TYPE_DECIMAL64);
    EXPECT_EQ(segment_zone_map.max_value.get_type(), TYPE_DECIMAL64);
    EXPECT_EQ(segment_zone_map.min_value.get<TYPE_DECIMAL64>(), Decimal64(120));
    EXPECT_EQ(segment_zone_map.max_value.get<TYPE_DECIMAL64>(), Decimal64(230));

    auto eq_one_point_two =
            make_numeric_predicate<TYPE_DECIMAL64, PredicateType::EQ>(target_type, Decimal64(120));
    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(evaluate_page_row_ranges(&reader, eq_one_point_two.get(), nullptr, &ranges).ok());
    expect_pages(ranges, {0});
}

TEST(CastColumnReaderTest, GenericDeleteZoneMapRequiresEveryCastedValueToMatch) {
    auto storage_type = std::make_shared<DataTypeDecimal32>(5, 1);
    auto target_type = std::make_shared<DataTypeDecimal64>(10, 2);
    ZoneMap page_with_null = make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(12));
    page_with_null.has_null = true;
    auto inner = std::make_shared<TestZoneMapColumnReader>(
            storage_type, make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(12)),
            std::vector<ZoneMap> {make_zone_map<TYPE_DECIMAL32>(Decimal32(12), Decimal32(12)),
                                  std::move(page_with_null)});
    CastColumnReader reader(inner, storage_type, target_type);

    // The fully valid page is provably covered by the delete condition; the nullable page is
    // retained because its NULL rows never satisfy the delete condition.
    auto eq_one_point_two =
            make_numeric_predicate<TYPE_DECIMAL64, PredicateType::EQ>(target_type, Decimal64(120));
    std::vector<std::shared_ptr<const ColumnPredicate>> delete_predicates {
            make_numeric_column_predicate<TYPE_DECIMAL64, PredicateType::EQ>(target_type,
                                                                             Decimal64(120), true)};
    RowRanges ranges = RowRanges::create_single(20);
    ASSERT_TRUE(
            evaluate_page_row_ranges(&reader, eq_one_point_two.get(), &delete_predicates, &ranges)
                    .ok());
    expect_pages(ranges, {1});
}

TEST(CastColumnReaderTest, WrapperOnlyDifferenceKeepsEndpointValues) {
    auto storage_type = std::make_shared<DataTypeString>();
    auto target_type = make_nullable(std::make_shared<DataTypeString>());
    ZoneMap zone_map;
    zone_map.min_value = Field::create_field<TYPE_STRING>(String("apple"));
    zone_map.max_value = Field::create_field<TYPE_STRING>(String("pear"));
    zone_map.has_not_null = true;
    auto inner = std::make_shared<TestZoneMapColumnReader>(storage_type, zone_map,
                                                           std::vector<ZoneMap> {zone_map});
    CastColumnReader reader(inner, storage_type, target_type);

    ZoneMap target_zone_map;
    ASSERT_TRUE(reader.get_segment_zone_map(&target_zone_map).ok());
    EXPECT_EQ(target_zone_map.min_value.get<TYPE_STRING>(), "apple");
    EXPECT_EQ(target_zone_map.max_value.get<TYPE_STRING>(), "pear");
    EXPECT_FALSE(target_zone_map.has_null);
    EXPECT_TRUE(target_zone_map.has_not_null);
}

TEST(CastColumnReaderTest, FloatingSpecialValuesFallBackConservatively) {
    auto storage_type = std::make_shared<DataTypeFloat32>();
    auto target_type = std::make_shared<DataTypeFloat64>();
    ZoneMap special_zone_map = make_zone_map<TYPE_FLOAT>(-1.0F, 1.0F);
    special_zone_map.has_negative_inf = true;
    special_zone_map.has_positive_inf = true;
    special_zone_map.has_nan = true;
    ZoneMap special_page_zone_map = special_zone_map;
    auto inner = std::make_shared<TestZoneMapColumnReader>(
            storage_type, std::move(special_zone_map),
            std::vector<ZoneMap> {std::move(special_page_zone_map)});
    CastColumnReader reader(inner, storage_type, target_type);

    ZoneMap target_zone_map;
    ASSERT_TRUE(reader.get_segment_zone_map(&target_zone_map).ok());
    EXPECT_TRUE(target_zone_map.pass_all);
    EXPECT_TRUE(target_zone_map.has_null);
    EXPECT_TRUE(target_zone_map.has_not_null);
    EXPECT_FALSE(target_zone_map.has_negative_inf);
    EXPECT_FALSE(target_zone_map.has_positive_inf);
    EXPECT_FALSE(target_zone_map.has_nan);

    auto eq_zero = make_numeric_predicate<TYPE_DOUBLE, PredicateType::EQ>(target_type, 0.0);
    RowRanges ranges = RowRanges::create_single(10);
    ASSERT_TRUE(evaluate_page_row_ranges(&reader, eq_zero.get(), nullptr, &ranges).ok());
    expect_pages(ranges, {0});
}

} // namespace
} // namespace doris::segment_v2
