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

#include <gen_cpp/segment_v2.pb.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/config.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "core/extended_types.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "core/value/decimalv2_value.h"
#include "core/value/timestamp_ns_value.h"
#include "core/value/timestamptz_value.h"
#include "core/value/uuid_value.h"
#include "core/value/vdatetime_value.h"
#include "exec/runtime_filter/runtime_filter_definitions.h"
#include "exprs/bitset_container.h"
#include "exprs/bloom_filter_func.h"
#include "exprs/create_predicate_function.h"
#include "exprs/expr_zonemap_filter.h"
#include "exprs/function/functions_comparison.h"
#include "exprs/function/like.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "exprs/hybrid_set.h"
#include "exprs/hybrid_set_min_max.h"
#include "exprs/vcompound_pred.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "storage/index/zone_map/zonemap_filter_result.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/predicate/accept_null_predicate.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/column_predicate.h"
#include "storage/predicate/like_column_predicate.h"
#include "storage/predicate/null_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/predicate/shared_predicate.h"
#include "storage/storage_layout.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/test_config.h"

namespace doris {
namespace {

using segment_v2::ColumnIndexMetaPB;
using segment_v2::ZoneMap;
using segment_v2::ZoneMapIndexReader;
using segment_v2::ZoneMapIndexWriter;

constexpr std::string_view kTestDir = "./ut_dir/predicate_zonemap_filter_test";
std::atomic<uint64_t> g_file_seq {0};

std::string next_index_file(std::string_view tag) {
    return std::string(kTestDir) + "/" + std::string(tag) + "_" +
           std::to_string(g_file_seq.fetch_add(1, std::memory_order_relaxed)) + ".zm";
}

void reset_test_dir() {
    const auto& fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->delete_directory(std::string(kTestDir)).ok());
    ASSERT_TRUE(fs->create_directory(std::string(kTestDir)).ok());
}

void cleanup_test_dir() {
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(std::string(kTestDir)).ok());
}

TabletColumn make_scalar_column(FieldType field_type, bool is_nullable, int32_t length = 4,
                                int precision = -1, int scale = 0) {
    TabletColumn col;
    col.set_unique_id(0);
    col.set_name("c");
    col.set_type(field_type);
    col.set_is_nullable(is_nullable);
    col.set_is_key(true);
    col.set_length(length);
    if (precision > 0) {
        col.set_precision(precision);
    }
    col.set_frac(scale);
    return col;
}

template <typename CppType>
struct PageSpec {
    std::vector<CppType> values;
    uint32_t null_count = 0;
    bool pass_all = false;
};

struct DiskZoneMapBundle {
    DataTypePtr storage_type;
    DataTypePtr predicate_type;
    ZoneMap segment;
    std::vector<ZoneMap> pages;
};

template <PrimitiveType PType>
void append_page_values(const TabletColumn& col, const DataTypePtr& non_null_type,
                        const std::vector<typename PrimitiveTypeTraits<PType>::CppType>& values,
                        ZoneMapIndexWriter* writer) {
    if (values.empty()) {
        return;
    }
    MutableColumnPtr column = non_null_type->create_column();
    for (const auto& v : values) {
        column->insert(Field::create_field<PType>(v));
    }
    StorageBuffers buffers;
    const uint8_t* raw = nullptr;
    if (col.type() == FieldType::OLAP_FIELD_TYPE_CHAR) {
        raw = StorageLayout<FieldType::OLAP_FIELD_TYPE_CHAR>::column_to_storage(
                *column, 0, column->size(), static_cast<size_t>(col.length()), nullptr, buffers);
    } else {
        raw = column_to_storage(col.type(), *column, 0, column->size(), buffers);
    }
    writer->add_values(raw, column->size());
}

// Writes a multi-page ZoneMap index file through ZoneMapIndexWriter and loads both the
// segment-level ZoneMap and every page-level ZoneMap back from disk via ZoneMapIndexReader
// and ZoneMap::from_proto.
template <PrimitiveType PType>
void write_and_load_zone_maps(
        const TabletColumn& col,
        const std::vector<PageSpec<typename PrimitiveTypeTraits<PType>::CppType>>& specs,
        std::string_view tag, DiskZoneMapBundle* out) {
    out->storage_type = DataTypeFactory::instance().create_data_type(col, col.is_nullable());
    out->predicate_type = remove_nullable(out->storage_type);

    std::unique_ptr<ZoneMapIndexWriter> writer;
    ASSERT_TRUE(ZoneMapIndexWriter::create(out->storage_type, &col, writer).ok());

    for (const auto& spec : specs) {
        append_page_values<PType>(col, out->predicate_type, spec.values, writer.get());
        if (spec.null_count > 0) {
            writer->add_nulls(spec.null_count);
        }
        if (spec.pass_all) {
            writer->invalid_page_zone_map();
        }
        ASSERT_TRUE(writer->flush().ok());
    }

    const std::string file_path = next_index_file(tag);
    const auto& fs = io::global_local_filesystem();
    ColumnIndexMetaPB index_meta;
    {
        io::FileWriterPtr file_writer;
        ASSERT_TRUE(fs->create_file(file_path, &file_writer).ok());
        ASSERT_TRUE(writer->finish(file_writer.get(), &index_meta).ok());
        ASSERT_TRUE(file_writer->close().ok());
    }

    ASSERT_TRUE(ZoneMap::from_proto(index_meta.zone_map_index().segment_zone_map(),
                                    out->storage_type, out->segment)
                        .ok());

    io::FileReaderSPtr file_reader;
    ASSERT_TRUE(fs->open_file(file_path, &file_reader).ok());
    ZoneMapIndexReader reader(file_reader, index_meta.zone_map_index().page_zone_maps());
    ASSERT_TRUE(reader.load(false, false).ok());
    ASSERT_EQ(specs.size(), reader.num_pages());

    out->pages.assign(reader.num_pages(), ZoneMap {});
    const auto& pbs = reader.page_zone_maps();
    for (size_t i = 0; i < pbs.size(); ++i) {
        ASSERT_TRUE(ZoneMap::from_proto(pbs[i], out->storage_type, out->pages[i]).ok());
    }
}

void expect_filter(ZoneMapFilterResult expected, const ColumnPredicate& pred, const ZoneMap& zone,
                   std::string_view label) {
    EXPECT_EQ(expected, pred.evaluate_zonemap_filter(zone))
            << label << " pred=" << pred.debug_string();
}

void expect_block_filter(ZoneMapFilterResult expected, const BlockColumnPredicate& pred,
                         const ZoneMap& zone, std::string_view label) {
    EXPECT_EQ(expected, pred.evaluate_zonemap_filter(zone)) << label;
}

void expect_result(ZoneMapFilterResult expected, ZoneMapFilterResult actual,
                   std::string_view label) {
    EXPECT_EQ(expected, actual) << label;
}

std::unique_ptr<SingleColumnBlockPredicate> wrap(const std::shared_ptr<ColumnPredicate>& pred) {
    return SingleColumnBlockPredicate::create_unique(pred);
}

template <PrimitiveType PType, PredicateType PT>
std::shared_ptr<ColumnPredicate> make_cmp_pred(
        const DataTypePtr& non_null_type, const typename PrimitiveTypeTraits<PType>::CppType& value,
        bool opposite = false) {
    if constexpr (is_string_type(PType)) {
        return create_comparison_predicate<PT>(0, "c", non_null_type,
                                               Field::create_field<TYPE_STRING>(value), opposite);
    } else {
        return create_comparison_predicate<PT>(0, "c", non_null_type,
                                               Field::create_field<PType>(value), opposite);
    }
}

template <PrimitiveType PType, PredicateType PT>
std::shared_ptr<ColumnPredicate> make_list_pred(
        const DataTypePtr& non_null_type,
        std::initializer_list<typename PrimitiveTypeTraits<PType>::CppType> values,
        bool opposite = false) {
    auto set = build_set<PType>();
    for (const auto& v : values) {
        if constexpr (is_string_type(PType)) {
            const StringRef ref(v.data(), v.size());
            set->insert(&ref);
        } else {
            set->insert(&v);
        }
    }
    return create_in_list_predicate<PT>(0, "c", non_null_type, set, opposite);
}

std::shared_ptr<ColumnPredicate> make_bf_pred(PrimitiveType ptype,
                                              const DataTypePtr& non_null_type) {
    auto filter = std::shared_ptr<BloomFilterFuncBase>(create_bloom_filter(ptype, false));
    RuntimeFilterParams params {.column_return_type = ptype, .bloom_filter_size = 64};
    filter->init_params(&params);
    EXPECT_TRUE(filter->init_with_fixed_length(3).ok());
    return create_bloom_filter_predicate(0, "c", non_null_type, filter);
}

ZoneMapEvalContext make_eval_ctx(const ZoneMap& zone, const DataTypePtr& storage_type) {
    ZoneMapEvalContext ctx;
    ZoneMapEvalContext::SlotZoneMap slot_zone {
            .data_type = storage_type,
            .zone_map = std::make_shared<ZoneMap>(zone),
    };
    ctx.slots.emplace(0, std::move(slot_zone));
    return ctx;
}

VExprSPtr make_slot_expr(const DataTypePtr& storage_type) {
    auto slot = std::make_shared<VSlotRef>();
    slot->set_node_type(TExprNodeType::SLOT_REF);
    slot->set_column_id(0);
    slot->data_type() = storage_type;
    return slot;
}

template <PrimitiveType PType>
VExprSPtr make_literal_expr(const DataTypePtr& non_null_type,
                            const typename PrimitiveTypeTraits<PType>::CppType& value) {
    if constexpr (is_string_type(PType)) {
        return VLiteral::create_shared(non_null_type, Field::create_field<TYPE_STRING>(value));
    } else {
        return VLiteral::create_shared(non_null_type, Field::create_field<PType>(value));
    }
}

TExprNode make_compound_node(TExprOpcode::type opcode, int num_children) {
    TExprNode node;
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_node_type(TExprNodeType::COMPOUND_PRED);
    node.__set_opcode(opcode);
    node.__set_num_children(num_children);
    node.__set_is_nullable(false);
    return node;
}

class FuncBoundExpr final : public VExpr {
public:
    FuncBoundExpr(FunctionBasePtr fn, VExprSPtrs args)
            : _fn(std::move(fn)), _args(std::move(args)) {
        _data_type = std::make_shared<DataTypeUInt8>();
    }
    const std::string& expr_name() const override { return _name; }
    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t,
                               ColumnPtr&) const override {
        return Status::InternalError("zonemap test only");
    }
    bool can_evaluate_zonemap_filter() const override {
        return _fn->can_evaluate_zonemap_filter(_args);
    }
    void collect_slot_column_ids(std::set<int>& column_ids) const override {
        for (const auto& arg : _args) {
            arg->collect_slot_column_ids(column_ids);
        }
    }
    ZoneMapFilterResult evaluate_zonemap_filter(const ZoneMapEvalContext& ctx) const override {
        return _fn->evaluate_zonemap_filter(ctx, _args);
    }

private:
    FunctionBasePtr _fn;
    VExprSPtrs _args;
    std::string _name = "func_bound_expr";
};

DateV2Value<DateV2ValueType> make_datev2(uint16_t y, uint8_t m, uint8_t d) {
    DateV2Value<DateV2ValueType> v;
    v.unchecked_set_time(y, m, d, 0, 0, 0, 0);
    return v;
}

DateV2Value<DateTimeV2ValueType> make_datetimev2(uint16_t y, uint8_t m, uint8_t d, uint8_t h,
                                                 uint8_t min, uint8_t s, uint32_t us) {
    DateV2Value<DateTimeV2ValueType> v;
    v.unchecked_set_time(y, m, d, h, min, s, us);
    return v;
}

// ============================================================================
// Type descriptors for all 24 ordered column types with >= 5 distinct values
// ============================================================================

struct TinyIntCase {
    static constexpr PrimitiveType kPType = TYPE_TINYINT;
    using CppType = int8_t;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_TINYINT, nullable, 1);
    }
    static std::array<CppType, 5> values() { return {-20, -10, 0, 10, 20}; }
};

struct SmallIntCase {
    static constexpr PrimitiveType kPType = TYPE_SMALLINT;
    using CppType = int16_t;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_SMALLINT, nullable, 2);
    }
    static std::array<CppType, 5> values() { return {-2000, -100, 0, 100, 2000}; }
};

struct IntCase {
    static constexpr PrimitiveType kPType = TYPE_INT;
    using CppType = int32_t;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_INT, nullable, 4);
    }
    static std::array<CppType, 5> values() { return {-200000, -1000, 0, 1000, 200000}; }
};

struct BigIntCase {
    static constexpr PrimitiveType kPType = TYPE_BIGINT;
    using CppType = int64_t;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_BIGINT, nullable, 8);
    }
    static std::array<CppType, 5> values() {
        return {-9000000000LL, -100000LL, 0LL, 100000LL, 9000000000LL};
    }
};

struct LargeIntCase {
    static constexpr PrimitiveType kPType = TYPE_LARGEINT;
    using CppType = int128_t;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_LARGEINT, nullable, 16);
    }
    static std::array<CppType, 5> values() {
        const auto hi = static_cast<int128_t>(1) << 70;
        const auto mid = static_cast<int128_t>(1) << 65;
        return {-hi, -mid, 0, mid, hi};
    }
};

struct FloatCase {
    static constexpr PrimitiveType kPType = TYPE_FLOAT;
    using CppType = float;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_FLOAT, nullable, 4);
    }
    static std::array<CppType, 5> values() { return {-12.5F, -1.25F, 0.0F, 1.25F, 12.5F}; }
};

struct DoubleCase {
    static constexpr PrimitiveType kPType = TYPE_DOUBLE;
    using CppType = double;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DOUBLE, nullable, 8);
    }
    static std::array<CppType, 5> values() { return {-1234.5, -10.25, 0.0, 10.25, 1234.5}; }
};

struct DecimalV2Case {
    static constexpr PrimitiveType kPType = TYPE_DECIMALV2;
    using CppType = DecimalV2Value;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DECIMAL, nullable, 12, 27, 9);
    }
    static std::array<CppType, 5> values() {
        return {DecimalV2Value(std::string_view("-20.5")),
                DecimalV2Value(std::string_view("-10.25")), DecimalV2Value(std::string_view("0")),
                DecimalV2Value(std::string_view("10.25")),
                DecimalV2Value(std::string_view("20.5"))};
    }
};

struct Decimal32Case {
    static constexpr PrimitiveType kPType = TYPE_DECIMAL32;
    using CppType = Decimal32;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DECIMAL32, nullable, 4, 9, 2);
    }
    static std::array<CppType, 5> values() {
        return {Decimal32(-2050), Decimal32(-1025), Decimal32(0), Decimal32(1025), Decimal32(2050)};
    }
};

struct Decimal64Case {
    static constexpr PrimitiveType kPType = TYPE_DECIMAL64;
    using CppType = Decimal64;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DECIMAL64, nullable, 8, 18, 4);
    }
    static std::array<CppType, 5> values() {
        return {Decimal64(-200050), Decimal64(-100025), Decimal64(0), Decimal64(100025),
                Decimal64(200050)};
    }
};

struct Decimal128ICase {
    static constexpr PrimitiveType kPType = TYPE_DECIMAL128I;
    using CppType = Decimal128V3;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DECIMAL128I, nullable, 16, 38, 6);
    }
    static std::array<CppType, 5> values() {
        const auto big = static_cast<int128_t>(1) << 50;
        return {Decimal128V3(-big), Decimal128V3(-1000025), Decimal128V3(0), Decimal128V3(1000025),
                Decimal128V3(big)};
    }
};

struct Decimal256Case {
    static constexpr PrimitiveType kPType = TYPE_DECIMAL256;
    using CppType = Decimal256;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DECIMAL256, nullable, 32, 76, 8);
    }
    static std::array<CppType, 5> values() {
        return {Decimal256(wide::Int256(-200000050)), Decimal256(wide::Int256(-100000025)),
                Decimal256(wide::Int256(0)), Decimal256(wide::Int256(100000025)),
                Decimal256(wide::Int256(200000050))};
    }
};

struct CharCase {
    static constexpr PrimitiveType kPType = TYPE_CHAR;
    using CppType = String;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_CHAR, nullable, 8);
    }
    static std::array<CppType, 5> values() { return {"aa", "cc", "ee", "gg", "ii"}; }
};

struct VarcharCase {
    static constexpr PrimitiveType kPType = TYPE_VARCHAR;
    using CppType = String;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_VARCHAR, nullable, 32);
    }
    static std::array<CppType, 5> values() { return {"alpha", "charlie", "echo", "golf", "india"}; }
};

struct StringCase {
    static constexpr PrimitiveType kPType = TYPE_STRING;
    using CppType = String;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_STRING, nullable, 65533);
    }
    static std::array<CppType, 5> values() { return {"s_01", "s_03", "s_05", "s_07", "s_09"}; }
};

struct DateV1Case {
    static constexpr PrimitiveType kPType = TYPE_DATE;
    using CppType = VecDateTimeValue;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DATE, nullable, 3);
    }
    static std::array<CppType, 5> values() {
        return {VecDateTimeValue(false, TIME_DATE, 0, 0, 0, 2024, 1, 5),
                VecDateTimeValue(false, TIME_DATE, 0, 0, 0, 2024, 2, 10),
                VecDateTimeValue(false, TIME_DATE, 0, 0, 0, 2024, 3, 15),
                VecDateTimeValue(false, TIME_DATE, 0, 0, 0, 2024, 4, 20),
                VecDateTimeValue(false, TIME_DATE, 0, 0, 0, 2024, 5, 25)};
    }
};

struct DateTimeV1Case {
    static constexpr PrimitiveType kPType = TYPE_DATETIME;
    using CppType = VecDateTimeValue;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DATETIME, nullable, 8);
    }
    static std::array<CppType, 5> values() {
        return {VecDateTimeValue(false, TIME_DATETIME, 1, 2, 3, 2024, 1, 5),
                VecDateTimeValue(false, TIME_DATETIME, 3, 4, 5, 2024, 2, 10),
                VecDateTimeValue(false, TIME_DATETIME, 5, 6, 7, 2024, 3, 15),
                VecDateTimeValue(false, TIME_DATETIME, 7, 8, 9, 2024, 4, 20),
                VecDateTimeValue(false, TIME_DATETIME, 9, 10, 11, 2024, 5, 25)};
    }
};

struct DateV2Case {
    static constexpr PrimitiveType kPType = TYPE_DATEV2;
    using CppType = DateV2Value<DateV2ValueType>;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DATEV2, nullable, 4);
    }
    static std::array<CppType, 5> values() {
        return {make_datev2(2024, 1, 5), make_datev2(2024, 2, 10), make_datev2(2024, 3, 15),
                make_datev2(2024, 4, 20), make_datev2(2024, 5, 25)};
    }
};

struct DateTimeV2Case {
    static constexpr PrimitiveType kPType = TYPE_DATETIMEV2;
    using CppType = DateV2Value<DateTimeV2ValueType>;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_DATETIMEV2, nullable, 8, -1, 6);
    }
    static std::array<CppType, 5> values() {
        return {make_datetimev2(2024, 1, 5, 1, 2, 3, 100000),
                make_datetimev2(2024, 2, 10, 3, 4, 5, 200000),
                make_datetimev2(2024, 3, 15, 5, 6, 7, 300000),
                make_datetimev2(2024, 4, 20, 7, 8, 9, 400000),
                make_datetimev2(2024, 5, 25, 9, 10, 11, 500000)};
    }
};

struct TimestampNsCase {
    static constexpr PrimitiveType kPType = TYPE_TIMESTAMP_NS;
    using CppType = TimeStampNsValue;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS, nullable, 8, -1, 9);
    }
    static std::array<CppType, 5> values() {
        return {TimeStampNsValue(-2000000005LL), TimeStampNsValue(-1000000001LL),
                TimeStampNsValue(0LL), TimeStampNsValue(1000000001LL),
                TimeStampNsValue(2000000005LL)};
    }
};

struct TimestampTzCase {
    static constexpr PrimitiveType kPType = TYPE_TIMESTAMPTZ;
    using CppType = TimestampTzValue;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ, nullable, 8, -1, 6);
    }
    static std::array<CppType, 5> values() {
        return {TimestampTzValue(make_datetimev2(2024, 1, 5, 1, 2, 3, 100000)),
                TimestampTzValue(make_datetimev2(2024, 2, 10, 3, 4, 5, 200000)),
                TimestampTzValue(make_datetimev2(2024, 3, 15, 5, 6, 7, 300000)),
                TimestampTzValue(make_datetimev2(2024, 4, 20, 7, 8, 9, 400000)),
                TimestampTzValue(make_datetimev2(2024, 5, 25, 9, 10, 11, 500000))};
    }
};

struct IPv4Case {
    static constexpr PrimitiveType kPType = TYPE_IPV4;
    using CppType = IPv4;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_IPV4, nullable, 4);
    }
    static std::array<CppType, 5> values() {
        return {0x0A000001U, 0x0A00000AU, 0x0A000014U, 0x0A00001EU, 0x0A000028U};
    }
};

struct IPv6Case {
    static constexpr PrimitiveType kPType = TYPE_IPV6;
    using CppType = IPv6;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_IPV6, nullable, 16);
    }
    static std::array<CppType, 5> values() {
        auto ip = [](uint64_t hi, uint64_t lo) { return (static_cast<IPv6>(hi) << 64) | lo; };
        return {ip(1, 10), ip(2, 20), ip(3, 30), ip(4, 40), ip(5, 50)};
    }
};

struct UUIDCase {
    static constexpr PrimitiveType kPType = TYPE_UUID;
    using CppType = UUIDValueType;
    static TabletColumn column(bool nullable) {
        return make_scalar_column(FieldType::OLAP_FIELD_TYPE_UUID, nullable, 16);
    }
    static std::array<CppType, 5> values() {
        return {UUIDValue::from_parts(1, 10), UUIDValue::from_parts(2, 20),
                UUIDValue::from_parts(3, 30), UUIDValue::from_parts(4, 40),
                UUIDValue::from_parts(5, 50)};
    }
};

enum PageIdx : size_t {
    kRangePage = 0,          // [v1, v3], non-null
    kSinglePage = 1,         // [v2, v2], non-null
    kGapPage = 2,            // [v1, v2], non-null (sits inside gap of {v0, v4} and {v0, v3})
    kRangeWithNullPage = 3,  // [v1, v3] + NULL
    kSingleWithNullPage = 4, // [v2, v2] + NULL
    kAllNullPage = 5,        // only NULLs
    kPassAllPage = 6,        // {v2} + invalid_page_zone_map()
};

template <typename Case>
void verify_plain_comparisons(const DiskZoneMapBundle& nullable_bundle,
                              const DiskZoneMapBundle& non_null_bundle) {
    constexpr PrimitiveType P = Case::kPType;
    const auto v = Case::values();
    const auto& dt = nullable_bundle.predicate_type;
    const auto& range = nullable_bundle.pages[kRangePage];
    const auto& single = nullable_bundle.pages[kSinglePage];
    const auto& seg = non_null_bundle.segment;

    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::EQ>(dt, v[0]),
                  range, "EQ below min");
    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::EQ>(dt, v[4]),
                  range, "EQ above max");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::EQ>(dt, v[2]),
                  range, "EQ inside range");
    expect_filter(ZoneMapFilterResult::kAllMatch, *make_cmp_pred<P, PredicateType::EQ>(dt, v[2]),
                  single, "EQ on single value");

    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::NE>(dt, v[2]),
                  single, "NE on single value");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::NE>(dt, v[2]),
                  range, "NE inside range");
    expect_filter(ZoneMapFilterResult::kAllMatch, *make_cmp_pred<P, PredicateType::NE>(dt, v[4]),
                  range, "NE outside range");
    expect_filter(ZoneMapFilterResult::kAllMatch, *make_cmp_pred<P, PredicateType::NE>(dt, v[0]),
                  seg, "NE outside non-null segment");

    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::LT>(dt, v[1]),
                  range, "LT at min");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::LT>(dt, v[3]),
                  range, "LT at max");
    expect_filter(ZoneMapFilterResult::kAllMatch, *make_cmp_pred<P, PredicateType::LT>(dt, v[4]),
                  seg, "LT above max on segment");

    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::LE>(dt, v[0]),
                  range, "LE below min");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::LE>(dt, v[1]),
                  range, "LE at min");
    expect_filter(ZoneMapFilterResult::kAllMatch, *make_cmp_pred<P, PredicateType::LE>(dt, v[3]),
                  range, "LE at max");

    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::GT>(dt, v[3]),
                  range, "GT at max");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::GT>(dt, v[1]),
                  range, "GT at min");
    expect_filter(ZoneMapFilterResult::kAllMatch, *make_cmp_pred<P, PredicateType::GT>(dt, v[0]),
                  range, "GT below min");

    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::GE>(dt, v[4]),
                  range, "GE above max");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::GE>(dt, v[3]),
                  range, "GE at max");
    expect_filter(ZoneMapFilterResult::kAllMatch, *make_cmp_pred<P, PredicateType::GE>(dt, v[1]),
                  seg, "GE at min on segment");
}

template <typename Case>
void verify_null_and_opposite_comparisons(const DiskZoneMapBundle& bundle) {
    constexpr PrimitiveType P = Case::kPType;
    const auto v = Case::values();
    const auto& dt = bundle.predicate_type;
    const auto& range = bundle.pages[kRangePage];
    const auto& single = bundle.pages[kSinglePage];
    const auto& range_null = bundle.pages[kRangeWithNullPage];
    const auto& single_null = bundle.pages[kSingleWithNullPage];
    const auto& all_null = bundle.pages[kAllNullPage];
    const auto& pass_all = bundle.pages[kPassAllPage];

    // NULL rows prevent kAllMatch for plain predicates while keeping kNoMatch intact.
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::EQ>(dt, v[2]),
                  single_null, "EQ single+null");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::NE>(dt, v[4]),
                  range_null, "NE outside+null");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::GE>(dt, v[1]),
                  bundle.segment, "GE covering+null segment");
    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::EQ>(dt, v[4]),
                  range_null, "EQ outside+null");
    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::EQ>(dt, v[2]),
                  all_null, "EQ all-null");
    expect_filter(ZoneMapFilterResult::kNoMatch, *make_cmp_pred<P, PredicateType::GE>(dt, v[0]),
                  all_null, "GE all-null");

    // Negated delete conditions swap kNoMatch and kAllMatch, and retain NULL rows.
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<P, PredicateType::EQ>(dt, v[4], true), range, "opp EQ outside");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<P, PredicateType::EQ>(dt, v[2], true), single, "opp EQ single");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<P, PredicateType::EQ>(dt, v[2], true), single_null,
                  "opp EQ single+null keeps NULLs");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<P, PredicateType::EQ>(dt, v[4], true), range_null,
                  "opp EQ outside+null");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<P, PredicateType::NE>(dt, v[2], true), single_null,
                  "opp NE single+null keeps all");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<P, PredicateType::LE>(dt, v[3], true), range, "opp LE covering");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<P, PredicateType::GT>(dt, v[3], true), range, "opp GT disjoint");

    // Invalidated pass_all pages are never judged.
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::EQ>(dt, v[2]),
                  pass_all, "pass_all EQ");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<P, PredicateType::EQ>(dt, v[2], true), pass_all,
                  "pass_all opp EQ");
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<P, PredicateType::NE>(dt, v[2]),
                  pass_all, "pass_all NE");
}

template <typename Case>
void verify_in_list_predicates(const DiskZoneMapBundle& bundle) {
    constexpr PrimitiveType P = Case::kPType;
    const auto v = Case::values();
    const auto& dt = bundle.predicate_type;
    const auto& range = bundle.pages[kRangePage];
    const auto& single = bundle.pages[kSinglePage];
    const auto& gap = bundle.pages[kGapPage];
    const auto& range_null = bundle.pages[kRangeWithNullPage];
    const auto& single_null = bundle.pages[kSingleWithNullPage];
    const auto& all_null = bundle.pages[kAllNullPage];
    const auto& pass_all = bundle.pages[kPassAllPage];

    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<P, PredicateType::IN_LIST>(dt, {v[0]}), range, "IN below");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<P, PredicateType::IN_LIST>(dt, {v[0], v[2]}), range,
                  "IN partial");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_list_pred<P, PredicateType::IN_LIST>(dt, {v[1], v[2]}), single,
                  "IN covering single");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<P, PredicateType::IN_LIST>(dt, {v[2]}), single_null,
                  "IN single+null");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<P, PredicateType::IN_LIST>(dt, {v[2]}), all_null, "IN all-null");

    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<P, PredicateType::NOT_IN_LIST>(dt, {v[1], v[2]}), single,
                  "NOT_IN single");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_list_pred<P, PredicateType::NOT_IN_LIST>(dt, {v[0]}), range,
                  "NOT_IN disjoint");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<P, PredicateType::NOT_IN_LIST>(dt, {v[0]}), range_null,
                  "NOT_IN disjoint+null");

    // Range probe in gap [v1, v2] against {v0, v4}: IN and delete NOT_IN probe; query NOT_IN skips.
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<P, PredicateType::IN_LIST>(dt, {v[0], v[4]}), gap,
                  "IN gap probe");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<P, PredicateType::NOT_IN_LIST>(dt, {v[0], v[4]}), gap,
                  "query NOT_IN skips gap probe");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<P, PredicateType::NOT_IN_LIST>(dt, {v[0], v[4]}, true), gap,
                  "delete NOT_IN gap probe drops page");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_list_pred<P, PredicateType::IN_LIST>(dt, {v[0], v[4]}, true), range_null,
                  "delete IN gap+null keeps all");

    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<P, PredicateType::IN_LIST>(dt, {v[2]}), pass_all, "pass_all IN");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<P, PredicateType::NOT_IN_LIST>(dt, {v[2]}, true), pass_all,
                  "pass_all opp NOT_IN");
}

template <typename Case>
void verify_null_predicates(const DiskZoneMapBundle& nullable_bundle,
                            const DiskZoneMapBundle& non_null_bundle) {
    constexpr PrimitiveType P = Case::kPType;
    auto is_null = NullPredicate::create_shared(0, "c", true, P, false);
    auto is_not_null = NullPredicate::create_shared(0, "c", false, P, false);
    auto opp_is_null = NullPredicate::create_shared(0, "c", true, P, true);
    auto opp_is_not_null = NullPredicate::create_shared(0, "c", false, P, true);

    expect_filter(ZoneMapFilterResult::kNoMatch, *is_null, nullable_bundle.pages[kRangePage],
                  "IS NULL on non-null page");
    expect_filter(ZoneMapFilterResult::kAllMatch, *is_null, nullable_bundle.pages[kAllNullPage],
                  "IS NULL on all-null page");
    expect_filter(ZoneMapFilterResult::kMayMatch, *is_null,
                  nullable_bundle.pages[kRangeWithNullPage], "IS NULL on mixed page");
    expect_filter(ZoneMapFilterResult::kMayMatch, *is_null, nullable_bundle.pages[kPassAllPage],
                  "IS NULL on pass_all page");

    expect_filter(ZoneMapFilterResult::kAllMatch, *is_not_null, non_null_bundle.segment,
                  "IS NOT NULL on non-null segment");
    expect_filter(ZoneMapFilterResult::kNoMatch, *is_not_null, nullable_bundle.pages[kAllNullPage],
                  "IS NOT NULL on all-null page");
    expect_filter(ZoneMapFilterResult::kMayMatch, *is_not_null, nullable_bundle.segment,
                  "IS NOT NULL on mixed segment");
    expect_filter(ZoneMapFilterResult::kMayMatch, *is_not_null, nullable_bundle.pages[kPassAllPage],
                  "IS NOT NULL on pass_all page");

    expect_filter(ZoneMapFilterResult::kAllMatch, *opp_is_null, nullable_bundle.pages[kRangePage],
                  "opp IS NULL on non-null page");
    expect_filter(ZoneMapFilterResult::kNoMatch, *opp_is_null, nullable_bundle.pages[kAllNullPage],
                  "opp IS NULL on all-null page");
    expect_filter(ZoneMapFilterResult::kNoMatch, *opp_is_not_null,
                  nullable_bundle.pages[kRangePage], "opp IS NOT NULL on non-null page");
    expect_filter(ZoneMapFilterResult::kAllMatch, *opp_is_not_null,
                  nullable_bundle.pages[kAllNullPage], "opp IS NOT NULL on all-null page");
}

template <typename Case>
void verify_groups_and_wrappers(const DiskZoneMapBundle& bundle) {
    constexpr PrimitiveType P = Case::kPType;
    const auto v = Case::values();
    const auto& dt = bundle.predicate_type;
    const auto& range = bundle.pages[kRangePage];
    const auto& range_null = bundle.pages[kRangeWithNullPage];

    auto bf = make_bf_pred(P, dt);
    EXPECT_FALSE(bf->support_zonemap());
    expect_filter(ZoneMapFilterResult::kUnsupported, *bf, range, "BloomFilter unsupported");

    AndBlockColumnPredicate and_all;
    and_all.add_column_predicate(wrap(make_cmp_pred<P, PredicateType::GE>(dt, v[1])));
    and_all.add_column_predicate(wrap(make_cmp_pred<P, PredicateType::LE>(dt, v[3])));
    expect_block_filter(ZoneMapFilterResult::kAllMatch, and_all, range, "AND kAllMatch");
    expect_block_filter(ZoneMapFilterResult::kMayMatch, and_all, range_null, "AND+null kMayMatch");

    AndBlockColumnPredicate and_with_bf;
    and_with_bf.add_column_predicate(wrap(make_cmp_pred<P, PredicateType::GE>(dt, v[1])));
    and_with_bf.add_column_predicate(wrap(bf));
    EXPECT_TRUE(and_with_bf.support_zonemap());
    expect_block_filter(ZoneMapFilterResult::kMayMatch, and_with_bf, range,
                        "AND with BF held at kMayMatch");

    AndBlockColumnPredicate bf_and_prune;
    bf_and_prune.add_column_predicate(wrap(bf));
    bf_and_prune.add_column_predicate(wrap(make_cmp_pred<P, PredicateType::GT>(dt, v[3])));
    expect_block_filter(ZoneMapFilterResult::kNoMatch, bf_and_prune, range,
                        "AND with BF still prunes");

    AndBlockColumnPredicate only_bf;
    only_bf.add_column_predicate(wrap(bf));
    EXPECT_FALSE(only_bf.support_zonemap());
    expect_block_filter(ZoneMapFilterResult::kMayMatch, only_bf, range,
                        "AND with only BF stays undecided");

    // OR groups span multiple columns and stay out of the single-column ZoneMap path.
    OrBlockColumnPredicate or_group;
    or_group.add_column_predicate(wrap(make_cmp_pred<P, PredicateType::GT>(dt, v[3])));
    EXPECT_FALSE(or_group.support_zonemap());

    auto shared = SharedPredicate::create_shared(0, "c");
    expect_filter(ZoneMapFilterResult::kMayMatch, *shared, range, "Shared unarmed");
    shared->set_nested(make_cmp_pred<P, PredicateType::LE>(dt, v[4]));
    expect_filter(ZoneMapFilterResult::kMayMatch, *shared, range, "Shared clamps kAllMatch");
    shared->set_nested(make_cmp_pred<P, PredicateType::LT>(dt, v[1]));
    expect_filter(ZoneMapFilterResult::kNoMatch, *shared, range, "Shared forwards kNoMatch");

    auto accept_null_prune =
            AcceptNullPredicate::create_shared(make_cmp_pred<P, PredicateType::LT>(dt, v[1]));
    expect_filter(ZoneMapFilterResult::kNoMatch, *accept_null_prune, range,
                  "AcceptNull prunes non-null");
    expect_filter(ZoneMapFilterResult::kMayMatch, *accept_null_prune, range_null,
                  "AcceptNull keeps nullable");
    auto accept_null_cover =
            AcceptNullPredicate::create_shared(make_cmp_pred<P, PredicateType::LE>(dt, v[3]));
    expect_filter(ZoneMapFilterResult::kAllMatch, *accept_null_cover, range,
                  "AcceptNull kAllMatch");
}

template <PrimitiveType PType>
std::pair<std::shared_ptr<HybridSetBase>, expr_zonemap::InZonemapMinMax> make_expr_set(
        const DataTypePtr& non_null_type,
        std::initializer_list<typename PrimitiveTypeTraits<PType>::CppType> items) {
    auto set = build_set<PType>();
    for (const auto& item : items) {
        if constexpr (is_string_type(PType)) {
            const StringRef ref(item.data(), item.size());
            set->insert(&ref);
        } else {
            set->insert(&item);
        }
    }
    expr_zonemap::InZonemapMinMax min_max;
    expr_zonemap::get_hybrid_set_min_max_for_zonemap_filter(set, non_null_type, min_max);
    return {std::move(set), std::move(min_max)};
}

template <typename Case>
void verify_expr_comparisons_on_disk(const DiskZoneMapBundle& bundle,
                                     const DiskZoneMapBundle& non_null_bundle) {
    constexpr PrimitiveType P = Case::kPType;
    const auto v = Case::values();
    const auto& st = bundle.storage_type;
    const auto& dt = bundle.predicate_type;
    auto slot = make_slot_expr(st);

    FunctionComparison<EqualsOp, NameEquals> eq;
    FunctionComparison<NotEqualsOp, NameNotEquals> ne;
    FunctionComparison<LessOp, NameLess> lt;
    FunctionComparison<LessOrEqualsOp, NameLessOrEquals> le;
    FunctionComparison<GreaterOp, NameGreater> gt;
    FunctionComparison<GreaterOrEqualsOp, NameGreaterOrEquals> ge;

    const auto range_ctx = make_eval_ctx(bundle.pages[kRangePage], st);
    const auto single_ctx = make_eval_ctx(bundle.pages[kSinglePage], st);
    const auto single_null_ctx = make_eval_ctx(bundle.pages[kSingleWithNullPage], st);
    const auto all_null_ctx = make_eval_ctx(bundle.pages[kAllNullPage], st);
    const auto pass_all_ctx = make_eval_ctx(bundle.pages[kPassAllPage], st);
    const auto seg_ctx = make_eval_ctx(non_null_bundle.segment, non_null_bundle.storage_type);
    auto seg_slot = make_slot_expr(non_null_bundle.storage_type);

    expect_result(ZoneMapFilterResult::kNoMatch,
                  eq.evaluate_zonemap_filter(range_ctx, {slot, make_literal_expr<P>(dt, v[4])}),
                  "expr EQ outside");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  eq.evaluate_zonemap_filter(single_ctx, {slot, make_literal_expr<P>(dt, v[2])}),
                  "expr EQ single");
    expect_result(
            ZoneMapFilterResult::kMayMatch,
            eq.evaluate_zonemap_filter(single_null_ctx, {slot, make_literal_expr<P>(dt, v[2])}),
            "expr EQ single+null");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  ne.evaluate_zonemap_filter(range_ctx, {slot, make_literal_expr<P>(dt, v[0])}),
                  "expr NE outside");
    expect_result(ZoneMapFilterResult::kNoMatch,
                  ne.evaluate_zonemap_filter(single_ctx, {slot, make_literal_expr<P>(dt, v[2])}),
                  "expr NE single");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  lt.evaluate_zonemap_filter(seg_ctx, {seg_slot, make_literal_expr<P>(dt, v[4])}),
                  "expr LT segment");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  le.evaluate_zonemap_filter(range_ctx, {slot, make_literal_expr<P>(dt, v[3])}),
                  "expr LE max");
    expect_result(ZoneMapFilterResult::kNoMatch,
                  gt.evaluate_zonemap_filter(range_ctx, {slot, make_literal_expr<P>(dt, v[3])}),
                  "expr GT max");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  ge.evaluate_zonemap_filter(range_ctx, {make_literal_expr<P>(dt, v[3]), slot}),
                  "expr literal>=slot");
    expect_result(ZoneMapFilterResult::kNoMatch,
                  eq.evaluate_zonemap_filter(all_null_ctx, {slot, make_literal_expr<P>(dt, v[2])}),
                  "expr EQ all-null");
    expect_result(ZoneMapFilterResult::kUnsupported,
                  eq.evaluate_zonemap_filter(pass_all_ctx, {slot, make_literal_expr<P>(dt, v[2])}),
                  "expr EQ pass_all");
}

template <typename Case>
void verify_expr_in_and_null_on_disk(const DiskZoneMapBundle& bundle) {
    constexpr PrimitiveType P = Case::kPType;
    const auto v = Case::values();
    const auto& st = bundle.storage_type;
    const auto& dt = bundle.predicate_type;
    auto slot = make_slot_expr(st);

    const auto range_ctx = make_eval_ctx(bundle.pages[kRangePage], st);
    const auto single_ctx = make_eval_ctx(bundle.pages[kSinglePage], st);
    const auto gap_ctx = make_eval_ctx(bundle.pages[kGapPage], st);
    const auto all_null_ctx = make_eval_ctx(bundle.pages[kAllNullPage], st);

    auto [gap_set, gap_mm] = make_expr_set<P>(dt, {v[0], v[4]});
    auto [disjoint_set, disjoint_mm] = make_expr_set<P>(dt, {v[0]});
    auto [single_set, single_mm] = make_expr_set<P>(dt, {v[2]});
    expect_result(ZoneMapFilterResult::kNoMatch,
                  expr_zonemap::eval_in_zonemap(gap_ctx, slot, false, gap_mm, *gap_set),
                  "expr IN gap");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  expr_zonemap::eval_in_zonemap(range_ctx, slot, true, disjoint_mm, *disjoint_set),
                  "expr NOT IN disjoint");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  expr_zonemap::eval_in_zonemap(single_ctx, slot, false, single_mm, *single_set),
                  "expr IN single");
    expect_result(ZoneMapFilterResult::kNoMatch,
                  expr_zonemap::eval_in_zonemap(single_ctx, slot, true, single_mm, *single_set),
                  "expr NOT IN single");

    expect_result(ZoneMapFilterResult::kNoMatch,
                  expr_zonemap::eval_null_zonemap(range_ctx, {slot}, true), "expr IS NULL");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  expr_zonemap::eval_null_zonemap(all_null_ctx, {slot}, true),
                  "expr IS NULL all-null");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  expr_zonemap::eval_null_zonemap(range_ctx, {slot}, false), "expr IS NOT NULL");
}

template <typename T>
class TypedRealZoneMapPredicateTest : public testing::Test {
protected:
    void SetUp() override {
        reset_test_dir();
        const auto v = T::values();
        const std::vector<PageSpec<typename T::CppType>> nullable_specs {
                {.values = {v[1], v[2], v[3]}},
                {.values = {v[2], v[2]}},
                {.values = {v[1], v[2]}},
                {.values = {v[1], v[3]}, .null_count = 1},
                {.values = {v[2]}, .null_count = 2},
                {.values = {}, .null_count = 3},
                {.values = {v[2]}, .null_count = 0, .pass_all = true},
        };
        write_and_load_zone_maps<T::kPType>(T::column(true), nullable_specs, "typed_nullable",
                                            &_nullable_bundle);

        const std::vector<PageSpec<typename T::CppType>> non_null_specs {
                {.values = {v[1], v[2]}},
                {.values = {v[2], v[3]}},
        };
        write_and_load_zone_maps<T::kPType>(T::column(false), non_null_specs, "typed_non_null",
                                            &_non_null_bundle);
    }

    void TearDown() override { cleanup_test_dir(); }

    DiskZoneMapBundle _nullable_bundle;
    DiskZoneMapBundle _non_null_bundle;
};

using OrderedZoneMapTypes =
        testing::Types<TinyIntCase, SmallIntCase, IntCase, BigIntCase, LargeIntCase, FloatCase,
                       DoubleCase, DecimalV2Case, Decimal32Case, Decimal64Case, Decimal128ICase,
                       Decimal256Case, CharCase, VarcharCase, StringCase, DateV1Case,
                       DateTimeV1Case, DateV2Case, DateTimeV2Case, TimestampNsCase, TimestampTzCase,
                       IPv4Case, IPv6Case, UUIDCase>;

TYPED_TEST_SUITE(TypedRealZoneMapPredicateTest, OrderedZoneMapTypes);

DORIS_TEST_SUITE_CONFIG(TypedRealZoneMapPredicateTest) {
    config::in_zonemap_point_check_threshold = 8192;
}

TYPED_TEST(TypedRealZoneMapPredicateTest, ComparisonAndOppositeOnRealDiskZoneMaps) {
    verify_plain_comparisons<TypeParam>(this->_nullable_bundle, this->_non_null_bundle);
    verify_null_and_opposite_comparisons<TypeParam>(this->_nullable_bundle);
}

TYPED_TEST(TypedRealZoneMapPredicateTest, InListAndNotInListOnRealDiskZoneMaps) {
    verify_in_list_predicates<TypeParam>(this->_nullable_bundle);
}

TYPED_TEST(TypedRealZoneMapPredicateTest, NullPredicatesOnRealDiskZoneMaps) {
    verify_null_predicates<TypeParam>(this->_nullable_bundle, this->_non_null_bundle);
}

TYPED_TEST(TypedRealZoneMapPredicateTest, BlockGroupsWrappersAndBloomFilterOnRealDiskZoneMaps) {
    verify_groups_and_wrappers<TypeParam>(this->_nullable_bundle);
}

TYPED_TEST(TypedRealZoneMapPredicateTest, ExprComparisonInAndNullOnRealDiskZoneMaps) {
    verify_expr_comparisons_on_disk<TypeParam>(this->_nullable_bundle, this->_non_null_bundle);
    verify_expr_in_and_null_on_disk<TypeParam>(this->_nullable_bundle);
}

// ============================================================================
// Dedicated tests for TYPE_BOOLEAN (25th type) and physical ZoneMap edge cases
// ============================================================================

class PredicateZoneMapFilterTest : public testing::Test {
protected:
    void SetUp() override { reset_test_dir(); }
    void TearDown() override { cleanup_test_dir(); }
};

DORIS_TEST_SUITE_CONFIG(PredicateZoneMapFilterTest) {
    config::in_zonemap_point_check_threshold = 8192;
}

void verify_boolean_comparisons(const DiskZoneMapBundle& b, const DiskZoneMapBundle& false_seg) {
    constexpr uint8_t kF = 0;
    constexpr uint8_t kT = 1;
    const auto& dt = b.predicate_type;

    // Pages: 0=[F,F], 1=[T,T], 2=[F,T], 3=[F,F]+NULL, 4=[T,T]+NULL, 5=all-NULL, 6=pass_all.
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kF), b.pages[0], "BOOL EQ F");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kT), false_seg.segment,
                  "BOOL EQ T on F segment");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kT), b.pages[2],
                  "BOOL EQ T on [F,T]");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::NE>(dt, kT), b.pages[1], "BOOL NE T");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::NE>(dt, kT), b.pages[0],
                  "BOOL NE T on [F,F]");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::LT>(dt, kT), b.pages[0], "BOOL LT T");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::LT>(dt, kT), b.pages[1],
                  "BOOL LT T on [T,T]");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::LE>(dt, kT), b.pages[2], "BOOL LE T");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::GT>(dt, kF), b.pages[1], "BOOL GT F");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::GT>(dt, kF), b.pages[0],
                  "BOOL GT F on [F,F]");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::GE>(dt, kF), b.pages[2], "BOOL GE F");

    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kF), b.pages[3],
                  "BOOL EQ F+null");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kF, true), b.pages[3],
                  "BOOL opp EQ F+null");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kT, true), b.pages[3],
                  "BOOL opp EQ T on [F,F]+null");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kT), b.pages[5],
                  "BOOL EQ all-null");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kT), b.pages[6],
                  "BOOL EQ pass_all");
}

void verify_boolean_in_null_and_groups(const DiskZoneMapBundle& b) {
    constexpr uint8_t kF = 0;
    constexpr uint8_t kT = 1;
    const auto& dt = b.predicate_type;

    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_list_pred<TYPE_BOOLEAN, PredicateType::IN_LIST>(dt, {kT}), b.pages[1],
                  "BOOL IN {T} on [T,T]");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<TYPE_BOOLEAN, PredicateType::IN_LIST>(dt, {kT}), b.pages[0],
                  "BOOL IN {T} on [F,F]");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<TYPE_BOOLEAN, PredicateType::IN_LIST>(dt, {kF, kT}), b.pages[2],
                  "BOOL IN {F,T} on [F,T]");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_list_pred<TYPE_BOOLEAN, PredicateType::NOT_IN_LIST>(dt, {kF}), b.pages[1],
                  "BOOL NOT_IN {F} on [T,T]");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<TYPE_BOOLEAN, PredicateType::IN_LIST>(dt, {kT}, true), b.pages[1],
                  "BOOL opp IN {T} on [T,T]");

    auto is_null = NullPredicate::create_shared(0, "c", true, TYPE_BOOLEAN, false);
    auto is_not_null = NullPredicate::create_shared(0, "c", false, TYPE_BOOLEAN, false);
    expect_filter(ZoneMapFilterResult::kNoMatch, *is_null, b.pages[0], "BOOL IS NULL non-null");
    expect_filter(ZoneMapFilterResult::kAllMatch, *is_null, b.pages[5], "BOOL IS NULL all-null");
    expect_filter(ZoneMapFilterResult::kMayMatch, *is_null, b.pages[4], "BOOL IS NULL mixed");
    expect_filter(ZoneMapFilterResult::kAllMatch, *is_not_null, b.pages[1], "BOOL IS NOT NULL");

    auto bf = make_bf_pred(TYPE_BOOLEAN, dt);
    EXPECT_FALSE(bf->support_zonemap());
    expect_filter(ZoneMapFilterResult::kUnsupported, *bf, b.pages[0], "BOOL BF unsupported");

    AndBlockColumnPredicate and_group;
    and_group.add_column_predicate(wrap(make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kT)));
    and_group.add_column_predicate(wrap(bf));
    expect_block_filter(ZoneMapFilterResult::kMayMatch, and_group, b.pages[1], "BOOL AND+BF");
    expect_block_filter(ZoneMapFilterResult::kNoMatch, and_group, b.pages[0], "BOOL AND+BF prune");

    auto accept_null = AcceptNullPredicate::create_shared(
            make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kT));
    expect_filter(ZoneMapFilterResult::kMayMatch, *accept_null, b.pages[3], "BOOL AcceptNull");
    auto shared = SharedPredicate::create_shared(0, "c");
    shared->set_nested(make_cmp_pred<TYPE_BOOLEAN, PredicateType::EQ>(dt, kT));
    expect_filter(ZoneMapFilterResult::kMayMatch, *shared, b.pages[1], "BOOL Shared clamps");
}

TEST_F(PredicateZoneMapFilterTest, BooleanRealDiskZoneMapsCoverAllPredicates) {
    constexpr uint8_t kF = 0;
    constexpr uint8_t kT = 1;
    const auto col = make_scalar_column(FieldType::OLAP_FIELD_TYPE_BOOL, true, 1);
    const std::vector<PageSpec<uint8_t>> specs {
            {.values = {kF, kF}},
            {.values = {kT, kT}},
            {.values = {kF, kT}},
            {.values = {kF}, .null_count = 1},
            {.values = {kT}, .null_count = 1},
            {.values = {}, .null_count = 2},
            {.values = {kT}, .null_count = 0, .pass_all = true},
    };
    DiskZoneMapBundle bundle;
    write_and_load_zone_maps<TYPE_BOOLEAN>(col, specs, "bool_nullable", &bundle);

    DiskZoneMapBundle false_seg;
    write_and_load_zone_maps<TYPE_BOOLEAN>(
            make_scalar_column(FieldType::OLAP_FIELD_TYPE_BOOL, false, 1),
            {{.values = {kF}}, {.values = {kF}}}, "bool_non_null", &false_seg);

    verify_boolean_comparisons(bundle, false_seg);
    verify_boolean_in_null_and_groups(bundle);

    auto slot = make_slot_expr(bundle.storage_type);
    const auto& dt = bundle.predicate_type;
    FunctionComparison<EqualsOp, NameEquals> eq;
    EXPECT_EQ(ZoneMapFilterResult::kAllMatch,
              eq.evaluate_zonemap_filter(make_eval_ctx(bundle.pages[1], bundle.storage_type),
                                         {slot, make_literal_expr<TYPE_BOOLEAN>(dt, kT)}));
    EXPECT_EQ(ZoneMapFilterResult::kNoMatch,
              eq.evaluate_zonemap_filter(make_eval_ctx(bundle.pages[0], bundle.storage_type),
                                         {slot, make_literal_expr<TYPE_BOOLEAN>(dt, kT)}));
    EXPECT_EQ(ZoneMapFilterResult::kAllMatch,
              expr_zonemap::eval_null_zonemap(make_eval_ctx(bundle.pages[5], bundle.storage_type),
                                              {slot}, true));
}

TEST_F(PredicateZoneMapFilterTest, ExprStartsWithCutStringsAndCompoundContextOnRealDiskZoneMaps) {
    const std::string max_prefix(1, static_cast<char>(0xff));
    const std::string cut_m(MAX_ZONE_MAP_INDEX_SIZE + 12, 'm');
    DiskZoneMapBundle b;
    write_and_load_zone_maps<TYPE_STRING>(
            make_scalar_column(FieldType::OLAP_FIELD_TYPE_STRING, true, 65533),
            {{.values = {"ab1", "ab9"}},
             {.values = {"ab1"}, .null_count = 1},
             {.values = {"ac", "az"}},
             {.values = {max_prefix + "a", max_prefix + "z"}},
             {.values = {cut_m}}},
            "expr_strings", &b);

    const auto& st = b.storage_type;
    const auto& dt = b.predicate_type;
    auto slot = make_slot_expr(st);
    auto starts_with = SimpleFunctionFactory::instance().get_function(
            "starts_with", ColumnsWithTypeAndName {{nullptr, dt, "slot"}, {nullptr, dt, "prefix"}},
            std::make_shared<DataTypeUInt8>());
    ASSERT_NE(starts_with, nullptr);

    const auto ab_args = VExprSPtrs {slot, make_literal_expr<TYPE_STRING>(dt, "ab")};
    expect_result(ZoneMapFilterResult::kAllMatch,
                  starts_with->evaluate_zonemap_filter(make_eval_ctx(b.pages[0], st), ab_args),
                  "starts_with kAllMatch");
    expect_result(ZoneMapFilterResult::kMayMatch,
                  starts_with->evaluate_zonemap_filter(make_eval_ctx(b.pages[1], st), ab_args),
                  "starts_with+null kMayMatch");
    expect_result(ZoneMapFilterResult::kNoMatch,
                  starts_with->evaluate_zonemap_filter(make_eval_ctx(b.pages[2], st), ab_args),
                  "starts_with kNoMatch");
    expect_result(ZoneMapFilterResult::kAllMatch,
                  starts_with->evaluate_zonemap_filter(
                          make_eval_ctx(b.pages[3], st),
                          {slot, make_literal_expr<TYPE_STRING>(dt, max_prefix)}),
                  "starts_with 0xff prefix");

    // Real cut string bounds on disk preserve closed-interval kAllMatch outside the truncated
    // prefix bucket while keeping values inside [prefix, prefix + 1) at kMayMatch.
    const auto cut_ctx = make_eval_ctx(b.pages[4], st);
    expect_result(ZoneMapFilterResult::kAllMatch,
                  starts_with->evaluate_zonemap_filter(
                          cut_ctx, {slot, make_literal_expr<TYPE_STRING>(dt, "m")}),
                  "starts_with short prefix on cut zone");
    expect_result(ZoneMapFilterResult::kMayMatch,
                  starts_with->evaluate_zonemap_filter(
                          cut_ctx, {slot, make_literal_expr<TYPE_STRING>(dt, cut_m)}),
                  "starts_with >512B prefix stays kMayMatch");
    auto ne_fn = std::make_shared<FunctionComparison<NotEqualsOp, NameNotEquals>>();
    expect_result(ZoneMapFilterResult::kAllMatch,
                  ne_fn->evaluate_zonemap_filter(cut_ctx,
                                                 {slot, make_literal_expr<TYPE_STRING>(dt, "aaa")}),
                  "NE outside cut zone");
    const std::string same_cut_prefix = std::string(MAX_ZONE_MAP_INDEX_SIZE, 'm') + "other";
    expect_result(ZoneMapFilterResult::kMayMatch,
                  ne_fn->evaluate_zonemap_filter(
                          cut_ctx, {slot, make_literal_expr<TYPE_STRING>(dt, same_cut_prefix)}),
                  "NE sharing 512B prefix stays kMayMatch");

    // VExprContext::evaluate_zonemap_filter marks kAllMatch conjuncts in always_true on real zones.
    auto always_true_ctx =
            VExprContext::create_shared(std::make_shared<FuncBoundExpr>(starts_with, ab_args));
    auto may_match_ctx = VExprContext::create_shared(std::make_shared<FuncBoundExpr>(
            starts_with, VExprSPtrs {slot, make_literal_expr<TYPE_STRING>(dt, "ab1")}));
    auto or_pred = std::make_shared<VCompoundPred>(make_compound_node(TExprOpcode::COMPOUND_OR, 2));
    or_pred->add_child(always_true_ctx->root());
    or_pred->add_child(may_match_ctx->root());

    std::vector<bool> always_true;
    expect_result(ZoneMapFilterResult::kMayMatch,
                  VExprContext::evaluate_zonemap_filter(
                          {always_true_ctx, may_match_ctx, VExprContext::create_shared(or_pred)},
                          make_eval_ctx(b.pages[0], st), &always_true),
                  "VExprContext mixed conjuncts");
    EXPECT_EQ((std::vector<bool> {true, false, true}), always_true);
}

template <PrimitiveType PType>
void verify_cut_string_type(FieldType field_type, int32_t col_len, std::string_view tag) {
    const std::string long_m(MAX_ZONE_MAP_INDEX_SIZE + 8, 'm');
    const std::string carry_ff =
            std::string(MAX_ZONE_MAP_INDEX_SIZE - 1, 'm') + std::string(1, '\xff') + "tail";
    const std::string all_ff(MAX_ZONE_MAP_INDEX_SIZE + 8, '\xff');

    DiskZoneMapBundle b;
    write_and_load_zone_maps<PType>(make_scalar_column(field_type, false, col_len),
                                    {{.values = {"short"}},
                                     {.values = {long_m}},
                                     {.values = {carry_ff}},
                                     {.values = {all_ff}}},
                                    tag, &b);
    const auto& dt = b.predicate_type;

    EXPECT_LT(b.pages[0].max_value.as_string_view().size(), MAX_ZONE_MAP_INDEX_SIZE);
    EXPECT_EQ(MAX_ZONE_MAP_INDEX_SIZE, b.pages[1].min_value.as_string_view().size());
    EXPECT_EQ(MAX_ZONE_MAP_INDEX_SIZE, b.pages[1].max_value.as_string_view().size());
    EXPECT_LT(b.pages[1].min_value, b.pages[1].max_value);
    // Carrying +1 across a trailing 0xff leaves a 512-byte max ending in 0x00, which
    // ZoneMap::from_proto marks pass_all to guard against wrapped bounds from older writers.
    EXPECT_TRUE(b.pages[2].pass_all);
    EXPECT_TRUE(b.pages[3].pass_all);

    // Short string page proves kAllMatch normally.
    expect_filter(ZoneMapFilterResult::kAllMatch, *make_cmp_pred<PType, PredicateType::NE>(dt, "a"),
                  b.pages[0], "short NE kAllMatch");

    // Non-0x00 cut string bounds form a valid [min, max] super-interval: predicates strictly
    // outside [min, max] prove kAllMatch (and opposite delete predicates prove kNoMatch to skip
    // whole deleted pages), while values sharing the 512-byte prefix stay kMayMatch.
    const std::string same_prefix = std::string(MAX_ZONE_MAP_INDEX_SIZE, 'm') + "other";
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<PType, PredicateType::GT>(dt, "aaa"), b.pages[1],
                  "cut GT outside kAllMatch");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<PType, PredicateType::LT>(dt, "zzz"), b.pages[1],
                  "cut LT outside kAllMatch");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<PType, PredicateType::NE>(dt, "aaa"), b.pages[1],
                  "cut NE outside kAllMatch");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<PType, PredicateType::LT>(dt, "zzz", true), b.pages[1],
                  "cut opposite LT skips deleted page");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<PType, PredicateType::GT>(dt, "aaa", true), b.pages[1],
                  "cut opposite GT skips deleted page");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<PType, PredicateType::EQ>(dt, "zzz", true), b.pages[1],
                  "cut opposite EQ outside kAllMatch");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_list_pred<PType, PredicateType::NOT_IN_LIST>(dt, {"aaa", "bbb"}),
                  b.pages[1], "cut NOT_IN below range kAllMatch");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<PType, PredicateType::NOT_IN_LIST>(dt, {"aaa", "zzz"}),
                  b.pages[1], "cut query NOT_IN gap skips point probe");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<PType, PredicateType::NOT_IN_LIST>(dt, {"aaa", "zzz"}, true),
                  b.pages[1], "cut opposite NOT_IN skips deleted page");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<PType, PredicateType::EQ>(dt, "aaa"), b.pages[1],
                  "cut EQ below prunes");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<PType, PredicateType::EQ>(dt, "zzz"), b.pages[1],
                  "cut EQ above prunes");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<PType, PredicateType::IN_LIST>(dt, {"aaa", "zzz"}), b.pages[1],
                  "cut IN outside prunes");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<PType, PredicateType::EQ>(dt, same_prefix), b.pages[1],
                  "cut EQ sharing 512B prefix stays kMayMatch");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<PType, PredicateType::NE>(dt, same_prefix), b.pages[1],
                  "cut NE sharing 512B prefix stays kMayMatch");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<PType, PredicateType::IN_LIST>(dt, {same_prefix}), b.pages[1],
                  "cut IN sharing 512B prefix stays kMayMatch");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<PType, PredicateType::NOT_IN_LIST>(dt, {same_prefix}), b.pages[1],
                  "cut NOT_IN sharing 512B prefix stays kMayMatch");

    // Both trailing-0xff carry (ends in 0x00) and all-0xff overflow turn into pass_all on load,
    // so nothing is pruned or proved on either page.
    for (size_t idx : {size_t {2}, size_t {3}}) {
        expect_filter(ZoneMapFilterResult::kMayMatch,
                      *make_cmp_pred<PType, PredicateType::EQ>(dt, "aaa"), b.pages[idx],
                      "0x00-ending cut max pass_all EQ");
        expect_filter(ZoneMapFilterResult::kMayMatch,
                      *make_cmp_pred<PType, PredicateType::LT>(dt, "zzz"), b.pages[idx],
                      "0x00-ending cut max pass_all LT");
        expect_filter(ZoneMapFilterResult::kMayMatch,
                      *make_cmp_pred<PType, PredicateType::LT>(dt, "zzz", true), b.pages[idx],
                      "0x00-ending cut max pass_all opposite LT");
    }
}

TEST_F(PredicateZoneMapFilterTest, CutStringsAndCarryOverflowAcrossCharVarcharAndString) {
    verify_cut_string_type<TYPE_CHAR>(FieldType::OLAP_FIELD_TYPE_CHAR, 600, "cut_char");
    verify_cut_string_type<TYPE_VARCHAR>(FieldType::OLAP_FIELD_TYPE_VARCHAR, 1024, "cut_varchar");
    verify_cut_string_type<TYPE_STRING>(FieldType::OLAP_FIELD_TYPE_STRING, 65533, "cut_string");
}

TEST_F(PredicateZoneMapFilterTest, EmbeddedNulStringsCharPaddingAndLikePredicateOnDisk) {
    const std::string a0a("a\0a", 3);
    const std::string a0b("a\0b", 3);
    const std::string a0y("a\0y", 3);
    const std::string a0z("a\0z", 3);

    DiskZoneMapBundle str_bundle;
    write_and_load_zone_maps<TYPE_VARCHAR>(
            make_scalar_column(FieldType::OLAP_FIELD_TYPE_VARCHAR, false, 16),
            {{.values = {a0b, a0y}}, {.values = {a0a}}}, "embedded_nul_varchar", &str_bundle);
    const auto& str_dt = str_bundle.predicate_type;

    auto nul_in = make_list_pred<TYPE_VARCHAR, PredicateType::IN_LIST>(str_dt, {a0a, a0z});
    expect_filter(ZoneMapFilterResult::kNoMatch, *nul_in, str_bundle.pages[0], "embedded NUL gap");
    expect_filter(ZoneMapFilterResult::kAllMatch, *nul_in, str_bundle.pages[1],
                  "embedded NUL match");
    auto cloned = nul_in->clone(1);
    expect_filter(ZoneMapFilterResult::kNoMatch, *cloned, str_bundle.pages[0], "cloned NUL gap");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<TYPE_VARCHAR, PredicateType::EQ>(str_dt, "a"), str_bundle.pages[1],
                  "embedded NUL not truncated to prefix");

    // CHAR(8) pads with trailing '\0' on write and strips trailing '\0' on ZoneMap::from_proto.
    DiskZoneMapBundle char_bundle;
    write_and_load_zone_maps<TYPE_CHAR>(
            make_scalar_column(FieldType::OLAP_FIELD_TYPE_CHAR, false, 8), {{.values = {"ab"}}},
            "char_pad", &char_bundle);
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<TYPE_CHAR, PredicateType::EQ>(char_bundle.predicate_type, "ab"),
                  char_bundle.pages[0], "CHAR unpadded EQ");

    // Real LikeColumnPredicate cannot read ZoneMaps and holds AND groups at kMayMatch.
    auto fn_ctx = FunctionContext::create_context(nullptr, std::make_shared<DataTypeUInt8>(), {});
    fn_ctx->set_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL,
                               std::make_shared<LikeState>());
    const std::string pattern = "a%";
    auto like_pred =
            LikeColumnPredicate::create_shared(false, 0, "c", fn_ctx.get(), StringRef(pattern));
    EXPECT_FALSE(like_pred->support_zonemap());
    expect_filter(ZoneMapFilterResult::kUnsupported, *like_pred, str_bundle.pages[1],
                  "LIKE unsupported");

    AndBlockColumnPredicate like_and_cover;
    like_and_cover.add_column_predicate(
            wrap(make_cmp_pred<TYPE_VARCHAR, PredicateType::EQ>(str_dt, a0a)));
    like_and_cover.add_column_predicate(wrap(like_pred));
    expect_block_filter(ZoneMapFilterResult::kMayMatch, like_and_cover, str_bundle.pages[1],
                        "AND with LIKE stays kMayMatch");
}

template <PrimitiveType PType>
void verify_floating_special_values(FieldType field_type, std::string_view tag) {
    using T = typename PrimitiveTypeTraits<PType>::CppType;
    const T nan = std::numeric_limits<T>::quiet_NaN();
    const T inf = std::numeric_limits<T>::infinity();

    // Pages: 0={10, 20, NaN}, 1={NaN} (reversed finite bounds -> pass_all),
    // 2={10, +Inf}, 3={-Inf, -10}, 4={+0.0}.
    DiskZoneMapBundle b;
    write_and_load_zone_maps<PType>(make_scalar_column(field_type, false, sizeof(T)),
                                    {{.values = {T {10}, T {20}, nan}},
                                     {.values = {nan}},
                                     {.values = {T {10}, inf}},
                                     {.values = {-inf, T {-10}}},
                                     {.values = {T {0.0}}}},
                                    tag, &b);
    const auto& dt = b.predicate_type;

    EXPECT_TRUE(b.pages[0].has_nan);
    EXPECT_FALSE(b.pages[0].pass_all);
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<PType, PredicateType::EQ>(dt, nan),
                  b.pages[0], "finite+NaN EQ NaN");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<PType, PredicateType::GT>(dt, T {5}), b.pages[0],
                  "finite+NaN GT 5");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<PType, PredicateType::LT>(dt, T {10}), b.pages[0],
                  "finite+NaN LT 10");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_list_pred<PType, PredicateType::IN_LIST>(dt, {T {2}, T {8}}), b.pages[0],
                  "finite+NaN IN below min");
    // ZoneMap::from_proto sets max_value = NaN, widening [10, 20] U {NaN} to [10, NaN].
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<PType, PredicateType::IN_LIST>(dt, {T {5}, T {30}}), b.pages[0],
                  "finite+NaN IN inside [10, NaN]");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_list_pred<PType, PredicateType::IN_LIST>(dt, {T {5}, nan}), b.pages[0],
                  "finite+NaN IN with NaN");

    // NaN-only page has no finite bounds, so ZoneMap::from_proto marks it pass_all.
    EXPECT_TRUE(b.pages[1].pass_all);
    expect_filter(ZoneMapFilterResult::kMayMatch, *make_cmp_pred<PType, PredicateType::EQ>(dt, nan),
                  b.pages[1], "only-NaN pass_all EQ");
    expect_filter(ZoneMapFilterResult::kMayMatch,
                  *make_cmp_pred<PType, PredicateType::LT>(dt, T {0}), b.pages[1],
                  "only-NaN pass_all LT");

    // +Inf and -Inf bounds.
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<PType, PredicateType::GE>(dt, T {10}), b.pages[2], "10..+Inf GE");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<PType, PredicateType::LT>(dt, T {10}), b.pages[2], "10..+Inf LT");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<PType, PredicateType::LE>(dt, T {-10}), b.pages[3],
                  "-Inf..-10 LE");
    expect_filter(ZoneMapFilterResult::kNoMatch,
                  *make_cmp_pred<PType, PredicateType::GT>(dt, T {-10}), b.pages[3],
                  "-Inf..-10 GT");

    // Signed zero equivalence (-0.0 == +0.0).
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_cmp_pred<PType, PredicateType::EQ>(dt, T {-0.0}), b.pages[4], "+0 EQ -0");
    expect_filter(ZoneMapFilterResult::kAllMatch,
                  *make_list_pred<PType, PredicateType::IN_LIST>(dt, {T {-0.0}, T {1.0}}),
                  b.pages[4], "+0 IN {-0, 1}");
}

TEST_F(PredicateZoneMapFilterTest, FloatingPointNaNInfinityAndSignedZeroOnRealDiskZoneMaps) {
    verify_floating_special_values<TYPE_FLOAT>(FieldType::OLAP_FIELD_TYPE_FLOAT, "float_special");
    verify_floating_special_values<TYPE_DOUBLE>(FieldType::OLAP_FIELD_TYPE_DOUBLE,
                                                "double_special");
}

TEST_F(PredicateZoneMapFilterTest, InListContainersThresholdAndEmptySetsOnRealDiskZoneMaps) {
    DiskZoneMapBundle int_bundle;
    write_and_load_zone_maps<TYPE_INT>(
            make_scalar_column(FieldType::OLAP_FIELD_TYPE_INT, true, 4),
            {{.values = {11, 29}}, {.values = {10, 10}}, {.values = {31, 40}}}, "in_containers_int",
            &int_bundle);
    const auto& int_dt = int_bundle.predicate_type;

    // FixedContainer<int32_t, 2> supports exact range probe.
    auto fixed_set = std::make_shared<HybridSet<TYPE_INT, FixedContainer<int32_t, 2>>>(false);
    for (int32_t v : {10, 30}) {
        fixed_set->insert(&v);
    }
    auto fixed_in =
            create_in_list_predicate<PredicateType::IN_LIST>(0, "c", int_dt, fixed_set, false);
    expect_filter(ZoneMapFilterResult::kNoMatch, *fixed_in, int_bundle.pages[0], "FixedSet gap");
    expect_filter(ZoneMapFilterResult::kAllMatch, *fixed_in, int_bundle.pages[1], "FixedSet exact");

    // Threshold controls whether gap point-check runs while keeping outer bounds and exact match.
    auto dyn_in = make_list_pred<TYPE_INT, PredicateType::IN_LIST>(int_dt, {10, 30});
    test::set_config(config::in_zonemap_point_check_threshold, 2);
    expect_filter(ZoneMapFilterResult::kNoMatch, *dyn_in, int_bundle.pages[0], "threshold=2 gap");
    test::set_config(config::in_zonemap_point_check_threshold, 1);
    expect_filter(ZoneMapFilterResult::kMayMatch, *dyn_in, int_bundle.pages[0], "threshold=1 gap");
    expect_filter(ZoneMapFilterResult::kNoMatch, *dyn_in, int_bundle.pages[2], "threshold=1 outer");
    expect_filter(ZoneMapFilterResult::kAllMatch, *dyn_in, int_bundle.pages[1],
                  "threshold=1 single");

    // Empty set and null-only set never match non-null pages.
    auto empty_set = build_set<TYPE_INT>();
    auto empty_in =
            create_in_list_predicate<PredicateType::IN_LIST>(0, "c", int_dt, empty_set, false);
    expect_filter(ZoneMapFilterResult::kNoMatch, *empty_in, int_bundle.pages[0], "empty IN");
    empty_set->insert(static_cast<const void*>(nullptr));
    auto null_only_in =
            create_in_list_predicate<PredicateType::IN_LIST>(0, "c", int_dt, empty_set, false);
    expect_filter(ZoneMapFilterResult::kNoMatch, *null_only_in, int_bundle.pages[0],
                  "null-only IN");

    // Dense BitSetContainer<int16_t> skips gap scan and uses [min, max] bounds only.
    DiskZoneMapBundle small_bundle;
    write_and_load_zone_maps<TYPE_SMALLINT>(
            make_scalar_column(FieldType::OLAP_FIELD_TYPE_SMALLINT, false, 2),
            {{.values = {11, 29}}, {.values = {31, 40}}, {.values = {10, 10}}}, "in_bitset_small",
            &small_bundle);
    auto bitset = std::make_shared<HybridSet<TYPE_SMALLINT, BitSetContainer<int16_t>>>(false);
    for (int16_t v : {10, 30}) {
        bitset->insert(&v);
    }
    auto bitset_in = create_in_list_predicate<PredicateType::IN_LIST>(
            0, "c", small_bundle.predicate_type, bitset, false);
    expect_filter(ZoneMapFilterResult::kMayMatch, *bitset_in, small_bundle.pages[0],
                  "BitSet skips gap");
    expect_filter(ZoneMapFilterResult::kNoMatch, *bitset_in, small_bundle.pages[1],
                  "BitSet outer prune");
    expect_filter(ZoneMapFilterResult::kAllMatch, *bitset_in, small_bundle.pages[2],
                  "BitSet single kAllMatch");
}

} // namespace
} // namespace doris
