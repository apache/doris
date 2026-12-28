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

#include <arrow/array/builder_binary.h>
#include <cctz/time_zone.h>
#include <gtest/gtest.h>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "core/arena.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_fixed_length_object.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_fixed_length_object.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/field.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/vectorized_agg_fn.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/column_writer.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/unaligned.h"

namespace doris::segment_v2::packed_state_test {

constexpr int OLD_VERSION = USE_PACKED_AGG_STATE_VERSION - 1;

DataTypeAggState state_type(const std::string& name) {
    return DataTypeAggState({std::make_shared<DataTypeInt64>()}, false, name, OLD_VERSION, nullptr);
}

MutableColumnPtr make_states(const DataTypeAggState& type, size_t rows) {
    auto input = ColumnInt64::create();
    for (size_t i = 0; i < rows; ++i) {
        input->insert_value(static_cast<int64_t>(i) - 40);
    }
    const IColumn* columns[] = {input.get()};
    auto result = type.create_column();
    Arena arena;
    type.get_nested_function()->streaming_agg_serialize_to_column(columns, result, rows, arena);
    return result;
}

TEST(PackedAggStateTest, LegacyBytesAndMerge) {
    for (const auto* name : {"min", "max", "any", "avg"}) {
        SCOPED_TRACE(name);
        const auto type = state_type(name);
        const auto fn = type.get_nested_function();
        const bool avg = type.get_function_name() == "avg";
        const size_t width = avg ? 24 : 9;
        ASSERT_EQ(width, fn->size_of_data());
        const auto packed = make_states(type, 3);
        // Independent fixtures: the old MIN/MAX value starts at byte 8, and AVG
        // has eight trailing padding bytes. Padding is not necessarily zero.
        PValues old;
        for (int64_t value = -40; value < -37; ++value) {
            std::string row(avg ? 32 : 16, '\x5a');
            if (avg) {
                unaligned_store<Int128>(row.data(), value);
                unaligned_store<uint64_t>(row.data() + 16, 1);
            } else {
                row[0] = 1;
                unaligned_store<int64_t>(row.data() + 8, value);
            }
            old.add_string_value(row);
        }
        auto decoded = type.create_column();
        auto serde = type.get_serde();
        ASSERT_TRUE(serde->read_column_from_pb(*decoded, old).ok());
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_EQ(packed->get_data_at(i), decoded->get_data_at(i));
        }
        arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(avg ? 32 : 16));
        for (const auto& value : old.string_value()) {
            ASSERT_TRUE(builder.Append(value.data()).ok());
        }
        std::shared_ptr<arrow::Array> arrow_values;
        ASSERT_TRUE(builder.Finish(&arrow_values).ok());
        auto from_arrow = type.create_column();
        ASSERT_TRUE(serde->read_column_from_arrow(*from_arrow, arrow_values.get(), 1, 3,
                                                  cctz::utc_time_zone())
                            .ok());
        ASSERT_EQ(2, from_arrow->size());
        EXPECT_EQ(packed->get_data_at(1), from_arrow->get_data_at(0));
        EXPECT_EQ(packed->get_data_at(2), from_arrow->get_data_at(1));

        auto repeated = type.create_column();
        Slice legacy(old.string_value(1));
        uint64_t read = 0;
        ASSERT_TRUE(
                serde->deserialize_column_from_fixed_json(*repeated, legacy, 3, &read, {}).ok());
        ASSERT_EQ(3, read);
        ASSERT_EQ(3, repeated->size());
        EXPECT_EQ(packed->get_data_at(1), repeated->get_data_at(2));

        PValues bad;
        bad.add_string_value("short");
        EXPECT_FALSE(serde->read_column_from_pb(*decoded, bad).ok());
        ASSERT_EQ(3, decoded->size());
        Arena arena;
        AggregateFunctionGuard state(fn.get());
        fn->deserialize_and_merge_from_column(state.data(), *decoded, arena);
        auto result = fn->get_return_type()->create_column();
        fn->insert_result_into(state.data(), *result);
        if (avg) {
            EXPECT_EQ(-39.0, assert_cast<const ColumnFloat64&>(*result).get_element(0));
        } else {
            EXPECT_EQ(type.get_function_name() == "max" ? -38 : -40,
                      assert_cast<const ColumnInt64&>(*result).get_element(0));
        }
    }
    for (const auto& arg :
         DataTypes {std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeFloat64>()}) {
        DataTypeAggState avg({arg}, false, "avg", OLD_VERSION, nullptr);
        EXPECT_EQ(16, avg.get_nested_function()->size_of_data());
        EXPECT_EQ(
                nullptr,
                assert_cast<const DataTypeFixedLengthObject&>(*avg.get_serialized_type()).layout());
    }
}

TEST(PackedAggStateTest, TypedBlockAndOpaqueIntermediate) {
    for (const auto* name : {"max", "avg"}) {
        const auto type = state_type(name);
        const auto fn = type.get_nested_function();
        for (int version : {9, OLD_VERSION, USE_PACKED_AGG_STATE_VERSION}) {
            SCOPED_TRACE(version);
            const bool legacy = version < USE_PACKED_AGG_STATE_VERSION;
            const size_t width =
                    legacy ? (type.get_function_name() == "avg" ? 32 : 16) : fn->size_of_data();
            for (bool constant : {false, true}) {
                auto source = make_states(type, constant ? 1 : 101);
                if (constant) {
                    source = ColumnConst::create(std::move(source), 101);
                }
                // Include an odd number of rows over the streamvbyte threshold.
                const auto limit = type.get_uncompressed_serialized_bytes(*source, version);
                std::vector<char> bytes(limit + 64);
                const auto* end = type.serialize(*source, bytes.data(), version);
                ASSERT_LE(end - bytes.data(), limit);
                DataTypeFixedLengthObject opaque;
                auto raw = opaque.create_column();
                ASSERT_EQ(end, opaque.deserialize(bytes.data(), &raw, version));
                const auto first = raw->get_data_at(0);
                ASSERT_EQ(width, first.size);
                if (type.get_function_name() == "avg") {
                    EXPECT_EQ(-40, unaligned_load<Int128>(first.data));
                    EXPECT_EQ(1, unaligned_load<uint64_t>(first.data + 16));
                } else {
                    EXPECT_EQ(1, first.data[0]);
                    EXPECT_EQ(-40, unaligned_load<int64_t>(first.data + (legacy ? 8 : 1)));
                }
                if (!constant) {
                    EXPECT_EQ(width * 101, raw->byte_size());
                }
                auto restored = type.create_column();
                ASSERT_EQ(end, type.deserialize(bytes.data(), &restored, version));
                ASSERT_EQ(source->size(), restored->size());
                EXPECT_EQ(constant, is_column_const(*restored));
                for (size_t i = 0; i < source->size(); ++i) {
                    EXPECT_EQ(source->get_data_at(i), restored->get_data_at(i));
                }
            }

            AggFnEvaluator eval(false, false, false);
            eval._function = fn;
            eval.set_version(version);
            auto states = make_states(type, 3);
            Arena arena;
            AggregateFunctionGuard merged(fn.get());
            fn->deserialize_and_merge_from_column(merged.data(), *states, arena);
            auto output = eval.create_serialize_column();
            eval.serialize_without_key_to_column(merged.data(), *output);
            ASSERT_EQ(width, output->get_data_at(0).size);
            AggregateFunctionGuard restored(fn.get());
            eval.deserialize_and_merge_from_column(restored.data(), *output, arena);
            EXPECT_EQ(0, memcmp(merged.data(), restored.data(), fn->size_of_data()));
        }
    }
}

TEST(PackedAggStateTest, NullableExchangePreservesNullsAndWidth) {
    const auto arg = make_nullable(std::make_shared<DataTypeInt64>());
    DataTypeAggState persisted({arg}, true, "max", OLD_VERSION, nullptr);
    EXPECT_EQ(TYPE_STRING, persisted.get_serialized_type()->get_primitive_type());
    auto input = arg->create_column();
    input->insert(Field::create_field<TYPE_BIGINT>(int64_t {42}));
    const IColumn* columns[] = {input.get()};
    Arena arena;
    for (int version : {OLD_VERSION, USE_PACKED_AGG_STATE_VERSION}) {
        const auto fn = AggregateFunctionSimpleFactory::instance().get("max", {arg}, nullptr, true,
                                                                       version);
        ASSERT_NE(nullptr, fn);
        AggFnEvaluator eval(false, false, false);
        eval._function = fn;
        eval.set_version(version);
        AggregateFunctionGuard empty(fn.get());
        AggregateFunctionGuard value(fn.get());
        fn->add(value.data(), columns, 0, arena);
        auto output = eval.create_serialize_column();
        eval.serialize_to_column({empty.data(), value.data()}, 0, output, 2);
        Block block;
        block.insert({std::move(output), eval.get_serialized_type(), "state"});
        PBlock wire;
        size_t bytes = 0;
        size_t compressed = 0;
        int64_t nanos = 0;
        ASSERT_TRUE(block.serialize(version, &wire, &bytes, &compressed, &nanos,
                                    CompressionTypePB::LZ4F)
                            .ok());
        Block received;
        ASSERT_TRUE(received.deserialize(wire, &bytes, &nanos).ok());
        const auto& states = *received.get_by_position(0).column;
        ASSERT_EQ(2, states.size());
        EXPECT_TRUE(states.is_null_at(0));
        EXPECT_FALSE(states.is_null_at(1));
        EXPECT_EQ(version == OLD_VERSION ? 16 : 9, states.get_data_at(1).size);
        AggregateFunctionGuard merged(fn.get());
        eval.deserialize_and_merge_from_column_range(merged.data(), states, 0, 1, arena);
        auto result = arg->create_column();
        fn->insert_result_into(merged.data(), *result);
        ASSERT_FALSE(result->is_null_at(0));
        EXPECT_EQ(42, assert_cast<const ColumnNullable&>(*result).get_nested_column().get_int(0));
    }
}

void check_segment(EncodingTypePB encoding, bool packed, bool with_signature,
                   bool nullable = false) {
    test::ScopedTempDirectory dir("PackedAggStateTest");
    const auto path = (dir.path() / "column").string();
    const auto type = state_type("max");
    constexpr size_t rows = 101;
    auto states = make_states(type, rows);
    if (nullable) {
        auto nulls = ColumnUInt8::create();
        for (size_t i = 0; i < rows; ++i) {
            nulls->insert_value(i % 3 == 0);
        }
        states = ColumnNullable::create(std::move(states), std::move(nulls));
    }
    ColumnPB schema;
    schema.set_unique_id(0);
    schema.set_name("v");
    schema.set_type("AGG_STATE");
    schema.set_is_key(false);
    schema.set_is_nullable(nullable);
    schema.set_aggregation("max");
    schema.set_length(1);
    schema.set_result_is_nullable(false);
    schema.set_be_exec_version(OLD_VERSION);
    auto* argument = schema.add_children_columns();
    argument->set_unique_id(1);
    argument->set_name("arg");
    argument->set_type("BIGINT");
    argument->set_is_key(false);
    argument->set_is_nullable(false);
    argument->set_aggregation("NONE");
    argument->set_length(8);
    TabletColumn column;
    column.init_from_pb(schema);

    ColumnMetaPB meta;
    meta.set_column_id(0);
    meta.set_unique_id(0);
    meta.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_AGG_STATE));
    meta.set_length(1);
    meta.set_encoding(encoding);
    meta.set_compression(CompressionTypePB::LZ4F);
    meta.set_is_nullable(nullable);
    meta.set_function_name("max");
    meta.set_result_is_nullable(false);
    meta.set_be_exec_version(OLD_VERSION);
    auto* arg = meta.add_children_columns();
    arg->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_BIGINT));
    arg->set_is_nullable(false);

    auto fs = io::global_local_filesystem();
    io::FileWriterPtr file;
    ASSERT_TRUE(fs->create_file(path, &file).ok());
    ColumnWriterOptions opts;
    opts.meta = &meta;
    opts.data_page_size = 128;
    test::set_config(config::enable_write_packed_agg_state, packed);
    std::unique_ptr<ColumnWriter> writer;
    ASSERT_TRUE(ColumnWriter::create(opts, &column, file.get(), &writer).ok());
    ASSERT_TRUE(writer->init().ok());
    ASSERT_TRUE(writer->append(*states, 0, 3).ok());
    test::set_config(config::enable_write_packed_agg_state, !packed);
    ASSERT_TRUE(writer->append(*states, 3, rows - 3).ok());
    ASSERT_TRUE(writer->finish().ok());
    ASSERT_TRUE(writer->write_data().ok());
    ASSERT_TRUE(writer->write_ordinal_index().ok());
    ASSERT_TRUE(file->close().ok());

    if (!with_signature) {
        meta.clear_function_name();
        meta.clear_children_columns();
    }
    io::FileReaderSPtr input;
    ASSERT_TRUE(fs->open_file(path, &input).ok());
    ColumnReaderOptions reader_opts;
    reader_opts.be_exec_version = USE_PACKED_AGG_STATE_VERSION;
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(ColumnReader::create(reader_opts, meta, rows, input, &reader).ok());
    OlapReaderStatistics stats;
    ColumnIteratorOptions iter_opts;
    iter_opts.stats = &stats;
    iter_opts.file_reader = input.get();
    iter_opts.use_page_cache = false;
    ColumnIteratorUPtr iter;
    ASSERT_TRUE(reader->new_iterator(&iter, &column).ok());
    ASSERT_TRUE(iter->init(iter_opts).ok());
    ASSERT_TRUE(iter->seek_to_ordinal(0).ok());
    using Format = FileColumnIterator::FixedObjectFormat;
    EXPECT_EQ(packed ? Format::PACKED : Format::LEGACY,
              static_cast<FileColumnIterator&>(*iter)._fixed_format);
    auto out = states->clone_empty();
    bool has_null = false;
    for (size_t count : {2UL, rows - 2}) {
        size_t n = count;
        ASSERT_TRUE(iter->next_batch(&n, out, &has_null).ok());
        ASSERT_EQ(n, count);
    }
    ASSERT_EQ(rows, out->size());
    for (size_t i = 0; i < rows; ++i) {
        ASSERT_EQ(states->is_null_at(i), out->is_null_at(i));
        if (!out->is_null_at(i)) {
            EXPECT_EQ(states->get_data_at(i), out->get_data_at(i));
        }
    }
    rowid_t ids[] {1, 3, 33, 68, 100};
    out->clear();
    ASSERT_TRUE(iter->read_by_rowids(ids, std::size(ids), out).ok());
    ASSERT_EQ(std::size(ids), out->size());
    for (size_t i = 0; i < std::size(ids); ++i) {
        ASSERT_EQ(states->is_null_at(ids[i]), out->is_null_at(i));
        if (!out->is_null_at(i)) {
            EXPECT_EQ(states->get_data_at(ids[i]), out->get_data_at(i));
        }
    }
}

TEST(PackedAggStateTest, SegmentFormatIsStableAcrossAppendsAndPages) {
    for (auto encoding : {PLAIN_ENCODING, PLAIN_ENCODING_V2, PLAIN_ENCODING_V3}) {
        SCOPED_TRACE(encoding);
        check_segment(encoding, false, true);
        check_segment(encoding, true, true);
    }
    check_segment(PLAIN_ENCODING, false, false);
    check_segment(PLAIN_ENCODING_V3, false, true, true);
    check_segment(PLAIN_ENCODING_V3, true, true, true);
}

} // namespace doris::segment_v2::packed_state_test
