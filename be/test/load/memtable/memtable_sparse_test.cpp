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

#include <algorithm>
#include <limits>
#include <numeric>
#include <optional>

#include "bvar/bvar.h"
#include "common/config.h"
#include "common/consts.h"
#include "common/object_pool.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/field.h"
#include "io/fs/local_file_system.h"
#include "load/delta_writer/delta_writer_context.h"
#include "load/memtable/memtable.h"
#include "load/memtable/memtable_flush_executor.h"
#include "load/memtable/memtable_writer.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"
#include "runtime/workload_management/resource_context.h"
#include "storage/iterators.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/comparison_predicate.h"
#include "storage/predicate/null_predicate.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/beta_rowset_writer.h"
#include "storage/rowset/beta_rowset_writer_v2.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset/unique_rowset_id_generator.h"
#include "storage/schema.h"
#include "storage/segment/column_iterator_options.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/row_ranges.h"
#include "storage/segment/segment.h"
#include "storage/sparse_flush_output.h"
#include "storage/storage_engine.h"
#include "storage/transform/block_transform.h"
#include "storage/utils.h"
#include "testutil/desc_tbl_builder.h"
#include "util/defer_op.h"
#include "util/jsonb/serialize.h"

namespace doris {

class MemTableSparseTest : public testing::Test {
protected:
    void SetUp() override {
        _old_enable = config::enable_sparse_memtable;
        _old_materialize_limit = config::sparse_memtable_materialize_limit_bytes;
        _old_max_rows = config::sparse_memtable_max_rows;

        _resource_ctx = ResourceContext::create_shared();
        _resource_ctx->memory_context()->set_mem_tracker(MemTrackerLimiter::create_shared(
                MemTrackerLimiter::Type::LOAD, "MemTableSparseTest"));
    }

    void TearDown() override {
        config::enable_sparse_memtable = _old_enable;
        config::sparse_memtable_materialize_limit_bytes = _old_materialize_limit;
        config::sparse_memtable_max_rows = _old_max_rows;
    }

    TabletSchemaPB create_schema_pb(KeysType keys_type, bool keyless = false) {
        TabletSchemaPB pb;
        pb.set_keys_type(keys_type);
        pb.set_num_short_key_columns(keyless ? 0 : 1);
        pb.set_num_rows_per_row_block(1024);
        pb.set_next_column_unique_id(4);

        auto* key = pb.add_column();
        key->set_unique_id(1);
        key->set_name("k");
        key->set_type("INT");
        key->set_is_key(!keyless);
        key->set_is_nullable(false);
        key->set_length(4);
        key->set_index_length(4);
        key->set_aggregation("NONE");

        auto* fixed = pb.add_column();
        fixed->set_unique_id(2);
        fixed->set_name("v_fixed");
        fixed->set_type("BIGINT");
        fixed->set_is_key(false);
        fixed->set_is_nullable(true);
        fixed->set_length(8);
        fixed->set_index_length(8);
        fixed->set_aggregation(keys_type == UNIQUE_KEYS ? "REPLACE" : "NONE");

        auto* string = pb.add_column();
        string->set_unique_id(3);
        string->set_name("v_string");
        string->set_type("STRING");
        string->set_is_key(false);
        string->set_is_nullable(true);
        string->set_length(64);
        string->set_index_length(16);
        string->set_aggregation(keys_type == UNIQUE_KEYS ? "REPLACE" : "NONE");

        return pb;
    }

    std::shared_ptr<TabletSchema> create_schema(KeysType keys_type, bool keyless = false) {
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(create_schema_pb(keys_type, keyless));
        return schema;
    }

    TupleDescriptor* create_tuple(bool with_sequence = false, bool with_row_lsn = false,
                                  bool with_row_store = false) {
        auto int_type = std::make_shared<DataTypeInt32>();
        auto bigint_type = std::make_shared<DataTypeInt64>();
        auto string_type = std::make_shared<DataTypeString>();
        DescriptorTblBuilder builder(&_pool);
        auto& tuple = builder.declare_tuple();
        tuple << std::make_tuple(int_type, "k")
              << std::make_tuple(std::make_shared<DataTypeNullable>(bigint_type), "v_fixed")
              << std::make_tuple(std::make_shared<DataTypeNullable>(string_type), "v_string");
        if (with_sequence) {
            tuple << std::make_tuple(make_nullable(bigint_type), SEQUENCE_COL);
        }
        if (with_row_lsn) {
            tuple << std::make_tuple(bigint_type, ROW_LSN_COL);
        }
        if (with_row_store) {
            tuple << std::make_tuple(string_type, BeConsts::ROW_STORE_COL);
        }
        return builder.build()->get_tuple_descriptor(0);
    }

    Block create_block(TupleDescriptor* tuple, size_t rows, size_t non_null_every,
                       bool duplicate_keys,
                       size_t dense_after = std::numeric_limits<size_t>::max()) {
        Block block;
        for (const auto* slot : tuple->slots()) {
            block.insert({slot->get_empty_mutable_column(), slot->type(), slot->col_name()});
        }
        return fill_block(std::move(block), rows, non_null_every, duplicate_keys, dense_after);
    }

    static Block fill_block(Block block, size_t rows, size_t non_null_every, bool duplicate_keys,
                            size_t dense_after = std::numeric_limits<size_t>::max()) {
        {
            auto column_guard = block.mutate_columns_scoped();
            auto& columns = column_guard.mutable_columns();
            auto& fixed = assert_cast<ColumnNullable&>(*columns[1]);
            auto& string = assert_cast<ColumnNullable&>(*columns[2]);
            for (size_t cid = 3; cid < columns.size(); ++cid) {
                columns[cid]->insert_many_defaults(rows);
            }
            for (size_t i = 0; i < rows; ++i) {
                const int32_t key = duplicate_keys ? static_cast<int32_t>(i % 7)
                                                   : static_cast<int32_t>(rows - i);
                columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                if (i >= dense_after || (non_null_every != 0 && i % non_null_every == 0)) {
                    const auto value = static_cast<int64_t>(i * 11);
                    fixed.insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
                    const std::string text = "value-" + std::to_string(i);
                    string.insert_data(text.data(), text.size());
                } else {
                    fixed.insert_default();
                    string.insert_default();
                }
            }
        }
        return block;
    }

    std::unique_ptr<Block> run(KeysType keys_type, const Block& input, bool enable_sparse,
                               MemTableStat* stat, bool* need_flush = nullptr,
                               size_t batch_size = 0, bool keyless = false) {
        config::enable_sparse_memtable = enable_sparse;
        auto* tuple = create_tuple();
        auto schema = create_schema(keys_type, keyless);
        SCOPED_ATTACH_TASK(_resource_ctx);
        MemTable memtable(1, schema, &tuple->slots(), tuple, keys_type == UNIQUE_KEYS, nullptr,
                          _resource_ctx);
        if (batch_size == 0) {
            batch_size = input.rows();
        }
        for (size_t offset = 0; offset < input.rows(); offset += batch_size) {
            const size_t rows_in_batch = std::min(batch_size, input.rows() - offset);
            DorisVector<uint32_t> rows(rows_in_batch);
            std::iota(rows.begin(), rows.end(), static_cast<uint32_t>(offset));
            auto status = memtable.insert(&input, TabletAddRowsPayload {.row_idxs = rows});
            EXPECT_TRUE(status.ok()) << status;
        }
        if (need_flush != nullptr) {
            *need_flush = memtable.need_flush();
        }
        MemTableFlushOutput flush_output;
        EXPECT_TRUE(memtable.to_flush_output(&flush_output).ok());
        if (flush_output.sparse_attachment != nullptr) {
            for (size_t cid = 0; cid < flush_output.block->columns(); ++cid) {
                if (!flush_output.sparse_attachment->has_column(cid)) {
                    continue;
                }
                MutableColumnPtr materialized;
                EXPECT_TRUE(flush_output.sparse_attachment
                                    ->materialize(cid, 0, flush_output.block->rows(),
                                                  *flush_output.block->get_by_position(cid).column,
                                                  &materialized)
                                    .ok());
                flush_output.block->get_by_position(cid).column = std::move(materialized);
            }
        }
        *stat += memtable.stat();
        return std::move(flush_output.block);
    }

    std::unique_ptr<Block> run_with_attachment(
            KeysType keys_type, const Block& input,
            std::shared_ptr<const SparseFlushOutput>* sparse_output, bool enable_sparse = true) {
        config::enable_sparse_memtable = enable_sparse;
        auto* tuple = create_tuple();
        auto schema = create_schema(keys_type);
        SCOPED_ATTACH_TASK(_resource_ctx);
        MemTable memtable(1, schema, &tuple->slots(), tuple, keys_type == UNIQUE_KEYS, nullptr,
                          _resource_ctx);
        DorisVector<uint32_t> rows(input.rows());
        std::iota(rows.begin(), rows.end(), 0);
        EXPECT_TRUE(memtable.insert(&input, TabletAddRowsPayload {.row_idxs = rows}).ok());
        MemTableFlushOutput output;
        EXPECT_TRUE(memtable.to_flush_output(&output).ok());
        *sparse_output = output.sparse_attachment;
        return std::move(output.block);
    }

    void expect_same(const Block& lhs, const Block& rhs) {
        ASSERT_EQ(lhs.columns(), rhs.columns());
        ASSERT_EQ(lhs.rows(), rhs.rows());
        for (size_t col = 0; col < lhs.columns(); ++col) {
            for (size_t row = 0; row < lhs.rows(); ++row) {
                EXPECT_EQ(lhs.get_by_position(col).column->compare_at(
                                  row, row, *rhs.get_by_position(col).column, -1),
                          0)
                        << "column=" << col << " row=" << row;
            }
        }
    }

    // The first batch has only NULL values. In the second batch the largest LSN
    // for each key belongs to a loser. For key 2 the largest sequence beats a
    // later row. Key 1 breaks a tie with a NULL value and key 3 ties on NULL.
    static Block create_duplicate_input(const TabletSchema& schema) {
        Block input = schema.create_storage_block();
        {
            auto guard = input.mutate_columns_scoped();
            auto& cols = guard.mutable_columns();
            for (int32_t key = kSparseMemtableSampleRows + 3; key >= 4; --key) {
                cols[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
            }
            for (size_t cid = 1; cid < cols.size(); ++cid) {
                cols[cid]->insert_many_defaults(kSparseMemtableSampleRows);
            }
            constexpr int32_t keys[] = {2, 1, 3, 2, 3, 1, 2, 1, 3};
            constexpr int64_t seq[] = {30, 0, 0, 40, 0, 7, 10, 7, 0};
            for (size_t i = 0; i < std::size(keys); ++i) {
                cols[0]->insert_data(reinterpret_cast<const char*>(&keys[i]), sizeof(keys[i]));
                if (i == 0 || i == 1 || i == 3 || i == 8) {
                    const int64_t value = i + 100;
                    cols[1]->insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
                } else {
                    cols[1]->insert_default();
                }
                if (i == 5 || i == 6 || i == 8) {
                    const auto text = std::to_string(i);
                    cols[2]->insert_data(text.data(), text.size());
                } else {
                    cols[2]->insert_default();
                }
                if (schema.has_sequence_col()) {
                    if (seq[i] == 0) {
                        cols[3]->insert_default();
                    } else {
                        cols[3]->insert_data(reinterpret_cast<const char*>(&seq[i]),
                                             sizeof(seq[i]));
                    }
                }
                cols[schema.row_lsn_col_idx()]->insert_default();
            }
        }
        return input;
    }

    static Status insert_duplicate_batches(MemTable& memtable, const Block& input) {
        for (size_t offset : {size_t {0}, kSparseMemtableSampleRows}) {
            TabletAddRowsPayload rows;
            rows.row_idxs.resize(std::min(kSparseMemtableSampleRows, input.rows() - offset));
            std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), offset);
            for (auto row : rows.row_idxs) {
                rows.allocated_lsns.push_back(input.rows() - row);
            }
            RETURN_IF_ERROR(memtable.insert(&input, rows));
        }
        return Status::OK();
    }

    static Block create_rollup_input(const std::vector<SlotDescriptor*>& slots) {
        Block input;
        for (const auto* slot : slots) {
            input.insert({slot->get_empty_mutable_column(), slot->type(), slot->col_name()});
        }
        {
            auto guard = input.mutate_columns_scoped();
            auto& columns = guard.mutable_columns();
            for (auto& column : columns) {
                column->insert_many_defaults(kSparseMemtableSampleRows - 2);
            }
            for (int32_t key : {2, 1}) {
                int64_t value = key * 10;
                columns[0]->insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
                columns[1]->insert_default();
                columns[2]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
            }
        }
        return input;
    }

    static void check_duplicate_stats(const MemTableStat& stat, int64_t merged_rows,
                                      bool fallback) {
        EXPECT_EQ(stat.merged_rows, merged_rows);
        if (fallback) {
            EXPECT_GT(stat.sparse_materialize_bytes, 0);
            EXPECT_EQ(stat.agg_times, 1);
        } else {
            EXPECT_EQ(stat.sparse_encoded_columns, 2);
            EXPECT_EQ(stat.sparse_materialize_bytes, 0);
            EXPECT_EQ(stat.agg_times, 0);
        }
    }

    static void check_winner_lsns(const MemTable& dense, const MemTable& sparse,
                                  const MemTableFlushOutput& actual, bool with_sequence) {
        ASSERT_EQ(actual.block->rows(), kSparseMemtableSampleRows + 3);
        ASSERT_EQ(sparse.allocated_lsns()->size(), actual.block->rows());
        EXPECT_EQ(*sparse.allocated_lsns(), *dense.allocated_lsns());
        EXPECT_EQ(sparse.allocated_lsns()->at(0), 8);
        EXPECT_EQ(sparse.allocated_lsns()->at(1), 9);
        EXPECT_EQ(sparse.allocated_lsns()->at(2), 7);
        EXPECT_FALSE(actual.sparse_attachment->has_column(3));
        EXPECT_FALSE(actual.sparse_attachment->has_column(4));
        // The stored row LSN follows the winner, even though the allocated
        // LSN sidecar has the maximum from the whole group.
        const auto& row_lsns = *actual.block->get_by_position(actual.block->columns() - 1).column;
        ASSERT_EQ(row_lsns.size(), actual.block->rows());
        EXPECT_EQ(row_lsns.get_int(1), with_sequence ? 6 : 3);
    }

    static void check_winner_column(MemTableFlushOutput& actual, size_t cid, size_t non_nulls) {
        ASSERT_TRUE(actual.sparse_attachment->has_column(cid));
        auto& column = actual.block->get_by_position(cid).column;
        EXPECT_EQ(column->size(), 0);
        const auto& sidecar = *actual.sparse_attachment->_columns[cid];
        EXPECT_EQ(sidecar.row_count, actual.block->rows());
        EXPECT_EQ(sidecar.values->size(), non_nulls);
        MutableColumnPtr materialized;
        ASSERT_TRUE(actual.sparse_attachment
                            ->materialize(cid, 0, actual.block->rows(), *column, &materialized)
                            .ok());
        column = std::move(materialized);
    }

    void check_winner_rows(const Block& dense, MemTableFlushOutput& actual, bool with_sequence) {
        const size_t fixed_values = with_sequence ? 2 : 1;
        const size_t string_values = with_sequence ? 1 : 2;
        ASSERT_NO_FATAL_FAILURE(check_winner_column(actual, 1, fixed_values));
        ASSERT_NO_FATAL_FAILURE(check_winner_column(actual, 2, string_values));
        ASSERT_NO_FATAL_FAILURE(expect_same(dense, *actual.block));
    }

    void check_unique_winners(bool with_sequence) {
        SCOPED_ATTACH_TASK(_resource_ctx);
        auto pb = create_schema_pb(UNIQUE_KEYS);
        if (with_sequence) {
            auto* sequence = pb.add_column();
            sequence->CopyFrom(pb.column(1));
            sequence->set_unique_id(4);
            sequence->set_name(SEQUENCE_COL);
            pb.set_sequence_col_idx(3);
        }
        auto* row_lsn = pb.add_column();
        row_lsn->CopyFrom(pb.column(1));
        row_lsn->set_name(ROW_LSN_COL);
        row_lsn->set_unique_id(pb.column_size());
        row_lsn->set_is_nullable(false);
        pb.set_row_lsn_col_idx(pb.column_size() - 1);
        pb.set_next_column_unique_id(pb.column_size() + 1);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        auto* tuple = create_tuple(with_sequence, /*with_row_lsn=*/true);
        auto input = create_duplicate_input(*schema);
        config::enable_sparse_memtable = false;
        MemTable dense(1, schema, &tuple->slots(), tuple, true, nullptr, _resource_ctx, true);
        config::enable_sparse_memtable = true;
        MemTable sparse(1, schema, &tuple->slots(), tuple, true, nullptr, _resource_ctx, true);
        ASSERT_TRUE(insert_duplicate_batches(dense, input).ok());
        ASSERT_TRUE(insert_duplicate_batches(sparse, input).ok());
        MemTableFlushOutput expected;
        MemTableFlushOutput actual;
        ASSERT_TRUE(dense.to_flush_output(&expected).ok());
        ASSERT_TRUE(sparse.to_flush_output(&actual).ok());
        ASSERT_NE(actual.sparse_attachment, nullptr);
        check_duplicate_stats(sparse.stat(), 6, /*fallback=*/false);
        ASSERT_NO_FATAL_FAILURE(check_winner_lsns(dense, sparse, actual, with_sequence));
        ASSERT_NO_FATAL_FAILURE(check_winner_rows(*expected.block, actual, with_sequence));
    }

    TabletSchemaSPtr create_hidden_row_store_schema(KeysType keys_type) {
        auto pb = create_schema_pb(keys_type);
        pb.set_store_row_column(false);
        auto* row_store = pb.add_column();
        row_store->CopyFrom(pb.column(2));
        row_store->set_unique_id(4);
        row_store->set_name(BeConsts::ROW_STORE_COL);
        row_store->set_visible(false);
        row_store->set_is_nullable(false);
        pb.set_next_column_unique_id(5);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        return schema;
    }

    static void insert_row_store_samples(const TabletSchema& schema, const Block& input,
                                         MemTable& dense, MemTable& memtable) {
        TabletAddRowsPayload rows;
        rows.row_idxs.resize(input.rows());
        std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), 0);
        ASSERT_TRUE(dense.insert(&input, rows).ok());
        ASSERT_TRUE(memtable.insert(&input, rows).ok());
        const bool mow = schema.keys_type() == UNIQUE_KEYS;
        if (mow) {
            // Replace key 2 with a value and key 1 with NULL after sampling.
            auto updates = fill_block(schema.create_storage_block(), 2, 2, false);
            TabletAddRowsPayload update_rows {.row_idxs = {0, 1}};
            ASSERT_TRUE(dense.insert(&updates, update_rows).ok());
            ASSERT_TRUE(memtable.insert(&updates, update_rows).ok());
        }
        EXPECT_EQ(memtable.sparse_flush_capability_for_test(mow ? 2 : 0).reason,
                  SparseFlushCapabilityReason::ROW_STORE);
        EXPECT_EQ(memtable.stat().sparse_candidate_columns, 0);
        EXPECT_EQ(memtable.stat().sparse_encoded_columns, 0);
        ASSERT_FALSE(memtable._enable_sparse);
    }

    void check_row_store_output(const TabletSchema& schema, size_t rows, const Block& expected,
                                const MemTableFlushOutput& actual) {
        ASSERT_EQ(actual.sparse_attachment, nullptr);
        ASSERT_EQ(actual.block->rows(), rows);
        ASSERT_EQ(actual.block->columns(), schema.num_columns());
        for (size_t cid = 0; cid < actual.block->columns(); ++cid) {
            ASSERT_EQ(actual.block->get_by_position(cid).column->size(), rows);
        }
        const bool mow = schema.keys_type() == UNIQUE_KEYS;
        const auto& fixed =
                assert_cast<const ColumnNullable&>(*actual.block->get_by_position(1).column);
        EXPECT_EQ(fixed.is_null_at(0), mow);
        EXPECT_EQ(fixed.is_null_at(1), !mow);
        ASSERT_NO_FATAL_FAILURE(expect_same(expected, *actual.block));
    }

    void check_row_store_jsonb(const TabletSchemaSPtr& schema, Block& block, Block& expected) {
        RowsetWriterContext writer;
        writer.tablet_schema = schema;
        writer.write_type = DataWriteType::TYPE_DIRECT;
        writer.enable_unique_key_merge_on_write = schema->keys_type() == UNIQUE_KEYS;
        segment_v2::TransformExecContext ctx;
        ctx.tablet_schema = schema;
        ctx.write_type = writer.write_type;
        ctx.rowset_ctx = &writer;
        ASSERT_TRUE(segment_v2::build_transform_chain(writer).apply(ctx, &block).ok());
        ASSERT_NE(ctx.derived_column.second, nullptr);
        ASSERT_EQ(ctx.derived_column.first, 3);
        ASSERT_NE(check_and_get_column<ColumnString>(*block.get_by_position(3).column), nullptr);
        ASSERT_TRUE(segment_v2::materialize_derived_columns(ctx.derived_column, &block).ok());
        const auto& jsonb = assert_cast<const ColumnString&>(*block.get_by_position(3).column);
        ASSERT_EQ(jsonb.size(), expected.rows());
        Block decoded = schema->create_storage_block({0, 1, 2});
        auto serdes = create_data_type_serdes(decoded.get_data_types());
        ASSERT_TRUE(JsonbSerializeUtil::jsonb_to_block(serdes, jsonb, {{1, 0}, {2, 1}, {3, 2}},
                                                       decoded, std::vector<std::string>(3), {})
                            .ok());
        expected.erase(3);
        ASSERT_NO_FATAL_FAILURE(expect_same(expected, decoded));
    }

    void check_row_store_flush(const TabletSchemaSPtr& schema, size_t rows, MemTable& dense,
                               MemTable& memtable) {
        MemTableFlushOutput expected;
        MemTableFlushOutput actual;
        ASSERT_TRUE(dense.to_flush_output(&expected).ok());
        ASSERT_TRUE(memtable.to_flush_output(&actual).ok());
        EXPECT_EQ(memtable.stat().merged_rows, schema->keys_type() == UNIQUE_KEYS ? 2 : 0);
        ASSERT_NO_FATAL_FAILURE(check_row_store_output(*schema, rows, *expected.block, actual));
        ASSERT_NO_FATAL_FAILURE(check_row_store_jsonb(schema, *actual.block, *expected.block));
    }

    void check_hidden_row_store(KeysType keys_type) {
        SCOPED_ATTACH_TASK(_resource_ctx);
        auto schema = create_hidden_row_store_schema(keys_type);
        ASSERT_TRUE(schema->exist_column(BeConsts::ROW_STORE_COL));
        ASSERT_FALSE(schema->has_row_store_for_all_columns());
        ASSERT_TRUE(schema->row_columns_uids().empty());
        auto* tuple = create_tuple(false, false, /*with_row_store=*/true);
        const bool mow = keys_type == UNIQUE_KEYS;
        config::enable_sparse_memtable = false;
        MemTable dense(1, schema, &tuple->slots(), tuple, mow, nullptr, _resource_ctx);
        config::enable_sparse_memtable = true;
        MemTable memtable(1, schema, &tuple->slots(), tuple, mow, nullptr, _resource_ctx);
        // The test descriptor builder marks every slot nullable. Use the storage
        // schema for the generator's non-nullable STRING destination.
        // Descending keys 4096..1. Row 4095 (key 1) has a value and key 2 is NULL.
        auto input =
                fill_block(schema->create_storage_block(), kSparseMemtableSampleRows, 21, false);
        ASSERT_NO_FATAL_FAILURE(insert_row_store_samples(*schema, input, dense, memtable));
        ASSERT_NO_FATAL_FAILURE(check_row_store_flush(schema, input.rows(), dense, memtable));
    }

    void check_duplicate_fallback(bool with_map) {
        auto* tuple = create_tuple();
        auto input = create_block(tuple, kSparseMemtableSampleRows, 20, true);
        TabletAddRowsPayload rows;
        rows.row_idxs.resize(input.rows());
        std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), 0);
        SCOPED_ATTACH_TASK(_resource_ctx);
        auto pb = create_schema_pb(UNIQUE_KEYS);
        if (with_map) {
            auto* group = pb.mutable_seq_map()->add_cg();
            group->set_sequence_column(2);
            group->add_columns_in_group(3);
        }
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        config::enable_sparse_memtable = false;
        MemTable dense(1, schema, &tuple->slots(), tuple, /*enable_unique_key_mow=*/with_map,
                       nullptr, _resource_ctx);
        MemTableFlushOutput expected;
        ASSERT_TRUE(dense.insert(&input, rows).ok());
        ASSERT_TRUE(dense.to_flush_output(&expected).ok());
        config::enable_sparse_memtable = true;
        MemTable memtable(1, schema, &tuple->slots(), tuple, /*enable_unique_key_mow=*/with_map,
                          nullptr, _resource_ctx);
        ASSERT_TRUE(memtable.insert(&input, rows).ok());
        ASSERT_GT(memtable.stat().sparse_encoded_columns, 0);
        EXPECT_EQ(memtable.sparse_flush_capability_for_test(1).reason,
                  SparseFlushCapabilityReason::UNIQUE_DUPLICATES);
        MemTableFlushOutput output;
        ASSERT_TRUE(memtable.to_flush_output(&output).ok());
        EXPECT_EQ(output.sparse_attachment, nullptr);
        EXPECT_EQ(output.block->rows(), 7);
        check_duplicate_stats(memtable.stat(), input.rows() - 7, /*fallback=*/true);
        ASSERT_NO_FATAL_FAILURE(expect_same(*expected.block, *output.block));
    }

    static void check_value_index(const std::shared_ptr<segment_v2::Segment>& segment,
                                  const TabletColumn& column,
                                  const StorageReadOptions& read_options) {
        std::shared_ptr<segment_v2::ColumnReader> reader;
        auto status = segment->get_column_reader_for_pruning(column, read_options, &reader);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(reader->has_bloom_filter_index(/*ngram=*/false));

        segment_v2::ColumnIteratorOptions opts;
        opts.file_reader = segment->file_reader().get();
        opts.stats = read_options.stats;
        auto expect_kept = [&](int64_t row, const std::shared_ptr<ColumnPredicate>& predicate) {
            AndBlockColumnPredicate predicates;
            predicates.add_column_predicate(SingleColumnBlockPredicate::create_unique(predicate));
            auto rows = segment_v2::RowRanges::create_single(row, row + 1);
            auto st = reader->get_row_ranges_by_bloom_filter(&predicates, &rows, opts);
            ASSERT_TRUE(st.ok()) << st;
            EXPECT_EQ(rows.count(), 1) << "Bloom filter pruned matching row " << row;
        };
        // Sorting puts 15 NULLs before the first value, from input row 4080.
        expect_kept(0, NullPredicate::create_shared(1, column.name(), true, TYPE_BIGINT));
        using Equals = ComparisonPredicateBase<TYPE_BIGINT, PredicateType::EQ>;
        expect_kept(15,
                    Equals::create_shared(1, column.name(),
                                          Field::create_field<TYPE_BIGINT>(int64_t {4080 * 11})));
    }

    static void flush_and_check_rows(RowsetWriter& writer, const MemTableFlushOutput& output) {
        auto segment_id = writer.allocate_segment_id();
        ASSERT_TRUE(segment_id.has_value());
        int64_t flush_size = 0;
        auto status = writer.flush_memtable(output, *segment_id, &flush_size);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_GT(flush_size, 0);
        EXPECT_EQ(writer.num_rows(), output.block->rows());
    }

    static void write_rowset(const RowsetWriterContext& context, bool streaming,
                             const MemTableFlushOutput& output, RowsetSharedPtr& rowset) {
        EngineOptions options;
        StorageEngine engine(options);
        BetaRowsetWriter local(engine);
        ASSERT_TRUE(local.init(context).ok());
        BetaRowsetWriterV2 stream({});
        RowsetWriter* writer = &local;
        if (streaming) {
            // V2 delegates file I/O and rowset finalization to the receiving BE.
            // Use a local receiver so the real V2 flush can be read back without RPC.
            ASSERT_TRUE(stream.init(context).ok());
            stream._context.file_writer_creator = local.context().file_writer_creator;
            stream._context.segment_collector = local.context().segment_collector;
            writer = &stream;
        }
        ASSERT_NO_FATAL_FAILURE(flush_and_check_rows(*writer, output));
        if (streaming) {
            ASSERT_TRUE(stream._segment_creator.close().ok());
        }
        auto status = local.build(rowset);
        ASSERT_TRUE(status.ok()) << status;
    }

    void check_persisted_rows(const TabletSchemaSPtr& schema, const RowsetSharedPtr& rowset,
                              const Block& expected) {
        OlapReaderStatistics stats;
        std::shared_ptr<segment_v2::Segment> segment;
        auto* beta = static_cast<BetaRowset*>(rowset.get());
        ASSERT_TRUE(beta->load_segment(0, &stats, &segment).ok());
        StorageReadOptions read_options(stats);
        ASSERT_NO_FATAL_FAILURE(check_value_index(segment, schema->column(1), read_options));
        std::unique_ptr<RowwiseIterator> iterator;
        auto read_schema = std::make_shared<ReadSchema>(schema->columns());
        ASSERT_TRUE(segment->new_iterator(read_schema, read_options, &iterator).ok());
        MutableBlock contents(schema->create_storage_block());
        while (true) {
            Block batch = schema->create_storage_block();
            auto st = iterator->next_batch(&batch);
            if (st.is<ErrorCode::END_OF_FILE>()) {
                break;
            }
            ASSERT_TRUE(st.ok()) << st;
            ASSERT_TRUE(contents.add_rows(&batch, 0, batch.rows()).ok());
        }
        expect_same(expected, contents.to_block());
    }

    void check_rowset_flush(bool streaming) {
        auto pb = create_schema_pb(DUP_KEYS);
        pb.mutable_column(1)->set_is_bf_column(true);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        auto input =
                fill_block(schema->create_storage_block(), kSparseMemtableSampleRows, 20, false);
        MemTableStat dense_stat;
        auto expected = run(DUP_KEYS, input, false, &dense_stat);

        config::enable_sparse_memtable = true;
        SCOPED_ATTACH_TASK(_resource_ctx);
        auto* tuple = create_tuple();
        MemTable memtable(1, schema, &tuple->slots(), tuple, false, nullptr, _resource_ctx);
        TabletAddRowsPayload rows;
        rows.row_idxs.resize(input.rows());
        std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), 0);
        ASSERT_TRUE(memtable.insert(&input, rows).ok());
        MemTableFlushOutput output;
        ASSERT_TRUE(memtable.to_flush_output(&output).ok());
        ASSERT_NE(output.sparse_attachment, nullptr);
        ASSERT_TRUE(output.sparse_attachment->has_column(1));
        ASSERT_TRUE(output.sparse_attachment->has_column(2));

        RowsetWriterContext context;
        context.rowset_id = UniqueRowsetIdGenerator(UniqueId::gen_uid()).next_id();
        context.tablet_id = 1;
        context.tablet_path = "./ut_dir/memtable_sparse_" + context.rowset_id.to_string();
        context.rowset_state = VISIBLE;
        context.version = {1, 1};
        context.tablet_schema = schema;
        context.write_type = DataWriteType::TYPE_DIRECT;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_directory(context.tablet_path).ok());
        Defer cleanup([&] { EXPECT_TRUE(fs->delete_directory(context.tablet_path).ok()); });

        RowsetSharedPtr rowset;
        ASSERT_NO_FATAL_FAILURE(write_rowset(context, streaming, output, rowset));
        ASSERT_EQ(rowset->num_segments(), 1);
        ASSERT_EQ(rowset->num_rows(), input.rows());
        check_persisted_rows(schema, rowset, *expected);
    }

    ObjectPool _pool;
    std::shared_ptr<ResourceContext> _resource_ctx;
    bool _old_enable = false;
    int64_t _old_materialize_limit = 0;
    int64_t _old_max_rows = 0;
};

TEST_F(MemTableSparseTest, SparseThresholdConstantsAndConfigDefaults) {
    static_assert(kSparseMemtableSampleRows == 4096);
    static_assert(kSparseMemtableMaxNonNullRatio == 0.10);
    static_assert(kSparseMemtableMinSavingRatio == 0.30);
    EXPECT_EQ(config::sparse_memtable_materialize_limit_bytes, INT64_C(4294967296));
    EXPECT_EQ(config::sparse_memtable_max_rows, INT64_C(10000000));
}

TEST_F(MemTableSparseTest, SparseMemTableThroughBetaRowsetWriter) {
    check_rowset_flush(false);
}

TEST_F(MemTableSparseTest, SparseMemTableThroughBetaRowsetWriterV2) {
    check_rowset_flush(true);
}

TEST_F(MemTableSparseTest, SparseFlushOutputMaterializesRanges) {
    SparseFlushOutput::Columns columns(2);
    auto& sparse = columns[1].emplace();
    sparse.row_count = 8;
    sparse.rowids = {0, 3, 7};
    auto values = ColumnInt64::create();
    values->insert_value(10);
    values->insert_value(30);
    values->insert_value(70);
    sparse.values = std::move(values);
    std::shared_ptr<const SparseFlushOutput> output;
    ASSERT_TRUE(SparseFlushOutput::create(std::move(columns), &output).ok());

    auto prototype = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    const auto check_range = [&](size_t pos, size_t rows,
                                 const std::vector<std::optional<int64_t>>& expected) {
        MutableColumnPtr result;
        ASSERT_TRUE(output->materialize(1, pos, rows, *prototype, &result).ok());
        const auto& nullable = assert_cast<const ColumnNullable&>(*result);
        const auto& nested = assert_cast<const ColumnInt64&>(nullable.get_nested_column());
        ASSERT_EQ(result->size(), expected.size());
        for (size_t i = 0; i < expected.size(); ++i) {
            ASSERT_EQ(nullable.is_null_at(i), !expected[i].has_value()) << i;
            if (expected[i].has_value()) {
                EXPECT_EQ(nested.get_data()[i], *expected[i]) << i;
            }
        }
    };
    check_range(0, 8,
                {10, std::nullopt, std::nullopt, 30, std::nullopt, std::nullopt, std::nullopt, 70});
    check_range(2, 3, {std::nullopt, 30, std::nullopt});
    check_range(7, 1, {70});
    check_range(8, 0, {});
}

TEST_F(MemTableSparseTest, SparseFlushOutputRejectsMalformedInput) {
    auto prototype = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    MutableColumnPtr result;
    SparseFlushOutput::Columns missing_columns(1);
    std::shared_ptr<const SparseFlushOutput> missing;
    ASSERT_TRUE(SparseFlushOutput::create(std::move(missing_columns), &missing).ok());
    EXPECT_FALSE(missing->materialize(0, 0, 0, *prototype, &result).ok());

    SparseFlushOutput::Columns invalid_columns(1);
    auto& sparse = invalid_columns[0].emplace();
    sparse.row_count = 3;
    sparse.rowids = {2, 1};
    auto values = ColumnInt64::create();
    values->insert_value(20);
    values->insert_value(10);
    sparse.values = std::move(values);
    std::shared_ptr<const SparseFlushOutput> invalid;
    EXPECT_FALSE(SparseFlushOutput::create(std::move(invalid_columns), &invalid).ok());
    EXPECT_EQ(invalid, nullptr);

    SparseFlushOutput::Columns valid_columns(1);
    auto& valid = valid_columns[0].emplace();
    valid.row_count = 3;
    valid.rowids = {1};
    auto valid_values = ColumnInt64::create();
    valid_values->insert_value(10);
    valid.values = std::move(valid_values);
    ASSERT_TRUE(SparseFlushOutput::create(std::move(valid_columns), &invalid).ok());
    EXPECT_FALSE(invalid->materialize(0, 2, 2, *prototype, &result).ok());
    auto non_nullable = ColumnInt64::create();
    EXPECT_FALSE(invalid->materialize(0, 0, 1, *non_nullable, &result).ok());
    EXPECT_FALSE(result);

    SparseFlushOutput::Columns mismatch(1);
    auto& mismatched = mismatch[0].emplace();
    mismatched.row_count = 2;
    mismatched.rowids = {0};
    mismatched.values = ColumnInt64::create();
    EXPECT_FALSE(SparseFlushOutput::create(std::move(mismatch), &invalid).ok());
    EXPECT_EQ(invalid, nullptr);
}

TEST_F(MemTableSparseTest, DupKeysSparseOutputPreservesSortedPermutation) {
    auto* tuple = create_tuple();
    auto input = create_block(tuple, kSparseMemtableSampleRows, 20, false);
    MemTableStat dense_stat;
    auto dense = run(DUP_KEYS, input, false, &dense_stat);

    std::shared_ptr<const SparseFlushOutput> attachment;
    auto sparse = run_with_attachment(DUP_KEYS, input, &attachment);
    ASSERT_NE(attachment, nullptr);
    ASSERT_TRUE(attachment->has_column(1));
    ASSERT_TRUE(attachment->has_column(2));
    for (size_t cid : {size_t {1}, size_t {2}}) {
        MutableColumnPtr materialized;
        ASSERT_TRUE(attachment
                            ->materialize(cid, 0, sparse->rows(),
                                          *sparse->get_by_position(cid).column, &materialized)
                            .ok());
        sparse->get_by_position(cid).column = std::move(materialized);
    }
    expect_same(*dense, *sparse);
}

TEST_F(MemTableSparseTest, BelowSampleThresholdAndDisabledUseDenseOutput) {
    auto* tuple = create_tuple();
    auto duplicate_input = create_block(tuple, 140, 20, true);
    std::shared_ptr<const SparseFlushOutput> attachment;
    auto duplicate_output = run_with_attachment(UNIQUE_KEYS, duplicate_input, &attachment);
    EXPECT_EQ(attachment, nullptr);
    EXPECT_EQ(duplicate_output->rows(), 7);

    auto unique_input = create_block(tuple, kSparseMemtableSampleRows, 20, false);
    auto output_gate = run_with_attachment(DUP_KEYS, unique_input, &attachment, false);
    EXPECT_EQ(attachment, nullptr);
    EXPECT_EQ(output_gate->rows(), unique_input.rows());
}

TEST_F(MemTableSparseTest, CapabilityReportsStaticAndDynamicReasons) {
    auto* tuple = create_tuple();
    auto input = create_block(tuple, kSparseMemtableSampleRows, 20, false);
    const auto check = [&](bool enabled, size_t duplicates, SparseFlushCapabilityReason expected) {
        config::enable_sparse_memtable = enabled;
        auto schema = create_schema(UNIQUE_KEYS);
        SCOPED_ATTACH_TASK(_resource_ctx);
        MemTable memtable(1, schema, &tuple->slots(), tuple, true, nullptr, _resource_ctx);
        DorisVector<uint32_t> rows(input.rows());
        std::iota(rows.begin(), rows.end(), 0);
        ASSERT_TRUE(memtable.insert(&input, TabletAddRowsPayload {.row_idxs = rows}).ok());
        EXPECT_EQ(memtable.sparse_flush_capability_for_test(duplicates).reason, expected);
    };
    check(false, 0, SparseFlushCapabilityReason::CONFIG_DISABLED);
    check(true, 0, SparseFlushCapabilityReason::ELIGIBLE);
    check(true, 1, SparseFlushCapabilityReason::ELIGIBLE);
}

TEST_F(MemTableSparseTest, FlushResultIsAtomicForDenseSparseAndError) {
    config::enable_sparse_memtable = true;
    auto* tuple = create_tuple();
    auto schema = create_schema(DUP_KEYS);
    auto input = create_block(tuple, kSparseMemtableSampleRows, 20, false);
    SCOPED_ATTACH_TASK(_resource_ctx);
    MemTable memtable(1, schema, &tuple->slots(), tuple, false, nullptr, _resource_ctx);
    DorisVector<uint32_t> rows(input.rows());
    std::iota(rows.begin(), rows.end(), 0);
    ASSERT_TRUE(memtable.insert(&input, TabletAddRowsPayload {.row_idxs = rows}).ok());
    MemTableFlushOutput sparse;
    ASSERT_TRUE(memtable.to_flush_output(&sparse).ok());
    ASSERT_NE(sparse.block, nullptr);
    EXPECT_NE(sparse.sparse_attachment, nullptr);

    config::enable_sparse_memtable = false;
    MemTable dense_memtable(1, schema, &tuple->slots(), tuple, false, nullptr, _resource_ctx);
    ASSERT_TRUE(dense_memtable.insert(&input, TabletAddRowsPayload {.row_idxs = rows}).ok());
    MemTableFlushOutput dense;
    ASSERT_TRUE(dense_memtable.to_flush_output(&dense).ok());
    ASSERT_NE(dense.block, nullptr);
    EXPECT_EQ(dense.sparse_attachment, nullptr);
    EXPECT_FALSE(dense_memtable.to_flush_output(nullptr).ok());
}

TEST_F(MemTableSparseTest, DenseFallbackClearsReusedSparseOutput) {
    auto* tuple = create_tuple();

    std::shared_ptr<const SparseFlushOutput> attachment;
    auto sparse_input = create_block(tuple, kSparseMemtableSampleRows, 20, false);
    auto sparse_output = run_with_attachment(DUP_KEYS, sparse_input, &attachment);
    ASSERT_NE(attachment, nullptr);
    ASSERT_EQ(sparse_output->rows(), sparse_input.rows());

    auto duplicate_input = create_block(tuple, 140, 20, true);
    auto dense_output = run_with_attachment(UNIQUE_KEYS, duplicate_input, &attachment);
    EXPECT_EQ(attachment, nullptr);
    EXPECT_EQ(dense_output->rows(), 7);
}

TEST_F(MemTableSparseTest, AllNullAndNinetyFivePercentNullMatchDense) {
    auto* tuple = create_tuple();
    for (size_t every : {size_t {0}, size_t {20}}) {
        auto input = create_block(tuple, kSparseMemtableSampleRows, every, false);
        MemTableStat dense_stat;
        MemTableStat sparse_stat;
        auto dense = run(DUP_KEYS, input, false, &dense_stat);
        auto sparse =
                run(DUP_KEYS, input, true, &sparse_stat, nullptr, every == 0 ? 20 : input.rows());
        expect_same(*dense, *sparse);
        EXPECT_EQ(sparse_stat.sparse_encoded_columns, 2);
        EXPECT_GE(sparse_stat.sparse_actual_bytes_at_flush,
                  sparse_stat.sparse_sidecar_bytes_at_flush);
        if (every != 0) {
            EXPECT_GT(sparse_stat.sparse_sidecar_bytes_at_flush, 0);
        }
        if (every == 0) {
            EXPECT_EQ(sparse_stat.sparse_all_null_columns, 2);
        }
    }
}

TEST_F(MemTableSparseTest, DisabledByDefaultKeepsDenseRepresentation) {
    EXPECT_FALSE(_old_enable);
    auto* tuple = create_tuple();
    auto input = create_block(tuple, 200, 20, false);
    MemTableStat stat;
    auto fallbacks = [] {
        return bvar::Variable::describe_exposed("sparse_memtable_flush_fallbacks");
    };
    const auto before = fallbacks();
    ASSERT_FALSE(before.empty());
    config::sparse_memtable_materialize_limit_bytes = 1;
    bool need_flush = false;
    static_cast<void>(run(DUP_KEYS, input, false, &stat, &need_flush, 20));
    EXPECT_FALSE(need_flush);
    EXPECT_EQ(fallbacks(), before);
    EXPECT_GT(stat.sparse_dense_equivalent_bytes, 0);
    EXPECT_GT(stat.sparse_actual_bytes_at_flush, 0);
    EXPECT_EQ(stat.sparse_candidate_columns, 0);
    EXPECT_EQ(stat.sparse_encoded_columns, 0);
    EXPECT_EQ(stat.sparse_fallback_columns, 0);
    EXPECT_EQ(stat.sparse_materialize_bytes, 0);

    MemTableStat unsupported_stat;
    static_cast<void>(run(DUP_KEYS, input, true, &unsupported_stat, nullptr, 20, true));
    EXPECT_EQ(unsupported_stat.sparse_candidate_columns, 0);
    EXPECT_EQ(fallbacks(), std::to_string(std::stoull(before) + 1));
}

TEST_F(MemTableSparseTest, HiddenRowStoreKeepsDupKeysDense) {
    ASSERT_NO_FATAL_FAILURE(check_hidden_row_store(DUP_KEYS));
}

TEST_F(MemTableSparseTest, HiddenRowStoreKeepsUniqueMowWinnersDense) {
    ASSERT_NO_FATAL_FAILURE(check_hidden_row_store(UNIQUE_KEYS));
}

TEST_F(MemTableSparseTest, EnableConfigurationIsSnapshottedAtConstruction) {
    auto* tuple = create_tuple();
    auto schema = create_schema(DUP_KEYS);
    auto input = create_block(tuple, kSparseMemtableSampleRows, 0, false);
    config::enable_sparse_memtable = true;
    SCOPED_ATTACH_TASK(_resource_ctx);
    MemTable memtable(1, schema, &tuple->slots(), tuple, false, nullptr, _resource_ctx);

    config::enable_sparse_memtable = false;
    DorisVector<uint32_t> first_rows(kSparseMemtableSampleRows);
    std::iota(first_rows.begin(), first_rows.end(), 0);
    ASSERT_TRUE(memtable.insert(&input, TabletAddRowsPayload {first_rows}).ok());
    EXPECT_EQ(memtable.stat().sparse_encoded_columns, 2);
}

TEST_F(MemTableSparseTest, RollupKeyStaysDenseWhenBaseUidsCollideAndSlotsAreReordered) {
    config::enable_sparse_memtable = true;
    SCOPED_ATTACH_TASK(_resource_ctx);
    auto pb = create_schema_pb(DUP_KEYS);
    pb.mutable_column(0)->set_is_nullable(true);
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(pb);

    // Base tuple [v_fixed#1, v_string#3, k#2], rollup [k#1, v_fixed#2, v_string#3].
    // Looking up k by its base UID would clear the key column before sorting.
    DescriptorTblBuilder builder(&_pool);
    builder.declare_tuple()
            << std::make_tuple(make_nullable(std::make_shared<DataTypeInt64>()), "v_fixed", 1)
            << std::make_tuple(make_nullable(std::make_shared<DataTypeString>()), "v_string", 3)
            << std::make_tuple(make_nullable(std::make_shared<DataTypeInt32>()), "k", 2);
    auto* tuple = builder.build()->get_tuple_descriptor(0);
    const auto& slots = tuple->slots();
    std::vector<SlotDescriptor*> rollup = {slots[2], slots[0], slots[1]};
    ASSERT_EQ(schema->field_index(rollup[0]->col_unique_id()), 1);
    auto input = create_rollup_input(slots);
    MemTable memtable(1, schema, &rollup, tuple, false, nullptr, _resource_ctx);
    TabletAddRowsPayload rows;
    rows.row_idxs.resize(input.rows());
    std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), 0);
    ASSERT_TRUE(memtable.insert(&input, rows).ok());
    ASSERT_EQ(memtable._input_mutable_block.get_column_by_position(0)->size(), input.rows());
    EXPECT_EQ(memtable.stat().sparse_encoded_columns, 2);
    MemTableFlushOutput output;
    ASSERT_TRUE(memtable.to_flush_output(&output).ok());
    ASSERT_NE(output.sparse_attachment, nullptr);
    EXPECT_FALSE(output.sparse_attachment->has_column(0));
    EXPECT_TRUE(output.sparse_attachment->has_column(1));
    EXPECT_TRUE(output.sparse_attachment->has_column(2));
    const auto& key = *output.block->get_by_position(0).column;
    ASSERT_EQ(key.size(), input.rows());
    const auto& nested = assert_cast<const ColumnNullable&>(key).get_nested_column();
    EXPECT_EQ(nested.get_int(input.rows() - 2), 1);
    EXPECT_EQ(nested.get_int(input.rows() - 1), 2);
}

TEST_F(MemTableSparseTest, DenseRatioFallsBackAndSortedOutputMatches) {
    auto* tuple = create_tuple();
    auto input = create_block(tuple, kSparseMemtableSampleRows, 2, false);
    MemTableStat dense_stat;
    MemTableStat sparse_stat;
    auto dense = run(DUP_KEYS, input, false, &dense_stat);
    auto sparse = run(DUP_KEYS, input, true, &sparse_stat);
    expect_same(*dense, *sparse);
    EXPECT_EQ(sparse_stat.sparse_encoded_columns, 0);
    EXPECT_EQ(sparse_stat.sparse_fallback_columns, 2);
}

TEST_F(MemTableSparseTest, UniqueDuplicateKeysMatchDense) {
    auto* tuple = create_tuple();
    auto input = create_block(tuple, kSparseMemtableSampleRows, 20, true);
    MemTableStat dense_stat;
    MemTableStat sparse_stat;
    auto dense = run(UNIQUE_KEYS, input, false, &dense_stat);
    auto sparse = run(UNIQUE_KEYS, input, true, &sparse_stat);
    ASSERT_NO_FATAL_FAILURE(expect_same(*dense, *sparse));
    EXPECT_EQ(sparse->rows(), 7);
    check_duplicate_stats(sparse_stat, input.rows() - 7, /*fallback=*/false);
}

TEST_F(MemTableSparseTest, UniqueLastRowWins) {
    ASSERT_NO_FATAL_FAILURE(check_unique_winners(false));
}

TEST_F(MemTableSparseTest, UniqueMaximumSequenceWinsWithLastRowBreakingTies) {
    ASSERT_NO_FATAL_FAILURE(check_unique_winners(true));
}

TEST_F(MemTableSparseTest, UniqueDuplicateFallbackForMergeOnReadAndSequenceMap) {
    ASSERT_NO_FATAL_FAILURE(check_duplicate_fallback(false));
    ASSERT_NO_FATAL_FAILURE(check_duplicate_fallback(true));
}

TEST_F(MemTableSparseTest, UniqueSparseFailureDoesNotPublishPartialResults) {
    config::enable_sparse_memtable = true;
    auto* tuple = create_tuple();
    auto schema = create_schema(UNIQUE_KEYS);
    auto input = create_block(tuple, kSparseMemtableSampleRows, 20, true);
    SCOPED_ATTACH_TASK(_resource_ctx);
    MemTable memtable(1, schema, &tuple->slots(), tuple, true, nullptr, _resource_ctx, true);
    TabletAddRowsPayload rows;
    rows.row_idxs.resize(input.rows());
    std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), 0);
    rows.allocated_lsns.assign(input.rows(), 1);
    ASSERT_TRUE(memtable.insert(&input, rows).ok());
    ASSERT_EQ(memtable.stat().sparse_encoded_columns, 2);
    auto& last = memtable._sparse_columns[2].data;
    ASSERT_FALSE(last.rowids.empty());
    last.rowids.back() = static_cast<uint32_t>(input.rows());
    MemTableFlushOutput output;
    output.block = std::make_unique<Block>();
    ASSERT_TRUE(SparseFlushOutput::create({}, &output.sparse_attachment).ok());
    EXPECT_FALSE(memtable.to_flush_output(&output).ok());
    EXPECT_EQ(output.block, nullptr);
    EXPECT_EQ(output.sparse_attachment, nullptr);
    EXPECT_TRUE(memtable.allocated_lsns()->empty());
    EXPECT_NE(memtable._sparse_columns[1].data.values.get(), nullptr);
    EXPECT_NE(last.values.get(), nullptr);
}

TEST_F(MemTableSparseTest, LoadProfileKeepsWriteAndNonWritePeaksSeparate) {
    auto load = _resource_ctx->memory_context()->mem_tracker();
    auto write = load->write_tracker();
    // The two peaks occur at different times. Neither is the overall load peak.
    load->consume(123);
    load->release(123);
    write->consume(456);
    write->release(456);

    WriteRequest req;
    req.tablet_id = 1;
    MemTableWriter writer(req);
    writer._resource_ctx = _resource_ctx;
    writer._rowset_writer =
            std::make_shared<BetaRowsetWriterV2>(std::vector<std::shared_ptr<LoadStreamStub>> {});
    writer._flush_token = FlushToken::create_shared(nullptr, nullptr);
    RuntimeProfile profile("load");
    writer._update_profile(&profile);
    auto* child = profile.get_child("MemTableWriter 1");
    ASSERT_NE(child, nullptr);
    auto* non_write_peak = child->get_counter("LoadNonWritePeakMemoryBytes");
    auto* write_peak = child->get_counter("LoadWritePeakMemoryBytes");
    ASSERT_NE(non_write_peak, nullptr);
    ASSERT_NE(write_peak, nullptr);
    EXPECT_EQ(non_write_peak->value(), 123);
    EXPECT_EQ(write_peak->value(), 456);
    EXPECT_EQ(child->get_counter("ImportPeakMemoryBytes"), nullptr);
}

TEST_F(MemTableSparseTest, WideSchemaTracksAndReleasesSparseColumnMetadata) {
    auto pb = create_schema_pb(DUP_KEYS);
    const auto fixed = pb.column(1);
    while (pb.column_size() < 256) {
        auto* column = pb.add_column();
        column->CopyFrom(fixed);
        column->set_unique_id(pb.column_size());
        column->set_name("v" + std::to_string(column->unique_id()));
    }
    pb.set_next_column_unique_id(pb.column_size() + 1);
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(pb);
    auto block = schema->create_storage_block();
    DescriptorTblBuilder builder(&_pool);
    auto& descriptor = builder.declare_tuple();
    for (const auto& col : block) {
        descriptor << std::make_tuple(col.type, col.name);
    }
    auto* tuple = builder.build()->get_tuple_descriptor(0);

    config::enable_sparse_memtable = true;
    SCOPED_ATTACH_TASK(_resource_ctx);
    std::shared_ptr<MemTracker> tracker;
    {
        MemTable memtable(1, schema, &tuple->slots(), tuple, false, nullptr, _resource_ctx);
        tracker = memtable.mem_tracker();
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
                _resource_ctx->memory_context()->mem_tracker()->write_tracker());
        SCOPED_CONSUME_MEM_TRACKER(tracker);
        const auto before = memtable.memory_usage();
        // Isolate the retained array from row allocations and encoded payloads.
        memtable._init_sparse_columns(block);
        ASSERT_EQ(memtable._sparse_columns.size(), block.columns());
        const auto bytes = block.columns() * sizeof(MemTable::SparseNullableSidecar);
        EXPECT_GE(memtable.memory_usage(), before + bytes);
        EXPECT_GE(memtable._sparse_sidecar_bytes(), bytes);

        const auto before_flush = memtable.memory_usage();
        {
            SparseFlushOutput::Columns columns(block.columns());
            EXPECT_GE(memtable.memory_usage(), before_flush + columns.size() * sizeof(columns[0]));
        }
        EXPECT_EQ(memtable.memory_usage(), before_flush);
    }
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST_F(MemTableSparseTest, LaterDenseRowsMaterializeAndPermanentlyFallBack) {
    auto* tuple = create_tuple();
    auto input =
            create_block(tuple, kSparseMemtableSampleRows * 2, 0, false, kSparseMemtableSampleRows);
    MemTableStat dense_stat;
    auto dense = run(DUP_KEYS, input, false, &dense_stat, nullptr, kSparseMemtableSampleRows);
    config::enable_sparse_memtable = true;
    SCOPED_ATTACH_TASK(_resource_ctx);
    auto schema = create_schema(DUP_KEYS);
    MemTable memtable(1, schema, &tuple->slots(), tuple, false, nullptr, _resource_ctx);
    TabletAddRowsPayload rows;
    rows.row_idxs.resize(kSparseMemtableSampleRows);
    for (size_t offset : {size_t {0}, kSparseMemtableSampleRows}) {
        std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), offset);
        ASSERT_TRUE(memtable.insert(&input, rows).ok());
    }
    const auto& stat = memtable.stat();
    EXPECT_EQ(stat.sparse_encoded_columns, 2);
    EXPECT_EQ(stat.sparse_fallback_columns, 2);
    EXPECT_GT(stat.sparse_materialize_bytes, 0);
    const auto insert_time = stat.sparse_materialize_ns.load();
    EXPECT_GT(insert_time, 0);
    MemTableFlushOutput output;
    ASSERT_TRUE(memtable.to_flush_output(&output).ok());
    EXPECT_EQ(stat.sparse_materialize_ns, insert_time);
    expect_same(*dense, *output.block);
}

TEST_F(MemTableSparseTest, MaterializeLimitTriggersFlush) {
    config::sparse_memtable_materialize_limit_bytes = 1;
    auto* tuple = create_tuple();
    auto input = create_block(tuple, kSparseMemtableSampleRows, 20, false);
    MemTableStat stat;
    bool need_flush = false;
    static_cast<void>(run(DUP_KEYS, input, true, &stat, &need_flush));
    EXPECT_TRUE(need_flush);
    EXPECT_GT(stat.sparse_dense_equivalent_bytes, 0);
}

TEST_F(MemTableSparseTest, LegacyBlockConsumerReceivesDenseColumns) {
    auto* tuple = create_tuple();
    auto input = create_block(tuple, kSparseMemtableSampleRows, 20, false);
    MemTableStat dense_stat;
    auto expected = run(DUP_KEYS, input, false, &dense_stat);

    config::enable_sparse_memtable = true;
    auto schema = create_schema(DUP_KEYS);
    SCOPED_ATTACH_TASK(_resource_ctx);
    MemTable memtable(1, schema, &tuple->slots(), tuple, false, nullptr, _resource_ctx);
    TabletAddRowsPayload rows;
    rows.row_idxs.resize(input.rows());
    std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), 0);
    ASSERT_TRUE(memtable.insert(&input, rows).ok());
    ASSERT_EQ(memtable.stat().sparse_encoded_columns, 2);

    std::unique_ptr<Block> output;
    ASSERT_TRUE(memtable.to_block(&output).ok());
    ASSERT_NE(output, nullptr);
    expect_same(*expected, *output);
    EXPECT_GT(memtable.stat().sparse_materialize_bytes, 0);
}

TEST_F(MemTableSparseTest, SparseOutputPreservesAllocatedLsnOrder) {
    config::enable_sparse_memtable = true;
    auto* tuple = create_tuple();
    auto schema = create_schema(DUP_KEYS);
    auto input = create_block(tuple, kSparseMemtableSampleRows, 0, false);
    SCOPED_ATTACH_TASK(_resource_ctx);
    MemTable memtable(1, schema, &tuple->slots(), tuple, false, nullptr, _resource_ctx, true);
    TabletAddRowsPayload rows;
    rows.row_idxs.resize(input.rows());
    rows.allocated_lsns.resize(input.rows());
    std::iota(rows.row_idxs.begin(), rows.row_idxs.end(), 0);
    std::iota(rows.allocated_lsns.begin(), rows.allocated_lsns.end(), 100);
    ASSERT_TRUE(memtable.insert(&input, rows).ok());

    MemTableFlushOutput output;
    ASSERT_TRUE(memtable.to_flush_output(&output).ok());
    ASSERT_NE(output.sparse_attachment, nullptr);
    auto lsns = memtable.allocated_lsns();
    ASSERT_EQ(lsns->size(), input.rows());
    for (size_t row = 0; row < lsns->size(); ++row) {
        EXPECT_EQ((*lsns)[row], static_cast<int64_t>(100 + input.rows() - row - 1));
    }
}

} // namespace doris
