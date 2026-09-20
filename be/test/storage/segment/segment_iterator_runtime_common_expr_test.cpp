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

#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>

#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "core/assert_cast.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "exprs/vtopn_pred.h"
#include "storage/olap_common.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/tablet/tablet_schema.h"

// White-box access to SegmentIterator lazy materialization planning. This mirrors the
// existing segment_iterator_* white-box tests.
#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#include "storage/segment/segment_iterator.h"
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

namespace doris::segment_v2 {
namespace {

// Supplies distinct values so reading only the predicate field cannot pass unnoticed.
class IntColumnIterator final : public ColumnIterator {
public:
    explicit IntColumnIterator(int value) : _value(value) {}

    Status seek_to_ordinal(ordinal_t ord) override {
        _ordinal = ord;
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override {
        assert_cast<ColumnInt32&>(*dst).insert_many_vals(_value, *n);
        _ordinal += *n;
        *has_null = false;
        return Status::OK();
    }

    ordinal_t get_current_ordinal() const override { return _ordinal; }

private:
    int _value;
    ordinal_t _ordinal = 0;
};

constexpr ColumnId kKeyOrdinal = 0;
constexpr ColumnId kStructOrdinal = 1;

SchemaSPtr make_read_schema() {
    auto key = std::make_shared<TabletColumn>();
    key->set_unique_id(0);
    key->set_name("k");
    key->set_type(FieldType::OLAP_FIELD_TYPE_INT);
    key->set_is_key(true);
    key->set_is_nullable(false);

    auto s = std::make_shared<TabletColumn>();
    s->set_unique_id(1);
    s->set_name("s");
    s->set_type(FieldType::OLAP_FIELD_TYPE_STRUCT);
    s->set_is_nullable(false);
    for (const auto* name : {"a", "b"}) {
        TabletColumn sub;
        sub.set_name(name);
        sub.set_type(FieldType::OLAP_FIELD_TYPE_INT);
        sub.set_is_nullable(false);
        s->add_sub_column(sub);
    }

    return std::make_shared<Schema>(std::vector<TabletColumnPtr> {key, s},
                                    std::vector<ColumnId> {kKeyOrdinal, kStructOrdinal});
}

VExprSPtr make_struct_slot_ref() {
    return VSlotRef::create_shared(/*slot_id=*/1, /*column_id=*/kStructOrdinal,
                                   /*column_uniq_id=*/1, std::make_shared<DataTypeInt32>(), "s");
}

// A planner-visible common expression: its nested accesses are covered by the FE
// predicate access paths.
VExprContextSPtr make_planner_expr_ctx() {
    return VExprContext::create_shared(make_struct_slot_ref());
}

// A TopN filter is created on BE at runtime, after the FE computed access paths.
VExprContextSPtr make_topn_filter_ctx() {
    TExprNode node;
    node.__set_node_type(TExprNodeType::FUNCTION_CALL);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_is_nullable(true);
    auto topn_pred = VTopNPred::create_shared(node, /*source_node_id=*/0, nullptr);
    topn_pred->add_child(make_struct_slot_ref());
    return VExprContext::create_shared(topn_pred);
}

} // namespace

class SegmentIteratorRuntimeCommonExprTest : public ::testing::Test {
protected:
    void SetUp() override {
        _read_schema = make_read_schema();
        _iter = std::make_unique<SegmentIterator>(nullptr, _read_schema);
        _iter->_opts.stats = &_stats;
        std::vector<ColumnIteratorUPtr> sub_iterators;
        for (const auto& [name, value] :
             std::vector<std::pair<std::string, int>> {{"a", 1}, {"b", 10}, {"unused", 99}}) {
            auto sub = std::make_unique<IntColumnIterator>(value);
            sub->set_column_name(name);
            sub_iterators.push_back(std::move(sub));
        }
        auto reader = std::make_shared<ColumnReader>();
        reader->_meta_is_nullable = false;
        auto struct_iter = std::make_unique<StructFileColumnIterator>(reader, nullptr,
                                                                      std::move(sub_iterators));
        struct_iter->set_column_name("s");
        TColumnAccessPaths all_paths(2);
        all_paths[0].__set_type(TAccessPathType::DATA);
        all_paths[0].data_access_path.path = {"s", "a"};
        all_paths[1].__set_type(TAccessPathType::DATA);
        all_paths[1].data_access_path.path = {"s", "b"};
        TColumnAccessPaths predicate_paths {all_paths[1]};
        ASSERT_TRUE(struct_iter->set_access_paths(all_paths, predicate_paths).ok());
        struct_iter->remove_pruned_sub_iterators();
        ASSERT_EQ(struct_iter->_sub_column_iterators.size(), 2);
        ASSERT_EQ(struct_iter->_sub_column_iterators[0]->reading_flag(),
                  ColumnIterator::ReadingFlag::NEED_TO_READ);
        ASSERT_EQ(struct_iter->_sub_column_iterators[1]->reading_flag(),
                  ColumnIterator::ReadingFlag::READING_FOR_PREDICATE);
        _iter->_column_iterators[kStructOrdinal] = std::move(struct_iter);
    }

    void check_struct_read_before_common_expr() {
        auto st = _iter->_vec_init_lazy_materialization();
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(_iter->_is_need_expr_eval);
        EXPECT_TRUE(_iter->_is_common_expr_column[kStructOrdinal]);
        EXPECT_FALSE(_iter->_is_common_expr_column[kKeyOrdinal]);
        EXPECT_EQ(_iter->_common_expr_columns, (std::set<ColumnId> {kStructOrdinal}));
        EXPECT_EQ(_iter->_predicate_column_ids, (std::vector<ColumnId> {kStructOrdinal}));
        EXPECT_EQ(_iter->_non_predicate_columns, (std::vector<ColumnId> {kKeyOrdinal}));

        // Unlike branches with nested lazy recovery, 4.1 reads every selected subfield
        // even if only s.b is a predicate access path. The TopN field s.a must be real data.
        auto column =
                Schema::get_data_type_ptr(*_read_schema->column(kStructOrdinal))->create_column();
        size_t rows = 3;
        bool has_null = false;
        st = _iter->_column_iterators[kStructOrdinal]->next_batch(&rows, column, &has_null);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(rows, 3);
        const auto& s = assert_cast<const ColumnStruct&>(*column);
        ASSERT_EQ(s.tuple_size(), 2);
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_EQ(assert_cast<const ColumnInt32&>(s.get_column(0)).get_element(row), 1);
            EXPECT_EQ(assert_cast<const ColumnInt32&>(s.get_column(1)).get_element(row), 10);
        }
    }

    SchemaSPtr _read_schema;
    std::unique_ptr<SegmentIterator> _iter;
    OlapReaderStatistics _stats;
};

TEST_F(SegmentIteratorRuntimeCommonExprTest, plannerExprReadsAllSelectedNestedFields) {
    _iter->_common_expr_ctxs_push_down = {make_planner_expr_ctx()};
    check_struct_read_before_common_expr();
}

TEST_F(SegmentIteratorRuntimeCommonExprTest, topnFilterReadsAllSelectedNestedFields) {
    _iter->_common_expr_ctxs_push_down = {make_topn_filter_ctx()};
    check_struct_read_before_common_expr();
}

TEST_F(SegmentIteratorRuntimeCommonExprTest, topnFilterAndPlannerExprReadAllSelectedNestedFields) {
    _iter->_common_expr_ctxs_push_down = {make_planner_expr_ctx(), make_topn_filter_ctx()};
    check_struct_read_before_common_expr();
}

} // namespace doris::segment_v2
