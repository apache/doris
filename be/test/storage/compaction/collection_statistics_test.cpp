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

#include "storage/compaction/collection_statistics.h"

#include <gen_cpp/Exprs_types.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <cmath>
#include <memory>
#include <roaring/roaring.hh>
#include <set>
#include <string>

#include "common/exception.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/primitive_type.h"
#include "exec/common/variant_util.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vmatch_predicate.h"
#include "exprs/vsearch.h"
#include "exprs/vslot_ref.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "storage/compaction/collection_statistics.cpp"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/inverted_index_cache.h"
#include "storage/index/inverted/inverted_index_desc.h"
#include "storage/index/inverted/util/term_iterator.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/mock/mock_runtime_state.h"
#include "util/defer_op.h"
#include "util/slice.h"

namespace doris {

// The statistics of a MATCH without an analyzer on column 1.
const std::wstring kContentStatistics = segment_v2::match_statistics_field(L"1", "");

namespace collection_statistics {

class MockVExpr : public VExpr {
public:
    MockVExpr(TExprNodeType::type node_type) : _mock_node_type(node_type) {
        if (node_type == TExprNodeType::MATCH_PRED) {
            _opcode = TExprOpcode::MATCH_PHRASE;
        }
    }

    TExprNodeType::type node_type() const override { return _mock_node_type; }

    Status execute(VExprContext* context, Block* block, int32_t* result_column_id) const override {
        return Status::OK();
    }

    Status execute_column(VExprContext* context, const Block* block, Selector* selector,
                          size_t count, ColumnPtr& result_column) const override {
        return Status::OK();
    }

    Status prepare(RuntimeState* state, const RowDescriptor& desc, VExprContext* context) override {
        return Status::OK();
    }

    Status open(RuntimeState* state, VExprContext* context,
                FunctionContext::FunctionStateScope scope) override {
        return Status::OK();
    }

    void close(VExprContext* context, FunctionContext::FunctionStateScope scope) override {}

    const std::string& expr_name() const override {
        static std::string name = "mock_expr";
        return name;
    }

    std::string debug_string() const override { return "MockVExpr"; }

private:
    TExprNodeType::type _mock_node_type;
};

class MockVSlotRef : public VSlotRef {
public:
    MockVSlotRef(const std::string& column_name, SlotId slot_id)
            : _column_name(column_name), _slot_id(slot_id) {
        _node_type = TExprNodeType::SLOT_REF;
    }

    const std::string& column_name() const override { return _column_name; }
    const std::string& expr_name() const override { return _column_name; }
    std::string debug_string() const override { return "MockVSlotRef: " + _column_name; }
    SlotId slot_id() const override { return _slot_id; }

private:
    std::string _column_name;
    SlotId _slot_id;
};

class MockVLiteral : public VLiteral {
public:
    MockVLiteral(const std::string& value) : _value(value) {}

    std::string value() const override { return _value; }
    std::string value(const DataTypeSerDe::FormatOptions& options) const override { return _value; }
    const std::string& expr_name() const override { return _value; }
    std::string debug_string() const override { return "MockVLiteral: " + _value; }

private:
    std::string _value;
};

class FailingAnalyzerProvider final : public segment_v2::inverted_index::AnalyzerProvider {
public:
    std::shared_ptr<lucene::analysis::Analyzer> get_analyzer() const override {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "forced missing dictionary failure");
    }
};

class MockRowsetMeta : public RowsetMeta {
public:
    MockRowsetMeta() : RowsetMeta() { _fs = io::global_local_filesystem(); }

    io::FileSystemSPtr fs() override { return _fs; }

private:
    io::FileSystemSPtr _fs;
};

class MockRowset : public Rowset {
public:
    MockRowset(TabletSchemaSPtr schema, RowsetMetaSharedPtr rowset_meta)
            : Rowset(schema, rowset_meta, "/mock/tablet/path") {
        _num_segments = 0;
    }

    Status create_reader(std::shared_ptr<RowsetReader>* result) override {
        return Status::NotSupported("MockRowset::create_reader not implemented");
    }

    Status remove() override { return Status::OK(); }

    Status link_files_to(const std::string& dir, RowsetId new_rowset_id, size_t start_seg_id,
                         std::set<int64_t>* without_index_uids) override {
        return Status::OK();
    }

    Status copy_files_to(const std::string& dir, const RowsetId& new_rowset_id) override {
        return Status::OK();
    }

    Status remove_old_files(std::vector<std::string>* files_to_remove) override {
        return Status::OK();
    }

    Status check_file_exist() override { return Status::OK(); }

    Status upload_to(const StorageResource& dest_fs, const RowsetId& new_rowset_id) override {
        return Status::OK();
    }

    Status get_inverted_index_size(int64_t* index_size) override {
        *index_size = 0;
        return Status::OK();
    }

    void clear_inverted_index_cache() override {}

    Status init() override { return Status::OK(); }

    void do_close() override {}

    Status check_current_rowset_segment() override { return Status::OK(); }

    int64_t num_segments() const override { return _num_segments; }

    Result<std::string> segment_path(int64_t seg_id) override {
        if (_segment_paths.find(seg_id) != _segment_paths.end()) {
            return _segment_paths.at(seg_id);
        }
        return ResultError(Status::InternalError("Segment path not found"));
    }

    void set_segment_path(int64_t seg_id, const std::string& path) {
        _segment_paths[seg_id] = path;
    }

    void set_num_segments(int64_t num) { _num_segments = num; }

private:
    int64_t _num_segments;
    std::map<int64_t, std::string> _segment_paths;
};

class MockRowsetReader : public RowsetReader {
public:
    MockRowsetReader(std::shared_ptr<MockRowset> rowset) : _rowset(rowset) {}

    Status init(RowsetReaderContext* read_context, const RowSetSplits& rs_splits) override {
        return Status::OK();
    }

    Status get_segment_iterators(RowsetReaderContext* read_context,
                                 std::vector<RowwiseIteratorUPtr>* out_iters,
                                 bool use_cache = false) override {
        return Status::OK();
    }

    void reset_read_options() override {}

    Status next_batch(Block* block) override {
        return Status::NotSupported("MockRowsetReader::next_batch not implemented");
    }

    Status next_batch(BlockView* block_view) override {
        return Status::NotSupported("MockRowsetReader::next_batch not implemented");
    }

    Status next_batch(BlockWithSameBit* block_view) override {
        return Status::NotSupported("MockRowsetReader::next_batch not implemented");
    }

    bool delete_flag() override { return false; }

    Version version() override { return Version(1, 1); }

    RowsetSharedPtr rowset() override { return _rowset; }

    int64_t filtered_rows() override { return 0; }

    uint64_t merged_rows() override { return 0; }

    RowsetTypePB type() const override { return BETA_ROWSET; }

    int64_t newest_write_timestamp() override { return 0; }

    void update_profile(RuntimeProfile* profile) override {}

    RowsetReaderSharedPtr clone() override { return std::make_shared<MockRowsetReader>(_rowset); }

    void set_topn_limit(size_t topn_limit) override {}

private:
    std::shared_ptr<MockRowset> _rowset;
};

} // namespace collection_statistics

class CollectionStatisticsTest : public ::testing::Test {
protected:
    void SetUp() override {
        stats_ = std::make_unique<CollectionStatistics>();
        runtime_state_ = std::make_shared<MockRuntimeState>();
        runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(1), 1001);
        test_dir_ = "./collection_statistics_test_" +
                    std::to_string(::testing::UnitTest::GetInstance()->random_seed());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(test_dir_).ok());
        // Merge-on-write collection reads the null bitmap through the query cache.
        previous_query_cache_ = ExecEnv::GetInstance()->get_inverted_index_query_cache();
        query_cache_.reset(
                segment_v2::InvertedIndexQueryCache::create_global_cache(1024 * 1024, 1));
        ExecEnv::GetInstance()->set_inverted_index_query_cache(query_cache_.get());
    }

    void TearDown() override {
        stats_.reset();
        runtime_state_.reset();
        ExecEnv::GetInstance()->set_inverted_index_query_cache(previous_query_cache_);
        query_cache_.reset();
        (void)io::global_local_filesystem()->delete_directory(test_dir_);
    }

    TabletSchemaSPtr create_tablet_schema_with_inverted_index() {
        auto tablet_schema = std::make_shared<TabletSchema>();

        TabletColumn column;
        column.set_unique_id(1);
        column.set_name("content");
        column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
        tablet_schema->append_column(column);

        TabletIndex index;
        index._index_id = 1;
        index._index_type = IndexType::INVERTED;
        index._col_unique_ids.push_back(1);
        std::map<std::string, std::string> properties;
        properties["parser"] = "standard";
        properties["support_phrase"] = "true";
        index._properties = properties;

        tablet_schema->append_index(std::move(index));

        return tablet_schema;
    }

    VExprContextSPtrs create_match_expr_contexts(const std::string& search_term = "search term") {
        VExprContextSPtrs contexts;

        auto match_expr =
                std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
        auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1));
        auto literal = std::make_shared<collection_statistics::MockVLiteral>(search_term);

        match_expr->_children.push_back(slot_ref);
        match_expr->_children.push_back(literal);

        auto context = std::make_shared<VExprContext>(match_expr);
        contexts.push_back(context);

        return contexts;
    }

    std::vector<RowSetSplits> create_mock_rowset_splits(int num_segments = 1) {
        std::vector<RowSetSplits> splits;

        auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
        auto rowset = std::make_shared<collection_statistics::MockRowset>(
                create_tablet_schema_with_inverted_index(), rowset_meta);
        rowset->set_num_segments(num_segments);

        for (int i = 0; i < num_segments; ++i) {
            rowset->set_segment_path(i, test_dir_ + "/segment_" + std::to_string(i) + ".dat");
        }

        auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);

        RowSetSplits split(reader);
        splits.push_back(split);

        return splits;
    }

    std::unique_ptr<CollectionStatistics> stats_;
    std::shared_ptr<MockRuntimeState> runtime_state_;
    std::string test_dir_;
    segment_v2::InvertedIndexQueryCache* previous_query_cache_ = nullptr;
    std::unique_ptr<segment_v2::InvertedIndexQueryCache> query_cache_;
};

TEST_F(CollectionStatisticsTest, CollectWithEmptyRowsetSplits) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto expr_contexts = create_match_expr_contexts();

    std::vector<RowSetSplits> empty_splits;

    auto status = stats_->collect(runtime_state_.get(), empty_splits, tablet_schema, expr_contexts,
                                  nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

TEST_F(CollectionStatisticsTest, DocsOnlyNormalizerCollectsScoringStatistics) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V3);
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    TabletColumn column;
    column.set_unique_id(1);
    column.set_name("content");
    column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(column);

    TabletIndex index;
    index._index_id = 1;
    index._index_type = IndexType::INVERTED;
    index._col_unique_ids.push_back(1);
    index._properties["normalizer"] = "lowercase";
    tablet_schema->append_index(std::move(index));

    std::vector<StorePath> paths;
    paths.emplace_back(test_dir_, 1024);
    auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
    ASSERT_TRUE(tmp_file_dirs->init().ok());
    ExecEnv::GetInstance()->set_tmp_file_dir(std::move(tmp_file_dirs));

    const std::string segment_path = test_dir_ + "/normalized_0.dat";
    const std::string prefix {
            segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)};
    io::FileWriterPtr compound_file;
    io::FileWriterOptions options;
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->create_file(segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(prefix),
                                &compound_file, &options)
                        .ok());
    segment_v2::IndexFileWriter file_writer(fs, prefix, "normalized", 0,
                                            InvertedIndexStorageFormatPB::V3,
                                            std::move(compound_file));
    const auto indexes = tablet_schema->inverted_indexs(1);
    ASSERT_EQ(indexes.size(), 1);
    std::unique_ptr<segment_v2::IndexColumnWriter> column_writer;
    auto create_status = segment_v2::IndexColumnWriter::create(
            &tablet_schema->column(0), &column_writer, &file_writer, indexes[0]);
    ASSERT_TRUE(create_status.ok()) << create_status;
    std::vector<Slice> values {Slice("ALPHA")};
    ASSERT_TRUE(column_writer->add_values("content", values.data(), values.size()).ok());
    ASSERT_TRUE(column_writer->finish().ok());
    ASSERT_TRUE(file_writer.begin_close().ok());
    ASSERT_TRUE(file_writer.finish_close().ok());

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status = stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                  create_match_expr_contexts("alpha"), nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(stats_->get_doc_num(), 1U);
    EXPECT_EQ(stats_->get_total_term_cnt_by_col(kContentStatistics), 1U);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(kContentStatistics, L"alpha"), 1U);

    segment_v2::IndexFileReader file_reader(fs, prefix, InvertedIndexStorageFormatPB::V3);
    ASSERT_TRUE(file_reader.init().ok());
    auto compound = file_reader.open(indexes[0]);
    ASSERT_TRUE(compound.has_value()) << compound.error();
    auto* raw_reader = lucene::index::IndexReader::open(compound->get());
    auto searcher = std::make_unique<lucene::search::IndexSearcher>(raw_reader, true);
    auto term_iter =
            segment_v2::TermIterator::create(nullptr, true, searcher->getReader(), L"1", "alpha");
    ::DocRange range;
    ASSERT_TRUE(term_iter->read_range(&range));
    ASSERT_EQ(range.doc_many_size_, 1);
    ASSERT_EQ(range.freq_many, nullptr);
    ASSERT_NE(range.norm_many, nullptr);
    EXPECT_EQ((*range.norm_many)[0], 1U);
}

TEST_F(CollectionStatisticsTest, MissingFieldIndexPreservesOtherFieldStatistics) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V3);
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    TabletColumn column;
    column.set_unique_id(1);
    column.set_name("content");
    column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(column);

    TabletIndex index;
    index._index_id = 1;
    index._index_type = IndexType::INVERTED;
    index._col_unique_ids.push_back(1);
    index._properties["normalizer"] = "lowercase";
    tablet_schema->append_index(std::move(index));

    std::vector<StorePath> paths;
    paths.emplace_back(test_dir_, 1024);
    auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
    ASSERT_TRUE(tmp_file_dirs->init().ok());
    ExecEnv::GetInstance()->set_tmp_file_dir(std::move(tmp_file_dirs));

    TabletColumn other = tablet_schema->column(0);
    other.set_unique_id(2);
    other.set_name("other");
    tablet_schema->append_column(other);
    TabletIndex other_index = *tablet_schema->inverted_indexs(1).front();
    other_index._index_id = 2;
    other_index._col_unique_ids = {2};
    tablet_schema->append_index(std::move(other_index));
    const std::vector<std::string> segment_paths {test_dir_ + "/only_content.dat",
                                                  test_dir_ + "/only_other.dat"};
    auto fs = io::global_local_filesystem();
    for (size_t ordinal = 0; ordinal < segment_paths.size(); ++ordinal) {
        const std::string prefix {segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                segment_paths[ordinal])};
        io::FileWriterPtr compound_file;
        io::FileWriterOptions options;
        ASSERT_TRUE(
                fs->create_file(segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(prefix),
                                &compound_file, &options)
                        .ok());
        segment_v2::IndexFileWriter file_writer(fs, prefix, "missing_field", ordinal,
                                                InvertedIndexStorageFormatPB::V3,
                                                std::move(compound_file));
        const auto& column = tablet_schema->column(ordinal);
        const auto indexes = tablet_schema->inverted_indexs(column.unique_id());
        ASSERT_EQ(1u, indexes.size());
        std::unique_ptr<segment_v2::IndexColumnWriter> writer;
        ASSERT_TRUE(
                segment_v2::IndexColumnWriter::create(&column, &writer, &file_writer, indexes[0])
                        .ok());
        std::vector<Slice> values {Slice("ALPHA")};
        ASSERT_TRUE(writer->add_values(column.name(), values.data(), values.size()).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(file_writer.begin_close().ok());
        ASSERT_TRUE(file_writer.finish_close().ok());
    }
    auto meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, meta);
    rowset->set_num_segments(2);
    for (int i = 0; i < 2; ++i) {
        rowset->set_segment_path(i, segment_paths[i]);
    }
    CollectInfoMap infos;
    ASSERT_TRUE(stats_->extract_collect_info(runtime_state_.get(),
                                             create_match_expr_contexts("alpha"), tablet_schema,
                                             &infos)
                        .ok());
    ASSERT_EQ(1u, infos.size());
    CollectInfo other_info = infos.begin()->second;
    other_info.lucene_field = L"2";
    other_info.index_meta = tablet_schema->inverted_indexs(2).front();
    infos.emplace(L"2", std::move(other_info));
    for (int i = 0; i < 2; ++i) {
        auto status =
                stats_->process_segment(rowset, i, tablet_schema.get(), infos, nullptr, nullptr);
        ASSERT_TRUE(status.ok()) << status;
    }
    EXPECT_EQ(2u, stats_->get_doc_num());
    EXPECT_EQ(1u, stats_->get_total_term_cnt_by_col(kContentStatistics));
    EXPECT_EQ(1u, stats_->get_total_term_cnt_by_col(L"2"));
    EXPECT_EQ(1u, stats_->get_term_doc_freq_by_col(kContentStatistics, L"alpha"));
    EXPECT_EQ(1u, stats_->get_term_doc_freq_by_col(L"2", L"alpha"));
}

TEST_F(CollectionStatisticsTest, CollectWithEmptyExpressions) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    VExprContextSPtrs empty_contexts;

    std::vector<RowSetSplits> empty_splits;

    auto status = stats_->collect(runtime_state_.get(), empty_splits, tablet_schema, empty_contexts,
                                  nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

TEST_F(CollectionStatisticsTest, CollectWithNonMatchExpression) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();

    VExprContextSPtrs contexts;
    auto non_match_expr =
            std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::BINARY_PRED);
    auto context = std::make_shared<VExprContext>(non_match_expr);
    contexts.push_back(context);

    std::vector<RowSetSplits> empty_splits;

    auto status =
            stats_->collect(runtime_state_.get(), empty_splits, tablet_schema, contexts, nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

TEST_F(CollectionStatisticsTest, CollectWithMultipleMatchExpressions) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();

    VExprContextSPtrs contexts;

    auto match_expr1 =
            std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref1 = std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1));
    auto literal1 = std::make_shared<collection_statistics::MockVLiteral>("term1");
    match_expr1->_children.push_back(slot_ref1);
    match_expr1->_children.push_back(literal1);
    contexts.push_back(std::make_shared<VExprContext>(match_expr1));

    auto match_expr2 =
            std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref2 = std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1));
    auto literal2 = std::make_shared<collection_statistics::MockVLiteral>("term2");
    match_expr2->_children.push_back(slot_ref2);
    match_expr2->_children.push_back(literal2);
    contexts.push_back(std::make_shared<VExprContext>(match_expr2));

    std::vector<RowSetSplits> empty_splits;

    auto status =
            stats_->collect(runtime_state_.get(), empty_splits, tablet_schema, contexts, nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

TEST_F(CollectionStatisticsTest, CollectWithNestedExpressions) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();

    VExprContextSPtrs contexts;

    auto and_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::BINARY_PRED);

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("nested term");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    auto other_expr =
            std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::BINARY_PRED);

    and_expr->_children.push_back(match_expr);
    and_expr->_children.push_back(other_expr);

    contexts.push_back(std::make_shared<VExprContext>(and_expr));

    std::vector<RowSetSplits> empty_splits;

    auto status =
            stats_->collect(runtime_state_.get(), empty_splits, tablet_schema, contexts, nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

TEST_F(CollectionStatisticsTest, CollectWithMockRowsetSplits) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto expr_contexts = create_match_expr_contexts();

    auto splits = create_mock_rowset_splits(2);

    auto status =
            stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts, nullptr);

    EXPECT_TRUE(status.ok());
}

TEST_F(CollectionStatisticsTest, CollectWithEmptySegments) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto expr_contexts = create_match_expr_contexts();

    auto splits = create_mock_rowset_splits(0);

    auto status =
            stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts, nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

TEST_F(CollectionStatisticsTest, CollectWithMultipleRowsetSplits) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto expr_contexts = create_match_expr_contexts();

    std::vector<RowSetSplits> splits;

    for (int i = 0; i < 3; ++i) {
        auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
        auto rowset =
                std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
        rowset->set_num_segments(0);

        auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);

        RowSetSplits split(reader);
        splits.push_back(split);
    }

    auto status =
            stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts, nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

class TestableCollectionStatistics : public CollectionStatistics {
public:
    void set_total_num_docs(uint64_t num_docs) { _total_num_docs = num_docs; }

    void set_total_num_tokens(const std::wstring& field_name, uint64_t num_tokens) {
        _total_num_tokens[field_name] = num_tokens;
    }

    void set_term_doc_freq(const std::wstring& field_name, const std::wstring& term,
                           uint64_t freq) {
        _term_doc_freqs[field_name][term] = freq;
    }
};

class CollectionStatisticsDetailedTest : public ::testing::Test {
protected:
    void SetUp() override { stats_ = std::make_unique<TestableCollectionStatistics>(); }

    void TearDown() override { stats_.reset(); }

    std::unique_ptr<TestableCollectionStatistics> stats_;
};

TEST_F(CollectionStatisticsDetailedTest, GetStatisticsWithValidData) {
    std::wstring field_name = L"test_field";
    std::wstring term = L"test_term";

    stats_->set_total_num_docs(1000);
    stats_->set_total_num_tokens(field_name, 5000);
    stats_->set_term_doc_freq(field_name, term, 100);

    EXPECT_EQ(stats_->get_doc_num(), 1000);
    EXPECT_EQ(stats_->get_total_term_cnt_by_col(field_name), 5000);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(field_name, term), 100);

    float expected_avg_dl = 5000.0f / 1000.0f;
    EXPECT_FLOAT_EQ(stats_->get_or_calculate_avg_dl(field_name), expected_avg_dl);

    float expected_idf = std::log(1 + (1000 - 100 + 0.5) / (100 + 0.5));
    EXPECT_FLOAT_EQ(stats_->get_or_calculate_idf(field_name, term), expected_idf);
}

TEST_F(CollectionStatisticsDetailedTest, GetStatisticsThrowsWhenDataNotExists) {
    std::wstring nonexistent_field = L"nonexistent";
    std::wstring nonexistent_term = L"nonexistent";

    // Test exceptions for missing data
    EXPECT_THROW(stats_->get_doc_num(), Exception);
    EXPECT_THROW(stats_->get_total_term_cnt_by_col(nonexistent_field), Exception);
    EXPECT_THROW(stats_->get_term_doc_freq_by_col(nonexistent_field, nonexistent_term), Exception);
    EXPECT_THROW(stats_->get_or_calculate_avg_dl(nonexistent_field), Exception);
    EXPECT_THROW(stats_->get_or_calculate_idf(nonexistent_field, nonexistent_term), Exception);
}

TEST_F(CollectionStatisticsDetailedTest, CachingMechanismWorks) {
    std::wstring field_name = L"test_field";
    std::wstring term = L"test_term";

    stats_->set_total_num_docs(1000);
    stats_->set_total_num_tokens(field_name, 5000);
    stats_->set_term_doc_freq(field_name, term, 100);

    float first_avg_dl = stats_->get_or_calculate_avg_dl(field_name);
    float first_idf = stats_->get_or_calculate_idf(field_name, term);

    stats_->set_total_num_docs(2000);
    stats_->set_total_num_tokens(field_name, 10000);
    stats_->set_term_doc_freq(field_name, term, 200);

    float second_avg_dl = stats_->get_or_calculate_avg_dl(field_name);
    float second_idf = stats_->get_or_calculate_idf(field_name, term);

    EXPECT_FLOAT_EQ(first_avg_dl, second_avg_dl);
    EXPECT_FLOAT_EQ(first_idf, second_idf);
}

TEST_F(CollectionStatisticsDetailedTest, HandlesZeroValuesCorrectly) {
    std::wstring field_name = L"test_field";
    std::wstring term = L"test_term";

    stats_->set_total_num_docs(0);
    EXPECT_THROW(stats_->get_doc_num(), Exception);

    stats_->set_total_num_docs(100);
    stats_->set_total_num_tokens(field_name, 0);
    stats_->set_term_doc_freq(field_name, term, 0);

    EXPECT_EQ(stats_->get_total_term_cnt_by_col(field_name), 0);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(field_name, term), 0);
    EXPECT_FLOAT_EQ(stats_->get_or_calculate_avg_dl(field_name), 0.0f);
}

TEST_F(CollectionStatisticsDetailedTest, IdfCalculationWithDifferentFrequencies) {
    std::wstring field_name = L"test_field";
    std::wstring common_term = L"common_term";
    std::wstring rare_term = L"rare_term";

    stats_->set_total_num_docs(1000);
    stats_->set_term_doc_freq(field_name, common_term, 500);
    stats_->set_term_doc_freq(field_name, rare_term, 10);

    float common_idf = stats_->get_or_calculate_idf(field_name, common_term);
    float rare_idf = stats_->get_or_calculate_idf(field_name, rare_term);

    EXPECT_GT(rare_idf, common_idf);
    EXPECT_GT(common_idf, 0);
    EXPECT_GT(rare_idf, 0);
}

// Scanners of one tablet each copy the tablet's statistics, so they must score identically.
TEST_F(CollectionStatisticsDetailedTest, CopyCollectedFromScoresLikeSource) {
    stats_->set_total_num_docs(1000);
    stats_->set_total_num_tokens(L"content", 5000);
    stats_->set_term_doc_freq(L"content", L"jobs", 37);

    CollectionStatistics copy;
    copy.copy_collected_from(*stats_);

    EXPECT_FLOAT_EQ(copy.get_or_calculate_idf(L"content", L"jobs"),
                    stats_->get_or_calculate_idf(L"content", L"jobs"));
    EXPECT_FLOAT_EQ(copy.get_or_calculate_avg_dl(L"content"),
                    stats_->get_or_calculate_avg_dl(L"content"));

    // The copy does not share the source's counters or derived caches.
    stats_->set_term_doc_freq(L"content", L"jobs", 900);
    CollectionStatistics recopied;
    recopied.copy_collected_from(*stats_);
    EXPECT_NE(recopied.get_or_calculate_idf(L"content", L"jobs"),
              copy.get_or_calculate_idf(L"content", L"jobs"));
}

TEST_F(CollectionStatisticsTest, TabletCollectionStatisticsCollectsOnceAndCopiesToEveryCaller) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto expr_contexts = create_match_expr_contexts();
    TabletCollectionStatistics tablet_statistics({});

    CollectionStatistics first;
    CollectionStatistics second;
    EXPECT_TRUE(tablet_statistics
                        .copy_to(runtime_state_.get(), tablet_schema, expr_contexts, nullptr,
                                 nullptr, &first)
                        .ok());
    EXPECT_TRUE(tablet_statistics
                        .copy_to(runtime_state_.get(), tablet_schema, expr_contexts, nullptr,
                                 nullptr, &second)
                        .ok());
}

namespace {

using collection_statistics_detail::count_listed_docs;
using collection_statistics_detail::exclude_hidden_docs;
using collection_statistics_detail::exclude_hidden_term_docs;
using collection_statistics_detail::SegmentScoringStats;
using collection_statistics_detail::sum_non_null_norm_lengths;
using collection_statistics_detail::sum_norm_lengths;
using collection_statistics_detail::sum_norm_lengths_of;

TabletSchemaSPtr create_english_index_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V3);
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    TabletColumn column;
    column.set_unique_id(1);
    column.set_name("content");
    column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    column.set_is_nullable(true);
    tablet_schema->append_column(column);

    TabletIndex index;
    index._index_id = 1;
    index._index_type = IndexType::INVERTED;
    index._col_unique_ids.push_back(1);
    index._properties["parser"] = "english";
    index._properties["support_phrase"] = "true";
    tablet_schema->append_index(std::move(index));
    return tablet_schema;
}

// Writes the inverted indexes of a segment holding `rows`, one document each, the rows of
// `null_rows` as NULL whatever their value.
Status write_index_segment(const TabletSchemaSPtr& tablet_schema, const std::string& test_dir,
                           const std::string& segment_path, const std::vector<std::string>& rows,
                           const std::set<size_t>& null_rows = {}) {
    std::vector<StorePath> paths;
    paths.emplace_back(test_dir, 1024);
    auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
    RETURN_IF_ERROR(tmp_file_dirs->init());
    ExecEnv::GetInstance()->set_tmp_file_dir(std::move(tmp_file_dirs));

    const std::string prefix {
            segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)};
    io::FileWriterPtr compound_file;
    io::FileWriterOptions options;
    auto fs = io::global_local_filesystem();
    RETURN_IF_ERROR(
            fs->create_file(segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(prefix),
                            &compound_file, &options));
    segment_v2::IndexFileWriter file_writer(fs, prefix, "hidden_rows", 0,
                                            InvertedIndexStorageFormatPB::V3,
                                            std::move(compound_file));
    for (const auto* index : tablet_schema->inverted_indexs(1)) {
        std::unique_ptr<segment_v2::IndexColumnWriter> column_writer;
        RETURN_IF_ERROR(segment_v2::IndexColumnWriter::create(&tablet_schema->column(0),
                                                              &column_writer, &file_writer, index));
        for (size_t row = 0; row < rows.size(); ++row) {
            if (null_rows.contains(row)) {
                RETURN_IF_ERROR(column_writer->add_nulls(1));
            } else {
                const Slice value(rows[row]);
                RETURN_IF_ERROR(column_writer->add_values("content", &value, 1));
            }
        }
        RETURN_IF_ERROR(column_writer->finish());
    }
    RETURN_IF_ERROR(file_writer.begin_close());
    return file_writer.finish_close();
}

std::vector<RowSetSplits> single_segment_splits(const TabletSchemaSPtr& tablet_schema,
                                                const std::string& segment_path) {
    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    return {RowSetSplits(reader)};
}

// A delete bitmap of its own tablet, marking `rows` of the first segment of the splits' rowset at
// `version`. The bitmap's aggregation cache is keyed by tablet and rowset, and the mock rowsets
// share their ids, so each bitmap takes its own tablet id.
MowHiddenRows hide_rows(const std::vector<RowSetSplits>& splits, int64_t tablet_id, int64_t version,
                        const std::vector<uint32_t>& rows) {
    MowHiddenRows hidden {.delete_bitmap = std::make_shared<DeleteBitmap>(tablet_id),
                          .version = version};
    const auto rowset_id = splits[0].rs_reader->rowset()->rowset_id();
    for (const uint32_t row : rows) {
        hidden.delete_bitmap->add({rowset_id, 0, version}, row);
    }
    return hidden;
}

// A reader of the CLucene index of a segment written by write_index_segment.
class SegmentIndexReader {
public:
    SegmentIndexReader(const TabletSchemaSPtr& tablet_schema, const std::string& segment_path)
            : _file_reader(
                      io::global_local_filesystem(),
                      std::string {segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                              segment_path)},
                      InvertedIndexStorageFormatPB::V3) {
        DORIS_CHECK(_file_reader.init().ok());
        auto compound = _file_reader.open(tablet_schema->inverted_indexs(1)[0]);
        DORIS_CHECK(compound.has_value());
        _searcher = std::make_unique<lucene::search::IndexSearcher>(
                lucene::index::IndexReader::open(compound->get()), true);
    }

    lucene::index::IndexReader* get() const { return _searcher->getReader(); }

private:
    segment_v2::IndexFileReader _file_reader;
    std::unique_ptr<lucene::search::IndexSearcher> _searcher;
};

} // namespace

// A replica whose segment still holds a row that a later load overwrote must collect the same
// statistics as a replica that compacted the row away, or the two score every row differently.
TEST_F(CollectionStatisticsTest, HiddenRowsAreCollectedLikeCompactedAway) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    auto tablet_schema = create_english_index_schema();
    // Forty-five tokens: CLucene's norm holds lengths exactly only up to 40.
    std::string overwritten;
    for (int i = 0; i < 44; ++i) {
        overwritten += "gamma ";
    }
    overwritten += "alpha";
    const std::string uncompacted_path = test_dir_ + "/hidden_rows_uncompacted_0.dat";
    const std::string compacted_path = test_dir_ + "/hidden_rows_compacted_0.dat";
    ASSERT_TRUE(write_index_segment(tablet_schema, test_dir_, uncompacted_path,
                                    {"alpha beta", overwritten, "beta gamma delta"})
                        .ok());
    ASSERT_TRUE(write_index_segment(tablet_schema, test_dir_, compacted_path,
                                    {"alpha beta", "beta gamma delta"})
                        .ok());

    struct Collected {
        uint64_t doc_count;
        uint64_t token_count;
        uint64_t alpha_doc_frequency;
        uint64_t gamma_doc_frequency;
        float avg_dl;
        float alpha_idf;
    };
    int64_t next_tablet_id = 9100;
    auto collect = [&](const std::string& segment_path,
                       const std::vector<uint32_t>& hidden_rows) -> Collected {
        auto splits = single_segment_splits(tablet_schema, segment_path);
        MowHiddenRows hidden = hide_rows(splits, next_tablet_id++, 5, hidden_rows);
        CollectionStatistics stats;
        const Status status =
                stats.collect(runtime_state_.get(), splits, tablet_schema,
                              create_match_expr_contexts("alpha gamma"), nullptr, &hidden);
        EXPECT_TRUE(status.ok()) << status;
        return {.doc_count = stats.get_doc_num(),
                .token_count = stats.get_total_term_cnt_by_col(kContentStatistics),
                .alpha_doc_frequency = stats.get_term_doc_freq_by_col(kContentStatistics, L"alpha"),
                .gamma_doc_frequency = stats.get_term_doc_freq_by_col(kContentStatistics, L"gamma"),
                .avg_dl = stats.get_or_calculate_avg_dl(kContentStatistics),
                .alpha_idf = stats.get_or_calculate_idf(kContentStatistics, L"alpha")};
    };

    const Collected uncompacted = collect(uncompacted_path, {1});
    const Collected compacted = collect(compacted_path, {});
    EXPECT_EQ(uncompacted.doc_count, 2);
    EXPECT_EQ(uncompacted.token_count, 5);
    EXPECT_EQ(uncompacted.alpha_doc_frequency, 1);
    EXPECT_EQ(uncompacted.gamma_doc_frequency, 1);
    EXPECT_EQ(uncompacted.doc_count, compacted.doc_count);
    EXPECT_EQ(uncompacted.token_count, compacted.token_count);
    EXPECT_EQ(uncompacted.alpha_doc_frequency, compacted.alpha_doc_frequency);
    EXPECT_EQ(uncompacted.gamma_doc_frequency, compacted.gamma_doc_frequency);
    EXPECT_EQ(uncompacted.avg_dl, compacted.avg_dl);
    EXPECT_EQ(uncompacted.alpha_idf, compacted.alpha_idf);

    // Without the delete bitmap the overwritten row is counted, with its exact length.
    ASSERT_TRUE(stats_->collect(runtime_state_.get(),
                                single_segment_splits(tablet_schema, uncompacted_path),
                                tablet_schema, create_match_expr_contexts("alpha gamma"), nullptr)
                        .ok());
    EXPECT_EQ(stats_->get_doc_num(), 3);
    EXPECT_EQ(stats_->get_total_term_cnt_by_col(kContentStatistics), 50);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(kContentStatistics, L"alpha"), 2);
}

// A tablet whose rows were all deleted or overwritten still has segments to collect from, but no
// document a query can match. Its statistics are empty, not missing.
TEST_F(CollectionStatisticsTest, AllRowsHiddenCollectsEmptyStatistics) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    auto tablet_schema = create_english_index_schema();
    const std::string segment_path = test_dir_ + "/all_rows_hidden_0.dat";
    ASSERT_TRUE(write_index_segment(tablet_schema, test_dir_, segment_path, {"alpha beta", "alpha"})
                        .ok());

    auto splits = single_segment_splits(tablet_schema, segment_path);
    MowHiddenRows hidden = hide_rows(splits, 9200, 3, {0, 1});
    const Status status = stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                          create_match_expr_contexts("alpha"), nullptr, &hidden);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(stats_->get_doc_num(), 0);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(kContentStatistics, L"alpha"), 0);
    EXPECT_TRUE(std::isfinite(stats_->get_or_calculate_avg_dl(kContentStatistics)));
    EXPECT_TRUE(std::isfinite(stats_->get_or_calculate_idf(kContentStatistics, L"alpha")));

    // Without any collected segment the statistics are still reported missing.
    CollectionStatistics nothing_collected;
    EXPECT_THROW(nothing_collected.get_doc_num(), Exception);
}

// NULL rows have no tokens. A merge-on-write tablet, whose token count comes from the norms, counts
// them as documents without tokens, as a table without a delete bitmap does.
TEST_F(CollectionStatisticsTest, NullRowsCountAsDocumentsWithoutTokens) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    auto tablet_schema = create_english_index_schema();
    const std::string segment_path = test_dir_ + "/null_rows_0.dat";
    ASSERT_TRUE(write_index_segment(tablet_schema, test_dir_, segment_path,
                                    {"alpha beta", "", "alpha", "", "beta gamma delta"}, {1, 3})
                        .ok());
    auto splits = single_segment_splits(tablet_schema, segment_path);
    auto collect = [&](const MowHiddenRows* hidden) {
        CollectionStatistics stats;
        const Status status = stats.collect(runtime_state_.get(), splits, tablet_schema,
                                            create_match_expr_contexts("alpha"), nullptr, hidden);
        EXPECT_TRUE(status.ok()) << status;
        return std::make_pair(stats.get_doc_num(),
                              stats.get_total_term_cnt_by_col(kContentStatistics));
    };

    const auto without_bitmap = collect(nullptr);
    EXPECT_EQ(without_bitmap.first, 5);
    EXPECT_EQ(without_bitmap.second, 6);
    MowHiddenRows nothing_hidden = hide_rows(splits, 9300, 2, {});
    EXPECT_EQ(collect(&nothing_hidden), without_bitmap);

    // A hidden NULL row leaves the document count and still adds no tokens.
    MowHiddenRows null_hidden = hide_rows(splits, 9301, 2, {1});
    EXPECT_EQ(collect(&null_hidden), std::make_pair(uint64_t {4}, uint64_t {6}));

    // The norms of the NULL rows stand for one token each; their lengths are left out.
    SegmentIndexReader reader(tablet_schema, segment_path);
    uint64_t all_lengths = 0;
    ASSERT_TRUE(sum_norm_lengths(reader.get(), L"1", &all_lengths).ok());
    EXPECT_EQ(all_lengths, 8);
    const std::vector<uint32_t> null_docs {1, 3};
    uint64_t non_null_lengths = 0;
    ASSERT_TRUE(sum_non_null_norm_lengths(reader.get(), L"1", null_docs, &non_null_lengths).ok());
    EXPECT_EQ(non_null_lengths, 6);
    const std::vector<uint32_t> beyond {5};
    EXPECT_EQ(sum_non_null_norm_lengths(reader.get(), L"1", beyond, &non_null_lengths).code(),
              ErrorCode::INVERTED_INDEX_FILE_CORRUPTED);
    EXPECT_EQ(sum_norm_lengths_of(reader.get(), L"1", beyond, &non_null_lengths).code(),
              ErrorCode::INVERTED_INDEX_FILE_CORRUPTED);
}

// The hidden rows a term lists are counted by leaping over the postings between them when they
// are rare, and otherwise by walking them alongside the decoded postings.
TEST_F(CollectionStatisticsTest, CountListedDocsLeapsOrScansOverHiddenRows) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    auto tablet_schema = create_english_index_schema();
    std::vector<std::string> rows;
    for (int i = 0; i < 300; ++i) {
        rows.emplace_back(i % 3 == 0 ? "alpha beta" : "beta");
    }
    const std::string segment_path = test_dir_ + "/count_listed_0.dat";
    ASSERT_TRUE(write_index_segment(tablet_schema, test_dir_, segment_path, rows).ok());
    SegmentIndexReader reader(tablet_schema, segment_path);
    auto postings = [&](const std::string& term) {
        return segment_v2::TermIterator::create(nullptr, false, reader.get(), L"1", term);
    };

    // Eight rows among the 100 postings of alpha are walked alongside them; among the 300 of
    // beta, leapt to.
    const std::vector<uint32_t> hidden {0, 1, 2, 3, 150, 151, 297, 299};
    // 0, 3, 150 and 297 hold alpha.
    EXPECT_EQ(count_listed_docs(*postings("alpha"), hidden), 4);
    EXPECT_EQ(count_listed_docs(*postings("beta"), hidden), hidden.size());
    EXPECT_EQ(count_listed_docs(*postings("omega"), hidden), 0);
    EXPECT_EQ(count_listed_docs(*postings("alpha"), std::span<const uint32_t> {}), 0);

    // Many rows among the contiguous postings of beta are walked alongside them, a block at a
    // time.
    std::vector<uint32_t> many;
    for (uint32_t row = 5; row < 300; row += 7) {
        many.push_back(row);
    }
    EXPECT_EQ(count_listed_docs(*postings("beta"), many), many.size());
    // Those that are multiples of 3 hold alpha.
    uint64_t alpha_rows = 0;
    for (const uint32_t row : many) {
        alpha_rows += row % 3 == 0 ? 1 : 0;
    }
    EXPECT_EQ(count_listed_docs(*postings("alpha"), many), alpha_rows);

    uint64_t doc_frequency = 100;
    ASSERT_TRUE(exclude_hidden_term_docs(*postings("alpha"), hidden, &doc_frequency).ok());
    EXPECT_EQ(doc_frequency, 96);
    uint64_t too_small = 3;
    EXPECT_EQ(exclude_hidden_term_docs(*postings("alpha"), hidden, &too_small).code(),
              ErrorCode::INVERTED_INDEX_FILE_CORRUPTED);

    uint64_t lengths = 0;
    ASSERT_TRUE(sum_norm_lengths(reader.get(), L"1", &lengths).ok());
    EXPECT_EQ(lengths, 400);
    ASSERT_TRUE(sum_norm_lengths_of(reader.get(), L"1", hidden, &lengths).ok());
    EXPECT_EQ(lengths, 12);
    // A field without norms has no lengths to sum.
    EXPECT_EQ(sum_norm_lengths_of(reader.get(), L"no_such_field", hidden, &lengths).code(),
              ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
}

TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenDocsSumsNormsOfReturnedRows) {
    const std::vector<uint64_t> norm_lengths {3, 5, 2, 7};
    auto sum_of = [&norm_lengths](std::span<const uint32_t> docs, uint64_t* out) {
        *out = 0;
        for (const uint32_t doc : docs) {
            *out += norm_lengths[doc];
        }
        return Status::OK();
    };
    const roaring::Roaring no_nulls;
    SegmentScoringStats stats {.doc_count = 4, .token_count = 1000, .has_norms = true};
    const std::vector<uint32_t> hidden {1, 3};
    ASSERT_TRUE(exclude_hidden_docs(hidden, no_nulls, 17, sum_of, &stats).ok());
    EXPECT_EQ(stats.doc_count, 2);
    EXPECT_EQ(stats.token_count, 5);

    // With nothing hidden the token count still comes from the norms, as on a replica that
    // compacted the hidden rows away.
    stats = {.doc_count = 4, .token_count = 1000, .has_norms = true};
    ASSERT_TRUE(exclude_hidden_docs({}, no_nulls, 17, sum_of, &stats).ok());
    EXPECT_EQ(stats.doc_count, 4);
    EXPECT_EQ(stats.token_count, 17);
}

TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenDocsWithoutNormsCountsOneTokenPerRow) {
    auto never = [](std::span<const uint32_t>, uint64_t*) {
        ADD_FAILURE() << "an index without norms reads none";
        return Status::OK();
    };
    SegmentScoringStats stats {.doc_count = 5, .token_count = 9, .has_norms = false};
    const std::vector<uint32_t> hidden {0, 4};
    roaring::Roaring nulls;
    nulls.add(1);
    ASSERT_TRUE(exclude_hidden_docs(hidden, nulls, 0, never, &stats).ok());
    EXPECT_EQ(stats.doc_count, 3);
    EXPECT_EQ(stats.token_count, 3);
}

TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenDocsRejectsRowBeyondIndex) {
    auto sum_of = [](std::span<const uint32_t>, uint64_t* out) {
        *out = 0;
        return Status::OK();
    };
    SegmentScoringStats stats {.doc_count = 2, .token_count = 2, .has_norms = true};
    const std::vector<uint32_t> hidden {2};
    const Status status = exclude_hidden_docs(hidden, roaring::Roaring {}, 2, sum_of, &stats);
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << status;
}

// A NULL row is a document without tokens, though its norm stands for one: it stays in the
// document count and its length is left out, hidden or not.
TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenDocsLeavesOutLengthsOfNullRows) {
    const std::vector<uint64_t> norm_lengths {3, 5, 1, 7, 1};
    std::vector<uint32_t> summed;
    auto sum_of = [&](std::span<const uint32_t> docs, uint64_t* out) {
        *out = 0;
        for (const uint32_t doc : docs) {
            summed.push_back(doc);
            *out += norm_lengths[doc];
        }
        return Status::OK();
    };
    roaring::Roaring nulls;
    nulls.add(2);
    nulls.add(4);
    // 3 + 5 + 7, the lengths of the non-NULL rows.
    constexpr uint64_t kNonNullLengths = 15;

    SegmentScoringStats stats {.doc_count = 5, .token_count = 1000, .has_norms = true};
    ASSERT_TRUE(exclude_hidden_docs({}, nulls, kNonNullLengths, sum_of, &stats).ok());
    EXPECT_EQ(stats.doc_count, 5);
    EXPECT_EQ(stats.token_count, 15);

    stats = {.doc_count = 5, .token_count = 1000, .has_norms = true};
    const std::vector<uint32_t> hidden {1, 2};
    ASSERT_TRUE(exclude_hidden_docs(hidden, nulls, kNonNullLengths, sum_of, &stats).ok());
    EXPECT_EQ(stats.doc_count, 3);
    EXPECT_EQ(stats.token_count, 10);
    // Only the hidden non-NULL row's norm is read.
    EXPECT_EQ(summed, std::vector<uint32_t> {1});
}

TEST_F(CollectionStatisticsTest, CollectWithCastWrappedSlotRef) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();

    VExprContextSPtrs contexts;

    // match_pred(left: CAST(slot_ref), right: literal)
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto cast_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::CAST_EXPR);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("cast term");

    cast_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(cast_expr);
    match_expr->_children.push_back(literal);

    contexts.push_back(std::make_shared<VExprContext>(match_expr));

    std::vector<RowSetSplits> empty_splits;
    auto status =
            stats_->collect(runtime_state_.get(), empty_splits, tablet_schema, contexts, nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

TEST_F(CollectionStatisticsTest, CollectWithDoubleCastWrappedSlotRef) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();

    VExprContextSPtrs contexts;

    // match_pred(left: CAST(CAST(slot_ref)), right: literal)
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto outer_cast = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::CAST_EXPR);
    auto inner_cast = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::CAST_EXPR);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("double cast term");

    inner_cast->_children.push_back(slot_ref);
    outer_cast->_children.push_back(inner_cast);
    match_expr->_children.push_back(outer_cast);
    match_expr->_children.push_back(literal);

    contexts.push_back(std::make_shared<VExprContext>(match_expr));

    std::vector<RowSetSplits> empty_splits;
    auto status =
            stats_->collect(runtime_state_.get(), empty_splits, tablet_schema, contexts, nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

// Regression for AIR-36: match score collection must resolve indexes for
// variant sub-columns whose indexes live in _path_set_info_map (typed paths or
// inherited sub-column indexes). The previous simple lookup using
// inverted_indexs(col_unique_id, suffix_path) missed those indexes.
TEST_F(CollectionStatisticsTest, ExtractCollectInfoForVariantSubcolumnIndex) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kVariantUid = 9001;

    TabletColumn variant_col;
    variant_col.set_unique_id(kVariantUid);
    variant_col.set_name("v");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    tablet_schema->append_column(variant_col);

    TabletColumn sub_col;
    sub_col.set_unique_id(-1);
    sub_col.set_name("v.host");
    sub_col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    sub_col.set_parent_unique_id(kVariantUid);
    PathInData path("v.host");
    sub_col.set_path_info(path);
    tablet_schema->append_column(sub_col);

    auto sub_index = std::make_shared<TabletIndex>();
    TabletIndexPB index_pb;
    index_pb.set_index_id(2001);
    index_pb.set_index_name("variant_subcolumn_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "standard";
    (*props)["support_phrase"] = "true";
    sub_index->init_from_pb(index_pb);

    TabletSchema::PathsSetInfo path_set_info;
    TabletIndexes sub_indexes = {sub_index};
    path_set_info.subcolumn_indexes["host"] = sub_indexes;
    std::unordered_map<int32_t, TabletSchema::PathsSetInfo> path_set_info_map;
    path_set_info_map[kVariantUid] = std::move(path_set_info);
    tablet_schema->set_path_set_info(std::move(path_set_info_map));

    EXPECT_TRUE(tablet_schema->inverted_indexs(kVariantUid, "host").empty());

    auto found = tablet_schema->inverted_indexs(tablet_schema->column(/*ordinal=*/1));
    ASSERT_EQ(found.size(), 1u);
    EXPECT_EQ(found[0]->index_name(), "variant_subcolumn_idx");

    constexpr int kSlotId = 42;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kVariantUid);

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref =
            std::make_shared<collection_statistics::MockVSlotRef>("v.host", SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("foo");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    VExprContextSPtrs contexts;
    contexts.push_back(std::make_shared<VExprContext>(match_expr));

    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status = stats_->extract_collect_info(runtime_state_.get(), contexts, tablet_schema,
                                               &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(segment_v2::match_statistics_field(
            StringHelper::to_wstring(std::to_string(kVariantUid) + ".v.host"), ""));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_name(), "variant_subcolumn_idx");
}

// Regression for score on a dynamic variant sub-column inherited from a plain
// parent variant inverted index (no field_pattern template). Matches the
// scan-time schema shape: _init_variant_columns materializes the accessed
// path as an extracted VARIANT placeholder, so neither inverted_indexs(column)
// nor generate_sub_column_info resolves the parent index. Collector clones
// the parent's non-field-pattern indexes with the variant path as suffix.
TEST_F(CollectionStatisticsTest, ExtractCollectInfoForVariantParentIndexWithoutTemplate) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kVariantUid = 9004;

    TabletColumn variant_col;
    variant_col.set_unique_id(kVariantUid);
    variant_col.set_name("v");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    tablet_schema->append_column(variant_col);

    TabletColumn sub_col;
    sub_col.set_unique_id(-1);
    sub_col.set_name("v.key");
    sub_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    sub_col.set_parent_unique_id(kVariantUid);
    PathInData path("v.key");
    sub_col.set_path_info(path);
    tablet_schema->append_column(sub_col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2004);
    index_pb.set_index_name("variant_parent_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "english";
    (*props)["support_phrase"] = "true";

    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    // Pre-conditions: column-aware lookup is empty (no inheritance pre-populated)
    // and generate_sub_column_info returns false (no field_pattern template).
    // The collector must still resolve through the VARIANT-placeholder branch.
    ASSERT_TRUE(tablet_schema->inverted_indexs(tablet_schema->column(/*ordinal=*/1)).empty());
    ASSERT_EQ(tablet_schema->inverted_indexs(kVariantUid).size(), 1u);
    TabletSchema::SubColumnInfo sub_column_info;
    ASSERT_FALSE(variant_util::generate_sub_column_info(*tablet_schema, kVariantUid, "key",
                                                        &sub_column_info));

    constexpr int kSlotId = 45;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kVariantUid, "v.key",
                                                        {"key"});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto cast_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::CAST_EXPR);
    cast_expr->_data_type = std::make_shared<DataTypeString>();
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("v.key", SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("abc");
    cast_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(cast_expr);
    match_expr->_children.push_back(literal);

    VExprContextSPtrs contexts;
    contexts.push_back(std::make_shared<VExprContext>(match_expr));

    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status = stats_->extract_collect_info(runtime_state_.get(), contexts, tablet_schema,
                                               &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(segment_v2::match_statistics_field(
            StringHelper::to_wstring(std::to_string(kVariantUid) + ".v.key"), ""));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    ASSERT_NE(it->second.owned_index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_name(), "variant_parent_idx");
}

namespace {

// Build a sub-column template for the parent variant column. pattern_type has no
// public setter on TabletColumn, so construct through ColumnPB.
TabletColumn make_subcolumn_template(const std::string& pattern, PatternTypePB pattern_type) {
    ColumnPB column_pb;
    column_pb.set_unique_id(-1);
    column_pb.set_name(pattern);
    column_pb.set_type("STRING");
    column_pb.set_is_nullable(true);
    column_pb.set_pattern_type(pattern_type);

    TabletColumn templ;
    templ.init_from_pb(column_pb);
    return templ;
}

} // namespace

TEST_F(CollectionStatisticsTest, ExtractCollectInfoForVariantFieldPatternIndex) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kVariantUid = 9002;

    TabletColumn variant_col;
    variant_col.set_unique_id(kVariantUid);
    variant_col.set_name("meta");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    TabletColumn host_template = make_subcolumn_template("host", PatternTypePB::MATCH_NAME);
    variant_col.add_sub_column(host_template);
    tablet_schema->append_column(variant_col);

    TabletColumn sub_col;
    sub_col.set_unique_id(-1);
    sub_col.set_name("meta.host");
    sub_col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    sub_col.set_parent_unique_id(kVariantUid);
    PathInData path("meta.host");
    sub_col.set_path_info(path);
    tablet_schema->append_column(sub_col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2002);
    index_pb.set_index_name("variant_field_pattern_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "standard";
    (*props)["support_phrase"] = "true";
    (*props)["field_pattern"] = "host";

    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    ASSERT_TRUE(tablet_schema->inverted_indexs(tablet_schema->column(/*ordinal=*/1)).empty());
    ASSERT_EQ(tablet_schema->inverted_index_by_field_pattern(kVariantUid, "host").size(), 1u);

    constexpr int kSlotId = 43;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kVariantUid, "meta.host",
                                                        {"host"});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref =
            std::make_shared<collection_statistics::MockVSlotRef>("meta.host", SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("alpha");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    VExprContextSPtrs contexts;
    contexts.push_back(std::make_shared<VExprContext>(match_expr));

    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status = stats_->extract_collect_info(runtime_state_.get(), contexts, tablet_schema,
                                               &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(segment_v2::match_statistics_field(
            StringHelper::to_wstring(std::to_string(kVariantUid) + ".meta.host"), ""));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    ASSERT_NE(it->second.owned_index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_name(), "variant_field_pattern_idx");
}

// Regression: field_pattern="user.*" is registered under the pattern string,
// while the query slot resolves to column_paths=["user", "name"]. The fallback
// must match the parent variant's sub-column template first, then use the
// matched pattern to fetch the index, and collect under the actual Lucene field.
TEST_F(CollectionStatisticsTest, ExtractCollectInfoForVariantFieldPatternGlobIndex) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kVariantUid = 9003;

    TabletColumn variant_col;
    variant_col.set_unique_id(kVariantUid);
    variant_col.set_name("meta");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    TabletColumn glob_template = make_subcolumn_template("user.*", PatternTypePB::MATCH_NAME_GLOB);
    variant_col.add_sub_column(glob_template);
    tablet_schema->append_column(variant_col);

    TabletColumn sub_col;
    sub_col.set_unique_id(-1);
    sub_col.set_name("meta.user.name");
    sub_col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    sub_col.set_parent_unique_id(kVariantUid);
    PathInData path("meta.user.name");
    sub_col.set_path_info(path);
    tablet_schema->append_column(sub_col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2003);
    index_pb.set_index_name("variant_field_pattern_glob_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "standard";
    (*props)["support_phrase"] = "true";
    (*props)["field_pattern"] = "user.*";

    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    ASSERT_TRUE(tablet_schema->inverted_indexs(tablet_schema->column(/*ordinal=*/1)).empty());
    ASSERT_TRUE(tablet_schema->inverted_index_by_field_pattern(kVariantUid, "user.name").empty());
    ASSERT_EQ(tablet_schema->inverted_index_by_field_pattern(kVariantUid, "user.*").size(), 1u);
    TabletSchema::SubColumnInfo sub_column_info;
    ASSERT_TRUE(variant_util::generate_sub_column_info(*tablet_schema, kVariantUid, "user.name",
                                                       &sub_column_info));
    ASSERT_EQ(sub_column_info.indexes.size(), 1u);
    EXPECT_EQ(sub_column_info.column.suffix_path(), "meta.user.name");
    EXPECT_EQ(sub_column_info.indexes[0]->index_name(), "variant_field_pattern_glob_idx");

    constexpr int kSlotId = 44;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kVariantUid,
                                                        "meta.user.name", {"user", "name"});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("meta.user.name",
                                                                          SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("alice");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    VExprContextSPtrs contexts;
    contexts.push_back(std::make_shared<VExprContext>(match_expr));

    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status = stats_->extract_collect_info(runtime_state_.get(), contexts, tablet_schema,
                                               &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(segment_v2::match_statistics_field(
            StringHelper::to_wstring(std::to_string(kVariantUid) + ".meta.user.name"), ""));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    ASSERT_NE(it->second.owned_index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_name(), "variant_field_pattern_glob_idx");
}

// E1: Match predicate whose left subtree contains no VSlotRef.
// find_slot_ref recurses through children; when it returns nullptr the
// collector reports INVERTED_INDEX_NOT_SUPPORTED.
// Calls MatchPredicateCollector::collect() directly so coverage attribution
// is not muddied by extract_collect_info's virtual-dispatch indirection.
TEST_F(CollectionStatisticsTest, CollectMissingSlotRefReturnsError) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    TabletColumn col;
    col.set_unique_id(1001);
    col.set_name("c");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto literal_left = std::make_shared<collection_statistics::MockVLiteral>("foo");
    auto literal_right = std::make_shared<collection_statistics::MockVLiteral>("bar");
    match_expr->_children.push_back(literal_left);
    match_expr->_children.push_back(literal_right);

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    EXPECT_TRUE(status.msg().find("Cannot find slot reference") != std::string::npos);
}

// E2: SlotRef points to a slot_id absent from the runtime descriptor table.
TEST_F(CollectionStatisticsTest, CollectMissingSlotDescriptorReturnsError) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    TabletColumn col;
    col.set_unique_id(1002);
    col.set_name("c");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    constexpr int kAbsentSlotId = 99999;

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref =
            std::make_shared<collection_statistics::MockVSlotRef>("c", SlotId(kAbsentSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("v");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    EXPECT_TRUE(status.msg().find("Cannot find slot descriptor") != std::string::npos);
}

// E3: SlotRef name does not exist in tablet_schema (field_index returns -1).
TEST_F(CollectionStatisticsTest, CollectUnknownColumnNameReturnsError) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    TabletColumn col;
    col.set_unique_id(1003);
    col.set_name("declared");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    constexpr int kSlotId = 50;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), 1003, "missing", {});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref =
            std::make_shared<collection_statistics::MockVSlotRef>("missing", SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("v");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    EXPECT_TRUE(status.msg().find("Cannot find column index") != std::string::npos);
}

// I1 + L3 + O1: Plain string column with a direct inverted index.
// Direct hit produces a CollectInfo whose owned_index_meta is null
// (the meta lives in the schema and is not cloned).
TEST_F(CollectionStatisticsTest, CollectDirectIndexHitFromSchema) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1100;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("note");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2100);
    index_pb.set_index_name("note_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kColUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "english";
    (*props)["support_phrase"] = "true";
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 60;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "note", {});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("note", SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("hello world");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(segment_v2::match_statistics_field(
            StringHelper::to_wstring(std::to_string(kColUid)), ""));
    ASSERT_NE(it, collect_infos.end());
    EXPECT_NE(it->second.index_meta, nullptr);
    EXPECT_EQ(it->second.owned_index_meta, nullptr); // O1: schema-direct meta is not owned
    EXPECT_FALSE(it->second.term_infos.empty());
}

// I2: Plain string column with no index and not an extracted variant
// sub-column. Fallback path does not apply (column.is_extracted_column()
// is false). In BE_TEST builds the empty-index check is skipped, so
// collect returns OK with no CollectInfo emitted.
TEST_F(CollectionStatisticsTest, CollectNotExtractedColumnSkipsFallback) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1200;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("plain");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);
    // no index appended

    constexpr int kSlotId = 70;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "plain", {});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("plain", SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("v");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    EXPECT_TRUE(collect_infos.empty());
}

// L1: Index whose properties do not request an analyzer (should_analyzer returns false). A keyword
// MATCH scores like SEARCH on the same field, so its whole value is collected as one term.
TEST_F(CollectionStatisticsTest, CollectsKeywordIndexValueAsOneTerm) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1300;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("kw");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2300);
    index_pb.set_index_name("kw_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kColUid);
    // No "parser" property -> should_analyzer returns false
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 80;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "kw", {});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("kw", SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("Hello World");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1U);
    const auto& collect_info = collect_infos.begin()->second;
    ASSERT_NE(collect_info.index_meta, nullptr);
    EXPECT_EQ(collect_info.index_meta->index_id(), 2300);
    ASSERT_EQ(collect_info.term_infos.size(), 1U);
    EXPECT_EQ(collect_info.term_infos.begin()->get_single_term(), "Hello World");
}

// L2: Index whose analyzer is set (should_analyzer returns true) but does
// not declare "support_phrase=true". MockVExpr drives MATCH_PHRASE opcode,
// so is_need_similarity_score returns false and the index is skipped.
// A regexp scores a constant, so it collects no statistics even on an index whose MATCH_ANY does:
// analyzing its pattern 'ap.*' would register the made-up term "ap".
TEST_F(CollectionStatisticsTest, RegexpCollectsNoStatistics) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1360;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("body");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2360);
    index_pb.set_index_name("body_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kColUid);
    (*index_pb.mutable_properties())["parser"] = "english";
    (*index_pb.mutable_properties())["support_phrase"] = "true";
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 86;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "body", {});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("body", SlotId(kSlotId)));
    match_expr->_children.push_back(std::make_shared<collection_statistics::MockVLiteral>("ap.*"));

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    match_expr->_opcode = TExprOpcode::MATCH_ANY;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    EXPECT_EQ(collect_infos.size(), 1U);

    collect_infos.clear();
    match_expr->_opcode = TExprOpcode::MATCH_REGEXP;
    status = collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    EXPECT_TRUE(collect_infos.empty());
}

TEST_F(CollectionStatisticsTest, CollectSkipsIndexWithoutSimilarityScore) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1350;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("body");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2350);
    index_pb.set_index_name("body_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kColUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "english"; // should_analyzer == true
    // Intentionally omit "support_phrase" -> is_need_similarity_score == false
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 85;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "body", {});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("body", SlotId(kSlotId));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("hello");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    EXPECT_TRUE(collect_infos.empty());
}

// L4: Two MATCH predicates on the same column produce CollectInfo entries
// keyed on the same field_name; the second insertion merges term_infos
// into the first entry.
TEST_F(CollectionStatisticsTest, CollectMergesTermsForSameFieldName) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1400;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("doc");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2400);
    index_pb.set_index_name("doc_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kColUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "english";
    (*props)["support_phrase"] = "true";
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 90;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "doc", {});

    auto build_match = [&](const std::string& term) {
        auto m = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
        auto s = std::make_shared<collection_statistics::MockVSlotRef>("doc", SlotId(kSlotId));
        auto l = std::make_shared<collection_statistics::MockVLiteral>(term);
        m->_children.push_back(s);
        m->_children.push_back(l);
        return m;
    };

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto first = collector.collect(runtime_state_.get(), tablet_schema, build_match("alpha"),
                                   &collect_infos);
    ASSERT_TRUE(first.ok()) << first.msg();
    auto second = collector.collect(runtime_state_.get(), tablet_schema, build_match("beta"),
                                    &collect_infos);
    ASSERT_TRUE(second.ok()) << second.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(segment_v2::match_statistics_field(
            StringHelper::to_wstring(std::to_string(kColUid)), ""));
    ASSERT_NE(it, collect_infos.end());
    EXPECT_GE(it->second.term_infos.size(), 2u); // both "alpha" and "beta" present
}

// Test-only subclass that exposes the protected helpers of PredicateCollector.
class TestablePredicateCollector : public MatchPredicateCollector {
public:
    using MatchPredicateCollector::build_field_name;
    using MatchPredicateCollector::find_slot_ref;
};

// find_slot_ref: null shared_ptr returns nullptr (early-return branch).
TEST_F(CollectionStatisticsTest, FindSlotRefHandlesNullExpr) {
    TestablePredicateCollector collector;
    VExprSPtr null_expr;
    EXPECT_EQ(collector.find_slot_ref(null_expr), nullptr);
}

// find_slot_ref: when expr is a non-CAST wrapper containing a SLOT_REF in its
// children, the recursive descent finds the slot via the for-loop body.
TEST_F(CollectionStatisticsTest, FindSlotRefRecursesIntoChildren) {
    TestablePredicateCollector collector;
    auto wrapper = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::FUNCTION_CALL);
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("c", SlotId(99));
    wrapper->_children.push_back(slot_ref);
    EXPECT_EQ(collector.find_slot_ref(wrapper), slot_ref.get());
}

// find_slot_ref: leaf non-slot (no children) returns nullptr after for-loop.
TEST_F(CollectionStatisticsTest, FindSlotRefReturnsNullForLeafNonSlot) {
    TestablePredicateCollector collector;
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("x");
    EXPECT_EQ(collector.find_slot_ref(literal), nullptr);
}

// build_field_name: non-empty suffix is appended with a dot separator.
TEST_F(CollectionStatisticsTest, BuildFieldNameWithSuffix) {
    TestablePredicateCollector collector;
    EXPECT_EQ(collector.build_field_name(42, "a.b"), "42.a.b");
}

// build_field_name: empty suffix returns just the unique id as string.
TEST_F(CollectionStatisticsTest, BuildFieldNameWithoutSuffix) {
    TestablePredicateCollector collector;
    EXPECT_EQ(collector.build_field_name(42, ""), "42");
}

TEST(TermInfoComparerTest, OrdersByTermAndDedups) {
    using doris::TermInfoComparer;
    using doris::segment_v2::TermInfo;

    std::set<TermInfo, TermInfoComparer> terms;

    TermInfo t1;
    t1.term = std::string("banana");
    t1.position = 2;

    TermInfo t2;
    t2.term = std::string("apple");
    t2.position = 10;

    TermInfo t3;
    t3.term = std::string("cherry");
    t3.position = 1;

    TermInfo dup;
    dup.term = std::string("banana");
    dup.position = 100;

    terms.insert(t1);
    terms.insert(t2);
    terms.insert(t3);
    terms.insert(dup);

    std::vector<std::string> ordered;
    ordered.reserve(terms.size());
    for (const auto& t : terms) {
        ordered.push_back(t.get_single_term());
    }

    EXPECT_EQ(terms.size(), 3u);
    EXPECT_THAT(ordered, ::testing::ElementsAre("apple", "banana", "cherry"));
}

TEST_F(CollectionStatisticsTest, MatchScoresLegacyMetadataUsingTheResolvedPolicy) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    TIndexPolicy policy;
    policy.id = 100;
    policy.name = "Foo";
    policy.type = TIndexPolicyType::ANALYZER;
    policy.properties["tokenizer"] = "keyword";
    policy_mgr.apply_policy_changes({policy}, {});

    TMatchPredicate match;
    match.__set_analyzer_name("foo");
    match.__set_parser_type("english");
    match.__set_parser_lowercase(true);
    match.__set_parser_stopwords("none");
    TExprNode node;
    node.__set_node_type(TExprNodeType::MATCH_PRED);
    node.__set_opcode(TExprOpcode::MATCH_PHRASE);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_num_children(2);
    node.__set_match_predicate(match);
    auto predicate = VMatchPredicate::create_shared(node);
    predicate->add_child(
            std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
    predicate->add_child(std::make_shared<collection_statistics::MockVLiteral>("one two"));

    auto tablet_schema = create_tablet_schema_with_inverted_index();
    TabletIndex legacy_index;
    legacy_index._index_id = 30;
    legacy_index._index_type = IndexType::INVERTED;
    legacy_index._col_unique_ids.push_back(1);
    legacy_index._properties = {{"analyzer", "foo"}, {"support_phrase", "true"}};
    tablet_schema->append_index(std::move(legacy_index));

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status = collector.collect(runtime_state_.get(), tablet_schema, predicate, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1U);
    const auto& collect_info = collect_infos.begin()->second;
    ASSERT_NE(collect_info.index_meta, nullptr);
    EXPECT_EQ(collect_info.index_meta->index_id(), 30);
    ASSERT_EQ(collect_info.term_infos.size(), 1U);
    EXPECT_EQ(collect_info.term_infos.begin()->get_single_term(), "one two");

    TabletIndex exact_index;
    exact_index._index_id = 40;
    exact_index._index_type = IndexType::INVERTED;
    exact_index._col_unique_ids.push_back(1);
    exact_index._properties = {{"analyzer", "Foo"}, {"support_phrase", "true"}};
    tablet_schema->append_index(std::move(exact_index));
    collect_infos.clear();
    status = collector.collect(runtime_state_.get(), tablet_schema, predicate, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1U);
    ASSERT_NE(collect_infos.begin()->second.index_meta, nullptr);
    EXPECT_EQ(collect_infos.begin()->second.index_meta->index_id(), 40);
}

TEST_F(CollectionStatisticsTest, CollectConvertsAnalyzerFailureToStatus) {
    TMatchPredicate match;
    match.__set_parser_type("standard");
    match.__set_parser_lowercase(true);
    match.__set_parser_stopwords("none");
    TExprNode node;
    node.__set_node_type(TExprNodeType::MATCH_PRED);
    node.__set_opcode(TExprOpcode::MATCH_PHRASE);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_num_children(2);
    node.__set_match_predicate(match);
    auto predicate = VMatchPredicate::create_shared(node);
    predicate->add_child(
            std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
    predicate->add_child(std::make_shared<collection_statistics::MockVLiteral>("query"));
    auto* analyzer_ctx = const_cast<InvertedIndexAnalyzerCtx*>(predicate->query_analyzer_ctx());
    ASSERT_NE(analyzer_ctx, nullptr);
    analyzer_ctx->analyzer_provider =
            std::make_shared<collection_statistics::FailingAnalyzerProvider>();

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    Status status;
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    EXPECT_NO_THROW(status = collector.collect(runtime_state_.get(), tablet_schema, predicate,
                                               &collect_infos));
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_ANALYZER_ERROR);
    EXPECT_NE(status.msg().find("forced missing dictionary failure"), std::string::npos);
    EXPECT_TRUE(collect_infos.empty());
}

TEST_F(CollectionStatisticsTest, ScoringAnalyzerContextReportsWrongFamilyComponentAsStatus) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    TIndexPolicy char_filter;
    char_filter.id = 200;
    char_filter.name = "Wrong";
    char_filter.type = TIndexPolicyType::CHAR_FILTER;
    char_filter.properties["type"] = "char_replace";
    TIndexPolicy analyzer;
    analyzer.id = 201;
    analyzer.name = "wrong_family_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = "keyword";
    analyzer.properties["token_filter"] = "Wrong";
    policy_mgr.apply_policy_changes({char_filter, analyzer}, {});

    const std::map<std::string, std::string> properties = {{"analyzer", "wrong_family_analyzer"}};
    auto analyzer_ctx = analyzer_context_from_properties(properties);
    ASSERT_FALSE(analyzer_ctx.has_value());
    EXPECT_EQ(analyzer_ctx.error().code(), ErrorCode::INVERTED_INDEX_ANALYZER_ERROR);

    const std::map<std::string, std::string> valid = {{"parser", "english"}};
    EXPECT_TRUE(analyzer_context_from_properties(valid).has_value());
}

namespace {
VExprSPtr make_scoring_search(const std::string& clause_type, const std::string& value) {
    TSearchClause clause;
    clause.__set_clause_type(clause_type);
    clause.__set_field_name("content");
    clause.__set_value(value);
    TSearchParam param;
    param.__set_root(clause);
    TExprNode node;
    node.__set_node_type(TExprNodeType::SEARCH_EXPR);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_search_param(param);
    return VSearchExpr::create_shared(node);
}
} // namespace

TEST_F(CollectionStatisticsTest, SearchKeywordClausesKeepWholeValue) {
    auto schema = std::make_shared<TabletSchema>();
    TabletColumn column;
    column.set_unique_id(1);
    column.set_name("content");
    column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    schema->append_column(column);
    TabletIndex index;
    index._index_id = 10;
    index._index_type = IndexType::INVERTED;
    index._col_unique_ids.push_back(1);
    schema->append_index(std::move(index));

    SearchPredicateCollector collector;
    for (const auto* clause_type : {"TERM", "PHRASE", "EXACT", "MATCH", "ANY", "ALL"}) {
        CollectInfoMap infos;
        auto expr = make_scoring_search(clause_type, "Apple banana");
        ASSERT_TRUE(collector.collect(runtime_state_.get(), schema, expr, &infos).ok());
        ASSERT_EQ(infos.size(), 1U);
        ASSERT_EQ(infos.begin()->second.term_infos.size(), 1U);
        EXPECT_EQ(infos.begin()->second.term_infos.begin()->get_single_term(), "Apple banana");
    }
}

TEST_F(CollectionStatisticsTest, SearchExactSelectsKeywordStatisticsWithDualIndexes) {
    auto schema = create_tablet_schema_with_inverted_index();
    TabletIndex keyword;
    keyword._index_id = 10;
    keyword._index_type = IndexType::INVERTED;
    keyword._col_unique_ids.push_back(1);
    schema->append_index(std::move(keyword));
    SearchPredicateCollector collector;
    CollectInfoMap infos;
    auto expr = make_scoring_search("EXACT", "Apple banana");
    ASSERT_TRUE(collector.collect(runtime_state_.get(), schema, expr, &infos).ok());
    ASSERT_EQ(infos.size(), 1U);
    EXPECT_EQ(infos.begin()->second.index_meta->index_id(), 10);
    ASSERT_EQ(infos.begin()->second.term_infos.size(), 1U);
    EXPECT_EQ(infos.begin()->second.term_infos.begin()->get_single_term(), "Apple banana");
}

TEST_F(CollectionStatisticsTest, SearchRejectsNumericBkdScoring) {
    auto schema = std::make_shared<TabletSchema>();
    TabletColumn column;
    column.set_unique_id(1);
    column.set_name("content");
    column.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    schema->append_column(column);
    TabletIndex index;
    index._index_id = 10;
    index._index_type = IndexType::INVERTED;
    index._col_unique_ids.push_back(1);
    schema->append_index(std::move(index));
    SearchPredicateCollector collector;
    CollectInfoMap infos;
    auto expr = make_scoring_search("EXACT", "7");
    const auto status = collector.collect(runtime_state_.get(), schema, expr, &infos);
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    EXPECT_TRUE(infos.empty());
}

// SEARCH scores the numbers of a VARIANT path a constant, so the path adds no statistics and does
// not fail the query.
TEST_F(CollectionStatisticsTest, SearchSkipsNumericVariantPath) {
    auto schema = std::make_shared<TabletSchema>();
    TabletColumn variant;
    variant.set_unique_id(1);
    variant.set_name("v");
    variant.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    TabletColumn number = make_subcolumn_template("n", PatternTypePB::MATCH_NAME);
    number.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    variant.add_sub_column(number);
    schema->append_column(variant);
    TabletColumn path;
    path.set_unique_id(-1);
    path.set_name("v.n");
    path.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    path.set_parent_unique_id(1);
    path.set_path_info(PathInData("v.n"));
    schema->append_column(path);
    TabletIndex index;
    index._index_id = 10;
    index._index_type = IndexType::INVERTED;
    index._col_unique_ids.push_back(1);
    index._properties["field_pattern"] = "n";
    schema->append_index(std::move(index));

    TSearchClause clause;
    clause.__set_clause_type("TERM");
    clause.__set_field_name("v.n");
    clause.__set_value("1");
    TSearchFieldBinding binding;
    binding.__set_field_name("v.n");
    binding.__set_slot_index(0);
    binding.__set_parent_field_name("v");
    binding.__set_subcolumn_path("n");
    binding.__set_is_variant_subcolumn(true);
    TSearchParam param;
    param.__set_root(clause);
    param.__set_field_bindings({binding});
    TExprNode node;
    node.__set_node_type(TExprNodeType::SEARCH_EXPR);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_search_param(param);

    SearchPredicateCollector collector;
    CollectInfoMap infos;
    auto status = collector.collect(runtime_state_.get(), schema, VSearchExpr::create_shared(node),
                                    &infos);
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_TRUE(infos.empty());
}

TEST(SearchPredicateCollectorTest, MatchAllDoesNotRequireFieldStatistics) {
    TSearchClause clause;
    clause.clause_type = "MATCH_ALL_DOCS";
    SearchPredicateCollector collector;
    CollectInfoMap infos;
    auto status = collector.collect_from_clause(clause, nullptr, nullptr, {}, &infos);
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_TRUE(infos.empty());
}

TEST(SearchPredicateCollectorTest, LucenePureExclusionAllowsFieldlessMatchAll) {
    TSearchClause all;
    all.clause_type = "MATCH_ALL_DOCS";
    all.__set_occur(TSearchOccur::SHOULD);
    TSearchClause excluded;
    excluded.clause_type = "WILDCARD";
    excluded.__set_field_name("body");
    excluded.__set_value("hit*");
    excluded.__set_occur(TSearchOccur::MUST_NOT);
    TSearchClause root;
    root.clause_type = "OCCUR_BOOLEAN";
    root.__set_children({all, excluded});
    SearchPredicateCollector collector;
    CollectInfoMap infos;
    auto status = collector.collect_from_clause(root, nullptr, nullptr, {}, &infos);
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_TRUE(infos.empty());
}

TEST_F(CollectionStatisticsTest, ExtractCollectInfoForVariantSubcolumnIndexForSearch) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kVariantUid = 9001;

    TabletColumn variant_col;
    variant_col.set_unique_id(kVariantUid);
    variant_col.set_name("v");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    tablet_schema->append_column(variant_col);

    TabletColumn sub_col;
    sub_col.set_unique_id(-1);
    sub_col.set_name("v.host");
    sub_col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    sub_col.set_parent_unique_id(kVariantUid);
    PathInData path("v.host");
    sub_col.set_path_info(path);
    tablet_schema->append_column(sub_col);

    auto sub_index = std::make_shared<TabletIndex>();
    TabletIndexPB index_pb;
    index_pb.set_index_id(2001);
    index_pb.set_index_name("variant_subcolumn_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "standard";
    (*props)["support_phrase"] = "true";
    sub_index->init_from_pb(index_pb);

    TabletSchema::PathsSetInfo path_set_info;
    TabletIndexes sub_indexes = {sub_index};
    path_set_info.subcolumn_indexes["host"] = sub_indexes;
    std::unordered_map<int32_t, TabletSchema::PathsSetInfo> path_set_info_map;
    path_set_info_map[kVariantUid] = std::move(path_set_info);
    tablet_schema->set_path_set_info(std::move(path_set_info_map));

    EXPECT_TRUE(tablet_schema->inverted_indexs(kVariantUid, "host").empty());

    auto found = tablet_schema->inverted_indexs(tablet_schema->column(/*ordinal=*/1));
    ASSERT_EQ(found.size(), 1u);
    EXPECT_EQ(found[0]->index_name(), "variant_subcolumn_idx");

    constexpr int kSlotId = 42;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kVariantUid);

    TSearchClause clause;
    clause.__set_clause_type("TERM");
    clause.__set_field_name("v.host");
    clause.__set_value("foo");
    SearchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status = collector.collect_from_leaf(clause, runtime_state_.get(), tablet_schema, {},
                                              &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(StringHelper::to_wstring(std::to_string(kVariantUid) + ".v.host"));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_name(), "variant_subcolumn_idx");
}

TEST_F(CollectionStatisticsTest, ExtractCollectInfoForVariantParentIndexWithoutTemplateForSearch) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kVariantUid = 9004;

    TabletColumn variant_col;
    variant_col.set_unique_id(kVariantUid);
    variant_col.set_name("v");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    tablet_schema->append_column(variant_col);

    TabletColumn sub_col;
    sub_col.set_unique_id(-1);
    sub_col.set_name("v.key");
    sub_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    sub_col.set_parent_unique_id(kVariantUid);
    PathInData path("v.key");
    sub_col.set_path_info(path);
    tablet_schema->append_column(sub_col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2004);
    index_pb.set_index_name("variant_parent_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    auto* props = index_pb.mutable_properties();
    (*props)["parser"] = "english";
    (*props)["support_phrase"] = "true";

    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    // Pre-conditions: column-aware lookup is empty (no inheritance pre-populated)
    // and generate_sub_column_info returns false (no field_pattern template).
    // The collector must still resolve through the VARIANT-placeholder branch.
    ASSERT_TRUE(tablet_schema->inverted_indexs(tablet_schema->column(/*ordinal=*/1)).empty());
    ASSERT_EQ(tablet_schema->inverted_indexs(kVariantUid).size(), 1u);
    TabletSchema::SubColumnInfo sub_column_info;
    ASSERT_FALSE(variant_util::generate_sub_column_info(*tablet_schema, kVariantUid, "key",
                                                        &sub_column_info));

    constexpr int kSlotId = 45;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kVariantUid, "v.key",
                                                        {"key"});

    TSearchClause clause;
    clause.__set_clause_type("TERM");
    clause.__set_field_name("v.key");
    clause.__set_value("foo");
    SearchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status = collector.collect_from_leaf(clause, runtime_state_.get(), tablet_schema, {},
                                              &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(StringHelper::to_wstring(std::to_string(kVariantUid) + ".v.key"));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    ASSERT_NE(it->second.owned_index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_name(), "variant_parent_idx");
}

namespace {
constexpr int32_t kDualIndexVariantUid = 9010;
constexpr int64_t kVariantKeywordIndexId = 3001;
constexpr int64_t kVariantAnalyzedIndexId = 3002;

const std::map<std::string, std::string> kVariantAnalyzedProperties = {
        {"parser", "english"}, {"support_phrase", "true"}, {"field_pattern", "string_*"}};

// A VARIANT column whose string_* paths have a keyword index declared before an analyzed one,
// with the extracted column of the path string_subject.
TabletSchemaSPtr make_dual_index_variant_schema() {
    auto tablet_schema = std::make_shared<TabletSchema>();
    TabletColumn variant_col;
    variant_col.set_unique_id(kDualIndexVariantUid);
    variant_col.set_name("v");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    TabletColumn string_template =
            make_subcolumn_template("string_*", PatternTypePB::MATCH_NAME_GLOB);
    variant_col.add_sub_column(string_template);
    tablet_schema->append_column(variant_col);

    TabletColumn sub_col;
    sub_col.set_unique_id(-1);
    sub_col.set_name("v.string_subject");
    sub_col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    sub_col.set_parent_unique_id(kDualIndexVariantUid);
    sub_col.set_path_info(PathInData("v.string_subject"));
    tablet_schema->append_column(sub_col);

    for (const auto& [index_id, properties] :
         std::vector<std::pair<int64_t, std::map<std::string, std::string>>> {
                 {kVariantKeywordIndexId, {{"field_pattern", "string_*"}}},
                 {kVariantAnalyzedIndexId, kVariantAnalyzedProperties}}) {
        TabletIndexPB index_pb;
        index_pb.set_index_id(index_id);
        index_pb.set_index_name("idx_" + std::to_string(index_id));
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.add_col_unique_id(kDualIndexVariantUid);
        index_pb.mutable_properties()->insert(properties.begin(), properties.end());
        TabletIndex index;
        index.init_from_pb(index_pb);
        tablet_schema->append_index(std::move(index));
    }
    return tablet_schema;
}

// A SEARCH leaf on v.string_subject, the path FE binds to the index with `bound_properties`.
VExprSPtr make_variant_path_search(const std::string& clause_type, const std::string& value,
                                   const std::map<std::string, std::string>& bound_properties) {
    TSearchClause clause;
    clause.__set_clause_type(clause_type);
    clause.__set_field_name("v.string_subject");
    clause.__set_value(value);
    TSearchFieldBinding binding;
    binding.__set_field_name("v.string_subject");
    binding.__set_slot_index(0);
    binding.__set_parent_field_name("v");
    binding.__set_subcolumn_path("string_subject");
    binding.__set_is_variant_subcolumn(true);
    if (!bound_properties.empty()) {
        binding.__set_index_properties(bound_properties);
    }
    TSearchParam param;
    param.__set_root(clause);
    param.__set_field_bindings({binding});
    TExprNode node;
    node.__set_node_type(TExprNodeType::SEARCH_EXPR);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_search_param(param);
    return VSearchExpr::create_shared(node);
}

const CollectInfo& variant_path_collect_info(const CollectInfoMap& infos) {
    auto it = infos.find(
            StringHelper::to_wstring(std::to_string(kDualIndexVariantUid) + ".v.string_subject"));
    DORIS_CHECK(it != infos.end());
    return it->second;
}
} // namespace

// FE binds the path to its analyzed index, and SEARCH reads that index for every clause, a keyword
// EXACT included. The statistics come from that index too, whichever index is declared first.
TEST_F(CollectionStatisticsTest, SearchVariantPathCollectsTheBoundIndex) {
    auto schema = make_dual_index_variant_schema();
    SearchPredicateCollector collector;
    for (const auto* clause_type : {"PHRASE", "ANY", "ALL", "TERM", "MATCH", "EXACT"}) {
        CollectInfoMap infos;
        auto expr =
                make_variant_path_search(clause_type, "apple database", kVariantAnalyzedProperties);
        auto status = collector.collect(runtime_state_.get(), schema, expr, &infos);
        ASSERT_TRUE(status.ok()) << clause_type << ": " << status;
        ASSERT_EQ(infos.size(), 1U) << clause_type;
        const auto& info = variant_path_collect_info(infos);
        ASSERT_NE(info.index_meta, nullptr) << clause_type;
        EXPECT_EQ(info.index_meta->index_id(), kVariantAnalyzedIndexId) << clause_type;
    }

    // Bound to the keyword index, even a phrase looks its value up there as one term.
    {
        CollectInfoMap infos;
        auto phrase = make_variant_path_search("PHRASE", "apple database",
                                               {{"field_pattern", "string_*"}});
        auto status = collector.collect(runtime_state_.get(), schema, phrase, &infos);
        ASSERT_TRUE(status.ok()) << status;
        const auto& info = variant_path_collect_info(infos);
        EXPECT_EQ(info.index_meta->index_id(), kVariantKeywordIndexId);
        ASSERT_EQ(info.term_infos.size(), 1U);
        EXPECT_EQ(info.term_infos.begin()->get_single_term(), "apple database");
    }

    CollectInfoMap infos;
    auto phrase = make_variant_path_search("PHRASE", "apple database", kVariantAnalyzedProperties);
    ASSERT_TRUE(collector.collect(runtime_state_.get(), schema, phrase, &infos).ok());
    const auto& info = variant_path_collect_info(infos);
    std::vector<std::string> terms;
    for (const auto& term_info : info.term_infos) {
        terms.push_back(term_info.get_single_term());
    }
    EXPECT_EQ(terms, (std::vector<std::string> {"apple", "database"}));
}

// FE sends no analyzer for a path whose first index has "parser" = "none". MATCH still reads the
// analyzed index: a phrase is split with the settings of that index, after its slop is taken off, and
// the other operators look the whole value up as one term.
TEST_F(CollectionStatisticsTest, MatchVariantPathWithoutAnalyzerCollectsTheTermsItReads) {
    auto schema = make_dual_index_variant_schema();
    constexpr int kSlotId = 45;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kDualIndexVariantUid,
                                                        "v.string_subject", {"string_subject"});
    struct Case {
        TExprOpcode::type op;
        std::string value;
        std::vector<std::string> expected_terms;
    };
    const std::vector<Case> cases = {
            {TExprOpcode::MATCH_ANY, "Apple Database", {"Apple Database"}},
            {TExprOpcode::MATCH_ALL, "Apple Database", {"Apple Database"}},
            {TExprOpcode::MATCH_PHRASE_PREFIX, "Apple Database", {"Apple Database"}},
            {TExprOpcode::MATCH_ANY, "Apple Database ~1", {"Apple Database ~1"}},
            {TExprOpcode::MATCH_PHRASE, "Apple Database", {"apple", "database"}},
            {TExprOpcode::MATCH_PHRASE, "Apple Database ~1", {"apple", "database"}}};
    for (const auto& [op, value, expected_terms] : cases) {
        TMatchPredicate match;
        match.__set_parser_type("none");
        match.__set_parser_lowercase(true);
        match.__set_parser_stopwords("none");
        TExprNode node;
        node.__set_node_type(TExprNodeType::MATCH_PRED);
        node.__set_opcode(op);
        node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
        node.__set_num_children(2);
        node.__set_match_predicate(match);
        auto predicate = VMatchPredicate::create_shared(node);
        ASSERT_FALSE(predicate->query_analyzer_ctx()->requires_analysis());
        predicate->add_child(std::make_shared<collection_statistics::MockVSlotRef>(
                "v.string_subject", SlotId(kSlotId)));
        predicate->add_child(std::make_shared<collection_statistics::MockVLiteral>(value));

        MatchPredicateCollector collector;
        CollectInfoMap infos;
        auto status = collector.collect(runtime_state_.get(), schema, predicate, &infos);
        ASSERT_TRUE(status.ok()) << to_string(op) << ": " << status;
        ASSERT_EQ(infos.size(), 1U) << to_string(op);
        const auto& info = infos.begin()->second;
        EXPECT_EQ(infos.begin()->first, segment_v2::match_statistics_field(info.lucene_field, ""));
        EXPECT_EQ(info.lucene_field, StringHelper::to_wstring(std::to_string(kDualIndexVariantUid) +
                                                              ".v.string_subject"));
        EXPECT_EQ(info.index_meta->index_id(), kVariantAnalyzedIndexId) << to_string(op);
        std::vector<std::string> terms;
        for (const auto& term_info : info.term_infos) {
            terms.push_back(term_info.get_single_term());
        }
        EXPECT_EQ(terms, expected_terms) << to_string(op);
    }
}

// Without an index bound by FE, each clause reads the index its query type prefers.
TEST_F(CollectionStatisticsTest, SearchVariantPathWithoutBoundIndexSelectsByClause) {
    auto schema = make_dual_index_variant_schema();
    SearchPredicateCollector collector;
    for (const auto& [clause_type, index_id] :
         std::vector<std::pair<std::string, int64_t>> {{"PHRASE", kVariantAnalyzedIndexId},
                                                       {"ANY", kVariantAnalyzedIndexId},
                                                       {"EXACT", kVariantKeywordIndexId}}) {
        CollectInfoMap infos;
        auto expr = make_variant_path_search(clause_type, "apple database", {});
        auto status = collector.collect(runtime_state_.get(), schema, expr, &infos);
        ASSERT_TRUE(status.ok()) << clause_type << ": " << status;
        ASSERT_EQ(infos.size(), 1U) << clause_type;
        EXPECT_EQ(variant_path_collect_info(infos).index_meta->index_id(), index_id) << clause_type;
    }
}

// A phrase reads the analyzed index of the field and EXACT its keyword index, so one set of
// statistics cannot serve both clauses.
TEST_F(CollectionStatisticsTest, SearchClausesReadingDifferentIndexesOfOneFieldFail) {
    auto schema = create_tablet_schema_with_inverted_index();
    TabletIndex keyword;
    keyword._index_id = 10;
    keyword._index_type = IndexType::INVERTED;
    keyword._col_unique_ids.push_back(1);
    schema->append_index(std::move(keyword));

    TSearchClause phrase;
    phrase.__set_clause_type("PHRASE");
    phrase.__set_field_name("content");
    phrase.__set_value("apple banana");
    TSearchClause exact = phrase;
    exact.__set_clause_type("EXACT");
    TSearchClause root;
    root.__set_clause_type("OR");
    root.__set_children({phrase, exact});
    TSearchParam param;
    param.__set_root(root);
    TExprNode node;
    node.__set_node_type(TExprNodeType::SEARCH_EXPR);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_search_param(param);

    SearchPredicateCollector collector;
    CollectInfoMap infos;
    auto status = collector.collect(runtime_state_.get(), schema, VSearchExpr::create_shared(node),
                                    &infos);
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED) << status;
}

TEST(MatchStatisticsFieldTest, KeepsAnalyzersAndFieldsApart) {
    using segment_v2::match_statistics_field;
    // SEARCH names its statistics by the field alone.
    EXPECT_NE(match_statistics_field(L"1", ""), L"1");
    EXPECT_NE(match_statistics_field(L"1", "english"), match_statistics_field(L"1", "none"));
    EXPECT_NE(match_statistics_field(L"1", "english"), match_statistics_field(L"2", "english"));
    // The '@' of a VARIANT path does not end the analyzer.
    EXPECT_NE(match_statistics_field(L"1.v.b@1.v.c", "a"),
              match_statistics_field(L"1.v.c", "a@1.v.b"));
}

namespace {

using IndexDefinition = std::pair<int64_t, std::map<std::string, std::string>>;

const std::map<std::string, std::string> kRawProperties = {{"parser", "none"}};
const std::map<std::string, std::string> kEnglishProperties = {{"parser", "english"},
                                                               {"support_phrase", "true"}};

// Adds `definitions` to `schema` as inverted indexes of column 1, in that order.
void append_indexes(const TabletSchemaSPtr& schema,
                    const std::vector<IndexDefinition>& definitions) {
    for (const auto& [index_id, properties] : definitions) {
        TabletIndex index;
        index._index_id = index_id;
        index._index_type = IndexType::INVERTED;
        index._col_unique_ids.push_back(1);
        index._properties = properties;
        schema->append_index(std::move(index));
    }
}

// The STRING column "content" with `definitions` as its inverted indexes.
TabletSchemaSPtr make_content_schema(const std::vector<IndexDefinition>& definitions) {
    auto schema = create_english_index_schema();
    schema->clear_index();
    append_indexes(schema, definitions);
    return schema;
}

// `column` MATCH_ANY `value`. An empty `parser` is what FE sends for a column whose first index has
// "parser" = "none".
VExprContextSPtr make_content_match(const std::string& parser, const std::string& value,
                                    const std::string& column = "content", int slot_id = 1) {
    TMatchPredicate match;
    match.__set_parser_type(parser.empty() ? "none" : parser);
    match.__set_analyzer_name(parser);
    match.__set_parser_lowercase(true);
    match.__set_parser_stopwords("none");
    TExprNode node;
    node.__set_node_type(TExprNodeType::MATCH_PRED);
    node.__set_opcode(TExprOpcode::MATCH_ANY);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_num_children(2);
    node.__set_match_predicate(match);
    auto predicate = VMatchPredicate::create_shared(node);
    predicate->add_child(
            std::make_shared<collection_statistics::MockVSlotRef>(column, SlotId(slot_id)));
    predicate->add_child(std::make_shared<collection_statistics::MockVLiteral>(value));
    return std::make_shared<VExprContext>(predicate);
}

const InvertedIndexAnalyzerCtx& analyzer_ctx_of(const VExprContextSPtr& match) {
    return *assert_cast<const VMatchPredicate*>(match->root().get())->query_analyzer_ctx();
}

std::wstring statistics_of(const VExprContextSPtr& match) {
    return segment_v2::match_statistics_field(L"1", analyzer_ctx_of(match).analyzer_key);
}

} // namespace

// Two MATCH predicates that read two indexes of a column are scored with the terms and lengths of
// their own index.
TEST_F(CollectionStatisticsTest, MatchesOnTwoIndexesKeepTheirOwnStatistics) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    auto schema = make_content_schema(
            {{1, kEnglishProperties}, {2, {{"parser", "unicode"}, {"support_phrase", "true"}}}});
    const std::string segment_path = test_dir_ + "/two_indexes_0.dat";
    ASSERT_TRUE(
            write_index_segment(schema, test_dir_, segment_path, {"\xe8\x8b\xb9 apple", "apple"})
                    .ok());
    auto english = make_content_match("english", "apple");
    auto unicode = make_content_match("unicode", "apple");
    ASSERT_NE(statistics_of(english), statistics_of(unicode));
    const Status status =
            stats_->collect(runtime_state_.get(), single_segment_splits(schema, segment_path),
                            schema, {english, unicode}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(stats_->get_doc_num(), 2);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(statistics_of(english), L"apple"), 2);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(statistics_of(unicode), L"apple"), 2);
    // Only the unicode index holds the Chinese character as a token.
    EXPECT_EQ(stats_->get_total_term_cnt_by_col(statistics_of(english)), 2);
    EXPECT_EQ(stats_->get_total_term_cnt_by_col(statistics_of(unicode)), 3);
}

// Without an analyzer, each segment reads the index its own rowset prefers: a rowset older than the
// english index looks "apple" up in the raw index. The statistics hold what every segment reads.
TEST_F(CollectionStatisticsTest, OldRowsetAddsTheIndexItReads) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    auto old_schema = make_content_schema({{1, kRawProperties}});
    auto new_schema = make_content_schema({{1, kRawProperties}, {2, kEnglishProperties}});
    const std::string old_path = test_dir_ + "/old_indexes_0.dat";
    const std::string new_path = test_dir_ + "/new_indexes_0.dat";
    ASSERT_TRUE(write_index_segment(old_schema, test_dir_, old_path, {"apple", "apple pie"}).ok());
    ASSERT_TRUE(write_index_segment(new_schema, test_dir_, new_path, {"apple", "apple pie"}).ok());
    auto match = make_content_match("", "apple");
    ASSERT_FALSE(analyzer_ctx_of(match).requires_analysis());

    auto splits = single_segment_splits(old_schema, old_path);
    Status status = stats_->collect(runtime_state_.get(), splits, new_schema, {match}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(stats_->get_doc_num(), 2);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(statistics_of(match), L"apple"), 1);
    EXPECT_EQ(stats_->get_total_term_cnt_by_col(statistics_of(match)), 2);

    splits.push_back(single_segment_splits(new_schema, new_path).front());
    CollectionStatistics mixed;
    status = mixed.collect(runtime_state_.get(), splits, new_schema, {match}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(mixed.get_doc_num(), 4);
    EXPECT_EQ(mixed.get_term_doc_freq_by_col(statistics_of(match), L"apple"), 3);
    EXPECT_EQ(mixed.get_total_term_cnt_by_col(statistics_of(match)), 5);
}

// The schema of a scan has the VARIANT path as a column of its own, with copies of the indexes of
// the VARIANT column. The path is found in an old rowset's indexes too.
TEST_F(CollectionStatisticsTest, OldRowsetOfVariantPathKeepsItsIndex) {
    auto make_variant_schema = [](const std::vector<IndexDefinition>& definitions) {
        auto schema = std::make_shared<TabletSchema>();
        TabletColumn variant;
        variant.set_unique_id(1);
        variant.set_name("v");
        variant.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
        schema->append_column(variant);
        append_indexes(schema, definitions);
        return schema;
    };
    auto old_schema = make_variant_schema({{1, kRawProperties}});
    auto new_schema = make_variant_schema({{1, kRawProperties}, {2, kEnglishProperties}});
    auto scan_schema = make_variant_schema({{1, kRawProperties}, {2, kEnglishProperties}});
    TabletColumn path;
    path.set_unique_id(-1);
    path.set_name("v.host");
    path.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    path.set_parent_unique_id(1);
    path.set_path_info(PathInData("v.host"));
    scan_schema->append_column(path);
    for (const auto* index : new_schema->inverted_indexes()) {
        TabletIndex copy(*index);
        copy.set_escaped_escaped_index_suffix_path("v.host");
        scan_schema->append_index(std::move(copy));
    }
    ASSERT_EQ(scan_schema->inverted_indexes().size(), 4U);
    EXPECT_EQ(inverted_index_ids(*scan_schema), inverted_index_ids(*new_schema));
    EXPECT_NE(inverted_index_ids(*scan_schema), inverted_index_ids(*old_schema));

    constexpr int kSlotId = 46;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), 1, "v.host", {"host"});
    auto match = make_content_match("", "apple", "v.host", kSlotId);
    const auto rowset_schema = schema_with_indexes_of(*scan_schema, *old_schema);
    for (const auto& [schema, index_id] :
         {std::pair<TabletSchemaSPtr, int64_t> {nullptr, 2},
          std::pair<TabletSchemaSPtr, int64_t> {rowset_schema, 1}}) {
        CollectInfoMap infos;
        const auto status = stats_->extract_collect_info(runtime_state_.get(), {match}, scan_schema,
                                                         &infos, schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(infos.size(), 1U);
        EXPECT_EQ(infos.begin()->first, segment_v2::match_statistics_field(L"1.v.host", ""));
        EXPECT_EQ(infos.begin()->second.lucene_field, L"1.v.host");
        EXPECT_EQ(infos.begin()->second.index_meta->index_id(), index_id);
    }
}

// An index that was dropped and added again has a new id. Rowsets with the old one are read with it.
TEST_F(CollectionStatisticsTest, OldRowsetKeepsTheDroppedIndexOfTheSameAnalyzer) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    auto old_schema = make_content_schema({{1, kEnglishProperties}});
    auto new_schema = make_content_schema({{2, kEnglishProperties}});
    const std::string old_path = test_dir_ + "/dropped_index_0.dat";
    ASSERT_TRUE(write_index_segment(old_schema, test_dir_, old_path, {"apple", "apple pie"}).ok());
    auto match = make_content_match("english", "apple");
    const Status status =
            stats_->collect(runtime_state_.get(), single_segment_splits(old_schema, old_path),
                            new_schema, {match}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(stats_->get_doc_num(), 2);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(statistics_of(match), L"apple"), 2);
    EXPECT_EQ(stats_->get_total_term_cnt_by_col(statistics_of(match)), 3);
}

// A rowset without an index of the query's analyzer, or without any index, is matched row by row
// and scores nothing, so it adds no statistics.
TEST_F(CollectionStatisticsTest, OldRowsetWithoutTheAnalyzerAddsNothing) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    auto raw_schema = make_content_schema({{1, kRawProperties}});
    auto bare_schema = make_content_schema({});
    auto new_schema = make_content_schema({{1, kRawProperties}, {2, kEnglishProperties}});
    const std::string raw_path = test_dir_ + "/raw_only_0.dat";
    const std::string new_path = test_dir_ + "/raw_and_english_0.dat";
    ASSERT_TRUE(write_index_segment(raw_schema, test_dir_, raw_path, {"apple"}).ok());
    ASSERT_TRUE(write_index_segment(new_schema, test_dir_, new_path, {"apple pie"}).ok());
    auto splits = single_segment_splits(raw_schema, raw_path);
    splits.push_back(single_segment_splits(bare_schema, test_dir_ + "/no_index_0.dat").front());
    splits.push_back(single_segment_splits(new_schema, new_path).front());
    auto match = make_content_match("english", "apple");
    const Status status =
            stats_->collect(runtime_state_.get(), splits, new_schema, {match}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(stats_->get_doc_num(), 1);
    EXPECT_EQ(stats_->get_term_doc_freq_by_col(statistics_of(match), L"apple"), 1);
    EXPECT_EQ(stats_->get_total_term_cnt_by_col(statistics_of(match)), 2);
}

} // namespace doris
