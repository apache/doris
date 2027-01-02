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

#include "storage/index/inverted/reader/collection_statistics.h"

#include <gen_cpp/Exprs_types.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <cmath>
#include <functional>
#include <future>
#include <memory>
#include <numeric>
#include <roaring/roaring.hh>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include "common/exception.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/primitive_type.h"
#include "core/field.h"
#include "exec/common/variant_util.h"
#include "exprs/function/search/search_predicate_collector.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vmatch_predicate.h"
#include "exprs/vsearch.h"
#include "exprs/vslot_ref.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/thread_context.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/inverted/common/norm_length_sums.h"
#include "storage/index/inverted/common/string_helper.h"
#include "storage/index/inverted/query/spi/fake_index_source.h"
#include "storage/index/inverted/reader/predicate_collector.h"
#include "storage/index/inverted/reader/scoring_delete_predicates.h"
#include "storage/index/inverted/snii/format/phrase_bigram.h"
#include "storage/index/inverted/snii/query/bm25_scorer.h"
#include "storage/index/inverted/snii/reader/snii_index_source.h"
#include "storage/index/inverted/snii/searcher_cache_value.h"
#include "storage/index/inverted/snii/snii_doris_adapter.h"
#include "storage/index/inverted/snii/snii_query_test_util.h"
#include "storage/index/inverted/snii/stats/snii_stats_provider.h"
#include "storage/index/inverted/snii/writer/snii_compound_writer.h"
#include "storage/iterators.h"
#include "storage/row_cursor.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/index_storage_test_util.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/tmp_file_dirs_util.h"
#include "util/defer_op.h"
#include "util/slice.h"
#include "util/time.h"

namespace doris {

using collection_statistics_detail::add_term_doc_frequency;
using collection_statistics_detail::exclude_hidden_docs;
using collection_statistics_detail::exclude_hidden_term_docs;
using collection_statistics_detail::sum_non_null_norm_lengths;
using collection_statistics_detail::resolve_snii_scoring_segment;
using collection_statistics_detail::SniiScoringSegmentStats;

// Where a MATCH on the field of column 1 keeps the statistics of index 1 and of index 2.
const std::wstring kMatchField = segment_v2::match_statistics_field(L"1", 1);
const std::wstring kMatchField2 = segment_v2::match_statistics_field(L"1", 2);

namespace collection_statistics {

class MockVExpr : public VExpr {
public:
    MockVExpr(TExprNodeType::type node_type) : _mock_node_type(node_type) {
        if (node_type == TExprNodeType::MATCH_PRED) {
            _opcode = TExprOpcode::MATCH_PHRASE;
            InvertedIndexAnalyzerConfig config;
            config.parser_type = InvertedIndexParserType::PARSER_STANDARD;
            config.stop_words = "none";
            _analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
            _analyzer_ctx->analyzer_provider =
                    segment_v2::inverted_index::InvertedIndexAnalyzer::create_analyzer_provider(
                            &config);
        }
    }

    TExprNodeType::type node_type() const override { return _mock_node_type; }

    Status execute(VExprContext* context, Block* block, int32_t* result_column_id) const override {
        return Status::OK();
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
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

    const InvertedIndexAnalyzerCtx* query_analyzer_ctx() const override {
        return _analyzer_ctx.get();
    }

    void set_analyzer_ctx(InvertedIndexAnalyzerCtxSPtr analyzer_ctx) {
        _analyzer_ctx = std::move(analyzer_ctx);
    }

    void set_opcode(TExprOpcode::type opcode) { _opcode = opcode; }

private:
    TExprNodeType::type _mock_node_type;
    InvertedIndexAnalyzerCtxSPtr _analyzer_ctx;
};

class FixedAnalyzerProvider final : public segment_v2::inverted_index::AnalyzerProvider {
public:
    explicit FixedAnalyzerProvider(segment_v2::inverted_index::TextAnalyzerPtr analyzer)
            : _analyzer(std::move(analyzer)) {}

    segment_v2::inverted_index::TextAnalyzerPtr get_analyzer() const override { return _analyzer; }

private:
    segment_v2::inverted_index::TextAnalyzerPtr _analyzer;
};

class FailingAnalyzerProvider final : public segment_v2::inverted_index::AnalyzerProvider {
public:
    segment_v2::inverted_index::TextAnalyzerPtr get_analyzer() const override {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "forced missing dictionary failure");
    }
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
            : Rowset(schema, rowset_meta, "/mock/tablet/path") {}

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

    Result<std::string> segment_path(int64_t seg_id) override {
        _segment_path_requests.push_back(seg_id);
        if (_segment_paths.find(seg_id) != _segment_paths.end()) {
            return _segment_paths.at(seg_id);
        }
        return ResultError(Status::InternalError("Segment path not found"));
    }

    void set_segment_path(int64_t seg_id, const std::string& path) {
        _segment_paths[seg_id] = path;
    }

    void set_num_segments(int64_t num) { rowset_meta()->set_num_segments(num); }

    const std::vector<int64_t>& segment_path_requests() const { return _segment_path_requests; }

private:
    std::map<int64_t, std::string> _segment_paths;
    std::vector<int64_t> _segment_path_requests;
};

class MockRowsetReader : public RowsetReader {
public:
    MockRowsetReader(std::shared_ptr<MockRowset> rowset) : _rowset(rowset) {}

    Status init(RowsetReaderContext* read_context, const RowSetSplits& rs_splits) override {
        _read_schema = read_context->read_schema;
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

    const ReadSchema& read_schema() const override { return *_read_schema; }

    int64_t filtered_rows() override { return 0; }

    uint64_t merged_rows() override { return 0; }

    RowsetTypePB type() const override { return BETA_ROWSET; }

    int64_t newest_write_timestamp() override { return 0; }

    void update_profile(RuntimeProfile* profile) override {}

    RowsetReaderSharedPtr clone() override { return std::make_shared<MockRowsetReader>(_rowset); }

    void set_topn_limit(size_t limit) override {}

private:
    std::shared_ptr<MockRowset> _rowset;
    ReadSchemaSPtr _read_schema;
};

} // namespace collection_statistics

class CollectionStatisticsTest : public ::testing::Test {
    // Puts back the TmpFileDirs write_legacy_v3_segment replaces; first member, destroyed last.
    test::ScopedTmpFileDirs _tmp_file_dirs_scope;

protected:
    void SetUp() override {
        stats_ = std::make_unique<CollectionStatistics>(
                std::make_unique<SearchPredicateCollector>());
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

    TabletSchemaSPtr create_legacy_v3_schema(std::map<std::string, std::string> properties = {
                                                     {"parser", "standard"},
                                                     {"support_phrase", "true"}}) {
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
        index._properties = std::move(properties);
        tablet_schema->append_index(std::move(index));
        return tablet_schema;
    }

    TabletSchemaSPtr create_snii_schema(int64_t index_id = 1, bool single_term_normalizer = false) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::SNII);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);

        TabletColumn column;
        column.set_unique_id(1);
        column.set_name("content");
        column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
        tablet_schema->append_column(column);

        TabletIndex index;
        index._index_id = index_id;
        index._index_type = IndexType::INVERTED;
        index._col_unique_ids.push_back(1);
        if (single_term_normalizer) {
            index._properties["normalizer"] = "lowercase";
        } else {
            index._properties["parser"] = "standard";
            index._properties["support_phrase"] = "true";
        }
        tablet_schema->append_index(std::move(index));
        return tablet_schema;
    }

    // Writes `rows`, the rows of `null_rows` as NULL whatever their value.
    Status write_legacy_v3_segment(const TabletSchemaSPtr& tablet_schema,
                                   const std::string& segment_path, size_t column_ordinal = 0,
                                   const std::vector<std::string>& rows = {"alpha beta"},
                                   const std::set<size_t>& null_rows = {}) {
        std::vector<StorePath> paths;
        paths.emplace_back(test_dir_, 1024);
        auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
        RETURN_IF_ERROR(tmp_file_dirs->init());
        _tmp_file_dirs_scope.install(std::move(tmp_file_dirs));

        const std::string index_path_prefix {
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)};
        io::FileWriterPtr compound_file;
        io::FileWriterOptions options;
        auto fs = io::global_local_filesystem();
        RETURN_IF_ERROR(fs->create_file(
                segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix),
                &compound_file, &options));

        segment_v2::IndexFileWriter file_writer(fs, index_path_prefix, "legacy_v3", 0,
                                                InvertedIndexStorageFormatPB::V3,
                                                std::move(compound_file));
        const auto& column = tablet_schema->column(column_ordinal);
        const auto index_metas = tablet_schema->inverted_indexs(column.unique_id());
        DORIS_CHECK(index_metas.size() == 1);
        std::unique_ptr<segment_v2::IndexColumnWriter> column_writer;
        RETURN_IF_ERROR(segment_v2::IndexColumnWriter::create(&column, &column_writer, &file_writer,
                                                              index_metas[0]));
        for (size_t row = 0; row < rows.size(); ++row) {
            if (null_rows.contains(row)) {
                RETURN_IF_ERROR(column_writer->add_nulls(1));
            } else {
                const Slice value(rows[row]);
                RETURN_IF_ERROR(
                        column_writer->add_values(reinterpret_cast<const uint8_t*>(&value), 1));
            }
        }
        RETURN_IF_ERROR(column_writer->finish());
        RETURN_IF_ERROR(file_writer.begin_close());
        return file_writer.finish_close();
    }

    // A normal analyzed SNII segment with positions and norms, as emitted for scoring indexes.
    Status write_snii_scoring_segment(const std::string& segment_path, bool docs_only = false) {
        const std::string index_path_prefix {
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)};
        io::FileWriterPtr file_writer;
        io::FileWriterOptions options;
        auto fs = io::global_local_filesystem();
        RETURN_IF_ERROR(fs->create_file(
                segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(index_path_prefix),
                &file_writer, &options));

        segment_v2::snii_doris::DorisSniiFileWriter adapter(file_writer.get());
        snii::writer::SniiCompoundWriter writer(&adapter);

        snii::writer::TermPostings alpha;
        alpha.term = "alpha";
        alpha.docids = {0, 1};
        alpha.retain_positions = !docs_only;
        if (!docs_only) {
            alpha.freqs = {1, 1};
            alpha.positions_flat = {0, 0};
        }

        snii::writer::TermPostings beta;
        beta.term = "beta";
        beta.docids = {0};
        beta.freqs = {1};
        beta.positions_flat = {1};

        snii::writer::SniiIndexInput input;
        input.index_id = 1;
        input.config = docs_only ? snii::format::IndexConfig::kDocsOnly
                                 : snii::format::IndexConfig::kDocsPositions;
        input.doc_count = 2;
        if (!docs_only) {
            input.encoded_norms = {snii::query::encode_norm(2), snii::query::encode_norm(1)};
            input.terms = {std::move(alpha), std::move(beta)};
        } else {
            input.terms = {std::move(alpha)};
        }

        RETURN_IF_ERROR(writer.add_logical_index(input));
        RETURN_IF_ERROR(writer.finish());
        return file_writer->close(false);
    }

    VExprContextSPtrs create_search_contexts(const std::string& clause_type,
                                             const std::string& value) {
        TSearchClause clause;
        clause.clause_type = clause_type;
        clause.field_name = "content";
        clause.value = value;
        clause.__isset.field_name = true;
        clause.__isset.value = true;

        return create_search_contexts(std::move(clause));
    }

    VExprContextSPtrs create_search_contexts(TSearchClause root,
                                             std::vector<TSearchFieldBinding> field_bindings = {}) {
        TSearchParam search_param;
        search_param.root = std::move(root);
        search_param.field_bindings = std::move(field_bindings);

        TExprNode node;
        node.node_type = TExprNodeType::SEARCH_EXPR;
        TTypeNode type_node;
        type_node.type = TTypeNodeType::SCALAR;
        TScalarType scalar_type;
        scalar_type.__set_type(TPrimitiveType::BOOLEAN);
        type_node.__set_scalar_type(scalar_type);
        TTypeDesc type_desc;
        type_desc.types.push_back(type_node);
        node.__set_type(type_desc);
        node.search_param = std::move(search_param);
        node.__isset.search_param = true;

        return {std::make_shared<VExprContext>(VSearchExpr::create_shared(node))};
    }

    TabletSchemaSPtr create_tablet_schema_with_keyword_and_fulltext_indexes() {
        auto tablet_schema = std::make_shared<TabletSchema>();

        TabletColumn column;
        column.set_unique_id(1);
        column.set_name("content");
        column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
        tablet_schema->append_column(column);

        TabletIndex keyword_index;
        keyword_index._index_id = 10;
        keyword_index._index_type = IndexType::INVERTED;
        keyword_index._col_unique_ids.push_back(1);
        tablet_schema->append_index(std::move(keyword_index));

        TabletIndex fulltext_index;
        fulltext_index._index_id = 20;
        fulltext_index._index_type = IndexType::INVERTED;
        fulltext_index._col_unique_ids.push_back(1);
        fulltext_index._properties["parser"] = "standard";
        fulltext_index._properties["support_phrase"] = "true";
        tablet_schema->append_index(std::move(fulltext_index));

        return tablet_schema;
    }

    TabletSchemaSPtr create_array_tablet_schema_with_keyword_and_fulltext_indexes() {
        auto tablet_schema = std::make_shared<TabletSchema>();

        TabletColumn item;
        item.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
        TabletColumn column;
        column.set_unique_id(1);
        column.set_name("content");
        column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
        column.add_sub_column(item);
        tablet_schema->append_column(column);

        TabletIndex keyword_index;
        keyword_index._index_id = 10;
        keyword_index._index_type = IndexType::INVERTED;
        keyword_index._col_unique_ids.push_back(1);
        tablet_schema->append_index(std::move(keyword_index));

        TabletIndex fulltext_index;
        fulltext_index._index_id = 20;
        fulltext_index._index_type = IndexType::INVERTED;
        fulltext_index._col_unique_ids.push_back(1);
        fulltext_index._properties["parser"] = "standard";
        fulltext_index._properties["support_phrase"] = "true";
        tablet_schema->append_index(std::move(fulltext_index));

        return tablet_schema;
    }

    TabletSchemaSPtr create_tablet_schema_with_two_fulltext_indexes() {
        auto tablet_schema = std::make_shared<TabletSchema>();

        TabletColumn column;
        column.set_unique_id(1);
        column.set_name("content");
        column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
        tablet_schema->append_column(column);

        for (const auto& [index_id, parser] : {std::pair<int64_t, std::string> {10, "standard"},
                                               std::pair<int64_t, std::string> {20, "english"}}) {
            TabletIndex index;
            index._index_id = index_id;
            index._index_type = IndexType::INVERTED;
            index._col_unique_ids.push_back(1);
            index._properties["parser"] = parser;
            index._properties["support_phrase"] = "true";
            tablet_schema->append_index(std::move(index));
        }

        return tablet_schema;
    }

    // Terms in SNII's internal namespace (starting with \x1f) are ordinary bytes in V3 (CLucene).
    VExprContextSPtrs create_reserved_exact_search_contexts() {
        return create_search_contexts("EXACT",
                                      std::string(snii::format::kPhraseBigramTermMarker) + "user");
    }

    void expect_no_collected_tokens(const std::wstring& field_name) {
        EXPECT_THROW(stats_->get_total_term_cnt_by_col(field_name), Exception);
    }

    void expect_collected_tokens(const std::wstring& field_name, uint64_t token_count) {
        EXPECT_EQ(stats_->get_total_term_cnt_by_col(field_name), token_count);
    }

    void expect_no_collected_term(const std::wstring& field_name, const std::wstring& term) {
        EXPECT_THROW(stats_->get_term_doc_freq_by_col(field_name, term), Exception);
    }

    void expect_collected_term(const std::wstring& field_name, const std::wstring& term,
                               uint64_t doc_frequency) {
        EXPECT_EQ(stats_->get_term_doc_freq_by_col(field_name, term), doc_frequency);
    }

    struct SniiScoringFieldInput {
        SniiScoringFieldInput(std::wstring field_name, uint64_t index_doc_count,
                              uint64_t sum_total_term_freq, bool has_norms = true)
                : field_name(std::move(field_name)),
                  index_doc_count(index_doc_count),
                  sum_total_term_freq(sum_total_term_freq),
                  has_norms(has_norms) {}

        std::wstring field_name;
        uint64_t index_doc_count = 0;
        uint64_t sum_total_term_freq = 0;
        bool has_positions = true;
        bool has_norms = true;
        bool is_analyzed = true;
        bool single_term_normalizer = false;
    };

    Status stage_snii_fields_for_test(
            CollectionStatistics* statistics, const std::vector<SniiScoringFieldInput>& fields,
            CollectionStatistics::SniiScoringSegmentAccumulator* segment_accumulator) {
        for (const auto& field : fields) {
            RETURN_IF_ERROR(statistics->admit_snii_scoring_segment(
                    field.field_name, field.index_doc_count, field.sum_total_term_freq,
                    field.has_positions, field.has_norms, segment_accumulator, field.is_analyzed,
                    field.single_term_normalizer));
        }
        return Status::OK();
    }

    Status admit_snii_fields_for_test(CollectionStatistics* statistics,
                                      const std::vector<SniiScoringFieldInput>& fields) {
        CollectionStatistics::SniiScoringSegmentAccumulator segment_accumulator;
        RETURN_IF_ERROR(stage_snii_fields_for_test(statistics, fields, &segment_accumulator));
        statistics->commit_snii_scoring_segment(std::move(segment_accumulator));
        return Status::OK();
    }

    Status admit_snii_segment_for_test(CollectionStatistics* statistics,
                                       const std::wstring& field_name, uint64_t index_doc_count,
                                       uint64_t sum_total_term_freq, bool has_norms = true) {
        return admit_snii_fields_for_test(
                statistics, {{field_name, index_doc_count, sum_total_term_freq, has_norms}});
    }

    Status stage_snii_fields_then_file_not_found_for_test(
            CollectionStatistics* statistics,
            const std::vector<SniiScoringFieldInput>& fields_before_failure) {
        CollectionStatistics::SniiScoringSegmentAccumulator segment_accumulator;
        RETURN_IF_ERROR(stage_snii_fields_for_test(statistics, fields_before_failure,
                                                   &segment_accumulator));
        for (const auto& field : fields_before_failure) {
            add_term_doc_frequency(&segment_accumulator.term_doc_freqs, field.field_name, L"staged",
                                   1);
        }
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                "simulated later field failure");
    }

    void expect_collected_stats(const std::wstring& field_name, uint64_t doc_count,
                                uint64_t token_count) {
        EXPECT_EQ(stats_->get_doc_num(), doc_count);
        expect_collected_tokens(field_name, token_count);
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

    EXPECT_TRUE(status.ok()) << status;
    expect_no_collected_tokens(kMatchField);
}

TEST_F(CollectionStatisticsTest, CollectWithEmptySegments) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto expr_contexts = create_match_expr_contexts();

    auto splits = create_mock_rowset_splits(0);

    auto status =
            stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts, nullptr);
    EXPECT_TRUE(status.ok()) << status.msg();
}

TEST_F(CollectionStatisticsTest, LegacyReservedTermUsesRawV3Namespace) {
    auto tablet_schema = create_legacy_v3_schema();
    const std::string segment_path = test_dir_ + "/legacy_v3_0.dat";
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, segment_path).ok());

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status = stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                  create_reserved_exact_search_contexts(), nullptr);

    ASSERT_TRUE(status.ok()) << status;
    expect_collected_stats(L"1", 1, 2);
    expect_collected_term(L"1",
                          segment_v2::inverted_index::StringHelper::to_wstring(
                                  std::string(snii::format::kPhraseBigramTermMarker) + "user"),
                          0);
}

TEST_F(CollectionStatisticsTest, LegacyV3SegmentsUsePhysicalScoringStatistics) {
    auto tablet_schema = create_legacy_v3_schema();
    const std::string first_segment_path = test_dir_ + "/legacy_v3_0.dat";
    const std::string second_segment_path = test_dir_ + "/legacy_v3_1.dat";
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, first_segment_path).ok());
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, second_segment_path).ok());

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(2);
    rowset->set_segment_path(0, first_segment_path);
    rowset->set_segment_path(1, second_segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status = stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                  create_match_expr_contexts("alpha"), nullptr);

    ASSERT_TRUE(status.ok()) << status;
    expect_collected_stats(kMatchField, 2, 4);
    expect_collected_term(kMatchField, L"alpha", 2);
}

TEST_F(CollectionStatisticsTest, MissingFieldIndexPreservesOtherFieldStatistics) {
    auto schema = create_legacy_v3_schema();
    TabletColumn other = schema->column(0);
    other.set_unique_id(2);
    other.set_name("other");
    schema->append_column(other);
    TabletIndex other_index = *schema->inverted_indexs(1).front();
    other_index._index_id = 2;
    other_index._col_unique_ids = {2};
    schema->append_index(std::move(other_index));
    const std::string first = test_dir_ + "/only_content.dat";
    const std::string second = test_dir_ + "/only_other.dat";
    ASSERT_TRUE(write_legacy_v3_segment(schema, first, 0).ok());
    ASSERT_TRUE(write_legacy_v3_segment(schema, second, 1).ok());

    auto meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(schema, meta);
    rowset->set_num_segments(2);
    rowset->set_segment_path(0, first);
    rowset->set_segment_path(1, second);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};
    TSearchClause content;
    content.__set_clause_type("TERM");
    content.__set_field_name("content");
    content.__set_value("alpha");
    TSearchClause other_clause = content;
    other_clause.__set_field_name("other");
    TSearchClause root;
    root.__set_clause_type("OR");
    root.__set_children({content, other_clause});
    ASSERT_TRUE(stats_->collect(runtime_state_.get(), splits, schema, create_search_contexts(root),
                                nullptr)
                        .ok());
    // Neither segment contains both indexes. Both existing fields must contribute exactly once,
    // regardless of which missing index the unordered field iteration encounters first.
    expect_collected_stats(L"1", 2, 2);
    expect_collected_stats(L"2", 2, 2);
    expect_collected_term(L"1", L"alpha", 1);
    expect_collected_term(L"2", L"alpha", 1);
}

// A replica whose segment still holds a row that a later load overwrote must collect the same
// statistics as a replica that compacted the row away, or the two score every row differently.
TEST_F(CollectionStatisticsTest, HiddenRowsAreCollectedLikeCompactedAway) {
    auto tablet_schema = create_legacy_v3_schema();
    // Forty-five tokens: CLucene's norm holds lengths exactly only up to 40.
    std::string overwritten;
    for (int i = 0; i < 44; ++i) {
        overwritten += "gamma ";
    }
    overwritten += "alpha";
    const std::string uncompacted_path = test_dir_ + "/hidden_rows_uncompacted_0.dat";
    const std::string compacted_path = test_dir_ + "/hidden_rows_compacted_0.dat";
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, uncompacted_path, 0,
                                        {"alpha beta", overwritten, "beta gamma delta"})
                        .ok());
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, compacted_path, 0,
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
    // The delete bitmap's aggregation cache is keyed by tablet and rowset, and the mock rowsets
    // share their ids, so each collection uses its own tablet id.
    int64_t next_tablet_id = 9100;
    auto collect = [&](const std::string& segment_path,
                       const std::vector<uint32_t>& hidden_rows) -> Collected {
        auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
        auto rowset =
                std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
        rowset->set_num_segments(1);
        rowset->set_segment_path(0, segment_path);
        auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
        std::vector<RowSetSplits> splits {RowSetSplits(reader)};

        constexpr int64_t kVersion = 5;
        MowHiddenRows hidden {.delete_bitmap = std::make_shared<DeleteBitmap>(next_tablet_id++),
                              .version = kVersion};
        for (const auto seg : rowset->segments()) {
            for (const uint32_t row : hidden_rows) {
                hidden.delete_bitmap->add(seg.delete_bitmap_key(kVersion), row);
            }
        }
        CollectionStatistics stats;
        const Status status =
                stats.collect(runtime_state_.get(), splits, tablet_schema,
                              create_match_expr_contexts("alpha gamma"), nullptr, &hidden);
        EXPECT_TRUE(status.ok()) << status;
        return {.doc_count = stats.get_doc_num(),
                .token_count = stats.get_total_term_cnt_by_col(kMatchField),
                .alpha_doc_frequency = stats.get_term_doc_freq_by_col(kMatchField, L"alpha"),
                .gamma_doc_frequency = stats.get_term_doc_freq_by_col(kMatchField, L"gamma"),
                .avg_dl = stats.get_or_calculate_avg_dl(kMatchField),
                .alpha_idf = stats.get_or_calculate_idf(kMatchField, L"alpha")};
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

    // Without the delete bitmap the overwritten row is counted.
    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, uncompacted_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};
    ASSERT_TRUE(stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                create_match_expr_contexts("alpha gamma"), nullptr)
                        .ok());
    expect_collected_stats(kMatchField, 3, 50);
    expect_collected_term(kMatchField, L"alpha", 2);
}

// A tablet whose rows were all deleted or overwritten still has segments to collect from, but no
// document a query can match. Its statistics are empty, not missing.
TEST_F(CollectionStatisticsTest, AllRowsHiddenCollectsEmptyStatistics) {
    auto tablet_schema = create_legacy_v3_schema();
    const std::string segment_path = test_dir_ + "/all_rows_hidden_0.dat";
    ASSERT_TRUE(
            write_legacy_v3_segment(tablet_schema, segment_path, 0, {"alpha beta", "alpha"}).ok());

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    constexpr int64_t kVersion = 3;
    MowHiddenRows hidden {.delete_bitmap = std::make_shared<DeleteBitmap>(9200),
                          .version = kVersion};
    for (const auto seg : rowset->segments()) {
        hidden.delete_bitmap->add(seg.delete_bitmap_key(kVersion), 0);
        hidden.delete_bitmap->add(seg.delete_bitmap_key(kVersion), 1);
    }
    const Status status = stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                          create_match_expr_contexts("alpha"), nullptr, &hidden);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(stats_->get_doc_num(), 0);
    expect_collected_term(kMatchField, L"alpha", 0);
    EXPECT_TRUE(std::isfinite(stats_->get_or_calculate_avg_dl(kMatchField)));
    EXPECT_TRUE(std::isfinite(stats_->get_or_calculate_idf(kMatchField, L"alpha")));

    // Without any collected segment the statistics are still reported missing.
    CollectionStatistics nothing_collected;
    EXPECT_THROW(nothing_collected.get_doc_num(), Exception);
}

// NULL rows have no tokens. A merge-on-write tablet, whose token count comes from the norms, counts
// them as documents without tokens, as a table without a delete bitmap does.
TEST_F(CollectionStatisticsTest, NullRowsCountAsDocumentsWithoutTokens) {
    auto tablet_schema = create_legacy_v3_schema();
    const std::string segment_path = test_dir_ + "/null_rows_0.dat";
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, segment_path, 0,
                                        {"alpha beta", "", "alpha", "", "beta gamma delta"}, {1, 3})
                        .ok());
    auto collect = [&](const MowHiddenRows* hidden) {
        auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
        auto rowset =
                std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
        rowset->set_num_segments(1);
        rowset->set_segment_path(0, segment_path);
        auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
        std::vector<RowSetSplits> splits {RowSetSplits(reader)};
        CollectionStatistics stats;
        const Status status = stats.collect(runtime_state_.get(), splits, tablet_schema,
                                            create_match_expr_contexts("alpha"), nullptr, hidden);
        EXPECT_TRUE(status.ok()) << status;
        return std::make_pair(stats.get_doc_num(), stats.get_total_term_cnt_by_col(kMatchField));
    };

    const auto without_bitmap = collect(nullptr);
    EXPECT_EQ(without_bitmap.first, 5);
    EXPECT_EQ(without_bitmap.second, 6);
    MowHiddenRows nothing_hidden {.delete_bitmap = std::make_shared<DeleteBitmap>(9300),
                                  .version = 2};
    EXPECT_EQ(collect(&nothing_hidden), without_bitmap);

    // A hidden NULL row leaves the document count and still adds no tokens.
    MowHiddenRows null_hidden {.delete_bitmap = std::make_shared<DeleteBitmap>(9301), .version = 2};
    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    for (const auto seg : rowset->segments()) {
        null_hidden.delete_bitmap->add(seg.delete_bitmap_key(2), 1);
    }
    EXPECT_EQ(collect(&null_hidden), std::make_pair(uint64_t {4}, uint64_t {6}));
}

namespace {

// A cursor listing its documents in the given blocks, a pair standing for a dense range.
class BlockListCursor final : public index_query::PostingsCursor {
public:
    using Block = std::variant<std::vector<uint32_t>, std::pair<uint32_t, uint32_t>>;

    explicit BlockListCursor(std::vector<Block> blocks) : _blocks(std::move(blocks)) {}

    uint32_t doc_freq() const override {
        uint32_t docs = 0;
        for (const Block& block : _blocks) {
            if (const auto* listed = std::get_if<std::vector<uint32_t>>(&block)) {
                docs += static_cast<uint32_t>(listed->size());
            } else {
                const auto& [begin, end] = std::get<std::pair<uint32_t, uint32_t>>(block);
                docs += end - begin;
            }
        }
        return docs;
    }

    Status next_block(index_query::PostingsBlock* block, bool* eof) override {
        *block = {};
        *eof = _next == _blocks.size();
        if (*eof) {
            return Status::OK();
        }
        const Block& next = _blocks[_next++];
        if (const auto* docs = std::get_if<std::vector<uint32_t>>(&next)) {
            block->docs = *docs;
        } else {
            const auto& [begin, end] = std::get<std::pair<uint32_t, uint32_t>>(next);
            block->dense = true;
            block->range_begin = begin;
            block->range_end = end;
        }
        return Status::OK();
    }

    Status seek_block(uint32_t target, index_query::PostingsBlock* block, bool* eof) override {
        ++seeks;
        while (_next < _blocks.size() && last_doc(_blocks[_next]) < target) {
            ++_next;
        }
        return next_block(block, eof);
    }

    Status shallow_seek(uint32_t /*target*/, bool* moved) override {
        *moved = false;
        return Status::OK();
    }

    index_query::BlockBound current_block_bound() const override { return {}; }

    size_t seeks = 0;

private:
    static uint32_t last_doc(const Block& block) {
        if (const auto* docs = std::get_if<std::vector<uint32_t>>(&block)) {
            return docs->back();
        }
        return std::get<std::pair<uint32_t, uint32_t>>(block).second - 1;
    }

    std::vector<Block> _blocks;
    size_t _next = 0;
};

} // namespace

TEST(CollectionStatisticsHiddenRowsTest, CountListedDocsScansSparseAndDenseBlocks) {
    BlockListCursor cursor({std::vector<uint32_t> {1, 4, 6}, std::pair<uint32_t, uint32_t> {10, 20},
                            std::vector<uint32_t> {25, 30}, std::vector<uint32_t> {40, 41}});
    const std::vector<uint32_t> docs {0, 4, 5, 12, 19, 20, 30, 31};
    uint64_t listed = 0;
    ASSERT_TRUE(index_query::count_listed_docs(cursor, docs, &listed).ok());
    EXPECT_EQ(listed, 4); // 4, 12, 19 and 30.
    // As many docs as postings: every block is decoded once, without seeking.
    EXPECT_EQ(cursor.seeks, 0);
}

// Few docs among many postings: the cursor seeks to each doc instead of decoding every block.
TEST(CollectionStatisticsHiddenRowsTest, CountListedDocsLeapsOverFewDocs) {
    BlockListCursor cursor(
            {std::vector<uint32_t> {1, 4, 6}, std::pair<uint32_t, uint32_t> {10, 5000},
             std::vector<uint32_t> {6000, 7000}, std::vector<uint32_t> {8000, 8001}});
    const std::vector<uint32_t> docs {4, 4999, 7500};
    uint64_t listed = 0;
    ASSERT_TRUE(index_query::count_listed_docs(cursor, docs, &listed).ok());
    EXPECT_EQ(listed, 2); // 4 and 4999.
    EXPECT_EQ(cursor.seeks, 3);
}

TEST(CollectionStatisticsHiddenRowsTest, CountListedDocsOfNothing) {
    BlockListCursor cursor({std::vector<uint32_t> {1, 2}});
    uint64_t listed = 7;
    ASSERT_TRUE(index_query::count_listed_docs(cursor, {}, &listed).ok());
    EXPECT_EQ(listed, 0);
    BlockListCursor empty({});
    const std::vector<uint32_t> docs {1, 2};
    ASSERT_TRUE(index_query::count_listed_docs(empty, docs, &listed).ok());
    EXPECT_EQ(listed, 0);
    EXPECT_EQ(empty.seeks, 0);
}

// Scanning walks the wanted documents alongside the postings, however large their IDs, and stops
// once every wanted document is passed.
TEST(CollectionStatisticsHiddenRowsTest, CountListedDocsScansFarDocsWithoutWalkingEveryBlock) {
    BlockListCursor cursor({std::vector<uint32_t> {3}, std::pair<uint32_t, uint32_t> {10, 20},
                            std::vector<uint32_t> {9999999}, std::vector<uint32_t> {10000005}});
    const std::vector<uint32_t> docs {3, 15, 19, 9999999};
    uint64_t listed = 0;
    ASSERT_TRUE(index_query::count_listed_docs(cursor, docs, &listed).ok());
    EXPECT_EQ(listed, 4);
    EXPECT_EQ(cursor.seeks, 0);

    BlockListCursor far({std::vector<uint32_t> {1}});
    const std::vector<uint32_t> far_docs {9999999};
    ASSERT_TRUE(index_query::count_listed_docs(far, far_docs, &listed).ok());
    EXPECT_EQ(listed, 0);
}

namespace {

// Reads `nulls` as a segment's NULL rows, counting the reads.
collection_statistics_detail::ReadNullDocs read_nulls(const roaring::Roaring& nulls,
                                                      int* reads = nullptr) {
    return [nulls, reads](std::shared_ptr<const roaring::Roaring>* out) {
        if (reads != nullptr) {
            ++*reads;
        }
        *out = std::make_shared<roaring::Roaring>(nulls);
        return Status::OK();
    };
}

} // namespace

TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenDocsSumsNormsOfReturnedRows) {
    index_query::testing::FakeIndexSource source;
    source.set_doc_count(4);
    source.norms = {{0, 3}, {1, 5}, {2, 2}, {3, 7}};
    uint64_t non_null_length_sum = 0;
    ASSERT_TRUE(sum_non_null_norm_lengths(source, {}, &non_null_length_sum).ok());
    EXPECT_EQ(non_null_length_sum, 17);
    const roaring::Roaring no_nulls;
    segment_v2::NormLengthSums sums;
    index_query::IndexScoringStats stats {
            .doc_count = 4, .token_count = 1000, .has_positions = true, .has_norms = true};
    const std::vector<uint32_t> hidden {1, 3};
    ASSERT_TRUE(
            exclude_hidden_docs(source, L"f", hidden, read_nulls(no_nulls), &sums, &stats).ok());
    EXPECT_EQ(stats.doc_count, 2);
    EXPECT_EQ(stats.token_count, 5);

    // With nothing hidden the token count still comes from the norms, as on a replica that
    // compacted the hidden rows away.
    stats = {.doc_count = 4, .token_count = 1000, .has_positions = true, .has_norms = true};
    ASSERT_TRUE(exclude_hidden_docs(source, L"f", {}, read_nulls(no_nulls), &sums, &stats).ok());
    EXPECT_EQ(stats.doc_count, 4);
    EXPECT_EQ(stats.token_count, 17);
}

TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenDocsWithoutNormsCountsOneTokenPerRow) {
    index_query::testing::FakeIndexSource source;
    source.set_doc_count(5);
    index_query::IndexScoringStats stats {
            .doc_count = 5, .token_count = 9, .has_positions = false, .has_norms = false};
    const std::vector<uint32_t> hidden {0, 4};
    roaring::Roaring nulls;
    nulls.add(1);
    int null_reads = 0;
    segment_v2::NormLengthSums sums;
    ASSERT_TRUE(
            exclude_hidden_docs(source, L"f", hidden, read_nulls(nulls, &null_reads), &sums, &stats)
                    .ok());
    EXPECT_EQ(stats.doc_count, 3);
    EXPECT_EQ(stats.token_count, 3);
    // Without norms neither NULL rows nor norms are read.
    EXPECT_EQ(null_reads, 0);
    EXPECT_TRUE(source.norm_reads.empty());
}

TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenDocsRejectsRowBeyondIndex) {
    index_query::testing::FakeIndexSource source;
    source.set_doc_count(2);
    source.norms = {{0, 1}, {1, 1}};
    index_query::IndexScoringStats stats {
            .doc_count = 2, .token_count = 2, .has_positions = true, .has_norms = true};
    const std::vector<uint32_t> hidden {2};
    segment_v2::NormLengthSums sums;
    Status status = exclude_hidden_docs(source, L"f", hidden, read_nulls(roaring::Roaring {}),
                                        &sums, &stats);
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << status;
    const std::vector<uint32_t> nulls {2};
    uint64_t non_null_length_sum = 0;
    status = sum_non_null_norm_lengths(source, nulls, &non_null_length_sum);
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << status;
}

// A NULL row is a document without tokens, though its norm stands for one: it stays in the
// document count and its length is left out, hidden or not.
TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenDocsLeavesOutLengthsOfNullRows) {
    index_query::testing::FakeIndexSource source;
    source.set_doc_count(5);
    source.norms = {{0, 3}, {1, 5}, {2, 1}, {3, 7}, {4, 1}};
    const std::vector<uint32_t> null_doc_ids {2, 4};
    uint64_t non_null_length_sum = 0;
    ASSERT_TRUE(sum_non_null_norm_lengths(source, null_doc_ids, &non_null_length_sum).ok());
    EXPECT_EQ(non_null_length_sum, 15);
    roaring::Roaring nulls;
    nulls.addMany(null_doc_ids.size(), null_doc_ids.data());

    segment_v2::NormLengthSums sums;
    index_query::IndexScoringStats stats {
            .doc_count = 5, .token_count = 1000, .has_positions = true, .has_norms = true};
    ASSERT_TRUE(exclude_hidden_docs(source, L"f", {}, read_nulls(nulls), &sums, &stats).ok());
    EXPECT_EQ(stats.doc_count, 5);
    EXPECT_EQ(stats.token_count, 15);

    stats = {.doc_count = 5, .token_count = 1000, .has_positions = true, .has_norms = true};
    const std::vector<uint32_t> hidden {1, 2};
    ASSERT_TRUE(exclude_hidden_docs(source, L"f", hidden, read_nulls(nulls), &sums, &stats).ok());
    EXPECT_EQ(stats.doc_count, 3);
    EXPECT_EQ(stats.token_count, 10);
}

// The sums are kept with the index: a later query with the same hidden rows reads neither the
// norms nor the NULL rows, and one with other hidden rows reads the NULL rows once and only the
// norms of its hidden rows.
TEST(CollectionStatisticsHiddenRowsTest, // NOLINT(readability-function-cognitive-complexity) --
     ExcludeHiddenDocsKeepsSumsWithTheIndex) { // GoogleTest assertions inflate the metric.
    index_query::testing::FakeIndexSource source;
    source.set_doc_count(6);
    source.norms = {{0, 3}, {1, 5}, {2, 1}, {3, 7}, {4, 2}, {5, 4}};
    roaring::Roaring nulls;
    nulls.add(2);
    int null_reads = 0;
    segment_v2::NormLengthSums sums;
    auto collect = [&](std::span<const uint32_t> hidden) {
        index_query::IndexScoringStats stats {
                .doc_count = 6, .token_count = 1000, .has_positions = true, .has_norms = true};
        EXPECT_TRUE(exclude_hidden_docs(source, L"f", hidden, read_nulls(nulls, &null_reads), &sums,
                                        &stats)
                            .ok());
        return std::make_pair(stats.doc_count, stats.token_count);
    };

    // Rows 1 and 2 hidden, 2 NULL: 3 + 7 + 2 + 4 tokens remain.
    const std::vector<uint32_t> hidden {1, 2};
    EXPECT_EQ(collect(hidden), std::make_pair(uint64_t {4}, uint64_t {16}));
    EXPECT_EQ(null_reads, 1);
    // The whole segment's norms, that of the NULL row, then that of the hidden non-NULL row 1.
    EXPECT_EQ(source.norm_reads, (std::vector<size_t> {6, 1, 1}));

    EXPECT_EQ(collect(hidden), std::make_pair(uint64_t {4}, uint64_t {16}));
    EXPECT_EQ(null_reads, 1);
    EXPECT_EQ(source.norm_reads.size(), 3);

    const std::vector<uint32_t> other_hidden {0, 5};
    EXPECT_EQ(collect(other_hidden), std::make_pair(uint64_t {4}, uint64_t {14}));
    EXPECT_EQ(null_reads, 2);
    EXPECT_EQ(source.norm_reads, (std::vector<size_t> {6, 1, 1, 2}));

    // Nothing hidden needs only the kept non-NULL sum.
    EXPECT_EQ(collect({}), std::make_pair(uint64_t {6}, uint64_t {21}));
    EXPECT_EQ(null_reads, 2);
    EXPECT_EQ(source.norm_reads.size(), 4);
}

// Sets of hidden rows that differ only in NULL rows, as at versions between which loads overwrote
// only NULL rows, count the same norms: a set not seen yet reads the NULL rows but no norms.
TEST(CollectionStatisticsHiddenRowsTest, // NOLINT(readability-function-cognitive-complexity) --
     ExcludeHiddenDocsReusesSumAcrossNullOnlyChanges) { // GoogleTest assertions inflate the metric.
    index_query::testing::FakeIndexSource source;
    source.set_doc_count(6);
    source.norms = {{0, 3}, {1, 5}, {2, 1}, {3, 7}, {4, 2}, {5, 4}};
    roaring::Roaring nulls;
    nulls.add(2);
    nulls.add(4);
    int null_reads = 0;
    segment_v2::NormLengthSums sums;
    auto collect = [&](std::span<const uint32_t> hidden) {
        index_query::IndexScoringStats stats {
                .doc_count = 6, .token_count = 1000, .has_positions = true, .has_norms = true};
        EXPECT_TRUE(exclude_hidden_docs(source, L"f", hidden, read_nulls(nulls, &null_reads), &sums,
                                        &stats)
                            .ok());
        return std::make_pair(stats.doc_count, stats.token_count);
    };

    // Rows 1 and 2 hidden, 2 and 4 NULL: 3 + 7 + 4 tokens remain.
    const std::vector<uint32_t> hidden {1, 2};
    EXPECT_EQ(collect(hidden), std::make_pair(uint64_t {4}, uint64_t {14}));
    EXPECT_EQ(null_reads, 1);
    // The whole segment's norms, those of the NULL rows, then that of the hidden non-NULL row 1.
    EXPECT_EQ(source.norm_reads, (std::vector<size_t> {6, 2, 1}));

    // NULL row 4 hidden instead of 2, then both: the hidden non-NULL row is still 1.
    const std::vector<uint32_t> other_null_hidden {1, 4};
    EXPECT_EQ(collect(other_null_hidden), std::make_pair(uint64_t {4}, uint64_t {14}));
    EXPECT_EQ(null_reads, 2);
    const std::vector<uint32_t> both_nulls_hidden {1, 2, 4};
    EXPECT_EQ(collect(both_nulls_hidden), std::make_pair(uint64_t {3}, uint64_t {14}));
    EXPECT_EQ(null_reads, 3);
    EXPECT_EQ(source.norm_reads.size(), 3);

    // A set seen before reads neither NULL rows nor norms.
    EXPECT_EQ(collect(other_null_hidden), std::make_pair(uint64_t {4}, uint64_t {14}));
    EXPECT_EQ(null_reads, 3);
    EXPECT_EQ(source.norm_reads.size(), 3);

    // Only NULL rows hidden: no hidden row counts, and no norms are read.
    const std::vector<uint32_t> only_nulls_hidden {2, 4};
    EXPECT_EQ(collect(only_nulls_hidden), std::make_pair(uint64_t {4}, uint64_t {19}));
    EXPECT_EQ(null_reads, 4);
    EXPECT_EQ(source.norm_reads.size(), 3);
}

// Norms of selected rows are decoded a bounded batch at a time, however many rows are selected.
TEST(CollectionStatisticsHiddenRowsTest, SumNormLengthsOfDecodesBoundedBatches) {
    index_query::testing::FakeIndexSource source;
    constexpr uint32_t kDocs = 10000;
    source.set_doc_count(kDocs);
    std::vector<uint32_t> docs;
    uint64_t expected = 0;
    for (uint32_t doc = 0; doc < kDocs; doc += 1) {
        source.norms[doc] = 1 + doc % 3;
        docs.push_back(doc);
        expected += 1 + doc % 3;
    }
    uint64_t sum = 0;
    ASSERT_TRUE(source.sum_norm_lengths_of(docs, &sum).ok());
    EXPECT_EQ(sum, expected);
    EXPECT_EQ(source.norm_reads, (std::vector<size_t> {4096, 4096, 1808}));

    source.norm_reads.clear();
    ASSERT_TRUE(source.sum_norm_lengths(&sum).ok());
    EXPECT_EQ(sum, expected);
    EXPECT_EQ(source.norm_reads, (std::vector<size_t> {4096, 4096, 1808}));
}

TEST(CollectionStatisticsHiddenRowsTest, ExcludeHiddenTermDocsTakesHiddenHoldersOnly) {
    index_query::testing::FakeIndexSource source;
    source.set_doc_count(6);
    source.add("alpha", std::vector<uint32_t> {0, 1, 3, 5});
    const std::vector<uint32_t> hidden {1, 2, 5};
    uint64_t doc_frequency = 4;
    ASSERT_TRUE(exclude_hidden_term_docs(source, "alpha", hidden, &doc_frequency).ok());
    EXPECT_EQ(doc_frequency, 2);

    uint64_t absent = 0;
    ASSERT_TRUE(exclude_hidden_term_docs(source, "omega", hidden, &absent).ok());
    EXPECT_EQ(absent, 0);
}

TEST_F(CollectionStatisticsTest, LegacyV3SkipsMissingSegmentAfterCollectingAvailableStatistics) {
    auto tablet_schema = create_legacy_v3_schema();
    const std::string first_segment_path = test_dir_ + "/legacy_v3_0.dat";
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, first_segment_path).ok());

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(2);
    rowset->set_segment_path(0, first_segment_path);
    rowset->set_segment_path(1, test_dir_ + "/missing_v3_1.dat");
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status = stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                  create_match_expr_contexts("alpha"), nullptr);

    ASSERT_TRUE(status.ok()) << status;
    expect_collected_stats(kMatchField, 1, 2);
    expect_collected_term(kMatchField, L"alpha", 1);
}

TEST_F(CollectionStatisticsTest, LegacyV3SkipsEmptySegmentAfterCollectingAvailableStatistics) {
    auto tablet_schema = create_legacy_v3_schema();
    const std::string first_segment_path = test_dir_ + "/legacy_v3_0.dat";
    const std::string empty_segment_path = test_dir_ + "/legacy_v3_empty_1.dat";
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, first_segment_path).ok());

    const std::string empty_index_path =
            segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(
                    segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                            empty_segment_path));
    io::FileWriterPtr empty_file;
    io::FileWriterOptions options;
    ASSERT_TRUE(io::global_local_filesystem()
                        ->create_file(empty_index_path, &empty_file, &options)
                        .ok());
    ASSERT_TRUE(empty_file->close(false).ok());

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(2);
    rowset->set_segment_path(0, first_segment_path);
    rowset->set_segment_path(1, empty_segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    const Status status = stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                          create_match_expr_contexts("alpha"), nullptr);

    ASSERT_TRUE(status.ok()) << status;
    expect_collected_stats(kMatchField, 1, 2);
    expect_collected_term(kMatchField, L"alpha", 1);
}

// BM25 needs norms from every segment of an analyzed index: a segment written without them makes
// the whole collection refuse to score, on its own or next to segments that have norms.
TEST_F(CollectionStatisticsTest, LegacyV3RejectsSegmentWrittenWithoutNorms) {
    auto with_norms_schema = create_legacy_v3_schema();
    auto without_norms_schema = create_legacy_v3_schema(
            {{"parser", "standard"}, {"support_phrase", "true"}, {"norms", "false"}});
    const std::string with_norms_path = test_dir_ + "/legacy_v3_with_norms_0.dat";
    const std::string without_norms_path = test_dir_ + "/legacy_v3_without_norms_1.dat";
    ASSERT_TRUE(write_legacy_v3_segment(with_norms_schema, with_norms_path).ok());
    ASSERT_TRUE(write_legacy_v3_segment(without_norms_schema, without_norms_path).ok());

    auto collect = [&](const std::vector<std::string>& segment_paths) {
        auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
        auto rowset = std::make_shared<collection_statistics::MockRowset>(without_norms_schema,
                                                                          rowset_meta);
        rowset->set_num_segments(static_cast<int>(segment_paths.size()));
        for (size_t i = 0; i < segment_paths.size(); ++i) {
            rowset->set_segment_path(static_cast<int>(i), segment_paths[i]);
        }
        auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
        std::vector<RowSetSplits> splits {RowSetSplits(reader)};
        return stats_->collect(runtime_state_.get(), splits, without_norms_schema,
                               create_match_expr_contexts("alpha"), nullptr);
    };

    Status status = collect({without_norms_path});
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED) << status;
    EXPECT_NE(status.to_string().find("written without norms"), std::string::npos) << status;
    expect_no_collected_tokens(kMatchField);

    status = collect({with_norms_path, without_norms_path});
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED) << status;
    expect_no_collected_tokens(kMatchField);
}

TEST_F(CollectionStatisticsTest, LegacyV3KeywordIndexWithoutNormsCollectsScoring) {
    auto tablet_schema = create_legacy_v3_schema({});
    const std::string segment_path = test_dir_ + "/legacy_v3_keyword_0.dat";
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, segment_path).ok());

    const std::string second_path = test_dir_ + "/legacy_v3_keyword_1.dat";
    ASSERT_TRUE(write_legacy_v3_segment(tablet_schema, second_path).ok());

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(2);
    rowset->set_segment_path(0, segment_path);
    rowset->set_segment_path(1, second_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    for (const auto* clause_type : {"TERM", "PHRASE", "EXACT"}) {
        const Status status =
                stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                create_search_contexts(clause_type, "alpha beta"), nullptr);

        ASSERT_TRUE(status.ok()) << status;
        expect_collected_stats(L"1", 2, 2);
        expect_collected_term(L"1", L"alpha beta", 2);
        EXPECT_FLOAT_EQ(stats_->get_or_calculate_avg_dl(L"1"), 1.0F);
    }
}

TEST_F(CollectionStatisticsTest, SniiKeywordStatsAllowMissingPositionsAndNorms) {
    auto resolved = resolve_snii_scoring_segment(3, 3, false, false, false);
    ASSERT_TRUE(resolved.has_value()) << resolved.error();
    EXPECT_EQ(resolved->doc_count, 3);
    EXPECT_EQ(resolved->token_count, 3);
    SniiScoringFieldInput input(L"1", 3, 3, false);
    input.has_positions = false;
    input.is_analyzed = false;
    ASSERT_TRUE(admit_snii_fields_for_test(stats_.get(), {input}).ok());
    expect_collected_stats(L"1", 3, 3);
    EXPECT_FLOAT_EQ(stats_->get_or_calculate_avg_dl(L"1"), 1.0F);
}

TEST_F(CollectionStatisticsTest, SniiScoringUsesPhysicalStatistics) {
    auto tablet_schema = create_snii_schema();
    auto expr_contexts = create_match_expr_contexts("alpha");

    const std::string segment_path = test_dir_ + "/snii_scoring_0.dat";
    auto write_status = write_snii_scoring_segment(segment_path);
    ASSERT_TRUE(write_status.ok()) << write_status;

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status =
            stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts, nullptr);

    ASSERT_TRUE(status.ok()) << status;
    expect_collected_stats(kMatchField, 2, 3);
    expect_collected_term(kMatchField, L"alpha", 2);
}

TEST_F(CollectionStatisticsTest, SniiDocsOnlyNormalizerStillCollectsScoringStatistics) {
    auto tablet_schema = create_snii_schema(1, /*single_term_normalizer=*/true);
    const std::string segment_path = test_dir_ + "/snii_normalizer_0.dat";
    auto write_status = write_snii_scoring_segment(segment_path, /*docs_only=*/true);
    ASSERT_TRUE(write_status.ok()) << write_status;

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status = stats_->collect(runtime_state_.get(), splits, tablet_schema,
                                  create_match_expr_contexts("alpha"), nullptr);

    ASSERT_TRUE(status.ok()) << status;
    expect_collected_stats(kMatchField, 2, 2);
    expect_collected_term(kMatchField, L"alpha", 2);
}

TEST_F(CollectionStatisticsTest, SniiScoringLookupUsesCallerIoContext) {
    snii::snii_test::ScopedEnv force_nonresident_dict("SNII_DICT_RESIDENT_MAX", "0");
    auto tablet_schema = create_snii_schema();
    auto expr_contexts = create_match_expr_contexts("alpha");

    const std::string segment_path = test_dir_ + "/snii_io_context_0.dat";
    ASSERT_TRUE(write_snii_scoring_segment(segment_path).ok());

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    const std::string index_path_prefix {
            segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)};
    io::FileCacheStatistics open_stats;
    io::IOContext open_io_ctx;
    open_io_ctx.file_cache_stats = &open_stats;
    segment_v2::IndexFileReader file_reader(io::global_local_filesystem(), index_path_prefix,
                                            InvertedIndexStorageFormatPB::SNII);
    ASSERT_TRUE(file_reader.init(config::inverted_index_read_buffer_size, &open_io_ctx).ok());
    const auto index_metas = tablet_schema->inverted_indexs(1);
    ASSERT_EQ(index_metas.size(), 1);
    auto logical_reader = file_reader.open_snii_index(index_metas.front(), &open_io_ctx);
    ASSERT_TRUE(logical_reader.has_value()) << logical_reader.error();
    ASSERT_GT(open_stats.inverted_index_range_read_count, 0);

    io::FileCacheStatistics collect_stats;
    io::IOContext collect_io_ctx;
    collect_io_ctx.file_cache_stats = &collect_stats;
    const auto status = stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts,
                                        &collect_io_ctx);

    ASSERT_TRUE(status.ok()) << status;
    EXPECT_GT(collect_stats.inverted_index_range_read_count,
              open_stats.inverted_index_range_read_count);
}

// The SNII reader the statistics cache keeps only the bytes it reads, not the file reader that
// opened it, whose directory lists every logical index of the segment: with that file reader freed,
// the cached reader still reads its norms and terms.
TEST_F(CollectionStatisticsTest, SniiCachedReaderOutlivesItsFileReader) {
    snii::snii_test::ScopedEnv force_nonresident_dict("SNII_DICT_RESIDENT_MAX", "0");
    auto tablet_schema = create_snii_schema();
    const std::string segment_path = test_dir_ + "/snii_cached_reader_0.dat";
    ASSERT_TRUE(write_snii_scoring_segment(segment_path).ok());

    const std::string index_path_prefix {
            segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)};
    auto file_reader = std::make_shared<segment_v2::IndexFileReader>(
            io::global_local_filesystem(), index_path_prefix, InvertedIndexStorageFormatPB::SNII);
    ASSERT_TRUE(file_reader->init(config::inverted_index_read_buffer_size, nullptr).ok());
    const auto index_metas = tablet_schema->inverted_indexs(1);
    ASSERT_EQ(index_metas.size(), 1);
    auto opened = file_reader->open_snii_index(index_metas.front(), nullptr);
    ASSERT_TRUE(opened.has_value()) << opened.error();
    segment_v2::SniiLogicalReaderCacheValue cache_value(std::move(opened.value()), 1, UnixMillis(),
                                                        file_reader->snii_io_reader_shared());
    const std::weak_ptr<segment_v2::IndexFileReader> opening_reader = file_reader;
    file_reader.reset();
    ASSERT_TRUE(opening_reader.expired());

    ::doris::snii::reader::SniiIndexSource source(*cache_value.reader);
    uint64_t norm_lengths = 0;
    ASSERT_TRUE(source.sum_norm_lengths(&norm_lengths).ok());
    EXPECT_EQ(norm_lengths, 3);
    uint64_t alpha_docs = 0;
    ASSERT_TRUE(source.doc_freq("alpha", &alpha_docs).ok());
    EXPECT_EQ(alpha_docs, 2);
}

TEST_F(CollectionStatisticsTest, SniiStatsProviderUsesPhysicalTokenCount) {
    auto tablet_schema = create_snii_schema();
    auto expr_contexts = create_match_expr_contexts("alpha");

    const std::string segment_path = test_dir_ + "/snii_physical_stats_0.dat";
    auto write_status = write_snii_scoring_segment(segment_path);
    ASSERT_TRUE(write_status.ok()) << write_status;

    const std::string index_path_prefix {
            segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)};
    segment_v2::IndexFileReader file_reader(io::global_local_filesystem(), index_path_prefix,
                                            InvertedIndexStorageFormatPB::SNII);
    ASSERT_TRUE(file_reader.init().ok());
    const auto index_metas = tablet_schema->inverted_indexs(1);
    ASSERT_EQ(index_metas.size(), 1);
    auto logical_reader = file_reader.open_snii_index(index_metas.front());
    ASSERT_TRUE(logical_reader.has_value()) << logical_reader.error();

    snii::stats::SniiStatsProvider provider;
    ASSERT_TRUE(snii::stats::SniiStatsProvider::open(logical_reader->get(), &provider).ok());
    EXPECT_EQ(provider.doc_count(), 2);
    EXPECT_EQ(provider.indexed_doc_count(), 2);
    EXPECT_EQ(provider.sum_total_term_freq(), 3);
    EXPECT_DOUBLE_EQ(provider.avgdl(), 1.5);
    EXPECT_TRUE(provider.has_norms());
}

TEST_F(CollectionStatisticsTest, SniiScoringRejectsMissingSegmentForWholeCollection) {
    auto tablet_schema = create_snii_schema();
    auto expr_contexts = create_match_expr_contexts("alpha");

    const std::string first_segment_path = test_dir_ + "/snii_complete_0.dat";
    auto write_status = write_snii_scoring_segment(first_segment_path);
    ASSERT_TRUE(write_status.ok()) << write_status;

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(2);
    rowset->set_segment_path(0, first_segment_path);
    rowset->set_segment_path(1, test_dir_ + "/missing_snii_1.dat");
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status =
            stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts, nullptr);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
}

TEST_F(CollectionStatisticsTest, SniiScoringRejectsMissingLogicalIndexForWholeCollection) {
    auto tablet_schema = create_snii_schema(/*index_id=*/2);
    auto expr_contexts = create_match_expr_contexts("alpha");

    const std::string segment_path = test_dir_ + "/snii_missing_logical_index_0.dat";
    auto write_status = write_snii_scoring_segment(segment_path);
    ASSERT_TRUE(write_status.ok()) << write_status;

    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status =
            stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts, nullptr);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    expect_no_collected_tokens(kMatchField2);
}

// A VARIANT path can be absent from a segment, as in {"a": 1} next to {"host": "x"}. Unlike the
// plain index above, whose absence means it was not built, the segment just adds no statistics.
TEST_F(CollectionStatisticsTest, SniiScoringSkipsVariantPathMissingFromSegment) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::SNII);
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    constexpr int32_t kVariantUid = 9002;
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
    sub_col.set_path_info(PathInData("v.host"));
    tablet_schema->append_column(sub_col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2002);
    index_pb.set_index_name("variant_subcolumn_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    (*index_pb.mutable_properties())["parser"] = "standard";
    (*index_pb.mutable_properties())["support_phrase"] = "true";
    TabletIndex sub_index;
    sub_index.init_from_pb(index_pb);
    sub_index.set_escaped_escaped_index_suffix_path(sub_col.suffix_path());
    tablet_schema->append_index(std::move(sub_index));

    constexpr int kSlotId = 43;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kVariantUid);
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("v.host", SlotId(kSlotId)));
    match_expr->_children.push_back(std::make_shared<collection_statistics::MockVLiteral>("alpha"));
    VExprContextSPtrs expr_contexts {std::make_shared<VExprContext>(match_expr)};

    // The segment holds another logical index only.
    const std::string segment_path = test_dir_ + "/snii_missing_variant_path_0.dat";
    auto write_status = write_snii_scoring_segment(segment_path);
    ASSERT_TRUE(write_status.ok()) << write_status;
    auto rowset_meta = std::make_shared<collection_statistics::MockRowsetMeta>();
    auto rowset = std::make_shared<collection_statistics::MockRowset>(tablet_schema, rowset_meta);
    rowset->set_num_segments(1);
    rowset->set_segment_path(0, segment_path);
    auto reader = std::make_shared<collection_statistics::MockRowsetReader>(rowset);
    std::vector<RowSetSplits> splits {RowSetSplits(reader)};

    auto status =
            stats_->collect(runtime_state_.get(), splits, tablet_schema, expr_contexts, nullptr);

    ASSERT_TRUE(status.ok()) << status.msg();
    expect_no_collected_tokens(segment_v2::inverted_index::StringHelper::to_wstring(
            std::to_string(kVariantUid) + ".v.host"));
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

TEST(TabletCollectionStatisticsTest, CollectsOnceAndCopiesToEveryCaller) {
    TabletCollectionStatistics tablet_statistics({}, nullptr);
    auto tablet_schema = std::make_shared<TabletSchema>();

    CollectionStatistics first;
    CollectionStatistics second;
    EXPECT_TRUE(
            tablet_statistics.copy_to(nullptr, tablet_schema, {}, nullptr, nullptr, &first).ok());
    EXPECT_TRUE(
            tablet_statistics.copy_to(nullptr, tablet_schema, {}, nullptr, nullptr, &second).ok());
}

class TabletCollectionStatisticsOfRowsetTest : public index_storage_test::IndexStorageTestFixture {
};

// The first scanner of a tablet reads the columns of a DELETE, and only its counters show that.
TEST_F(TabletCollectionStatisticsOfRowsetTest, OnlyTheFirstCallerReadsTheColumnsOfADelete) {
    using namespace index_storage_test;
    IndexTabletOptions options;
    options.text_columns = {TextColumnSpec {.unique_id = 2, .name = "content"}};
    options.inverted_indexes = {IndexSpec::column_index(
            10001, "content_idx", 2, {{"parser", "standard"}, {"support_phrase", "true"}})};
    ASSERT_TRUE(create_tablet(options).ok());
    auto rowset = write_rowset(
            {.version = 2,
             .data_sources = {},
             .batches = {IndexBatch::single_text({"alpha", "beta", "alpha beta", "alpha gamma"})}});
    ASSERT_TRUE(rowset.has_value()) << rowset.error();

    DeletePredicatePB predicate;
    predicate.set_version(-1);
    auto* condition = predicate.add_sub_predicates_v2();
    condition->set_column_unique_id(1);
    condition->set_column_name("k");
    condition->set_op(">=");
    condition->set_cond_value("2");
    auto delete_meta = std::make_shared<RowsetMeta>();
    delete_meta->set_version({3, 3});
    delete_meta->set_tablet_schema(tablet_schema());
    delete_meta->set_delete_predicate(predicate);

    auto match = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match->_children = {std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)),
                        std::make_shared<collection_statistics::MockVLiteral>("alpha")};
    const VExprContextSPtrs conjuncts {std::make_shared<VExprContext>(match)};
    MockRuntimeState state;
    state._mock_desc_tbl->add_slot_descriptor(SlotId(1), 1001);

    TabletCollectionStatistics tablet_statistics({rowset.value()}, nullptr);
    const auto field = segment_v2::match_statistics_field(L"2", 10001);
    for (const bool is_first : {true, false}) {
        OlapReaderStatistics reads;
        const MowHiddenRows hidden_rows {.delete_bitmap = nullptr,
                                         .version = 3,
                                         .use_segment_cache = false,
                                         .use_page_cache = false,
                                         .delete_predicates = {delete_meta},
                                         .stats = &reads};
        CollectionStatistics statistics;
        const auto status = tablet_statistics.copy_to(&state, tablet_schema(), conjuncts, nullptr,
                                                      &hidden_rows, &statistics);
        ASSERT_TRUE(status.ok()) << status;
        // One of the two visible rows holds "alpha".
        EXPECT_FLOAT_EQ(std::log(2.0F), statistics.get_or_calculate_idf(field, L"alpha"));
        EXPECT_EQ(is_first, reads.uncompressed_bytes_read > 0);
        // Counts column values only.
        EXPECT_EQ(is_first, reads.bytes_read > 0);
    }
}

// SNII scoring requires only positions and norms; statistics come directly from the stats block.
TEST(CollectionStatisticsSniiScoringTest, ResolveUsesPhysicalDocAndTokenCounts) {
    auto result = resolve_snii_scoring_segment(3, 7, /*has_positions=*/true, /*has_norms=*/true);

    ASSERT_TRUE(result.has_value()) << result.error();
    EXPECT_EQ(result->doc_count, 3U);
    EXPECT_EQ(result->token_count, 7U);
}

TEST(CollectionStatisticsSniiScoringTest, ResolveAcceptsEmptySegment) {
    auto result = resolve_snii_scoring_segment(0, 0, /*has_positions=*/true, /*has_norms=*/true);

    ASSERT_TRUE(result.has_value()) << result.error();
    EXPECT_EQ(result->doc_count, 0U);
    EXPECT_EQ(result->token_count, 0U);
}

TEST(CollectionStatisticsSniiScoringTest, ResolveRejectsSegmentWithoutNorms) {
    auto result = resolve_snii_scoring_segment(3, 7, /*has_positions=*/true, /*has_norms=*/false);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
}

TEST(CollectionStatisticsSniiScoringTest, ResolveRejectsSegmentWithoutPositions) {
    auto result = resolve_snii_scoring_segment(3, 7, /*has_positions=*/false, /*has_norms=*/true);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
}

TEST(CollectionStatisticsSniiScoringTest, ResolveAcceptsSingleTermNormalizerWithoutPositions) {
    auto result =
            resolve_snii_scoring_segment(3, 2, /*has_positions=*/false,
                                         /*has_norms=*/false,
                                         /*is_analyzed=*/true, /*single_term_normalizer=*/true);

    ASSERT_TRUE(result.has_value()) << result.error();
    EXPECT_EQ(result->doc_count, 3U);
    EXPECT_EQ(result->token_count, 2U);
}

TEST_F(CollectionStatisticsTest, CollectionStatisticsInstancesKeepAdmissionStateIsolated) {
    CollectionStatistics first;
    CollectionStatistics second;

    ASSERT_TRUE(admit_snii_segment_for_test(&first, L"1", 2, 6).ok());
    ASSERT_TRUE(admit_snii_segment_for_test(&second, L"1", 5, 25).ok());

    EXPECT_FLOAT_EQ(first.get_or_calculate_avg_dl(L"1"), 3.0F);
    EXPECT_FLOAT_EQ(second.get_or_calculate_avg_dl(L"1"), 5.0F);
}

// An older segment without norms disables scoring for the whole collection and clears its stats.
TEST_F(CollectionStatisticsTest, SegmentWithoutNormsRejectsWholeCollection) {
    ASSERT_TRUE(admit_snii_segment_for_test(stats_.get(), L"1", 2, 6).ok());

    auto status = admit_snii_segment_for_test(stats_.get(), L"1", 3, 7, /*has_norms=*/false);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    expect_no_collected_tokens(L"1");
    EXPECT_THROW(stats_->get_doc_num(), Exception);
}

TEST_F(CollectionStatisticsTest, SegmentsAccumulatePhysicalStatistics) {
    ASSERT_TRUE(admit_snii_segment_for_test(stats_.get(), L"1", 2, 6).ok());
    ASSERT_TRUE(admit_snii_segment_for_test(stats_.get(), L"1", 3, 9).ok());

    expect_collected_stats(L"1", 5, 15);
    EXPECT_FLOAT_EQ(stats_->get_or_calculate_avg_dl(L"1"), 3.0F);
}

TEST_F(CollectionStatisticsTest, MultiFieldSegmentsCommitAndAccumulateAtomically) {
    ASSERT_TRUE(admit_snii_fields_for_test(stats_.get(), {{L"1", 3, 7}, {L"2", 3, 12}}).ok());
    ASSERT_TRUE(admit_snii_fields_for_test(stats_.get(), {{L"1", 2, 5}, {L"2", 2, 8}}).ok());

    expect_collected_stats(L"1", 5, 12);
    expect_collected_tokens(L"2", 20);
    EXPECT_FLOAT_EQ(stats_->get_or_calculate_avg_dl(L"1"), 12.0F / 5.0F);
    EXPECT_FLOAT_EQ(stats_->get_or_calculate_avg_dl(L"2"), 4.0F);
}

TEST_F(CollectionStatisticsTest, MultiFieldSegmentDocCountsMustAgree) {
    auto status = admit_snii_fields_for_test(stats_.get(), {{L"1", 3, 7}, {L"2", 4, 12}});

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    expect_no_collected_tokens(L"1");
    expect_no_collected_tokens(L"2");
    EXPECT_THROW(stats_->get_doc_num(), Exception);
}

TEST_F(CollectionStatisticsTest, LaterFieldFileNotFoundDoesNotPublishPartialSegment) {
    ASSERT_TRUE(admit_snii_segment_for_test(stats_.get(), L"1", 2, 6).ok());

    auto status = stage_snii_fields_then_file_not_found_for_test(stats_.get(), {{L"2", 3, 12}});

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    expect_collected_stats(L"1", 2, 6);
    expect_no_collected_tokens(L"2");
    expect_no_collected_term(L"2", L"staged");

    ASSERT_TRUE(admit_snii_segment_for_test(stats_.get(), L"2", 1, 4).ok());
    expect_collected_tokens(L"2", 4);
}

TEST(CollectionStatisticsSniiScoringTest, DocFrequencyAccumulatesPerTerm) {
    std::unordered_map<std::wstring, std::unordered_map<std::wstring, uint64_t>>
            logical_frequencies;

    add_term_doc_frequency(&logical_frequencies, L"field", L"logical", 3);
    EXPECT_EQ(logical_frequencies[L"field"][L"logical"], 3);

    add_term_doc_frequency(&logical_frequencies, L"field", L"same", 5);
    EXPECT_EQ(logical_frequencies[L"field"][L"same"], 5);
}

TEST(CollectionStatisticsSniiScoringTest, ZeroDocFrequencyStillRegistersTerm) {
    using Frequencies =
            std::unordered_map<std::wstring, std::unordered_map<std::wstring, uint64_t>>;
    Frequencies logical_frequencies;

    add_term_doc_frequency(&logical_frequencies, L"field", L"unrepresentable", 0);

    ASSERT_TRUE(logical_frequencies.contains(L"field"));
    EXPECT_TRUE(logical_frequencies.at(L"field").contains(L"unrepresentable"));
    EXPECT_EQ(logical_frequencies.at(L"field").at(L"unrepresentable"), 0);
}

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

// Regression for AIR-36: match score collection must resolve the index of a variant sub-column,
// which is registered on the parent column's unique id under the sub-column's suffix path rather
// than on a unique id of its own.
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
    sub_index->set_escaped_escaped_index_suffix_path(sub_col.suffix_path());
    tablet_schema->append_index(std::move(*sub_index));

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
            segment_v2::inverted_index::StringHelper::to_wstring(std::to_string(kVariantUid) +
                                                                 ".v.host"),
            2001));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_name(), "variant_subcolumn_idx");
}

TEST_F(CollectionStatisticsTest, MatchScoringUsesTextSemanticsForVariantParentIndexFallback) {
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
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(collect_infos.size(), 1U);
    auto it = collect_infos.find(segment_v2::match_statistics_field(
            segment_v2::inverted_index::StringHelper::to_wstring(std::to_string(kVariantUid) +
                                                                 ".v.key"),
            2004));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    ASSERT_NE(it->second.owned_index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_id(), 2004);
    EXPECT_EQ(it->second.unique_terms, std::vector<std::string>({"abc"}));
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
            segment_v2::inverted_index::StringHelper::to_wstring(std::to_string(kVariantUid) +
                                                                 ".meta.host"),
            2002));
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
            segment_v2::inverted_index::StringHelper::to_wstring(std::to_string(kVariantUid) +
                                                                 ".meta.user.name"),
            2003));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    ASSERT_NE(it->second.owned_index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_name(), "variant_field_pattern_glob_idx");
}

TEST_F(CollectionStatisticsTest, CollectMatchUsesEncodedVariantPath) {
    auto schema = std::make_shared<TabletSchema>();
    constexpr int32_t kRootUid = 9004;
    TabletColumn root;
    root.set_unique_id(kRootUid);
    root.set_name("v");
    root.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    TabletSchemaPB pb;
    pb.set_variant_escape_dots_in_keys(true);
    schema->init_from_pb(pb);
    schema->append_column(root);

    const std::vector<std::vector<std::string>> paths {{"a.b"}, {"a", "b"}, {"a%2Eb"}, {"50%"}};
    for (size_t i = 0; i < paths.size(); ++i) {
        std::vector<std::string> encoded;
        for (const auto& component : paths[i]) {
            encoded.push_back(encode_variant_path_component(component));
        }
        const PathInData path("v", encoded);
        TabletColumn leaf;
        leaf.set_unique_id(-1);
        leaf.set_name(path.get_path());
        leaf.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
        leaf.set_parent_unique_id(kRootUid);
        leaf.set_path_info(path);
        schema->append_column(leaf);

        TabletIndexPB pb;
        pb.set_index_id(2004 + i);
        pb.set_index_name("escaped_path_index");
        pb.set_index_type(IndexType::INVERTED);
        pb.add_col_unique_id(kRootUid);
        (*pb.mutable_properties())["parser"] = "standard";
        (*pb.mutable_properties())["support_phrase"] = "true";
        TabletIndex index;
        index.init_from_pb(pb);
        index.set_escaped_escaped_index_suffix_path(leaf.suffix_path(), true);
        schema->append_index(std::move(index));
    }
    for (size_t i = 0; i < paths.size(); ++i) {
        // FE sends escaped tables' slot paths in storage spelling.
        std::vector<std::string> encoded;
        std::string display_name = "v";
        for (const auto& component : paths[i]) {
            encoded.push_back(encode_variant_path_component(component));
            display_name += "." + encoded.back();
        }
        const SlotId slot_id = 50 + i;
        runtime_state_->_mock_desc_tbl->add_slot_descriptor(slot_id, kRootUid, display_name,
                                                            encoded);
        auto match = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
        match->_children.push_back(
                std::make_shared<collection_statistics::MockVSlotRef>(display_name, slot_id));
        match->_children.push_back(std::make_shared<collection_statistics::MockVLiteral>("apple"));
        MatchPredicateCollector collector;
        CollectInfoMap infos;
        auto status = collector.collect(runtime_state_.get(), schema, match, &infos);
        ASSERT_TRUE(status.ok()) << display_name << ": " << status;
        ASSERT_EQ(infos.size(), 1);
        EXPECT_EQ(infos.begin()->second.index_meta->index_id(), 2004 + i);
    }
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
            segment_v2::inverted_index::StringHelper::to_wstring(std::to_string(kColUid)), 2100));
    ASSERT_NE(it, collect_infos.end());
    EXPECT_NE(it->second.index_meta, nullptr);
    EXPECT_EQ(it->second.owned_index_meta, nullptr); // O1: schema-direct meta is not owned
    EXPECT_FALSE(it->second.unique_terms.empty());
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
    // An explicit keyword parser inherits phrase support but is still not analyzed.
    (*index_pb.mutable_properties())["parser"] = "none";
    (*index_pb.mutable_properties())["support_phrase"] = "true";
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
    auto analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
    analyzer_ctx->analyzer_key = "none";
    analyzer_ctx->parser_type = InvertedIndexParserType::PARSER_NONE;
    match_expr->set_analyzer_ctx(std::move(analyzer_ctx));

    for (auto op : {TExprOpcode::MATCH_ANY, TExprOpcode::MATCH_ALL, TExprOpcode::MATCH_PHRASE}) {
        SCOPED_TRACE(op);
        match_expr->set_opcode(op);
        MatchPredicateCollector collector;
        std::unordered_map<std::wstring, CollectInfo> collect_infos;
        auto status =
                collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
        ASSERT_TRUE(status.ok()) << status.msg();
        ASSERT_EQ(collect_infos.size(), 1U);
        const auto& collect_info = collect_infos.begin()->second;
        ASSERT_NE(collect_info.index_meta, nullptr);
        EXPECT_EQ(collect_info.index_meta->index_id(), 2300);
        EXPECT_EQ(collect_info.unique_terms, std::vector<std::string>({"Hello World"}));
        ASSERT_EQ(collect_info.logical_scoring_leaves.size(), 1U);
        EXPECT_EQ(collect_info.logical_scoring_leaves[0].clauses.size(), 1U);
    }
}

// A keyword MATCH_PHRASE reads a trailing " ~N" or " ~N+" as its slop and looks up the rest, so the
// statistics must be collected for that term too; any other MATCH looks up the whole value.
TEST_F(CollectionStatisticsTest, KeywordPhraseCollectsTermWithoutSlop) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1301;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("kw");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2301);
    index_pb.set_index_name("kw_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kColUid);
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 81;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "kw", {});

    struct Case {
        TExprOpcode::type op;
        std::string value;
        std::string term;
    };
    for (const auto& c : {Case {TExprOpcode::MATCH_PHRASE, "Hello World ~1", "Hello World"},
                          Case {TExprOpcode::MATCH_PHRASE, "Hello World ~2+", "Hello World"},
                          Case {TExprOpcode::MATCH_ANY, "Hello World ~1", "Hello World ~1"}}) {
        SCOPED_TRACE(c.value);
        auto match_expr =
                std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
        match_expr->_children.push_back(
                std::make_shared<collection_statistics::MockVSlotRef>("kw", SlotId(kSlotId)));
        match_expr->_children.push_back(
                std::make_shared<collection_statistics::MockVLiteral>(c.value));
        auto analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
        analyzer_ctx->parser_type = InvertedIndexParserType::PARSER_NONE;
        match_expr->set_analyzer_ctx(std::move(analyzer_ctx));
        match_expr->set_opcode(c.op);

        MatchPredicateCollector collector;
        std::unordered_map<std::wstring, CollectInfo> collect_infos;
        auto status =
                collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
        ASSERT_TRUE(status.ok()) << status.msg();
        ASSERT_EQ(collect_infos.size(), 1U);
        EXPECT_EQ(collect_infos.begin()->second.unique_terms, std::vector<std::string>({c.term}));
    }
}

// CAST(n AS STRING) MATCH '1' on an INT column runs as a scalar filter. The index selected for n is
// a BKD index without terms, so the predicate collects nothing instead of opening it as text.
TEST_F(CollectionStatisticsTest, MatchOnNumericColumnCollectsNothing) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1302;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("n");
    col.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    tablet_schema->append_column(col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2302);
    index_pb.set_index_name("n_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kColUid);
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 82;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "n", {});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("n", SlotId(kSlotId)));
    match_expr->_children.push_back(std::make_shared<collection_statistics::MockVLiteral>("1"));
    match_expr->set_analyzer_ctx(std::make_shared<InvertedIndexAnalyzerCtx>());

    for (auto op : {TExprOpcode::MATCH_ANY, TExprOpcode::MATCH_ALL, TExprOpcode::MATCH_PHRASE}) {
        SCOPED_TRACE(op);
        match_expr->set_opcode(op);
        MatchPredicateCollector collector;
        std::unordered_map<std::wstring, CollectInfo> collect_infos;
        auto status =
                collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
        ASSERT_TRUE(status.ok()) << status.msg();
        EXPECT_TRUE(collect_infos.empty());
    }
}

TEST_F(CollectionStatisticsTest, ExplicitNoneDoesNotSelectNormalizerIndexForScoring) {
    auto tablet_schema = std::make_shared<TabletSchema>();

    constexpr int32_t kColUid = 1325;
    TabletColumn col;
    col.set_unique_id(kColUid);
    col.set_name("normalized");
    col.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2325);
    index_pb.set_index_name("normalized_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kColUid);
    auto* props = index_pb.mutable_properties();
    (*props)[INVERTED_INDEX_NORMALIZER_NAME_KEY] = "lowercase";
    (*props)[INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY] = "true";
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 82;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kColUid, "normalized", {});

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("normalized", SlotId(kSlotId)));
    match_expr->_children.push_back(std::make_shared<collection_statistics::MockVLiteral>("ABC"));
    auto analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
    analyzer_ctx->analyzer_key = "none";
    analyzer_ctx->parser_type = InvertedIndexParserType::PARSER_NONE;
    match_expr->set_analyzer_ctx(std::move(analyzer_ctx));

    MatchPredicateCollector collector;
    std::unordered_map<std::wstring, CollectInfo> collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.msg().find("No inverted index found for analyzer 'none'"), std::string::npos)
            << status;
    EXPECT_TRUE(collect_infos.empty());
}

// L2: Index whose analyzer is set (should_analyzer returns true) but does
// not declare "support_phrase=true". MockVExpr drives MATCH_PHRASE opcode,
// so is_need_similarity_score returns false and the index is skipped.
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
    match_expr->set_opcode(TExprOpcode::MATCH_ANY);
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    EXPECT_EQ(collect_infos.size(), 1U);

    collect_infos.clear();
    match_expr->set_opcode(TExprOpcode::MATCH_REGEXP);
    status = collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
    ASSERT_TRUE(status.ok()) << status.msg();
    EXPECT_TRUE(collect_infos.empty());
}

TEST_F(CollectionStatisticsTest, CollectPreservesLogicalClauseShapesForSameFieldName) {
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
    auto first = collector.collect(runtime_state_.get(), tablet_schema, build_match("alpha beta"),
                                   &collect_infos);
    ASSERT_TRUE(first.ok()) << first.msg();
    auto second = collector.collect(runtime_state_.get(), tablet_schema,
                                    build_match("alpha alpha beta"), &collect_infos);
    ASSERT_TRUE(second.ok()) << second.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto it = collect_infos.find(segment_v2::match_statistics_field(
            segment_v2::inverted_index::StringHelper::to_wstring(std::to_string(kColUid)), 2400));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_EQ(it->second.unique_terms, std::vector<std::string>({"alpha", "beta"}));
    ASSERT_EQ(it->second.unique_term_slots.size(), 2u);
    EXPECT_EQ(it->second.unique_term_slots.at("alpha"), 0u);
    EXPECT_EQ(it->second.unique_term_slots.at("beta"), 1u);
    ASSERT_EQ(it->second.logical_scoring_leaves.size(), 2u);
    ASSERT_EQ(it->second.logical_scoring_leaves[0].clauses.size(), 2u);
    EXPECT_EQ(it->second.logical_scoring_leaves[0].clauses[0].df_slot, 0u);
    EXPECT_EQ(it->second.logical_scoring_leaves[0].clauses[0].position, 1);
    EXPECT_EQ(it->second.logical_scoring_leaves[0].clauses[1].df_slot, 1u);
    EXPECT_EQ(it->second.logical_scoring_leaves[0].clauses[1].position, 2);
    ASSERT_EQ(it->second.logical_scoring_leaves[1].clauses.size(), 3u);
    EXPECT_EQ(it->second.logical_scoring_leaves[1].clauses[0].df_slot, 0u);
    EXPECT_EQ(it->second.logical_scoring_leaves[1].clauses[0].position, 1);
    EXPECT_EQ(it->second.logical_scoring_leaves[1].clauses[1].df_slot, 0u);
    EXPECT_EQ(it->second.logical_scoring_leaves[1].clauses[1].position, 2);
    EXPECT_EQ(it->second.logical_scoring_leaves[1].clauses[2].df_slot, 1u);
    EXPECT_EQ(it->second.logical_scoring_leaves[1].clauses[2].position, 3);
}

TEST_F(CollectionStatisticsTest, CollectUsesMatchRequestAnalyzerProvider) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();

    segment_v2::inverted_index::TextAnalyzerPtr analyzer =
            segment_v2::inverted_index::InvertedIndexAnalyzer::create_builtin_analyzer(
                    InvertedIndexParserType::PARSER_ENGLISH, "", INVERTED_INDEX_PARSER_FALSE,
                    "none");
    auto provider =
            std::make_shared<collection_statistics::FixedAnalyzerProvider>(std::move(analyzer));
    auto analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
    analyzer_ctx->analyzer_provider = provider;

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->set_analyzer_ctx(std::move(analyzer_ctx));
    auto slot_ref = std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1));
    auto literal = std::make_shared<collection_statistics::MockVLiteral>("Alpha ALPHA");
    match_expr->_children.push_back(slot_ref);
    match_expr->_children.push_back(literal);

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    const auto& collect_info = collect_infos.begin()->second;
    ASSERT_EQ(collect_info.unique_terms, std::vector<std::string>({"Alpha", "ALPHA"}));
    ASSERT_EQ(collect_info.logical_scoring_leaves.size(), 1u);
    ASSERT_EQ(collect_info.logical_scoring_leaves[0].clauses.size(), 2u);
    EXPECT_EQ(collect_info.logical_scoring_leaves[0].clauses[0].df_slot, 0u);
    EXPECT_EQ(collect_info.logical_scoring_leaves[0].clauses[1].df_slot, 1u);
}

TEST_F(CollectionStatisticsTest, CollectConvertsAnalyzerFailureToStatus) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
    analyzer_ctx->analyzer_provider =
            std::make_shared<collection_statistics::FailingAnalyzerProvider>();

    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->set_analyzer_ctx(std::move(analyzer_ctx));
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
    match_expr->_children.push_back(std::make_shared<collection_statistics::MockVLiteral>("query"));

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    Status status;
    EXPECT_NO_THROW(status = collector.collect(runtime_state_.get(), tablet_schema, match_expr,
                                               &collect_infos));
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_ANALYZER_ERROR);
    EXPECT_NE(status.msg().find("forced missing dictionary failure"), std::string::npos);
    EXPECT_TRUE(collect_infos.empty());
}

TEST_F(CollectionStatisticsTest, CollectPhrasePrefixRegistersTheTailForExpansion) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->set_opcode(TExprOpcode::MATCH_PHRASE_PREFIX);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVLiteral>("alpha beta gamma"));

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    const auto& collect_info = collect_infos.begin()->second;
    EXPECT_EQ(collect_info.unique_terms, std::vector<std::string>({"alpha", "beta"}));
    ASSERT_EQ(collect_info.logical_scoring_leaves.size(), 1u);
    ASSERT_EQ(collect_info.logical_scoring_leaves[0].clauses.size(), 2u);
    EXPECT_EQ(collect_info.logical_scoring_leaves[0].clauses[0].position, 1);
    EXPECT_EQ(collect_info.logical_scoring_leaves[0].clauses[1].position, 2);
    // The tail is no scoring term: segments expand it, and the terms it expands to are scored.
    ASSERT_EQ(collect_info.scoring_prefixes.size(), 1u);
    EXPECT_EQ(collect_info.scoring_prefixes[0].prefix, "gamma");
    EXPECT_EQ(collect_info.scoring_prefixes[0].max_expansions, 50);
}

TEST_F(CollectionStatisticsTest,
       CollectPhrasePrefixUnderNoSessionLimitScoresTheDefaultNumberOfTerms) {
    TQueryOptions query_options;
    query_options.inverted_index_max_expansions = 0;
    runtime_state_->set_query_options(query_options);
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->set_opcode(TExprOpcode::MATCH_PHRASE_PREFIX);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVLiteral>("alpha gamma"));

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    const auto& collect_info = collect_infos.begin()->second;
    // A limit of 0 expands the query's prefix to every term, but the statistics are kept for the
    // whole scan and copied to each scanner, so they keep a bounded number.
    ASSERT_EQ(collect_info.scoring_prefixes.size(), 1u);
    EXPECT_EQ(collect_info.scoring_prefixes[0].max_expansions, kDefaultScoringExpansions);
}

TEST_F(CollectionStatisticsTest, CollectRepeatedPhrasePrefixRegistersTheTailOnce) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    for (const char* query : {"alpha gamma", "beta gamma", "alpha gamma"}) {
        auto match_expr =
                std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
        match_expr->set_opcode(TExprOpcode::MATCH_PHRASE_PREFIX);
        match_expr->_children.push_back(
                std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
        match_expr->_children.push_back(
                std::make_shared<collection_statistics::MockVLiteral>(query));
        auto status =
                collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);
        ASSERT_TRUE(status.ok()) << status.msg();
    }

    ASSERT_EQ(collect_infos.size(), 1u);
    const auto& collect_info = collect_infos.begin()->second;
    EXPECT_EQ(collect_info.unique_terms, std::vector<std::string>({"alpha", "beta"}));
    ASSERT_EQ(collect_info.scoring_prefixes.size(), 1u);
    EXPECT_EQ(collect_info.scoring_prefixes[0].prefix, "gamma");
}

TEST_F(CollectionStatisticsTest, CollectSingleTermPhrasePrefixHasEmptyScoringLeaf) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->set_opcode(TExprOpcode::MATCH_PHRASE_PREFIX);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
    match_expr->_children.push_back(std::make_shared<collection_statistics::MockVLiteral>("alpha"));

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    const auto& collect_info = collect_infos.begin()->second;
    EXPECT_TRUE(collect_info.unique_terms.empty());
    ASSERT_EQ(collect_info.logical_scoring_leaves.size(), 1u);
    EXPECT_TRUE(collect_info.logical_scoring_leaves[0].clauses.empty());
    // A prefix alone scores a constant and needs no statistics.
    EXPECT_TRUE(collect_info.scoring_prefixes.empty());
}

TEST_F(CollectionStatisticsTest, SearchMatchCollectsRawExecutionTerm) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    auto contexts = create_search_contexts("MATCH", "alpha beta");
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(runtime_state_.get(), contexts, tablet_schema,
                                               &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    const auto& collect_info = collect_infos.begin()->second;
    EXPECT_EQ(collect_info.unique_terms, std::vector<std::string>({"alpha beta"}));
    ASSERT_EQ(collect_info.logical_scoring_leaves.size(), 1u);
    ASSERT_EQ(collect_info.logical_scoring_leaves[0].clauses.size(), 1u);
    EXPECT_EQ(collect_info.logical_scoring_leaves[0].clauses[0].df_slot, 0u);
}

TEST_F(CollectionStatisticsTest, MatchSelectsOnlyTheRuntimeAnalyzerIndex) {
    auto tablet_schema = create_tablet_schema_with_two_fulltext_indexes();
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVLiteral>("running quickly"));

    InvertedIndexAnalyzerConfig config;
    config.analyzer_name = "english";
    config.parser_type = InvertedIndexParserType::PARSER_ENGLISH;
    config.stop_words = "none";
    auto analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
    analyzer_ctx->analyzer_key = "english";
    analyzer_ctx->parser_type = InvertedIndexParserType::PARSER_ENGLISH;
    analyzer_ctx->analyzer_provider =
            segment_v2::inverted_index::InvertedIndexAnalyzer::create_analyzer_provider(&config);
    match_expr->set_analyzer_ctx(std::move(analyzer_ctx));

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    const auto& collect_info = collect_infos.begin()->second;
    ASSERT_NE(collect_info.index_meta, nullptr);
    EXPECT_EQ(collect_info.index_meta->index_id(), 20);
    EXPECT_EQ(collect_info.logical_scoring_leaves.size(), 1u);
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

    auto tablet_schema = create_tablet_schema_with_two_fulltext_indexes();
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
    EXPECT_EQ(collect_info.unique_terms, std::vector<std::string>({"one two"}));
    ASSERT_EQ(collect_info.logical_scoring_leaves.size(), 1U);
    EXPECT_EQ(collect_info.logical_scoring_leaves[0].clauses.size(), 1U);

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

TEST_F(CollectionStatisticsTest, MatchArrayStringSelectsFulltextLeafIndex) {
    auto tablet_schema = create_array_tablet_schema_with_keyword_and_fulltext_indexes();
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
    match_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVLiteral>("alpha beta"));

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto status =
            collector.collect(runtime_state_.get(), tablet_schema, match_expr, &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    ASSERT_NE(collect_infos.begin()->second.index_meta, nullptr);
    EXPECT_EQ(collect_infos.begin()->second.index_meta->index_id(), 20);
}

TEST_F(CollectionStatisticsTest, SearchTermSelectsOnlyTheRuntimeFullTextIndex) {
    auto tablet_schema = create_tablet_schema_with_keyword_and_fulltext_indexes();
    auto contexts = create_search_contexts("TERM", "alpha beta");
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(runtime_state_.get(), contexts, tablet_schema,
                                               &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    const auto& collect_info = collect_infos.begin()->second;
    ASSERT_NE(collect_info.index_meta, nullptr);
    EXPECT_EQ(collect_info.index_meta->index_id(), 20);
    EXPECT_EQ(collect_info.logical_scoring_leaves.size(), 1u);
}

TEST_F(CollectionStatisticsTest, SearchArrayStringSelectsFulltextLeafIndex) {
    auto tablet_schema = create_array_tablet_schema_with_keyword_and_fulltext_indexes();
    auto contexts = create_search_contexts("TERM", "alpha beta");
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(runtime_state_.get(), contexts, tablet_schema,
                                               &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    ASSERT_NE(collect_infos.begin()->second.index_meta, nullptr);
    EXPECT_EQ(collect_infos.begin()->second.index_meta->index_id(), 20);
}

TEST_F(CollectionStatisticsTest, SearchExactUsesKeywordIndexWithAnalyzedBindingHint) {
    auto tablet_schema = create_tablet_schema_with_keyword_and_fulltext_indexes();
    TSearchClause clause;
    clause.clause_type = "EXACT";
    clause.field_name = "content";
    clause.value = "running quickly";
    clause.__isset.field_name = true;
    clause.__isset.value = true;
    TSearchFieldBinding binding;
    binding.field_name = "content";
    binding.slot_index = 0;
    binding.index_properties["parser"] = "english";
    binding.index_properties["support_phrase"] = "true";
    binding.__isset.index_properties = true;
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(
            runtime_state_.get(), create_search_contexts(std::move(clause), {std::move(binding)}),
            tablet_schema, &collect_infos);

    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(collect_infos.size(), 1U);
    ASSERT_NE(collect_infos.begin()->second.index_meta, nullptr);
    EXPECT_EQ(collect_infos.begin()->second.index_meta->index_id(), 10);
    EXPECT_EQ(collect_infos.begin()->second.unique_terms,
              std::vector<std::string>({"running quickly"}));
}

TEST_F(CollectionStatisticsTest, SearchScoringRejectsMissingField) {
    auto tablet_schema = create_tablet_schema_with_inverted_index();
    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "missing";
    clause.value = "alpha";
    clause.__isset.field_name = true;
    clause.__isset.value = true;
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(runtime_state_.get(),
                                               create_search_contexts(std::move(clause)),
                                               tablet_schema, &collect_infos);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    EXPECT_TRUE(collect_infos.empty());
}

TEST_F(CollectionStatisticsTest, SearchScoringRejectsMissingIndex) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    TabletColumn column;
    column.set_unique_id(1);
    column.set_name("content");
    column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    tablet_schema->append_column(column);
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(runtime_state_.get(),
                                               create_search_contexts("TERM", "alpha"),
                                               tablet_schema, &collect_infos);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    EXPECT_TRUE(collect_infos.empty());
}

TEST_F(CollectionStatisticsTest, SearchTypedVariantBindingSelectsItsAnalyzerIndex) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    constexpr int32_t kVariantUid = 9010;

    TabletColumn variant_column;
    variant_column.set_unique_id(kVariantUid);
    variant_column.set_name("v");
    variant_column.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    tablet_schema->append_column(variant_column);

    TabletColumn subcolumn;
    subcolumn.set_unique_id(-1);
    subcolumn.set_name("v.host");
    subcolumn.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    subcolumn.set_parent_unique_id(kVariantUid);
    subcolumn.set_path_info(PathInData("v.host", true));
    tablet_schema->append_column(subcolumn);

    for (const auto& [index_id, parser] : {std::pair<int64_t, std::string> {3010, "standard"},
                                           std::pair<int64_t, std::string> {3020, "english"}}) {
        auto index = std::make_shared<TabletIndex>();
        TabletIndexPB index_pb;
        index_pb.set_index_id(index_id);
        index_pb.set_index_name(parser + "_variant_idx");
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.add_col_unique_id(kVariantUid);
        (*index_pb.mutable_properties())["parser"] = parser;
        (*index_pb.mutable_properties())["support_phrase"] = "true";
        index->init_from_pb(index_pb);
        index->set_escaped_escaped_index_suffix_path(subcolumn.suffix_path());
        tablet_schema->append_index(std::move(*index));
    }

    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "v.host";
    clause.value = "running";
    clause.__isset.field_name = true;
    clause.__isset.value = true;
    TSearchFieldBinding binding;
    binding.field_name = "v.host";
    binding.slot_index = 0;
    binding.is_variant_subcolumn = true;
    binding.__isset.is_variant_subcolumn = true;
    binding.parent_field_name = "v";
    binding.__isset.parent_field_name = true;
    binding.subcolumn_path = "host";
    binding.__isset.subcolumn_path = true;
    binding.index_properties["parser"] = "english";
    binding.index_properties["support_phrase"] = "true";
    binding.__isset.index_properties = true;
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(
            runtime_state_.get(), create_search_contexts(std::move(clause), {std::move(binding)}),
            tablet_schema, &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    const auto& collect_info = collect_infos.begin()->second;
    ASSERT_NE(collect_info.index_meta, nullptr);
    EXPECT_EQ(collect_info.index_meta->index_id(), 3020);
    EXPECT_EQ(collect_info.unique_terms, std::vector<std::string>({"running"}));
}

TEST_F(CollectionStatisticsTest, SearchScoringUsesTextSemanticsForVariantParentIndexFallback) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    constexpr int32_t kVariantUid = 9015;

    TabletColumn variant_column;
    variant_column.set_unique_id(kVariantUid);
    variant_column.set_name("v");
    variant_column.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    tablet_schema->append_column(variant_column);

    TabletIndex parent_index;
    parent_index._index_id = 3025;
    parent_index._index_type = IndexType::INVERTED;
    parent_index._col_unique_ids.push_back(kVariantUid);
    parent_index._properties["parser"] = "standard";
    parent_index._properties["support_phrase"] = "true";
    tablet_schema->append_index(std::move(parent_index));

    TSearchClause clause;
    clause.clause_type = "PHRASE";
    clause.field_name = "v.dynamic";
    clause.value = "alpha beta";
    clause.__isset.field_name = true;
    clause.__isset.value = true;
    TSearchFieldBinding binding;
    binding.field_name = "v.dynamic";
    binding.slot_index = 0;
    binding.is_variant_subcolumn = true;
    binding.__isset.is_variant_subcolumn = true;
    binding.parent_field_name = "v";
    binding.__isset.parent_field_name = true;
    binding.subcolumn_path = "dynamic";
    binding.__isset.subcolumn_path = true;
    binding.index_properties["parser"] = "standard";
    binding.index_properties["support_phrase"] = "true";
    binding.__isset.index_properties = true;
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(
            runtime_state_.get(), create_search_contexts(std::move(clause), {std::move(binding)}),
            tablet_schema, &collect_infos);

    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(collect_infos.size(), 1U);
    auto it = collect_infos.find(segment_v2::inverted_index::StringHelper::to_wstring(
            std::to_string(kVariantUid) + ".v.dynamic"));
    ASSERT_NE(it, collect_infos.end());
    ASSERT_NE(it->second.index_meta, nullptr);
    ASSERT_NE(it->second.owned_index_meta, nullptr);
    EXPECT_EQ(it->second.index_meta->index_id(), 3025);
    EXPECT_EQ(it->second.unique_terms, std::vector<std::string>({"alpha", "beta"}));
}

TEST_F(CollectionStatisticsTest, SearchVariantFieldPatternKeepsSelectedMetadataAlive) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    constexpr int32_t kVariantUid = 9020;

    TabletColumn variant_column;
    variant_column.set_unique_id(kVariantUid);
    variant_column.set_name("meta");
    variant_column.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    auto subcolumn_template = make_subcolumn_template("user.*", PatternTypePB::MATCH_NAME_GLOB);
    variant_column.add_sub_column(subcolumn_template);
    tablet_schema->append_column(variant_column);

    TabletIndexPB index_pb;
    index_pb.set_index_id(3030);
    index_pb.set_index_name("variant_search_field_pattern_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    (*index_pb.mutable_properties())["parser"] = "standard";
    (*index_pb.mutable_properties())["support_phrase"] = "true";
    (*index_pb.mutable_properties())["field_pattern"] = "user.*";
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    TSearchClause clause;
    clause.clause_type = "PHRASE";
    clause.field_name = "meta.user.name";
    clause.value = "alice smith";
    clause.__isset.field_name = true;
    clause.__isset.value = true;
    TSearchFieldBinding binding;
    binding.field_name = "meta.user.name";
    binding.slot_index = 0;
    binding.is_variant_subcolumn = true;
    binding.__isset.is_variant_subcolumn = true;
    binding.parent_field_name = "meta";
    binding.__isset.parent_field_name = true;
    binding.subcolumn_path = "user.name";
    binding.__isset.subcolumn_path = true;
    binding.index_properties["parser"] = "standard";
    binding.index_properties["support_phrase"] = "true";
    binding.__isset.index_properties = true;
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(
            runtime_state_.get(), create_search_contexts(std::move(clause), {std::move(binding)}),
            tablet_schema, &collect_infos);

    ASSERT_TRUE(status.ok()) << status.msg();
    ASSERT_EQ(collect_infos.size(), 1u);
    auto iter = collect_infos.find(segment_v2::inverted_index::StringHelper::to_wstring(
            std::to_string(kVariantUid) + ".meta.user.name"));
    ASSERT_NE(iter, collect_infos.end());
    ASSERT_NE(iter->second.index_meta, nullptr);
    ASSERT_NE(iter->second.owned_index_meta, nullptr);
    EXPECT_EQ(iter->second.index_meta->index_id(), 3030);
}

TEST_F(CollectionStatisticsTest, SearchScoringRejectsNumericBkdLeaf) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    TabletColumn column;
    column.set_unique_id(2);
    column.set_name("number");
    column.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    tablet_schema->append_column(column);
    TabletIndex index;
    index._index_id = 3040;
    index._index_type = IndexType::INVERTED;
    index._col_unique_ids.push_back(2);
    tablet_schema->append_index(std::move(index));
    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "number";
    clause.value = "42";
    clause.__isset.field_name = true;
    clause.__isset.value = true;
    CollectInfoMap collect_infos;

    auto status = stats_->extract_collect_info(runtime_state_.get(),
                                               create_search_contexts(std::move(clause)),
                                               tablet_schema, &collect_infos);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    EXPECT_TRUE(collect_infos.empty());
}

TEST_F(CollectionStatisticsTest, NestedSearchScoringIsRejected) {
    TSearchClause phrase;
    phrase.clause_type = "PHRASE";
    phrase.field_name = "content";
    phrase.value = "alpha beta";
    phrase.__isset.field_name = true;
    phrase.__isset.value = true;

    TSearchClause nested;
    nested.clause_type = "NESTED";
    nested.children.push_back(std::move(phrase));
    nested.__isset.children = true;

    CollectInfoMap collect_infos;
    auto status = stats_->extract_collect_info(
            runtime_state_.get(), create_search_contexts(std::move(nested)),
            create_tablet_schema_with_inverted_index(), &collect_infos);

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
    EXPECT_TRUE(collect_infos.empty());
}

// Two indexes of one column hold different terms and lengths, so each keeps its own statistics.
TEST_F(CollectionStatisticsTest, OneColumnKeepsTheStatisticsOfEachSelectedIndex) {
    auto tablet_schema = create_tablet_schema_with_two_fulltext_indexes();
    auto build_match = [](const std::string& analyzer_name, InvertedIndexParserType parser_type) {
        auto match_expr =
                std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
        match_expr->_children.push_back(
                std::make_shared<collection_statistics::MockVSlotRef>("content", SlotId(1)));
        match_expr->_children.push_back(
                std::make_shared<collection_statistics::MockVLiteral>("alpha beta"));

        InvertedIndexAnalyzerConfig config;
        config.analyzer_name = analyzer_name;
        config.parser_type = parser_type;
        config.stop_words = "none";
        auto analyzer_ctx = std::make_shared<InvertedIndexAnalyzerCtx>();
        analyzer_ctx->analyzer_key = analyzer_name;
        analyzer_ctx->parser_type = parser_type;
        analyzer_ctx->analyzer_provider =
                segment_v2::inverted_index::InvertedIndexAnalyzer::create_analyzer_provider(
                        &config);
        match_expr->set_analyzer_ctx(std::move(analyzer_ctx));
        return match_expr;
    };

    MatchPredicateCollector collector;
    CollectInfoMap collect_infos;
    auto first = collector.collect(
            runtime_state_.get(), tablet_schema,
            build_match("standard", InvertedIndexParserType::PARSER_STANDARD), &collect_infos);
    ASSERT_TRUE(first.ok()) << first.msg();

    auto second = collector.collect(runtime_state_.get(), tablet_schema,
                                    build_match("english", InvertedIndexParserType::PARSER_ENGLISH),
                                    &collect_infos);

    ASSERT_TRUE(second.ok()) << second.msg();

    ASSERT_EQ(collect_infos.size(), 2U);
    for (const auto& [field, collect_info] : collect_infos) {
        EXPECT_EQ(collect_info.lucene_field, L"1");
        ASSERT_NE(collect_info.index_meta, nullptr);
        EXPECT_EQ(field,
                  segment_v2::match_statistics_field(L"1", collect_info.index_meta->index_id()));
    }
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

// SEARCH keys its statistics by the field itself, and '@' is legal in a VARIANT key, so the key of
// a MATCH must not be a string that a field name can spell.
TEST_F(CollectionStatisticsTest, MatchStatisticsFieldIsNeverAFieldName) {
    TestablePredicateCollector collector;
    const auto field = [&](const std::string& suffix) {
        return segment_v2::inverted_index::StringHelper::to_wstring(
                collector.build_field_name(9016, suffix));
    };
    EXPECT_NE(segment_v2::match_statistics_field(field("v.key"), 2004), field("v.key@2004"));
    EXPECT_NE(segment_v2::match_statistics_field(field(""), 2004), field("@2004"));
    EXPECT_NE(segment_v2::match_statistics_field(field("v.key"), 2004),
              segment_v2::match_statistics_field(field("v.key"), 2005));
    EXPECT_NE(segment_v2::match_statistics_field(field("v.key"), 2004),
              segment_v2::match_statistics_field(field("v.ke"), 2004));
}

// A MATCH on v['key'] and a SEARCH on the VARIANT key "key@2004" read different fields through one
// parent index, so they keep separate statistics instead of colliding on one entry.
TEST_F(CollectionStatisticsTest, MatchAndSearchOnLookalikeVariantKeysKeepSeparateStatistics) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    constexpr int32_t kVariantUid = 9016;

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
    sub_col.set_path_info(PathInData("v.key"));
    tablet_schema->append_column(sub_col);

    TabletIndexPB index_pb;
    index_pb.set_index_id(2004);
    index_pb.set_index_name("variant_parent_idx");
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(kVariantUid);
    (*index_pb.mutable_properties())["parser"] = "english";
    (*index_pb.mutable_properties())["support_phrase"] = "true";
    TabletIndex index;
    index.init_from_pb(index_pb);
    tablet_schema->append_index(std::move(index));

    constexpr int kSlotId = 46;
    runtime_state_->_mock_desc_tbl->add_slot_descriptor(SlotId(kSlotId), kVariantUid, "v.key",
                                                        {"key"});
    auto match_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::MATCH_PRED);
    auto cast_expr = std::make_shared<collection_statistics::MockVExpr>(TExprNodeType::CAST_EXPR);
    cast_expr->_data_type = std::make_shared<DataTypeString>();
    cast_expr->_children.push_back(
            std::make_shared<collection_statistics::MockVSlotRef>("v.key", SlotId(kSlotId)));
    match_expr->_children.push_back(cast_expr);
    match_expr->_children.push_back(std::make_shared<collection_statistics::MockVLiteral>("apple"));

    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "v.key@2004";
    clause.value = "pear";
    clause.__isset.field_name = true;
    clause.__isset.value = true;
    TSearchFieldBinding binding;
    binding.field_name = "v.key@2004";
    binding.slot_index = 0;
    binding.is_variant_subcolumn = true;
    binding.__isset.is_variant_subcolumn = true;
    binding.parent_field_name = "v";
    binding.__isset.parent_field_name = true;
    binding.subcolumn_path = "key@2004";
    binding.__isset.subcolumn_path = true;
    binding.index_properties["parser"] = "english";
    binding.index_properties["support_phrase"] = "true";
    binding.__isset.index_properties = true;

    VExprContextSPtrs contexts = create_search_contexts(std::move(clause), {std::move(binding)});
    contexts.insert(contexts.begin(), std::make_shared<VExprContext>(match_expr));

    CollectInfoMap collect_infos;
    auto status = stats_->extract_collect_info(runtime_state_.get(), contexts, tablet_schema,
                                               &collect_infos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(collect_infos.size(), 2U);
    const std::wstring match_field = segment_v2::inverted_index::StringHelper::to_wstring(
            std::to_string(kVariantUid) + ".v.key");
    const std::wstring search_field = segment_v2::inverted_index::StringHelper::to_wstring(
            std::to_string(kVariantUid) + ".v.key@2004");
    auto match_it = collect_infos.find(segment_v2::match_statistics_field(match_field, 2004));
    ASSERT_NE(match_it, collect_infos.end());
    EXPECT_EQ(match_it->second.lucene_field, match_field);
    EXPECT_EQ(match_it->second.unique_terms, std::vector<std::string>({"apple"}));
    auto search_it = collect_infos.find(search_field);
    ASSERT_NE(search_it, collect_infos.end());
    EXPECT_EQ(search_it->second.lucene_field, search_field);
    EXPECT_EQ(search_it->second.unique_terms, std::vector<std::string>({"pear"}));
}

TEST_F(CollectionStatisticsTest, ScoringAnalyzerContextReportsWrongFamilyComponentAsStatus) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    // Replay can keep a component whose family no longer matches how the analyzer uses it.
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

// With a limit of 1, segment A holding {rose} and segment B holding {red, rose} expand to rose and
// to red. The tablet scores red alone, whichever segment is counted first: rose's document
// frequency, which only segment A counted, would otherwise be too small.
TEST(PrefixExpansionSetTest, KeepsTheSmallestTermsWhateverTheSegmentOrder) {
    const std::wstring red = L"red";
    const std::wstring rose = L"rose";
    for (const bool a_first : {true, false}) {
        PrefixExpansionSet merged(1);
        for (const bool is_a : {a_first, !a_first}) {
            merged.insert(is_a ? rose : red);
        }
        EXPECT_EQ(merged.terms(), std::set<std::wstring> {red}) << "a_first=" << a_first;
    }

    PrefixExpansionSet three(3);
    for (const std::wstring term : {L"d", L"b", L"e", L"a", L"c", L"b"}) {
        three.insert(term);
    }
    EXPECT_EQ(three.terms(), (std::set<std::wstring> {L"a", L"b", L"c"}));
    EXPECT_EQ(three.limit(), 3);
}

class ScoringDeletePredicatesTest : public testing::Test {
protected:
    // Sets the values of a row, which are NULL at first. The fields are those of the schema.
    using FillRow = std::function<void(int id, RowCursor& row)>;
    using IsHidden = std::function<bool(int id)>;

    void SetUp() override {
        _path = "./ut_dir/scoring_delete_predicates/" +
                std::string(testing::UnitTest::GetInstance()->current_test_info()->name());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(_path).ok());
        _schema = create_schema({column(10, "id", FieldType::OLAP_FIELD_TYPE_INT, 4),
                                 column(20, "tag", FieldType::OLAP_FIELD_TYPE_STRING, 65535),
                                 column(21, "code", FieldType::OLAP_FIELD_TYPE_CHAR, 8),
                                 column(22, "unset", FieldType::OLAP_FIELD_TYPE_INT, 4),
                                 column(23, "seq", FieldType::OLAP_FIELD_TYPE_BIGINT, 8),
                                 column(24, "marker", FieldType::OLAP_FIELD_TYPE_INT, 4)});
        ASSERT_NO_FATAL_FAILURE(write_segment(kRows, [](int id, RowCursor& row) {
            row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
            if (id % 7 != 0) {
                row.mutable_field(1) = Field::create_field<TYPE_STRING>(tag_of(id));
            }
            if (id >= kFirstCode) {
                row.mutable_field(2) =
                        Field::create_field<TYPE_CHAR>("c" + std::to_string(id / 1000));
            }
            row.mutable_field(4) = Field::create_field<TYPE_BIGINT>(id);
            row.mutable_field(5) = Field::create_field<TYPE_INT>(id % 10);
        }));
    }

    void TearDown() override {
        _segment.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_path).ok());
    }

    static TabletColumn column(int32_t uid, const std::string& name, FieldType type,
                               int32_t length) {
        TabletColumn column;
        column.set_unique_id(uid);
        column.set_name(name);
        column.set_type(type);
        column.set_length(length);
        column.set_index_length(length);
        column.set_is_nullable(true);
        return column;
    }

    // The first column is the key. Pages hold 4 KiB: 1024 rows of an INT, 512 of a BIGINT.
    static TabletSchemaSPtr create_schema(std::vector<TabletColumn> columns) {
        columns.front().set_is_key(true);
        columns.front().set_is_nullable(false);
        auto schema = std::make_shared<TabletSchema>();
        for (const auto& column : columns) {
            schema->append_column(column);
        }
        schema->set_storage_page_size(4096);
        return schema;
    }

    void write_segment(int num_rows, const FillRow& fill) {
        const auto file = _path + "/predicate_rows_" + std::to_string(_next_segment) + ".dat";
        auto fs = io::global_local_filesystem();
        io::FileWriterPtr output;
        ASSERT_TRUE(fs->create_file(file, &output).ok());
        segment_v2::VerticalSegmentWriterOptions options;
        segment_v2::TestVerticalSegmentWriter writer(output.get(), _next_segment, _schema, nullptr,
                                                     nullptr, options, nullptr);
        ASSERT_TRUE(writer.init().ok());
        const std::vector<Field> nulls(_schema->num_columns(), Field(TYPE_NULL));
        RowCursor row;
        ASSERT_TRUE(row.init_scan_key(_schema, nulls).ok());
        for (int id = 0; id < num_rows; ++id) {
            for (size_t i = 0; i < nulls.size(); ++i) {
                row.mutable_field(i) = nulls[i];
            }
            fill(id, row);
            ASSERT_TRUE(writer.append_row(row).ok());
        }
        uint64_t index_size = 0;
        uint64_t file_size = 0;
        ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
        ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
        ASSERT_TRUE(output->close().ok());
        RowsetId rowset_id;
        rowset_id.init(123);
        ASSERT_TRUE(segment_v2::Segment::open(fs, file, 123, _next_segment, rowset_id, _schema,
                                              io::FileReaderOptions {}, &_segment)
                            .ok());
        ++_next_segment;
    }

    struct Condition {
        Condition(std::string column, std::string op, std::vector<std::string> values)
                : column(std::move(column)), op(std::move(op)), values(std::move(values)) {}

        std::string column;
        // As FE writes it into DeletePredicatePB, or "in" and "not in".
        std::string op;
        std::vector<std::string> values;
    };

    // A DELETE that removes the rows meeting every condition.
    RowsetMetaSharedPtr delete_rows(int64_t version, const std::vector<Condition>& conditions) {
        DeletePredicatePB predicate;
        predicate.set_version(-1);
        for (const auto& [name, op, values] : conditions) {
            const auto uid = _schema->column(_schema->field_index(name)).unique_id();
            if (op == "in" || op == "not in") {
                auto* in_list = predicate.add_in_predicates();
                in_list->set_column_unique_id(uid);
                in_list->set_column_name(name);
                in_list->set_is_not_in(op == "not in");
                in_list->mutable_values()->Add(values.begin(), values.end());
            } else {
                auto* condition = predicate.add_sub_predicates_v2();
                condition->set_column_unique_id(uid);
                condition->set_column_name(name);
                condition->set_op(op);
                condition->set_cond_value(values.at(0));
            }
        }
        auto meta = std::make_shared<RowsetMeta>();
        meta->set_version({version, version});
        meta->set_tablet_schema(_schema);
        meta->set_delete_predicate(predicate);
        return meta;
    }

    static std::string tag_of(int id) { return id % 2 == 0 ? "drop" : "keep"; }
    static bool is_dropped_tag(int id) { return id % 7 != 0 && id % 2 == 0; }
    static bool is_kept_tag(int id) { return id % 7 != 0 && id % 2 != 0; }

    // The rows of the segment, as a part of a rowset, that the conditions hide.
    void collect(const ScoringDeletePredicates& predicates, int64_t rowset_version,
                 DorisVector<uint32_t>* hidden) {
        StorageReadOptions options(_stats);
        options.version = {rowset_version, rowset_version};
        options.io_ctx.reader_type = _reader_type;
        const auto status = predicates.collect(_segment, rowset_version, options, &_state, hidden);
        ASSERT_TRUE(status.ok()) << status;
    }

    // The rows that DELETEs hide in the segment, written at version 4, besides `already_hidden`.
    DorisVector<uint32_t> hidden_rows(const std::vector<RowsetMetaSharedPtr>& deletes,
                                      DorisVector<uint32_t> already_hidden = {}) {
        ScoringDeletePredicates predicates;
        EXPECT_TRUE(predicates.init(deletes, 100, _schema).ok());
        collect(predicates, 4, &already_hidden);
        return already_hidden;
    }

    void expect_hidden(const DorisVector<uint32_t>& hidden, const IsHidden& expected) {
        DorisVector<uint32_t> rows;
        for (uint32_t id = 0; id < _segment->num_rows(); ++id) {
            if (expected(static_cast<int>(id))) {
                rows.push_back(id);
            }
        }
        EXPECT_EQ(rows, hidden);
    }

    // Checks a DELETE with each of the conditions.
    void expect_hidden_by_each(const std::vector<std::pair<Condition, IsHidden>>& cases) {
        // Other readers decode strings.
        for (const auto reader_type : {ReaderType::READER_QUERY, ReaderType::UNKNOWN}) {
            _reader_type = reader_type;
            for (const auto& [condition, expected] : cases) {
                SCOPED_TRACE(condition.column + " " + condition.op + " " +
                             condition.values.front());
                expect_hidden(hidden_rows({delete_rows(5, {condition})}), expected);
            }
        }
    }

    // Checks what the DELETEs hide, and that it takes little memory to find out.
    void expect_little_memory(const std::vector<RowsetMetaSharedPtr>& deletes,
                              const IsHidden& expected, int64_t max_bytes = 1024 * 1024) {
        MemTracker tracker("UT-ScoringDeletePredicates");
        DorisVector<uint32_t> hidden;
        {
            SCOPED_CONSUME_MEM_TRACKER(&tracker);
            hidden = hidden_rows(deletes);
        }
        expect_hidden(hidden, expected);
        EXPECT_LT(tracker.peak_consumption(), max_bytes);
    }

    int64_t pages_read(const std::vector<RowsetMetaSharedPtr>& deletes,
                       const DorisVector<uint32_t>& already_hidden = {}) {
        // The first read also loads the zone maps and the ordinal indexes of the columns.
        hidden_rows(deletes, already_hidden);
        const auto before = _stats.total_pages_num;
        hidden_rows(deletes, already_hidden);
        return _stats.total_pages_num - before;
    }

    static constexpr int kRows = 5003;
    static constexpr int kFirstCode = 2500;
    std::string _path;
    TabletSchemaSPtr _schema;
    std::shared_ptr<segment_v2::Segment> _segment;
    uint32_t _next_segment = 7;
    // A query compares dictionary codes of strings.
    ReaderType _reader_type = ReaderType::READER_QUERY;
    MockRuntimeState _state;
    OlapReaderStatistics _stats;
};

TEST_F(ScoringDeletePredicatesTest, CompoundPredicateKeepsRowsAlreadyHidden) {
    const std::vector<RowsetMetaSharedPtr> deletes {
            delete_rows(5, {{"tag", "=", {"drop"}}, {"id", ">=", {"4090"}}})};
    const auto matches = [](int id) { return id >= 4090 && is_dropped_tag(id); };
    expect_hidden(hidden_rows(deletes), matches);
    // 4092 also matches the DELETE, 4095 and 5001 do not.
    expect_hidden(hidden_rows(deletes, {1, 4092, 4095, 5001}),
                  [&](int id) { return id == 1 || id == 4095 || id == 5001 || matches(id); });
}

TEST_F(ScoringDeletePredicatesTest, EveryConditionHidesTheRowsItDescribes) {
    const auto none = [](int) { return false; };
    const auto all = [](int) { return true; };
    const std::vector<std::pair<Condition, IsHidden>> cases {
            {{"id", "=", {"4100"}}, [](int id) { return id == 4100; }},
            {{"id", "!=", {"4100"}}, [](int id) { return id != 4100; }},
            {{"id", "<<", {"1500"}}, [](int id) { return id < 1500; }},
            {{"id", "<=", {"1500"}}, [](int id) { return id <= 1500; }},
            {{"id", ">>", {"4500"}}, [](int id) { return id > 4500; }},
            {{"id", ">=", {"4500"}}, [](int id) { return id >= 4500; }},
            {{"id", "in", {"7", "4100"}}, [](int id) { return id == 7 || id == 4100; }},
            {{"id", "not in", {"7", "4100"}}, [](int id) { return id != 7 && id != 4100; }},
            {{"id", "=", {"9999"}}, none},
            {{"id", "is", {"NULL"}}, none},
            {{"id", "is", {"NOT NULL"}}, all},
            // A comparison with NULL is never true, so NULL rows only match IS NULL.
            {{"tag", "=", {"drop"}}, is_dropped_tag},
            {{"tag", "!=", {"drop"}}, is_kept_tag},
            {{"tag", "<<", {"f"}}, is_dropped_tag},
            {{"tag", ">=", {"f"}}, is_kept_tag},
            {{"tag", "in", {"keep", "x"}}, is_kept_tag},
            {{"tag", "not in", {"drop", "x"}}, is_kept_tag},
            {{"tag", "is", {"NULL"}}, [](int id) { return id % 7 == 0; }},
            {{"tag", "is", {"NOT NULL"}}, [](int id) { return id % 7 != 0; }},
            // CHAR values are stored padded and compared without their padding.
            {{"code", "=", {"c3"}}, [](int id) { return id / 1000 == 3; }},
            {{"code", ">>", {"c3"}}, [](int id) { return id >= 4000; }},
            {{"code", "<=", {"c3"}}, [](int id) { return id >= kFirstCode && id < 4000; }},
            {{"code", "in", {"c2", "c4"}},
             [](int id) { return id >= kFirstCode && (id / 1000 == 2 || id / 1000 == 4); }},
            {{"code", "!=", {"c3"}}, [](int id) { return id >= kFirstCode && id / 1000 != 3; }},
            {{"code", "not in", {"c2", "c4"}},
             [](int id) { return id >= kFirstCode && id / 1000 != 2 && id / 1000 != 4; }},
            {{"code", "is", {"NULL"}}, [](int id) { return id < kFirstCode; }},
            {{"code", "is", {"NOT NULL"}}, [](int id) { return id >= kFirstCode; }},
            {{"unset", "!=", {"1"}}, none},
            {{"unset", "not in", {"1", "2"}}, none},
            {{"unset", "is", {"NOT NULL"}}, none},
            {{"unset", "is", {"NULL"}}, all},
    };
    expect_hidden_by_each(cases);
}

// The segment is older than these columns, so it has no page of them.
TEST_F(ScoringDeletePredicatesTest, AddedColumnsHoldTheirDefaultValue) {
    TabletColumn city = column(31, "city", FieldType::OLAP_FIELD_TYPE_STRING, 65535);
    city.set_default_value("Paris");
    auto current = std::make_shared<TabletSchema>();
    current->copy_from(*_schema);
    current->append_column(city);
    current->append_column(column(32, "note", FieldType::OLAP_FIELD_TYPE_STRING, 65535));
    TabletColumn motto = column(33, "motto", FieldType::OLAP_FIELD_TYPE_STRING, 65535);
    motto.set_default_value(std::string(32768, 'm'));
    current->append_column(motto);
    _schema = current;

    const auto none = [](int) { return false; };
    const auto all = [](int) { return true; };
    expect_hidden_by_each({
            {{"city", "=", {"Paris"}}, all},
            {{"city", "!=", {"Paris"}}, none},
            {{"city", "!=", {"Rome"}}, all},
            {{"city", "<<", {"Q"}}, all},
            {{"city", "in", {"Paris", "Rome"}}, all},
            {{"city", "not in", {"Berlin", "Rome"}}, all},
            {{"city", "is", {"NULL"}}, none},
            {{"note", "!=", {"Rome"}}, none},
            {{"note", "is", {"NULL"}}, all},
    });

    const std::vector<RowsetMetaSharedPtr> deletes {
            delete_rows(5, {{"city", "not in", {"Berlin", "Rome"}}, {"id", ">=", {"4090"}}})};
    expect_hidden(hidden_rows(deletes), [](int id) { return id >= 4090; });
    EXPECT_EQ(1, pages_read(deletes));
    EXPECT_EQ(0, pages_read({delete_rows(5, {{"city", "=", {"Paris"}}})}));
    // The default value is not repeated for every row.
    expect_little_memory({delete_rows(5, {{"motto", "!=", {"x"}}, {"id", ">=", {"4090"}}})},
                         [](int id) { return id >= 4090; });
}

TEST_F(ScoringDeletePredicatesTest, SeveralDeletesHideTheRowsOfEach) {
    const std::vector<RowsetMetaSharedPtr> deletes {
            delete_rows(5, {{"id", ">=", {"4990"}}}),
            delete_rows(6, {{"id", "<<", {"3000"}}, {"code", "=", {"c2"}}}),
            delete_rows(7, {{"id", "=", {"5"}}}),
            delete_rows(8, {{"tag", "is", {"NULL"}}, {"id", "<=", {"2600"}}}),
            delete_rows(9, {{"id", "=", {"9999"}}, {"tag", "=", {"drop"}}})};
    expect_hidden(hidden_rows(deletes), [](int id) {
        return id >= 4990 || (id >= kFirstCode && id < 3000) || id == 5 ||
               (id % 7 == 0 && id <= 2600);
    });
}

// The dictionary of `tag` holds "keep" before "drop". A range condition needs the codes in the
// order of the values, although it is not evaluated before row 3000.
TEST_F(ScoringDeletePredicatesTest, RangeAndEqualityConditionsShareADictionaryColumn) {
    const std::vector<RowsetMetaSharedPtr> deletes {
            delete_rows(5, {{"tag", "=", {"keep"}}, {"marker", "!=", {"1"}}}),
            delete_rows(6, {{"tag", "<<", {"f"}}, {"id", ">=", {"3000"}}}),
            delete_rows(7, {{"tag", "in", {"keep", "x"}}, {"id", ">=", {"4500"}}})};
    expect_hidden(hidden_rows(deletes), [](int id) {
        return (is_kept_tag(id) && (id % 10 != 1 || id >= 4500)) ||
               (is_dropped_tag(id) && id >= 3000);
    });
}

// With 512 values the 4 KiB dictionary is full, and the pages after it hold plain strings.
TEST_F(ScoringDeletePredicatesTest, ConditionsMatchDictionaryAndPlainPages) {
    _schema = create_schema({column(10, "id", FieldType::OLAP_FIELD_TYPE_INT, 4),
                             column(20, "name", FieldType::OLAP_FIELD_TYPE_STRING, 65535)});
    _schema->set_storage_dict_page_size(4096);
    const auto name_of = [](int id) { return std::to_string(9999 - id); };
    ASSERT_NO_FATAL_FAILURE(write_segment(kRows, [&](int id, RowCursor& row) {
        row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
        row.mutable_field(1) = Field::create_field<TYPE_STRING>(name_of(id));
    }));
    const std::vector<RowsetMetaSharedPtr> deletes {
            delete_rows(5, {{"name", "in", {name_of(3), name_of(4096), name_of(5002)}}}),
            delete_rows(6, {{"name", ">=", {name_of(9)}}}),
            delete_rows(7, {{"name", "<<", {name_of(4990)}}}),
            delete_rows(8, {{"name", "=", {name_of(1000)}}})};
    expect_hidden(hidden_rows(deletes),
                  [](int id) { return id <= 9 || id == 1000 || id == 4096 || id > 4990; });
}

// The segments of a tablet share the predicates, but "drop" has another code in each dictionary.
TEST_F(ScoringDeletePredicatesTest, SegmentsWithOtherDictionariesShareThePredicates) {
    ScoringDeletePredicates predicates;
    ASSERT_TRUE(predicates
                        .init({delete_rows(5, {{"tag", "=", {"drop"}}}),
                               delete_rows(6, {{"code", "in", {"c3", "c4"}}})},
                              100, _schema)
                        .ok());
    DorisVector<uint32_t> hidden;
    collect(predicates, 4, &hidden);
    expect_hidden(hidden,
                  [](int id) { return is_dropped_tag(id) || (id / 1000 == 3 || id / 1000 == 4); });

    ASSERT_NO_FATAL_FAILURE(write_segment(3000, [](int id, RowCursor& row) {
        row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
        row.mutable_field(1) = Field::create_field<TYPE_STRING>(id < 1000 ? "a" : tag_of(id));
        row.mutable_field(2) = Field::create_field<TYPE_CHAR>("c" + std::to_string(id % 5));
    }));
    hidden.clear();
    collect(predicates, 4, &hidden);
    expect_hidden(hidden,
                  [](int id) { return (id >= 1000 && id % 2 == 0) || id % 5 == 3 || id % 5 == 4; });
}

// Strings are neither decoded from a dictionary nor read by more than a page at a time.
TEST_F(ScoringDeletePredicatesTest, LongStringsTakeLittleMemory) {
    _schema = create_schema({column(10, "id", FieldType::OLAP_FIELD_TYPE_INT, 4),
                             column(20, "shared", FieldType::OLAP_FIELD_TYPE_STRING, 65535),
                             column(21, "unique", FieldType::OLAP_FIELD_TYPE_STRING, 65535)});
    _schema->set_storage_dict_page_size(65536);
    const auto shared_of = [](int id) { return std::string(16384, id % 2 == 0 ? 'a' : 'b'); };
    const auto unique_of = [](int id) {
        return std::to_string(1000 + id) + std::string(1020, 'c');
    };
    ASSERT_NO_FATAL_FAILURE(write_segment(4096, [&](int id, RowCursor& row) {
        row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
        row.mutable_field(1) = Field::create_field<TYPE_STRING>(shared_of(id));
        row.mutable_field(2) = Field::create_field<TYPE_STRING>(unique_of(id));
    }));
    const auto delete_shared = delete_rows(5, {{"shared", "!=", {shared_of(0)}}});
    const auto is_odd = [](int id) { return id % 2 != 0; };
    // The values of 4096 rows take 64 MiB and 4 MiB.
    expect_little_memory({delete_shared}, is_odd);
    expect_little_memory({delete_rows(5, {{"unique", "!=", {unique_of(7)}}})},
                         [](int id) { return id != 7; });

    // A reader that decodes strings reads about a block of them at a time.
    _reader_type = ReaderType::UNKNOWN;
    _state._query_options.__set_preferred_block_size_bytes(1024 * 1024);
    expect_little_memory({delete_shared}, is_odd, 4 * 1024 * 1024);
}

// Each IN condition keeps a flag per word of the dictionary while the segment is read.
TEST_F(ScoringDeletePredicatesTest, FlagsOfDictionaryWordsAreTracked) {
    constexpr int kWords = 4000;
    constexpr int kDeletes = 1000;
    _schema = create_schema({column(10, "id", FieldType::OLAP_FIELD_TYPE_INT, 4),
                             column(20, "word", FieldType::OLAP_FIELD_TYPE_STRING, 65535)});
    _schema->set_storage_dict_page_size(65536);
    ASSERT_NO_FATAL_FAILURE(write_segment(kWords, [](int id, RowCursor& row) {
        row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
        row.mutable_field(1) = Field::create_field<TYPE_STRING>(std::to_string(10000 + 2 * id));
    }));
    // No row has these words, but the zone maps cannot tell.
    const std::vector<RowsetMetaSharedPtr> deletes(
            kDeletes, delete_rows(5, {{"word", "in", {"10001", "10003"}}}));

    MemTracker tracker("UT-ScoringDeletePredicates");
    {
        SCOPED_CONSUME_MEM_TRACKER(&tracker);
        EXPECT_TRUE(hidden_rows(deletes).empty());
    }
    EXPECT_GE(tracker.peak_consumption(), kDeletes * kWords);
    EXPECT_LT(tracker.consumption(), kDeletes * kWords / 10);
}

// A range condition needs every word of the dictionary, its new code and the order of the words.
TEST_F(ScoringDeletePredicatesTest, DictionariesOfRangeConditionsAreTracked) {
    constexpr int kWords = 16000;
    constexpr int kColumns = 8;
    const auto name = [](int i) { return "word" + std::to_string(i); };
    std::vector<TabletColumn> columns {column(10, "id", FieldType::OLAP_FIELD_TYPE_INT, 4)};
    for (int i = 0; i < kColumns; ++i) {
        columns.push_back(column(20 + i, name(i), FieldType::OLAP_FIELD_TYPE_STRING, 65535));
    }
    _schema = create_schema(columns);
    _schema->set_storage_dict_page_size(1024 * 1024);
    ASSERT_NO_FATAL_FAILURE(write_segment(kWords, [](int id, RowCursor& row) {
        row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
        for (int i = 0; i < kColumns; ++i) {
            row.mutable_field(1 + i) =
                    Field::create_field<TYPE_STRING>(std::to_string(100000 + 2 * id));
        }
    }));
    std::vector<RowsetMetaSharedPtr> deletes;
    for (int i = 0; i < kColumns; ++i) {
        // No row has a word between these two, but the zone maps cannot tell.
        deletes.push_back(
                delete_rows(5 + i, {{name(i), ">>", {"100000"}}, {name(i), "<<", {"100001"}}}));
    }

    MemTracker tracker("UT-ScoringDeletePredicates");
    {
        SCOPED_CONSUME_MEM_TRACKER(&tracker);
        EXPECT_TRUE(hidden_rows(deletes).empty());
    }
    constexpr int kBytesPerWord = 2 * sizeof(StringRef) + sizeof(int32_t) + sizeof(size_t);
    EXPECT_GE(tracker.peak_consumption(), kColumns * kWords * kBytesPerWord);
}

// Rows must not be hidden because a broken index gives a page the rows of another one.
TEST_F(ScoringDeletePredicatesTest, RejectsPagesThatDoNotFormTheSegment) {
    // The zone maps alone tell that these are the rows of the first page.
    const std::vector<RowsetMetaSharedPtr> deletes {delete_rows(5, {{"id", "<<", {"1024"}}})};
    expect_hidden(hidden_rows(deletes), [](int id) { return id < 1024; });

    ScoringDeletePredicates predicates;
    ASSERT_TRUE(predicates.init(deletes, 100, _schema).ok());
    StorageReadOptions options(_stats);
    std::shared_ptr<segment_v2::ColumnReader> reader;
    ASSERT_TRUE(_segment->get_column_reader_for_pruning(_schema->column(0), options, &reader).ok());
    // Where the pages start, and where the last one ends.
    using Ordinals = std::vector<segment_v2::ordinal_t>;
    Ordinals& ordinals = reader->_ordinal_index->_ordinals;
    ASSERT_EQ((Ordinals {0, 1024, 2048, 3072, 4096, kRows}), ordinals);
    for (const auto& broken :
         {Ordinals {0, kRows, kRows, kRows, kRows, kRows},
          Ordinals {0, 6000, 2048, 3072, 4096, kRows}, Ordinals {0, 0, 2048, 3072, 4096, kRows},
          Ordinals {1, 1024, 2048, 3072, 4096, kRows}}) {
        SCOPED_TRACE(testing::PrintToString(broken));
        ordinals = broken;
        DorisVector<uint32_t> hidden;
        const auto status = predicates.collect(_segment, 4, options, &_state, &hidden);
        EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
        EXPECT_TRUE(hidden.empty());
    }
}

// A 64 KiB page holds all values of an INT here, so batches end inside of a page.
TEST_F(ScoringDeletePredicatesTest, MatchesRowsOnBothSidesOfABatch) {
    _schema = create_schema({column(10, "id", FieldType::OLAP_FIELD_TYPE_INT, 4),
                             column(24, "marker", FieldType::OLAP_FIELD_TYPE_INT, 4)});
    _schema->set_storage_page_size(65536);
    ASSERT_NO_FATAL_FAILURE(write_segment(10000, [](int id, RowCursor& row) {
        row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
        row.mutable_field(1) = Field::create_field<TYPE_INT>(id % 5);
    }));
    // 4094, 4095 and 4096 match, 4093 and 4097 do not. 8191 and 8193 match, 8192 does not.
    const std::vector<RowsetMetaSharedPtr> deletes {
            delete_rows(5, {{"id", "in", {"4094", "4095", "4096"}}}),
            delete_rows(6, {{"id", ">=", {"8190"}}, {"marker", "!=", {"2"}}}),
            delete_rows(7, {{"marker", "=", {"4"}}, {"id", "<<", {"100"}}})};
    const auto matches = [](int id) {
        return (id >= 4094 && id <= 4096) || (id >= 8190 && id % 5 != 2) ||
               (id % 5 == 4 && id < 100);
    };
    for (const int batch_size : {8192, 1000}) {
        _state._batch_size = batch_size;
        expect_hidden(hidden_rows(deletes), matches);
        expect_hidden(hidden_rows(deletes, {4095, 4097, 8192}),
                      [&](int id) { return matches(id) || id == 4097 || id == 8192; });
        EXPECT_EQ(2, pages_read(deletes));
    }
}

TEST_F(ScoringDeletePredicatesTest, ReadsOnlyThePagesThatCanMatch) {
    const auto delete_id = [this](int64_t version, const std::string& id) {
        return delete_rows(version, {{"id", "=", {id}}});
    };
    EXPECT_EQ(0, pages_read({delete_id(5, "9999")}));
    EXPECT_EQ(1, pages_read({delete_id(5, "4100")}));
    EXPECT_EQ(1, pages_read({delete_id(5, "4100"), delete_id(6, "4101")}));
    EXPECT_EQ(2, pages_read({delete_id(5, "5002"), delete_id(6, "0")}));
    EXPECT_EQ(0, pages_read({delete_rows(5, {{"id", "=", {"4100"}}, {"code", "=", {"c9"}}})}));
    // Zone maps alone tell that all rows of the first page match, or those of all other pages.
    EXPECT_EQ(1, pages_read({delete_rows(5, {{"id", "<=", {"1024"}}})}));
    EXPECT_EQ(1, pages_read({delete_rows(5, {{"id", "!=", {"0"}}})}));
}

TEST_F(ScoringDeletePredicatesTest, ADeleteOfAllRowsNeedsNoReads) {
    const auto some = delete_rows(5, {{"marker", "=", {"3"}}});
    const auto all = delete_rows(6, {{"id", ">=", {"0"}}, {"id", "<=", {"5002"}}});
    for (const auto& deletes : {std::vector {some, all}, std::vector {all, some}}) {
        expect_hidden(hidden_rows(deletes, {2, 3}), [](int) { return true; });
        EXPECT_EQ(0, pages_read(deletes));
    }
}

TEST_F(ScoringDeletePredicatesTest, ZoneMapsShowThatEveryRowMatches) {
    const std::vector<Condition> conditions {{"id", "!=", {"9999"}},
                                             {"id", "not in", {"6000", "9999"}},
                                             {"id", "is", {"NOT NULL"}},
                                             {"unset", "is", {"NULL"}}};
    for (const auto& condition : conditions) {
        SCOPED_TRACE(condition.column + " " + condition.op);
        const std::vector<RowsetMetaSharedPtr> deletes {delete_rows(5, {condition})};
        expect_hidden(hidden_rows(deletes), [](int) { return true; });
        EXPECT_EQ(0, pages_read(deletes));
    }
}

TEST_F(ScoringDeletePredicatesTest, ReadsAColumnOnlyWhereItsOwnDeleteCanMatch) {
    // Every page of `marker` holds a 3, and one page of `seq` holds 700.
    const auto marker = delete_rows(5, {{"marker", "=", {"3"}}});
    const auto seq = delete_rows(6, {{"seq", "=", {"700"}}});
    EXPECT_EQ(5, pages_read({marker}));
    EXPECT_EQ(1, pages_read({seq}));
    EXPECT_EQ(6, pages_read({marker, seq}));
    expect_hidden(hidden_rows({marker, seq}), [](int id) { return id % 10 == 3 || id == 700; });
}

TEST_F(ScoringDeletePredicatesTest, HiddenRowsNeedNoFurtherReads) {
    // Rows [0, 1024) fill the first page of `id` and the first two pages of `seq`.
    const auto seq = delete_rows(6, {{"seq", "not in", {"1", "1020"}}, {"id", "<<", {"1024"}}});
    EXPECT_EQ(2, pages_read({seq}));
    EXPECT_EQ(0, pages_read({delete_rows(5, {{"id", "<<", {"1024"}}}), seq}));

    DorisVector<uint32_t> first_page(1024);
    std::iota(first_page.begin(), first_page.end(), 0);
    EXPECT_EQ(0, pages_read({seq}, first_page));
    expect_hidden(hidden_rows({seq}, first_page), [](int id) { return id < 1024; });
}

TEST_F(ScoringDeletePredicatesTest, RowsWithTheDeleteSignAreHidden) {
    _schema = create_schema({column(10, "id", FieldType::OLAP_FIELD_TYPE_INT, 4),
                             column(30, DELETE_SIGN, FieldType::OLAP_FIELD_TYPE_TINYINT, 1)});
    // A page holds 4096 signs. The second of the three pages has none.
    const auto is_signed = [](int id) { return id == 4095 || id == 9000 || id == 9999; };
    ASSERT_NO_FATAL_FAILURE(write_segment(10000, [&](int id, RowCursor& row) {
        row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
        row.mutable_field(1) = Field::create_field<TYPE_TINYINT>(is_signed(id) ? 1 : 0);
    }));
    expect_hidden(hidden_rows({}), is_signed);
    EXPECT_EQ(2, pages_read({}));
    expect_hidden(hidden_rows({delete_rows(5, {{"id", "in", {"0", "9000", "9001"}}})}, {3, 4095}),
                  [&](int id) { return is_signed(id) || id == 0 || id == 3 || id == 9001; });

    // Without a sign there is nothing to read.
    ASSERT_NO_FATAL_FAILURE(write_segment(10000, [&](int id, RowCursor& row) {
        row.mutable_field(0) = Field::create_field<TYPE_INT>(id);
        row.mutable_field(1) = Field::create_field<TYPE_TINYINT>(0);
    }));
    EXPECT_TRUE(hidden_rows({}).empty());
    EXPECT_EQ(0, pages_read({}));
}

TEST_F(ScoringDeletePredicatesTest, IsEmptyWithoutADeleteSignOrADelete) {
    ScoringDeletePredicates predicates;
    ASSERT_TRUE(predicates.init({}, 100, _schema).ok());
    EXPECT_TRUE(predicates.empty());

    ScoringDeletePredicates with_delete;
    ASSERT_TRUE(with_delete.init({delete_rows(5, {{"id", "=", {"1"}}})}, 100, _schema).ok());
    EXPECT_FALSE(with_delete.empty());

    _schema = create_schema({column(10, "id", FieldType::OLAP_FIELD_TYPE_INT, 4),
                             column(30, DELETE_SIGN, FieldType::OLAP_FIELD_TYPE_TINYINT, 1)});
    ScoringDeletePredicates with_sign;
    ASSERT_TRUE(with_sign.init({}, 100, _schema).ok());
    EXPECT_FALSE(with_sign.empty());
}

TEST_F(ScoringDeletePredicatesTest, DroppedColumnKeepsItsHistoricalUid) {
    auto current = std::make_shared<TabletSchema>();
    current->append_column(_schema->column(0));
    TabletColumn replacement = _schema->column(1);
    replacement.set_unique_id(30);
    current->append_column(replacement);
    ScoringDeletePredicates predicates;
    ASSERT_TRUE(predicates
                        .init({delete_rows(5, {{"tag", "=", {"drop"}}, {"id", ">=", {"4090"}}})}, 5,
                              current)
                        .ok());
    DorisVector<uint32_t> hidden;
    collect(predicates, 4, &hidden);
    expect_hidden(hidden, [](int id) { return id >= 4090 && is_dropped_tag(id); });
}

TEST_F(ScoringDeletePredicatesTest, ReadVersionAndRowsetVersionBoundPredicateVisibility) {
    const std::vector<RowsetMetaSharedPtr> history {delete_rows(5, {{"tag", "=", {"drop"}}}),
                                                    delete_rows(7, {{"tag", "is", {"NULL"}}})};
    ScoringDeletePredicates before_delete;
    ASSERT_TRUE(before_delete.init(history, 4, _schema).ok());
    DorisVector<uint32_t> hidden;
    collect(before_delete, 4, &hidden);
    EXPECT_TRUE(hidden.empty());

    ScoringDeletePredicates after_delete;
    ASSERT_TRUE(after_delete.init(history, 7, _schema).ok());
    // A rowset inserted after the first DELETE only sees the later IS NULL DELETE.
    collect(after_delete, 6, &hidden);
    expect_hidden(hidden, [](int id) { return id % 7 == 0; });
    hidden.clear();
    collect(after_delete, 7, &hidden);
    EXPECT_TRUE(hidden.empty());
}

TEST_F(ScoringDeletePredicatesTest, StopsWhenTheQueryIsCancelled) {
    ScoringDeletePredicates predicates;
    ASSERT_TRUE(predicates.init({delete_rows(5, {{"id", "!=", {"0"}}})}, 100, _schema).ok());
    _state.cancel(Status::Cancelled("stop"));
    StorageReadOptions options(_stats);
    DorisVector<uint32_t> hidden;
    const auto status = predicates.collect(_segment, 4, options, &_state, &hidden);
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status;
}

TEST_F(ScoringDeletePredicatesTest, StopsBetweenPagesWhenTheQueryIsCancelled) {
    // The first check is before the DELETE, the next ones are before each page.
    class CancelledAtSecondPage : public MockRuntimeState {
    public:
        bool is_cancelled() const override { return ++_checks > 2; }
        Status cancel_reason() const override { return Status::Cancelled("stop"); }

    private:
        mutable int _checks = 0;
    };
    const std::vector<RowsetMetaSharedPtr> deletes {delete_rows(5, {{"id", "!=", {"0"}}})};
    // Loads the zone maps and the ordinal index.
    hidden_rows(deletes);
    const auto before = _stats.total_pages_num;

    ScoringDeletePredicates predicates;
    ASSERT_TRUE(predicates.init(deletes, 100, _schema).ok());
    CancelledAtSecondPage state;
    StorageReadOptions options(_stats);
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    DorisVector<uint32_t> hidden;
    const auto status = predicates.collect(_segment, 4, options, &state, &hidden);
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status;
    EXPECT_EQ(1, _stats.total_pages_num - before);
    EXPECT_TRUE(hidden.empty());
}
} // namespace doris
