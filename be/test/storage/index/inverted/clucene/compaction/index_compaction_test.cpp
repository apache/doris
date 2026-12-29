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

#include <CLucene.h>
#include <gmock/gmock.h>

#include <filesystem>
#include <initializer_list>
#include <iterator>
#include <set>
#include <string_view>

#include "common/cast_set.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/clucene/compaction/util/index_compaction_utils.h"
#include "storage/utils.h"
#include "testutil/test_config.h"
#include "testutil/tmp_file_dirs_util.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {

using namespace doris;

constexpr static std::string_view dest_dir = "ut_dir/inverted_index_test";
constexpr static std::string_view tmp_dir = "./ut_dir/tmp";

TEST(IndexCompactionComparisonTest, DetectsOneTrailingTermOrPosting) {
    auto write_index = [](lucene::store::RAMDirectory& directory,
                          std::initializer_list<std::string_view> rows) {
        lucene::analysis::SimpleAnalyzer<char> analyzer;
        lucene::util::SStringReader<char> text;
        lucene::document::Document doc;
        const auto flags = static_cast<int32_t>(lucene::document::Field::STORE_NO) |
                           static_cast<int32_t>(lucene::document::Field::INDEX_TOKENIZED);
        auto* field = _CLNEW lucene::document::Field(_T("body"), flags);
        field->setOmitTermFreqAndPositions(false);
        doc.add(*field);
        lucene::index::IndexWriter writer(&directory, &analyzer, true);
        writer.setUseCompoundFile(false);
        for (const auto row : rows) {
            text.init(row.data(), cast_set<int32_t>(row.size()), false);
            field->setValue(analyzer.tokenStream(field->name(), &text), true);
            writer.addDocument(&doc);
        }
        writer.close();
    };

    lucene::store::RAMDirectory baseline;
    lucene::store::RAMDirectory extra_term;
    lucene::store::RAMDirectory extra_posting;
    write_index(baseline, {"alpha", "beta"});
    write_index(extra_term, {"alpha", "beta zulu"});
    write_index(extra_posting, {"alpha", "alpha beta"});

    EXPECT_TRUE(IndexCompactionUtils::check_idx_file_correctness(&baseline, &baseline).ok());
    EXPECT_THAT(
            IndexCompactionUtils::check_idx_file_correctness(&extra_term, &baseline).to_string(),
            testing::HasSubstr("number of terms not equal"));
    EXPECT_THAT(
            IndexCompactionUtils::check_idx_file_correctness(&extra_posting, &baseline).to_string(),
            testing::HasSubstr("number of docs not equal"));
}

class IndexCompactionTest : public ::testing::Test {
    // Puts back the TmpFileDirs that SetUp replaces; first member, so destroyed last.
    test::ScopedTmpFileDirs _tmp_file_dirs_scope;

protected:
    void SetUp() override {
        const auto cwd = std::filesystem::current_path();
        _current_dir = cwd.string();
        _absolute_dir = (cwd / dest_dir).string();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(_absolute_dir).ok());

        // tmp dir
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tmp_dir).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(tmp_dir).ok());
        std::vector<StorePath> paths;
        paths.emplace_back(std::string(tmp_dir), 1024000000);
        auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
        Status st = tmp_file_dirs->init();
        EXPECT_TRUE(st.ok()) << st.to_json();
        _tmp_file_dirs_scope.install(std::move(tmp_file_dirs));

        // storage engine
        doris::EngineOptions options;
        auto engine = std::make_unique<StorageEngine>(options);
        _engine_ref = engine.get();
        _data_dir = std::make_unique<DataDir>(*_engine_ref, _absolute_dir);
        static_cast<void>(_data_dir->update_capacity());
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
    }
    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tmp_dir).ok());
        _engine_ref = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
    }

    IndexCompactionTest() = default;
    ~IndexCompactionTest() override = default;

    void _build_tablet(bool support_phrase = true) {
        // tablet_schema
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);

        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000,
                                               "key_index", 0, "INT", "key");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001,
                                               "v1_index", 1, "STRING", "v1");
        std::map<std::string, std::string> properties;
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        // Native compaction needs stored frequencies for this norms-bearing index.
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           support_phrase ? INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES
                                          : INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10002,
                                               "v2_index", 2, "STRING", "v2", properties);
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10003,
                                               "v3_index", 3, "INT", "v3");
        _tablet_schema = std::make_shared<TabletSchema>();
        _tablet_schema->init_from_pb(schema_pb);

        // tablet
        TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));

        _tablet = std::make_shared<Tablet>(*_engine_ref, tablet_meta, _data_dir.get());
        EXPECT_TRUE(_tablet->init().ok());
    }

    void _build_wiki_tablet(const KeysType& keys_type,
                            const InvertedIndexStorageFormatPB& storage_format) {
        // tablet_schema
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(keys_type);
        schema_pb.set_inverted_index_storage_format(storage_format);

        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000,
                                               "idx_title", 0, "STRING", "title",
                                               std::map<std::string, std::string>(), true);
        // parser = english, support_phrase = true, lower_case = true, char_filter = none
        std::map<std::string, std::string> properties;
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001,
                                               "idx_content_1", 1, "STRING", "content_1",
                                               properties);
        properties.clear();
        // parser = english, support_phrase = true, lower_case = true, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10002,
                                               "idx_content_2", 2, "STRING", "content_2",
                                               properties);
        properties.clear();
        // parser = english, support_phrase = true, lower_case = false, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10003,
                                               "idx_content_3", 3, "STRING", "content_3",
                                               properties);
        properties.clear();
        // parser = english, support_phrase = true, lower_case = false, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10004,
                                               "idx_content_4", 4, "STRING", "content_4",
                                               properties);
        properties.clear();
        // parser = english, support_phrase = false, lower_case = true, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10005,
                                               "idx_content_5", 5, "STRING", "content_5",
                                               properties);
        properties.clear();
        // parser = english, support_phrase = false, lower_case = true, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10006,
                                               "idx_content_6", 6, "STRING", "content_6",
                                               properties);
        properties.clear();
        // parser = english, support_phrase = false, lower_case = false, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10007,
                                               "idx_content_7", 7, "STRING", "content_7",
                                               properties);
        properties.clear();
        // parser = english, support_phrase = false, lower_case = false, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10008,
                                               "idx_content_8", 8, "STRING", "content_8",
                                               properties);
        properties.clear();
        // parser = unicode, support_phrase = true, lower_case = true, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10009,
                                               "idx_content_9", 9, "STRING", "content_9",
                                               properties);
        properties.clear();
        // parser = unicode, support_phrase = true, lower_case = true, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10010,
                                               "idx_content_10", 10, "STRING", "content_10",
                                               properties);
        properties.clear();
        // parser = unicode, support_phrase = true, lower_case = false, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10011,
                                               "idx_content_11", 11, "STRING", "content_11",
                                               properties);
        properties.clear();
        // parser = unicode, support_phrase = true, lower_case = false, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10012,
                                               "idx_content_12", 12, "STRING", "content_12",
                                               properties);
        properties.clear();
        // parser = unicode, support_phrase = false, lower_case = true, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10013,
                                               "idx_content_13", 13, "STRING", "content_13",
                                               properties);
        properties.clear();
        // parser = unicode, support_phrase = false, lower_case = true, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10014,
                                               "idx_content_14", 14, "STRING", "content_14",
                                               properties);
        properties.clear();
        // parser = unicode, support_phrase = false, lower_case = false, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10015,
                                               "idx_content_15", 15, "STRING", "content_15",
                                               properties);
        properties.clear();
        // parser = unicode, support_phrase = false, lower_case = false, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_UNICODE);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10016,
                                               "idx_content_16", 16, "STRING", "content_16",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = fine_grained, support_phrase = true, lower_case = true, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY, INVERTED_INDEX_PARSER_FINE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10017,
                                               "idx_content_17", 17, "STRING", "content_17",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = fine_grained, support_phrase = true, lower_case = true, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY, INVERTED_INDEX_PARSER_FINE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10018,
                                               "idx_content_18", 18, "STRING", "content_18",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = fine_grained, support_phrase = true, lower_case = false, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY, INVERTED_INDEX_PARSER_FINE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10019,
                                               "idx_content_19", 19, "STRING", "content_19",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = fine_grained, support_phrase = true, lower_case = false, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY, INVERTED_INDEX_PARSER_FINE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10020,
                                               "idx_content_20", 20, "STRING", "content_20",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = fine_grained, support_phrase = false, lower_case = true, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY, INVERTED_INDEX_PARSER_FINE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10021,
                                               "idx_content_21", 21, "STRING", "content_21",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = fine_grained, support_phrase = false, lower_case = true, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY, INVERTED_INDEX_PARSER_FINE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10022,
                                               "idx_content_22", 22, "STRING", "content_22",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = fine_grained, support_phrase = false, lower_case = false, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY, INVERTED_INDEX_PARSER_FINE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10023,
                                               "idx_content_23", 23, "STRING", "content_23",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = fine_grained, support_phrase = false, lower_case = false, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY, INVERTED_INDEX_PARSER_FINE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10024,
                                               "idx_content_24", 24, "STRING", "content_24",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = coarse_grained, support_phrase = true, lower_case = true, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY,
                           INVERTED_INDEX_PARSER_COARSE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10025,
                                               "idx_content_25", 25, "STRING", "content_25",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = coarse_grained, support_phrase = true, lower_case = true, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY,
                           INVERTED_INDEX_PARSER_COARSE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10026,
                                               "idx_content_26", 26, "STRING", "content_26",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = coarse_grained, support_phrase = true, lower_case = false, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY,
                           INVERTED_INDEX_PARSER_COARSE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10027,
                                               "idx_content_27", 27, "STRING", "content_27",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = coarse_grained, support_phrase = true, lower_case = false, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY,
                           INVERTED_INDEX_PARSER_COARSE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10028,
                                               "idx_content_28", 28, "STRING", "content_28",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = coarse_grained, support_phrase = false, lower_case = true, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY,
                           INVERTED_INDEX_PARSER_COARSE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10029,
                                               "idx_content_29", 29, "STRING", "content_29",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = coarse_grained, support_phrase = false, lower_case = true, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY,
                           INVERTED_INDEX_PARSER_COARSE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_TRUE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10030,
                                               "idx_content_30", 30, "STRING", "content_30",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = coarse_grained, support_phrase = false, lower_case = false, char_filter = none
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY,
                           INVERTED_INDEX_PARSER_COARSE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, "");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10031,
                                               "idx_content_31", 31, "STRING", "content_31",
                                               properties);
        properties.clear();
        // parser = chinese, parser_mode = coarse_grained, support_phrase = false, lower_case = false, char_filter = char_replace
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
        properties.emplace(INVERTED_INDEX_PARSER_MODE_KEY,
                           INVERTED_INDEX_PARSER_COARSE_GRANULARITY);
        properties.emplace(INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY,
                           INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO);
        properties.emplace(INVERTED_INDEX_PARSER_LOWERCASE_KEY, INVERTED_INDEX_PARSER_FALSE);
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE, "char_replace");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN, "._");
        properties.emplace(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT, " ");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10032,
                                               "idx_content_32", 32, "STRING", "content_32",
                                               properties);
        properties.clear();
        // parser = none, ignore_above = 256
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
        properties.emplace(INVERTED_INDEX_PARSER_IGNORE_ABOVE_KEY, "256");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10033,
                                               "idx_content_33", 33, "STRING", "content_33",
                                               properties);
        properties.clear();
        // parser = none, ignore_above = 16383
        properties.emplace(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
        properties.emplace(INVERTED_INDEX_PARSER_IGNORE_ABOVE_KEY, "16383");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10034,
                                               "idx_content_34", 34, "STRING", "content_34",
                                               properties);

        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10035,
                                               "idx_redirect", 35, "STRING", "redirect");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), schema_pb.add_index(), 10036,
                                               "idx_namespace", 36, "STRING", "namespace");

        if (keys_type == KeysType::UNIQUE_KEYS) {
            // unique table must contain the DELETE_SIGN column
            auto* column_pb = schema_pb.add_column();
            IndexCompactionUtils::construct_column(column_pb, 37, "TINYINT", DELETE_SIGN);
            column_pb->set_length(1);
            column_pb->set_index_length(1);
            column_pb->set_is_nullable(false);
        }

        _tablet_schema = std::make_shared<TabletSchema>();
        _tablet_schema->init_from_pb(schema_pb);

        // tablet
        TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));
        if (keys_type == KeysType::UNIQUE_KEYS) {
            tablet_meta->_enable_unique_key_merge_on_write = true;
        }
        _tablet = std::make_shared<Tablet>(*_engine_ref, tablet_meta, _data_dir.get());
        EXPECT_TRUE(_tablet->init().ok());
    }

    static void _check_wiki_native_columns(const RowsetWriterContext& ctx) {
        // Phrase-enabled analyzed columns and untokenized columns merge natively.
        // The phrase-disabled groups (5-8, 13-16, 21-24, 29-32) rebuild their norms.
        // Selection precedes row filtering, so this also holds when every row is deleted.
        const std::set<int32_t> native_columns = {0,  1,  2,  3,  4,  9,  10, 11, 12, 17, 18,
                                                  19, 20, 25, 26, 27, 28, 33, 34, 35, 36};
        EXPECT_EQ(ctx.columns_to_do_index_compaction, native_columns);
    }

    void _run_compressed_wiki_test(KeysType keys) {
        test::set_config(config::enable_compressed_rowid_conversion, true);
        test::set_config(config::compressed_rowid_conversion_threshold_bytes, 0);
        test::set_config(config::debug_inverted_index_compaction, false);
        _build_wiki_tablet(keys, InvertedIndexStorageFormatPB::V2);
        _run_normal_wiki_test(false, "", 50, keys == KeysType::UNIQUE_KEYS ? 2 : 3, true);
    }

    void _run_normal_wiki_test(bool with_delete = false, const std::string& delete_pred = "",
                               int64_t max_rows_per_segment = 100000,
                               int output_rowset_segment_number = 1,
                               bool check_compressed_mapping = false) {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
        std::string data_file1 =
                _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-1.json";
        std::string data_file2 =
                _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-2.json";
        // for MOW table to delete
        std::string data_file3 =
                _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-2.json";
        std::vector<std::string> data_files;
        data_files.push_back(data_file1);
        data_files.push_back(data_file2);
        data_files.push_back(data_file3);

        std::vector<RowsetSharedPtr> rowsets(data_files.size());
        auto custom_check_build_rowsets = [this](const int32_t& size) {
            auto keys_type = _tablet_schema->keys_type();
            if (keys_type == KeysType::UNIQUE_KEYS) {
                EXPECT_EQ(size, _tablet_schema->num_columns() - 1);
            } else {
                EXPECT_EQ(size, _tablet_schema->num_columns());
            }
        };
        IndexCompactionUtils::build_rowsets<IndexCompactionUtils::WikiDataRow>(
                _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
                custom_check_build_rowsets, false, 50);

        if (with_delete) {
            // create delete predicate rowset and add to tablet
            auto delete_rowset = IndexCompactionUtils::create_delete_predicate_rowset(
                    _tablet_schema, delete_pred, _inc_id);
            EXPECT_TRUE(_tablet->add_rowset(delete_rowset).ok());
            EXPECT_TRUE(_tablet->rowset_map().size() == (data_files.size() + 1));
            rowsets.push_back(delete_rowset);
            EXPECT_TRUE(rowsets.size() == (data_files.size() + 1));
        }
        auto custom_check_index = [this, output_rowset_segment_number, check_compressed_mapping](
                                          const BaseCompaction& compaction,
                                          const RowsetWriterContext& ctx) {
            if (check_compressed_mapping) {
                ASSERT_NE(compaction._stats.rowid_conversion, nullptr);
                EXPECT_EQ(compaction._stats.rowid_conversion->mode(),
                          RowIdConversion::Mode::COMPRESSED);
            }
            auto keys_type = _tablet_schema->keys_type();
            if (keys_type == KeysType::UNIQUE_KEYS) {
                EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(),
                          _tablet_schema->num_columns() - 1);
            } else {
                EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(),
                          _tablet_schema->num_columns());
            }
            _check_wiki_native_columns(ctx);
            EXPECT_EQ(compaction._output_rowset->num_segments(), output_rowset_segment_number)
                    << compaction._output_rowset->num_segments();
        };

        RowsetSharedPtr output_rowset_index;
        Status st;
        {
            OlapStopWatch watch;
            st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                     output_rowset_index, custom_check_index,
                                                     max_rows_per_segment);
            std::cout << "index compaction time: " << watch.get_elapse_second() << "s" << std::endl;
        }
        EXPECT_TRUE(st.ok()) << st.to_string();

        auto custom_check_normal = [this, output_rowset_segment_number](
                                           const BaseCompaction& compaction,
                                           const RowsetWriterContext& ctx) {
            auto keys_type = _tablet_schema->keys_type();
            if (keys_type == KeysType::UNIQUE_KEYS) {
                EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(),
                          _tablet_schema->num_columns() - 1);
            } else {
                EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(),
                          _tablet_schema->num_columns());
            }
            EXPECT_TRUE(ctx.columns_to_do_index_compaction.empty());
            EXPECT_TRUE(compaction._output_rowset->num_segments() == output_rowset_segment_number)
                    << compaction._output_rowset->num_segments();
        };

        RowsetSharedPtr output_rowset_normal;
        {
            OlapStopWatch watch;
            st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, false,
                                                     output_rowset_normal, custom_check_normal,
                                                     max_rows_per_segment);
            std::cout << "normal compaction time: " << watch.get_elapse_second() << "s"
                      << std::endl;
        }
        EXPECT_TRUE(st.ok()) << st.to_string();

        using Readers = std::vector<std::shared_ptr<IndexFileReader>>;
        auto init_readers = [&](const RowsetSharedPtr& rowset, Readers& readers) {
            for (auto segment : rowset->segments()) {
                const auto& path = segment.path();
                ASSERT_TRUE(path.has_value()) << path.error();
                readers.push_back(IndexCompactionUtils::init_index_file_reader(
                        rowset, path.value(), _tablet_schema->get_inverted_index_storage_format()));
            }
        };
        // Each segment shares the same compound-file table of contents across all 37 indexes.
        Readers native_readers;
        Readers rebuild_readers;
        ASSERT_NO_FATAL_FAILURE(init_readers(output_rowset_index, native_readers));
        ASSERT_NO_FATAL_FAILURE(init_readers(output_rowset_normal, rebuild_readers));

        using Directories = std::vector<std::unique_ptr<DorisCompoundReader, DirectoryDeleter>>;
        auto open_index = [](const Readers& readers, int index_id, Directories& dirs) {
            for (const auto& reader : readers) {
                auto dir = reader->_open(index_id, "");
                ASSERT_TRUE(dir.has_value()) << dir.error();
                dirs.push_back(std::move(dir.value()));
            }
        };
        for (int idx = 10000; idx < 10037; idx++) {
            SCOPED_TRACE(idx);
            Directories native_dirs;
            Directories rebuild_dirs;
            ASSERT_NO_FATAL_FAILURE(open_index(native_readers, idx, native_dirs));
            ASSERT_NO_FATAL_FAILURE(open_index(rebuild_readers, idx, rebuild_dirs));
            // MultiReader assigns document IDs across segment boundaries for the comparison.
            if (native_dirs.size() == 1 && rebuild_dirs.size() == 1) {
                st = IndexCompactionUtils::check_idx_file_correctness(native_dirs.front().get(),
                                                                      rebuild_dirs.front().get());
            } else {
                st = IndexCompactionUtils::check_idx_file_correctness(native_dirs, rebuild_dirs);
            }
            EXPECT_TRUE(st.ok()) << st;
        }
    }

    void _build_snii_multi_index_tablet(bool second_supports_phrase = true) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::SNII);

        IndexCompactionUtils::construct_column(schema_pb.add_column(), 0, "INT", "key");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), 1, "STRING", "v1");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), 2, "STRING", "v2");
        IndexCompactionUtils::construct_column(schema_pb.add_column(), 3, "INT", "v3");

        auto add_index = [&schema_pb](int64_t index_id, std::string_view name,
                                      bool supports_phrase) {
            TabletIndexPB* index = schema_pb.add_index();
            index->set_index_id(index_id);
            index->set_index_name(std::string(name));
            index->set_index_type(IndexType::INVERTED);
            index->add_col_unique_id(1);
            auto* properties = index->mutable_properties();
            (*properties)[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_UNICODE;
            (*properties)[INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY] =
                    supports_phrase ? INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES
                                    : INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO;
            (*properties)[INVERTED_INDEX_PARSER_LOWERCASE_KEY] = INVERTED_INDEX_PARSER_TRUE;
        };
        add_index(11001, "v1_phrase_a", true);
        add_index(11002, "v1_phrase_b", second_supports_phrase);

        _tablet_schema = std::make_shared<TabletSchema>();
        _tablet_schema->init_from_pb(schema_pb);
        TabletMetaSharedPtr tablet_meta(new TabletMeta(_tablet_schema));
        _tablet = std::make_shared<Tablet>(*_engine_ref, tablet_meta, _data_dir.get());
        EXPECT_TRUE(_tablet->init().ok());
    }

    std::vector<RowsetSharedPtr> _build_snii_source_rowsets() {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
        const std::vector<std::string> data_files = {
                _current_dir + "/be/test/storage/index/inverted/data/data1.csv",
                _current_dir + "/be/test/storage/index/inverted/data/data2.csv"};
        std::vector<RowsetSharedPtr> rowsets(data_files.size());
        auto check_indexes = [](const int32_t& size) { EXPECT_EQ(size, 2); };
        IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
                _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
                check_indexes, false, 1000);
        return rowsets;
    }

    static std::string _read_index_file_bytes(const RowsetSharedPtr& rowset, uint32_t segment_id) {
        const std::string path = fmt::format("{}/{}_{}.idx", rowset->tablet_path(),
                                             rowset->rowset_id().to_string(), segment_id);
        std::ifstream input(path, std::ios::binary);
        EXPECT_TRUE(input.is_open()) << path;
        return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    }

private:
    TabletSchemaSPtr _tablet_schema = nullptr;
    StorageEngine* _engine_ref = nullptr;
    std::unique_ptr<DataDir> _data_dir = nullptr;
    TabletSharedPtr _tablet = nullptr;
    std::string _absolute_dir;
    std::string _current_dir;
    int64_t _inc_id = 1000;
};

DORIS_TEST_SUITE_CONFIG(IndexCompactionTest) {
    config::inverted_index_dict_path =
            std::filesystem::current_path().string() +
            "/contrib/clucene/src/contribs-lib/CLucene/analysis/jieba/dict";
    config::enable_segcompaction = false;
    config::enable_ordered_data_compaction = false;
    config::total_permits_for_compaction_score = 200000;
    config::inverted_index_ram_dir_enable = true;
}

TEST_F(IndexCompactionTest, tes_write_index_normally) {
    _build_tablet();
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    constexpr int32_t output_segment_start_id = 10;
    auto custom_check_index = [output_segment_start_id](const BaseCompaction& compaction,
                                                        const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 2);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(1));
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
        ASSERT_TRUE(compaction._output_rowset->rowset_meta()->has_segment_ids());
        ASSERT_EQ(compaction._output_rowset->rowset_meta()->segment_ids().size(), 1);
        EXPECT_EQ(compaction._output_rowset->rowset_meta()->segment_id(0), output_segment_start_id);
    };

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index, 100000,
                                                  output_segment_start_id);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment(0).path();
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    auto custom_check_normal = [](const BaseCompaction& compaction,
                                  const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 0);
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_normal;
    st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, false,
                                             output_rowset_normal, custom_check_normal);
    EXPECT_TRUE(st.ok()) << st.to_string();
    const auto& seg_path_normal = output_rowset_normal->segment_path(0);
    EXPECT_TRUE(seg_path_normal.has_value()) << seg_path_normal.error();
    auto inverted_index_file_reader_normal = IndexCompactionUtils::init_index_file_reader(
            output_rowset_normal, seg_path_normal.value(),
            _tablet_schema->get_inverted_index_storage_format());
    // check index file terms
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(dir_idx_compaction.has_value()) << dir_idx_compaction.error();
    auto dir_normal_compaction = inverted_index_file_reader_normal->_open(10001, "");
    EXPECT_TRUE(dir_normal_compaction.has_value()) << dir_normal_compaction.error();
    std::ostringstream oss;
    IndexCompactionUtils::check_terms_stats(dir_idx_compaction->get(), oss);
    std::string output = oss.str();
    EXPECT_EQ(output, expected_output);
    oss.str("");
    oss.clear();
    IndexCompactionUtils::check_terms_stats(dir_normal_compaction->get(), oss);
    output = oss.str();
    EXPECT_EQ(output, expected_output);

    st = IndexCompactionUtils::check_idx_file_correctness(dir_idx_compaction->get(),
                                                          dir_normal_compaction->get());
    EXPECT_TRUE(st.ok()) << st.to_string();

    // check meta and file
    std::map<int, QueryData> query_map = {
            {0, {{"99", "66", "56", "87", "85", "96", "20000"}, {21, 25, 22, 18, 14, 18, 0}}},
            {3, {{"99", "66", "56", "87", "85", "96", "10000"}, {12, 20, 25, 23, 16, 24, 0}}},
            {1, {{"good", "maybe", "great", "null"}, {197, 191, 194, 0}}},
            {2, {{"musicstream.com", "http", "https", "null"}, {191, 799, 1201, 0}}}};
    IndexCompactionUtils::check_meta_and_file(output_rowset_index, _tablet_schema, query_map);
    IndexCompactionUtils::check_meta_and_file(output_rowset_normal, _tablet_schema, query_map);
}

TEST_F(IndexCompactionTest, test_phrase_disabled_index_rebuilds_from_column) {
    _build_tablet(false);
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    const std::vector<std::string> data_files = {
            _current_dir + "/be/test/storage/index/inverted/data/data1.csv",
            _current_dir + "/be/test/storage/index/inverted/data/data2.csv"};
    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto check_indexes = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            check_indexes);

    auto check_native_columns = [](const BaseCompaction& compaction,
                                   const RowsetWriterContext& ctx) {
        // The untokenized column still merges natively; the Unicode column must rebuild.
        EXPECT_EQ(ctx.columns_to_do_index_compaction, (std::set<int32_t> {1}));
        EXPECT_EQ(compaction._output_rowset->num_segments(), 1);
    };
    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, check_native_columns);
    ASSERT_TRUE(st.ok()) << st.to_string();

    auto check_raw_rebuild = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.empty());
        EXPECT_EQ(compaction._output_rowset->num_segments(), 1);
    };
    RowsetSharedPtr output_rowset_normal;
    st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, false,
                                             output_rowset_normal, check_raw_rebuild);
    ASSERT_TRUE(st.ok()) << st.to_string();

    const auto& index_path = output_rowset_index->segment_path(0);
    ASSERT_TRUE(index_path.has_value()) << index_path.error();
    auto index_reader = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, index_path.value(),
            _tablet_schema->get_inverted_index_storage_format());
    const auto& normal_path = output_rowset_normal->segment_path(0);
    ASSERT_TRUE(normal_path.has_value()) << normal_path.error();
    auto normal_reader = IndexCompactionUtils::init_index_file_reader(
            output_rowset_normal, normal_path.value(),
            _tablet_schema->get_inverted_index_storage_format());
    auto index_dir = index_reader->_open(10002, "");
    ASSERT_TRUE(index_dir.has_value()) << index_dir.error();
    auto normal_dir = normal_reader->_open(10002, "");
    ASSERT_TRUE(normal_dir.has_value()) << normal_dir.error();
    st = IndexCompactionUtils::check_idx_file_correctness(index_dir->get(), normal_dir->get());
    EXPECT_TRUE(st.ok()) << st.to_string();

    const std::map<int, QueryData> query_map = {
            {2, {{"musicstream.com", "http", "https", "null"}, {191, 799, 1201, 0}}}};
    IndexCompactionUtils::check_meta_and_file(output_rowset_index, _tablet_schema, query_map);
    IndexCompactionUtils::check_meta_and_file(output_rowset_normal, _tablet_schema, query_map);
}

TEST_F(IndexCompactionTest, test_col_unique_ids_empty) {
    _build_tablet();
    // clear column unique id in tablet index 10001 and rebuild tablet_schema
    TabletSchemaPB schema_pb;
    _tablet_schema->to_schema_pb(&schema_pb);
    auto* index_pb = schema_pb.mutable_index(1);
    index_pb->clear_col_unique_id();
    _tablet_schema->init_from_pb(schema_pb);

    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 3); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // only index id 10002 will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 1);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    // check index file
    // index 10001 cannot be found in idx file
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(!dir_idx_compaction.has_value()) << dir_idx_compaction.error();
    EXPECT_THAT(dir_idx_compaction.error().to_string(),
                testing::HasSubstr("No index with id 10001 found"));
}

TEST_F(IndexCompactionTest, test_tablet_index_id_not_equal) {
    _build_tablet();
    // replace unique id from 2 to 1 in tablet index 10002 and rebuild tablet_schema
    TabletSchemaPB schema_pb;
    _tablet_schema->to_schema_pb(&schema_pb);
    auto* index_pb = schema_pb.mutable_index(2);
    index_pb->set_col_unique_id(0, 1);
    _tablet_schema->init_from_pb(schema_pb);

    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // only index id 10001 will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 1);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(1));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    // check index file
    // index 10002 can be found in idx file
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10002, "");
    EXPECT_TRUE(dir_idx_compaction.has_value()) << dir_idx_compaction.error();
}

// Index 10001 is on v1 in the first rowset and on v2 in the second one, while index 10002 is on v1
// in both. Both rowsets have the same schema version.
TEST_F(IndexCompactionTest, test_index_on_different_columns_rebuilds_from_column) {
    _build_tablet();
    TabletSchemaPB schema_pb;
    _tablet_schema->to_schema_pb(&schema_pb);
    schema_pb.mutable_index(2)->set_col_unique_id(0, 1);
    schema_pb.mutable_index(2)->clear_properties();
    _tablet_schema->init_from_pb(schema_pb);
    schema_pb.mutable_index(1)->set_col_unique_id(0, 2);
    auto second_schema = std::make_shared<TabletSchema>();
    second_schema->init_from_pb(schema_pb);

    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    const std::string data_dir = _current_dir + "/be/test/storage/index/inverted/data/";
    std::vector<RowsetSharedPtr> first(1);
    std::vector<RowsetSharedPtr> second(1);
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, first, {data_dir + "data1.csv"},
            _inc_id);
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, second_schema, _tablet, _engine_ref, second, {data_dir + "data2.csv"},
            _inc_id);

    auto check_rebuild = [](const BaseCompaction&, const RowsetWriterContext& ctx) {
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.empty());
    };
    RowsetSharedPtr output_rowset;
    auto st = IndexCompactionUtils::do_compaction({first[0], second[0]}, _engine_ref, _tablet, true,
                                                  output_rowset, check_rebuild);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // The output has the first rowset's schema, so index 10001 has the v1 values of all rows.
    const std::map<int, QueryData> query_map = {
            {1, {{"good", "maybe", "great", "null"}, {197, 191, 194, 0}}}};
    IndexCompactionUtils::check_meta_and_file(output_rowset, _tablet_schema, query_map);
}

TEST_F(IndexCompactionTest, test_tablet_schema_tablet_index_is_null) {
    _build_tablet();
    // set index suffix in tablet index 10001 and rebuild tablet_schema
    // simulate the case that index is null, tablet_schema->inverted_index(1) will return nullptr
    TabletSchemaPB schema_pb;
    _tablet_schema->to_schema_pb(&schema_pb);
    auto* index_pb = schema_pb.mutable_index(1);
    index_pb->set_index_suffix_name("mock");
    _tablet_schema->init_from_pb(schema_pb);

    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 3); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // only index id 10002 will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 1);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    // check index file
    // index 10001 cannot be found in idx file
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(!dir_idx_compaction.has_value()) << dir_idx_compaction.error();
    EXPECT_THAT(dir_idx_compaction.error().to_string(),
                testing::HasSubstr("No index with id 10001 found"));
}

TEST_F(IndexCompactionTest, test_rowset_schema_tablet_index_is_null) {
    _build_tablet();
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // only index id 10002 will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 1);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    // set index suffix in tablet index 10001 and rebuild tablet_schema
    // simulate the case that index is null, tablet_schema->inverted_index(1) will return nullptr
    TabletSchemaPB schema_pb;
    TabletSchemaSPtr mock_schema = std::make_shared<TabletSchema>();
    _tablet_schema->to_schema_pb(&schema_pb);
    auto* index_pb = schema_pb.mutable_index(1);
    index_pb->set_index_suffix_name("mock");
    mock_schema->init_from_pb(schema_pb);
    rowsets[0]->_schema = mock_schema;

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    // check index file
    // index 10001 should be found in idx file, it can be produced by normal compaction
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(dir_idx_compaction.has_value()) << dir_idx_compaction.error();
    // check index 10001 term stats
    std::ostringstream oss;
    IndexCompactionUtils::check_terms_stats(dir_idx_compaction.value().get(), oss);
    std::string output = oss.str();
    EXPECT_EQ(output, expected_output);
}

TEST_F(IndexCompactionTest, test_tablet_index_properties_not_equal) {
    _build_tablet();
    // add mock property in tablet index 10001 and rebuild tablet_schema
    // simulate the case that index properties not equal among input rowsets
    TabletSchemaSPtr mock_schema = std::make_shared<TabletSchema>();
    TabletSchemaPB schema_pb;
    _tablet_schema->to_schema_pb(&schema_pb);
    auto* index_pb = schema_pb.mutable_index(1);
    (*index_pb->mutable_properties())["mock_key"] = "mock_value";
    mock_schema->init_from_pb(schema_pb);

    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // only index id 10002 will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 1);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    // set mock_schema to the first input rowset
    rowsets[0]->_schema = mock_schema;
    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    // check index file
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(dir_idx_compaction.has_value()) << dir_idx_compaction.error();

    // check index 10001 term stats
    std::ostringstream oss;
    IndexCompactionUtils::check_terms_stats(dir_idx_compaction.value().get(), oss);
    std::string output = oss.str();
    EXPECT_EQ(output, expected_output);
}

TEST_F(IndexCompactionTest, test_is_skip_index_compaction_not_empty) {
    _build_tablet();
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // only index id 10002 will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 1);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    // set col_unique_id=1(index_id=10001) to skip index compaction
    rowsets[0]->set_skip_index_compaction(1);
    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    // check index file
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(dir_idx_compaction.has_value()) << dir_idx_compaction.error();

    // check index 10001 term stats
    std::ostringstream oss;
    IndexCompactionUtils::check_terms_stats(dir_idx_compaction.value().get(), oss);
    std::string output = oss.str();
    EXPECT_EQ(output, expected_output);
}

TEST_F(IndexCompactionTest, test_rowset_fs_nullptr) {
    _build_tablet();
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // only index id 10002 will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 1);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    // set mock_id to resource_id to simulate getting fs nullptr
    RowsetMetaSharedPtr mock_rowset_meta = std::make_shared<RowsetMeta>();
    RowsetMetaPB rs_meta_pb;
    rowsets[0]->to_rowset_pb(&rs_meta_pb);
    rs_meta_pb.set_resource_id("mock_id");
    mock_rowset_meta->init_from_pb(rs_meta_pb);
    rowsets[0]->_rowset_meta = mock_rowset_meta;
    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(!st.ok());
    EXPECT_THAT(st.to_string(), testing::HasSubstr("[E-206]get fs failed"));
}

TEST_F(IndexCompactionTest, test_input_row_num_zero) {
    _build_tablet();
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // only index id 10002 will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 2);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(1));
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    // set num_rows to 0 to simulate input_row_num = 0
    for (auto rowset : rowsets) {
        RowsetMetaSharedPtr mock_rowset_meta = std::make_shared<RowsetMeta>();
        RowsetMetaPB rs_meta_pb;
        rowset->to_rowset_pb(&rs_meta_pb);
        rs_meta_pb.set_num_rows(0);
        mock_rowset_meta->init_from_pb(rs_meta_pb);
        rowset->_rowset_meta = mock_rowset_meta;
    }

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok());
    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    // check index file
    // index 10001 cannot be found in idx file
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(!dir_idx_compaction.has_value()) << dir_idx_compaction.error();
    EXPECT_THAT(dir_idx_compaction.error().to_string(),
                testing::HasSubstr("No index with id 10001 found"));
}

TEST_F(IndexCompactionTest, test_cols_to_do_index_compaction_empty) {
    _build_tablet();
    // add mock property in tablet index 10001, 10002 and rebuild tablet_schema
    // simulate the case that index properties not equal among input rowsets
    // the two cols will skip index compaction and make ctx.columns_to_do_index_compaction empty
    TabletSchemaSPtr mock_schema = std::make_shared<TabletSchema>();
    TabletSchemaPB schema_pb;
    _tablet_schema->to_schema_pb(&schema_pb);
    auto* index_pb_1 = schema_pb.mutable_index(1);
    (*index_pb_1->mutable_properties())["mock_key"] = "mock_value";
    auto* index_pb_2 = schema_pb.mutable_index(2);
    (*index_pb_2->mutable_properties())["mock_key"] = "mock_value";
    mock_schema->init_from_pb(schema_pb);

    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        // none index will do index compaction
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 0);
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    // set mock_schema to the first input rowset
    rowsets[0]->_schema = mock_schema;
    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    // check index file
    auto dir_idx_compaction_1 = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(dir_idx_compaction_1.has_value()) << dir_idx_compaction_1.error();

    // check index 10001 term stats
    std::ostringstream oss;
    IndexCompactionUtils::check_terms_stats(dir_idx_compaction_1.value().get(), oss);
    std::string output = oss.str();
    EXPECT_EQ(output, expected_output);

    auto dir_idx_compaction_2 = inverted_index_file_reader_index->_open(10002, "");
    EXPECT_TRUE(dir_idx_compaction_2.has_value()) << dir_idx_compaction_2.error();
}

TEST_F(IndexCompactionTest, test_index_compaction_with_delete) {
    _build_tablet();
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    // create delete predicate rowset and add to tablet
    auto delete_rowset = IndexCompactionUtils::create_delete_predicate_rowset(
            _tablet_schema, "v1='great'", _inc_id);
    EXPECT_TRUE(_tablet->add_rowset(delete_rowset).ok());
    EXPECT_TRUE(_tablet->rowset_map().size() == 3);
    rowsets.push_back(delete_rowset);
    EXPECT_TRUE(rowsets.size() == 3);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 2);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(1));
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    auto custom_check_normal = [](const BaseCompaction& compaction,
                                  const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 0);
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_normal;
    st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, false,
                                             output_rowset_normal, custom_check_normal);
    EXPECT_TRUE(st.ok()) << st.to_string();
    const auto& seg_path_normal = output_rowset_normal->segment_path(0);
    EXPECT_TRUE(seg_path_normal.has_value()) << seg_path_normal.error();
    auto inverted_index_file_reader_normal = IndexCompactionUtils::init_index_file_reader(
            output_rowset_normal, seg_path_normal.value(),
            _tablet_schema->get_inverted_index_storage_format());
    // check index file terms
    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(dir_idx_compaction.has_value()) << dir_idx_compaction.error();
    auto dir_normal_compaction = inverted_index_file_reader_normal->_open(10001, "");
    EXPECT_TRUE(dir_normal_compaction.has_value()) << dir_normal_compaction.error();
    std::ostringstream oss;
    IndexCompactionUtils::check_terms_stats(dir_idx_compaction->get(), oss);
    std::string output = oss.str();
    EXPECT_EQ(output, expected_delete_output);
    oss.str("");
    oss.clear();
    IndexCompactionUtils::check_terms_stats(dir_normal_compaction->get(), oss);
    output = oss.str();
    EXPECT_EQ(output, expected_delete_output);

    st = IndexCompactionUtils::check_idx_file_correctness(dir_idx_compaction->get(),
                                                          dir_normal_compaction->get());
    EXPECT_TRUE(st.ok()) << st.to_string();

    // check meta and file
    std::map<int, QueryData> query_map = {
            {0, {{"99", "66", "56", "87", "85", "96", "20000"}, {19, 21, 21, 16, 14, 18, 0}}},
            {3, {{"99", "66", "56", "87", "85", "96", "10000"}, {12, 18, 22, 21, 16, 20, 0}}},
            {1, {{"good", "maybe", "great", "null"}, {197, 191, 0, 0}}},
            {2, {{"musicstream.com", "http", "https", "null"}, {176, 719, 1087, 0}}}};
    IndexCompactionUtils::check_meta_and_file(output_rowset_index, _tablet_schema, query_map);
    IndexCompactionUtils::check_meta_and_file(output_rowset_normal, _tablet_schema, query_map);
}

TEST_F(IndexCompactionTest, tes_wikipedia_dup_v2) {
    _build_wiki_tablet(KeysType::DUP_KEYS, InvertedIndexStorageFormatPB::V2);
    _run_normal_wiki_test();
}

TEST_F(IndexCompactionTest, tes_wikipedia_mow_v2) {
    _build_wiki_tablet(KeysType::UNIQUE_KEYS, InvertedIndexStorageFormatPB::V2);
    _run_normal_wiki_test();
}

TEST_F(IndexCompactionTest, tes_wikipedia_dup_v2_with_partial_delete) {
    _build_wiki_tablet(KeysType::DUP_KEYS, InvertedIndexStorageFormatPB::V2);
    _run_normal_wiki_test(true, "namespace='Adel, OR'");
}

TEST_F(IndexCompactionTest, tes_wikipedia_mow_v2_with_partial_delete) {
    _build_wiki_tablet(KeysType::UNIQUE_KEYS, InvertedIndexStorageFormatPB::V2);
    _run_normal_wiki_test(true, "namespace='Adel, OR'");
}

TEST_F(IndexCompactionTest, tes_wikipedia_dup_v2_with_total_delete) {
    _build_wiki_tablet(KeysType::DUP_KEYS, InvertedIndexStorageFormatPB::V2);
    std::string delete_pred = "title IS NOT NULL";
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 =
            _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-1.json";
    std::string data_file2 =
            _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-2.json";
    // for MOW table to delete
    std::string data_file3 =
            _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-2.json";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);
    data_files.push_back(data_file3);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [this](const int32_t& size) {
        EXPECT_EQ(size, _tablet_schema->num_columns());
    };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::WikiDataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets, false, 50);

    // create delete predicate rowset and add to tablet
    auto delete_rowset = IndexCompactionUtils::create_delete_predicate_rowset(_tablet_schema,
                                                                              delete_pred, _inc_id);
    EXPECT_TRUE(_tablet->add_rowset(delete_rowset).ok());
    EXPECT_TRUE(_tablet->rowset_map().size() == (data_files.size() + 1));
    rowsets.push_back(delete_rowset);
    EXPECT_TRUE(rowsets.size() == (data_files.size() + 1));

    auto custom_check_index = [this](const BaseCompaction& compaction,
                                     const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(),
                  _tablet_schema->num_columns());
        _check_wiki_native_columns(ctx);
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 0);
    };

    RowsetSharedPtr output_rowset_index;
    Status st;
    {
        OlapStopWatch watch;
        st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                 output_rowset_index, custom_check_index);
        std::cout << "index compaction time: " << watch.get_elapse_second() << "s" << std::endl;
    }
    EXPECT_TRUE(st.ok()) << st.to_string();

    auto custom_check_normal = [this](const BaseCompaction& compaction,
                                      const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(),
                  _tablet_schema->num_columns());
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 0);
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 0);
    };

    RowsetSharedPtr output_rowset_normal;
    {
        OlapStopWatch watch;
        st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, false,
                                                 output_rowset_normal, custom_check_normal);
        std::cout << "normal compaction time: " << watch.get_elapse_second() << "s" << std::endl;
    }
    EXPECT_TRUE(st.ok()) << st.to_string();
}

TEST_F(IndexCompactionTest, tes_wikipedia_mow_v2_with_total_delete) {
    _build_wiki_tablet(KeysType::UNIQUE_KEYS, InvertedIndexStorageFormatPB::V2);
    std::string delete_pred = "title IS NOT NULL";
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 =
            _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-1.json";
    std::string data_file2 =
            _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-2.json";
    // for MOW table to delete
    std::string data_file3 =
            _current_dir + "/be/test/storage/index/inverted/data/sorted_wikipedia-50-2.json";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);
    data_files.push_back(data_file3);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [this](const int32_t& size) {
        EXPECT_EQ(size, _tablet_schema->num_columns() - 1);
    };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::WikiDataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets, false, 50);

    // create delete predicate rowset and add to tablet
    auto delete_rowset = IndexCompactionUtils::create_delete_predicate_rowset(_tablet_schema,
                                                                              delete_pred, _inc_id);
    EXPECT_TRUE(_tablet->add_rowset(delete_rowset).ok());
    EXPECT_TRUE(_tablet->rowset_map().size() == (data_files.size() + 1));
    rowsets.push_back(delete_rowset);
    EXPECT_TRUE(rowsets.size() == (data_files.size() + 1));

    auto custom_check_index = [this](const BaseCompaction& compaction,
                                     const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(),
                  _tablet_schema->num_columns() - 1);
        _check_wiki_native_columns(ctx);
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 0);
    };

    RowsetSharedPtr output_rowset_index;
    Status st;
    {
        OlapStopWatch watch;
        st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                 output_rowset_index, custom_check_index);
        std::cout << "index compaction time: " << watch.get_elapse_second() << "s" << std::endl;
    }
    EXPECT_TRUE(st.ok()) << st.to_string();

    auto custom_check_normal = [this](const BaseCompaction& compaction,
                                      const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(),
                  _tablet_schema->num_columns() - 1);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 0);
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 0);
    };

    RowsetSharedPtr output_rowset_normal;
    {
        OlapStopWatch watch;
        st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, false,
                                                 output_rowset_normal, custom_check_normal);
        std::cout << "normal compaction time: " << watch.get_elapse_second() << "s" << std::endl;
    }
    EXPECT_TRUE(st.ok()) << st.to_string();
}

TEST_F(IndexCompactionTest, tes_wikipedia_dup_v2_multiple_dest_segments) {
    _build_wiki_tablet(KeysType::DUP_KEYS, InvertedIndexStorageFormatPB::V2);
    _run_normal_wiki_test(false, "", 50, 3);
}

TEST_F(IndexCompactionTest, tes_wikipedia_mow_v2_multiple_dest_segments) {
    _build_wiki_tablet(KeysType::UNIQUE_KEYS, InvertedIndexStorageFormatPB::V2);
    _run_normal_wiki_test(false, "", 50, 2);
}

TEST_F(IndexCompactionTest, compressed_rowid_conversion_dup_matches_rebuild) {
    _run_compressed_wiki_test(KeysType::DUP_KEYS);
}

TEST_F(IndexCompactionTest, compressed_rowid_conversion_mow_matches_rebuild) {
    _run_compressed_wiki_test(KeysType::UNIQUE_KEYS);
}

DORIS_TEST_CONFIG(IndexCompactionTest, tes_wikipedia_dup_v2_multiple_src_lucene_segments) {
    config::inverted_index_max_buffered_docs = 100;
}

TEST_F(IndexCompactionTest, tes_wikipedia_dup_v2_multiple_src_lucene_segments) {
    _build_wiki_tablet(KeysType::DUP_KEYS, InvertedIndexStorageFormatPB::V2);
    _run_normal_wiki_test();
}

DORIS_TEST_CONFIG(IndexCompactionTest, tes_wikipedia_mow_v2_multiple_src_lucene_segments) {
    config::inverted_index_max_buffered_docs = 100;
}

TEST_F(IndexCompactionTest, tes_wikipedia_mow_v2_multiple_src_lucene_segments) {
    _build_wiki_tablet(KeysType::UNIQUE_KEYS, InvertedIndexStorageFormatPB::V2);
    _run_normal_wiki_test();
}

DORIS_TEST_CONFIG(IndexCompactionTest, test_inverted_index_ram_dir_disable) {
    config::inverted_index_ram_dir_enable = false;
}

TEST_F(IndexCompactionTest, test_inverted_index_ram_dir_disable) {
    _build_tablet();
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 2);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(1));
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);
    EXPECT_TRUE(st.ok()) << st.to_string();

    const auto& seg_path = output_rowset_index->segment_path(0);
    EXPECT_TRUE(seg_path.has_value()) << seg_path.error();
    auto inverted_index_file_reader_index = IndexCompactionUtils::init_index_file_reader(
            output_rowset_index, seg_path.value(),
            _tablet_schema->get_inverted_index_storage_format());

    auto custom_check_normal = [](const BaseCompaction& compaction,
                                  const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.empty());
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_normal;
    st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, false,
                                             output_rowset_normal, custom_check_normal);
    EXPECT_TRUE(st.ok()) << st.to_string();
    const auto& seg_path_normal = output_rowset_normal->segment_path(0);
    EXPECT_TRUE(seg_path_normal.has_value()) << seg_path_normal.error();
    auto inverted_index_file_reader_normal = IndexCompactionUtils::init_index_file_reader(
            output_rowset_normal, seg_path_normal.value(),
            _tablet_schema->get_inverted_index_storage_format());

    auto dir_idx_compaction = inverted_index_file_reader_index->_open(10001, "");
    EXPECT_TRUE(dir_idx_compaction.has_value()) << dir_idx_compaction.error();
    auto dir_normal_compaction = inverted_index_file_reader_normal->_open(10001, "");
    EXPECT_TRUE(dir_normal_compaction.has_value()) << dir_normal_compaction.error();
    std::ostringstream oss;
    IndexCompactionUtils::check_terms_stats(dir_idx_compaction->get(), oss);
    std::string output = oss.str();
    EXPECT_EQ(output, expected_output);
    oss.str("");
    oss.clear();
    IndexCompactionUtils::check_terms_stats(dir_normal_compaction->get(), oss);
    output = oss.str();
    EXPECT_EQ(output, expected_output);

    st = IndexCompactionUtils::check_idx_file_correctness(dir_idx_compaction->get(),
                                                          dir_normal_compaction->get());
    EXPECT_TRUE(st.ok()) << st.to_string();

    std::map<int, QueryData> query_map = {
            {0, {{"99", "66", "56", "87", "85", "96", "20000"}, {21, 25, 22, 18, 14, 18, 0}}},
            {3, {{"99", "66", "56", "87", "85", "96", "10000"}, {12, 20, 25, 23, 16, 24, 0}}},
            {1, {{"good", "maybe", "great", "null"}, {197, 191, 194, 0}}},
            {2, {{"musicstream.com", "http", "https", "null"}, {191, 799, 1201, 0}}}};
    IndexCompactionUtils::check_meta_and_file(output_rowset_index, _tablet_schema, query_map);
    IndexCompactionUtils::check_meta_and_file(output_rowset_normal, _tablet_schema, query_map);
}

DORIS_TEST_CONFIG(IndexCompactionTest, test_inverted_index_ram_dir_disable_with_debug_point) {
    config::enable_debug_points = true;
    config::inverted_index_ram_dir_enable = false;
}

TEST_F(IndexCompactionTest, test_inverted_index_ram_dir_disable_with_debug_point) {
    _build_tablet();
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_tablet->tablet_path()).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    std::string data_file1 = _current_dir + "/be/test/storage/index/inverted/data/data1.csv";
    std::string data_file2 = _current_dir + "/be/test/storage/index/inverted/data/data2.csv";
    std::vector<std::string> data_files;
    data_files.push_back(data_file1);
    data_files.push_back(data_file2);

    std::vector<RowsetSharedPtr> rowsets(data_files.size());
    auto custom_check_build_rowsets = [](const int32_t& size) { EXPECT_EQ(size, 4); };
    IndexCompactionUtils::build_rowsets<IndexCompactionUtils::DataRow>(
            _data_dir, _tablet_schema, _tablet, _engine_ref, rowsets, data_files, _inc_id,
            custom_check_build_rowsets);

    DebugPoints::instance()->add("compact_column_delete_tmp_path_error");

    auto custom_check_index = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_EQ(compaction._cur_tablet_schema->inverted_indexes().size(), 4);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.size() == 2);
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(1));
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.contains(2));
        EXPECT_TRUE(compaction._output_rowset->num_segments() == 1);
    };

    RowsetSharedPtr output_rowset_index;
    auto st = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                  output_rowset_index, custom_check_index);

    EXPECT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), testing::HasSubstr("compact_column_delete_tmp_path_error"));

    DebugPoints::instance()->remove("compact_column_delete_tmp_path_error");
}

DORIS_TEST_CONFIG(IndexCompactionTest,
                  snii_native_merge_validates_rowids_once_and_matches_raw_rebuild) {
    config::enable_debug_points = true;
}

TEST_F(IndexCompactionTest, snii_native_merge_validates_rowids_once_and_matches_raw_rebuild) {
    constexpr std::string_view kValidationPoint =
            "Compaction::snii_validated_rowid_conversion_created";
    constexpr std::string_view kReaderInitPoint = "Compaction::snii_eligibility_reader_initialized";
    DEFER({
        DebugPoints::instance()->remove(std::string(kValidationPoint));
        DebugPoints::instance()->remove(std::string(kReaderInitPoint));
    });

    _build_snii_multi_index_tablet();
    const std::vector<RowsetSharedPtr> rowsets = _build_snii_source_rowsets();
    size_t validation_count = 0;
    size_t reader_init_count = 0;
    std::function<void()> count_validation = [&validation_count]() { ++validation_count; };
    std::function<void()> count_reader_init = [&reader_init_count]() { ++reader_init_count; };
    DebugPoints::instance()->add_with_callback(std::string(kValidationPoint), count_validation);
    DebugPoints::instance()->add_with_callback(std::string(kReaderInitPoint), count_reader_init);

    auto check_native_merge = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        // SNII classifies per (column, index): both logical indexes of column 1
        // merge natively, and the per-COLUMN set stays empty so the segment
        // writer's V2/V3 skip logic never sees SNII columns.
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.empty());
        EXPECT_EQ(ctx.snii_indexes_to_do_compaction,
                  (std::set<std::pair<int32_t, int64_t>> {{1, 11001}, {1, 11002}}));
        EXPECT_EQ(compaction._output_rowset->num_segments(), 2);
    };
    RowsetSharedPtr native_merge;
    Status status = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                        native_merge, check_native_merge, 1000);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_NE(native_merge, nullptr);
    EXPECT_EQ(validation_count, 1);
    EXPECT_EQ(reader_init_count, rowsets.size());
    DebugPoints::instance()->remove(std::string(kValidationPoint));
    DebugPoints::instance()->remove(std::string(kReaderInitPoint));

    auto check_raw_rebuild = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.empty());
        EXPECT_EQ(compaction._output_rowset->num_segments(), 2);
    };
    RowsetSharedPtr raw_rebuild;
    status = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, false, raw_rebuild,
                                                 check_raw_rebuild, 1000);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_NE(raw_rebuild, nullptr);
    ASSERT_EQ(native_merge->num_segments(), raw_rebuild->num_segments());
    for (uint32_t segment_id = 0; segment_id < native_merge->num_segments(); ++segment_id) {
        EXPECT_EQ(_read_index_file_bytes(native_merge, segment_id),
                  _read_index_file_bytes(raw_rebuild, segment_id));
    }
}

TEST_F(IndexCompactionTest, snii_native_merge_compacts_phrase_and_docs_only_siblings) {
    _build_snii_multi_index_tablet(/*second_supports_phrase=*/false);
    const std::vector<RowsetSharedPtr> rowsets = _build_snii_source_rowsets();
    constexpr int32_t output_segment_start_id = 10;
    auto check_merge = [](const BaseCompaction& compaction, const RowsetWriterContext& ctx) {
        EXPECT_TRUE(ctx.columns_to_do_index_compaction.empty());
        EXPECT_EQ(ctx.snii_indexes_to_do_compaction,
                  (std::set<std::pair<int32_t, int64_t>> {{1, 11001}, {1, 11002}}));
        EXPECT_EQ(compaction._output_rowset->num_segments(), 2);
    };
    RowsetSharedPtr output;
    const Status status =
            IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true, output,
                                                check_merge, 1000, output_segment_start_id);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_NE(output, nullptr);
    std::vector<uint32_t> segment_rows;
    output->rowset_meta()->get_num_segment_rows(&segment_rows);
    ASSERT_EQ(segment_rows.size(), output->num_segments());
    for (uint32_t segment_pos = 0; segment_pos < output->num_segments(); ++segment_pos) {
        const auto segment = output->segment(segment_pos);
        EXPECT_EQ(segment.id(), output_segment_start_id + segment_pos);
        const auto segment_path = segment.path();
        ASSERT_TRUE(segment_path.has_value()) << segment_path.error();
        auto file_reader = IndexCompactionUtils::init_index_file_reader(
                output, segment_path.value(), InvertedIndexStorageFormatPB::SNII);
        for (const TabletIndex* index : _tablet_schema->inverted_indexes()) {
            const auto logical_index = file_reader->open_snii_index(index);
            EXPECT_TRUE(logical_index.has_value()) << logical_index.error();
            EXPECT_EQ(logical_index.value()->stats().doc_count,
                      static_cast<uint64_t>(segment_rows[segment_pos]))
                    << "index " << index->index_id() << " segment " << segment_pos;
        }
    }
    RowsetSharedPtr raw_rebuild;
    const Status rebuild_status = IndexCompactionUtils::do_compaction(
            rowsets, _engine_ref, _tablet, false, raw_rebuild, nullptr, 1000);
    ASSERT_TRUE(rebuild_status.ok()) << rebuild_status;
    ASSERT_NE(raw_rebuild, nullptr);
    ASSERT_EQ(output->num_segments(), raw_rebuild->num_segments());
    for (uint32_t segment_pos = 0; segment_pos < output->num_segments(); ++segment_pos) {
        EXPECT_EQ(_read_index_file_bytes(output, output->segment(segment_pos).id()),
                  _read_index_file_bytes(raw_rebuild, raw_rebuild->segment(segment_pos).id()));
    }
}

DORIS_TEST_CONFIG(IndexCompactionTest,
                  snii_native_merge_aborts_after_partial_destination_creation) {
    config::enable_debug_points = true;
}

TEST_F(IndexCompactionTest, snii_native_merge_aborts_after_partial_destination_creation) {
    constexpr std::string_view kFailurePoint = "Compaction::before_add_snii_destination_session";
    constexpr std::string_view kAbortPoint = "Compaction::snii_destination_session_aborted";
    DEFER({
        DebugPoints::instance()->remove(std::string(kFailurePoint));
        DebugPoints::instance()->remove(std::string(kAbortPoint));
    });

    _build_snii_multi_index_tablet();
    const std::vector<RowsetSharedPtr> rowsets = _build_snii_source_rowsets();
    std::function<void(size_t, Status*)> fail_second_destination = [](size_t destination_ordinal,
                                                                      Status* status) {
        if (destination_ordinal == 1) {
            *status = Status::Error<ErrorCode::INVERTED_INDEX_COMPACTION_ERROR>(
                    "injected SNII destination session failure");
        }
    };
    DebugPoints::instance()->add_with_callback(std::string(kFailurePoint), fail_second_destination);
    size_t abort_count = 0;
    std::function<void(size_t)> count_abort = [&abort_count](size_t) { ++abort_count; };
    DebugPoints::instance()->add_with_callback(std::string(kAbortPoint), count_abort);

    RowsetSharedPtr output;
    const Status status = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                              output, nullptr, 1000);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_COMPACTION_ERROR>());
    EXPECT_THAT(status.to_string(),
                testing::HasSubstr("injected SNII destination session failure"));
    EXPECT_EQ(output, nullptr);
    EXPECT_EQ(abort_count, 1);
    for (const RowsetSharedPtr& rowset : rowsets) {
        EXPECT_FALSE(rowset->is_skip_index_compaction(1));
    }
}

DORIS_TEST_CONFIG(IndexCompactionTest,
                  snii_native_merge_mem_limit_arms_raw_rebuild_without_wrapping) {
    config::enable_debug_points = true;
}

TEST_F(IndexCompactionTest, snii_native_merge_mem_limit_arms_raw_rebuild_without_wrapping) {
    constexpr std::string_view kFailurePoint = "Compaction::before_execute_snii_merge";
    DEFER({ DebugPoints::instance()->remove(std::string(kFailurePoint)); });

    _build_snii_multi_index_tablet();
    const std::vector<RowsetSharedPtr> rowsets = _build_snii_source_rowsets();
    std::function<void(Status*)> inject_mem_limit = [](Status* status) {
        *status = Status::Error<ErrorCode::MEM_LIMIT_EXCEEDED>("injected SNII merge memory limit");
    };
    DebugPoints::instance()->add_with_callback(std::string(kFailurePoint), inject_mem_limit);

    RowsetSharedPtr output;
    const Status status = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                              output, nullptr, 1000);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_THAT(status.to_string(), testing::HasSubstr("injected SNII merge memory limit"));
    EXPECT_EQ(output, nullptr);
    for (const RowsetSharedPtr& rowset : rowsets) {
        EXPECT_TRUE(rowset->is_skip_index_compaction(1));
    }
}

DORIS_TEST_CONFIG(IndexCompactionTest, snii_native_merge_corruption_arms_raw_rebuild_fallback) {
    config::enable_debug_points = true;
}

TEST_F(IndexCompactionTest, snii_native_merge_corruption_arms_raw_rebuild_fallback) {
    constexpr std::string_view kFailurePoint = "Compaction::before_execute_snii_merge";
    DEFER({ DebugPoints::instance()->remove(std::string(kFailurePoint)); });

    _build_snii_multi_index_tablet();
    const std::vector<RowsetSharedPtr> rowsets = _build_snii_source_rowsets();
    std::function<void(Status*)> inject_corruption = [](Status* status) {
        *status = Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>(
                "injected SNII merge corruption");
    };
    DebugPoints::instance()->add_with_callback(std::string(kFailurePoint), inject_corruption);

    RowsetSharedPtr output;
    const Status status = IndexCompactionUtils::do_compaction(rowsets, _engine_ref, _tablet, true,
                                                              output, nullptr, 1000);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>()) << status;
    EXPECT_THAT(status.to_string(), testing::HasSubstr("injected SNII merge corruption"));
    EXPECT_EQ(output, nullptr);
    for (const RowsetSharedPtr& rowset : rowsets) {
        EXPECT_TRUE(rowset->is_skip_index_compaction(1));
    }
}

} // namespace doris
