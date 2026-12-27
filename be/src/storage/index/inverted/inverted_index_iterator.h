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

#pragma once
#include <unordered_map>
#include <vector>

#include "core/field.h"
#include "storage/index/analyzer_key_matcher.h"
#include "storage/index/index_iterator.h"
#include "storage/index/inverted/inverted_index_parser.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/index/inverted/inverted_index_selector.h"

namespace doris::segment_v2 {

struct InvertedIndexParam {
    std::string column_name;
    DataTypePtr column_type;
    Field query_value;
    InvertedIndexQueryType query_type;
    uint32_t num_rows;
    std::shared_ptr<roaring::Roaring> roaring;
    bool skip_try = false;
    // Pointer to analyzer context (can be nullptr if not needed)
    // Used by FullTextIndexReader for tokenization
    const InvertedIndexAnalyzerCtx* analyzer_ctx = nullptr;
};

// Entry representing an inverted index reader with its type and analyzer key.
// Used by InvertedIndexIterator and AnalyzerKeyMatcher for reader selection.
struct ReaderEntry {
    InvertedIndexReaderType type;
    std::string analyzer_key;
    InvertedIndexReaderPtr reader;
};

class InvertedIndexIterator : public IndexIterator {
public:
    InvertedIndexIterator();
    ~InvertedIndexIterator() override = default;

    void add_reader(InvertedIndexReaderType type, const InvertedIndexReaderPtr& reader);

    // Note: analyzer_ctx is now passed via InvertedIndexParam.analyzer_ctx
    Status read_from_index(const IndexParam& param) override;

    Status read_null_bitmap(InvertedIndexQueryCacheHandle* cache_handle) override;

    [[nodiscard]] Result<bool> has_null() override;

    IndexReaderPtr get_reader(IndexReaderType reader_type) const override;

    [[nodiscard]] Result<InvertedIndexReaderPtr> select_best_reader(
            const DataTypePtr& column_type, InvertedIndexQueryType query_type,
            const std::string& analyzer_key, const std::string& legacy_analyzer_key = "");

    // Selects the reader that answers `query_type` for `analyzer_ctx`, which may be null.
    [[nodiscard]] Result<InvertedIndexReaderPtr> select_reader(
            const DataTypePtr& column_type, InvertedIndexQueryType query_type,
            const InvertedIndexAnalyzerCtx* analyzer_ctx);

    // Returns the reader of one index, or INVERTED_INDEX_BYPASS when the segment lacks it.
    [[nodiscard]] Result<InvertedIndexReaderPtr> select_reader_by_id(int64_t index_id);

    [[nodiscard]] Result<InvertedIndexReaderPtr> select_any_reader();

    // Temporary compatibility for variant fields whose runtime binding has no type.
    [[nodiscard]] Result<InvertedIndexReaderPtr> select_best_reader(
            const std::string& analyzer_key);

private:
    ENABLE_FACTORY_CREATOR(InvertedIndexIterator);

    Status try_read_from_inverted_index(const InvertedIndexReaderPtr& reader,
                                        const std::string& column_name, const Field& query_value,
                                        InvertedIndexQueryType query_type, size_t* count);

    // Normalize analyzer_key to lowercase.
    // Empty input stays empty (means "user did not specify").
    static std::string ensure_normalized_key(const std::string& analyzer_key);

    // THREAD SAFETY: reader metadata and _key_to_entries are populated during initialization
    // phase (via add_reader) and only read during query phase (via read_from_index/select_best_reader).
    // These two phases are guaranteed not to overlap, so no synchronization is needed.
    // Do NOT call add_reader() after any read_from_index() call on the same iterator.
    std::vector<InvertedIndexSelectionCandidate> _selection_candidates;
    std::vector<InvertedIndexReaderPtr> _readers;

    // Index for O(1) lookup by analyzer_key. Maps normalized key to candidate indices.
    // Built incrementally in add_reader().
    InvertedIndexSelectionKeyIndex _key_to_entries;
};

} // namespace doris::segment_v2
