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

#include <memory>
#include <utility>

#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/common/norm_length_sums.h"
#include "storage/index/inverted/snii/reader/logical_index_reader.h"
#include "storage/index/inverted/snii/snii_bkd_searcher.h"

namespace doris::segment_v2 {

struct SniiLogicalReaderCacheValue final : InvertedIndexSearcherCache::CacheValue {
    SniiLogicalReaderCacheValue(std::unique_ptr<::doris::snii::reader::LogicalIndexReader> opened,
                                size_t mem_size, int64_t visit_time,
                                std::shared_ptr<IndexFileReader> file_reader)
            : CacheValue(mem_size, visit_time),
              index_file_reader(std::move(file_reader)),
              reader(std::move(opened)) {}
    // Keeps only the byte reader `opened` reads through. The BM25 statistics open a file reader
    // of their own for each segment, whose container directory lists every logical index of the
    // segment; the cached reader of each field must not keep a copy of it.
    SniiLogicalReaderCacheValue(std::unique_ptr<::doris::snii::reader::LogicalIndexReader> opened,
                                size_t mem_size, int64_t visit_time,
                                std::shared_ptr<::doris::snii::io::FileReader> byte_reader)
            : CacheValue(mem_size, visit_time),
              index_byte_reader(std::move(byte_reader)),
              reader(std::move(opened)) {}

    // What `reader` reads through, one of the two: the query path's segment file reader, or the
    // byte reader alone.
    std::shared_ptr<IndexFileReader> index_file_reader;
    std::shared_ptr<::doris::snii::io::FileReader> index_byte_reader;
    std::unique_ptr<::doris::snii::reader::LogicalIndexReader> reader;
    // The norm length sums merge-on-write BM25 statistics need of the index.
    NormLengthSums norm_length_sums;
};

struct SniiBkdSearcherCacheValue final : InvertedIndexSearcherCache::CacheValue {
    SniiBkdSearcherCacheValue(std::unique_ptr<::doris::snii::bkd::BkdSearcher> opened,
                              size_t mem_size, int64_t visit_time,
                              std::shared_ptr<IndexFileReader> file_reader)
            : CacheValue(mem_size, visit_time),
              index_file_reader(std::move(file_reader)),
              searcher(std::move(opened)) {}

    std::shared_ptr<IndexFileReader> index_file_reader;
    std::unique_ptr<::doris::snii::bkd::BkdSearcher> searcher;
};

} // namespace doris::segment_v2
