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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "format_v2/lance/lance_reader_helper.h"
#include "format_v2/lance/lance_reader_profile.h"
#include "format_v2/lance/lance_record_batch_converter.h"
#include "format_v2/lance/lance_search_request.h"
#include "format_v2/table_reader_runtime.h"

struct LanceBatch;
struct LanceDataset;
struct LanceFtsQueryContext;
struct LanceScanner;

namespace doris {
class ShardedKVCache;
}

namespace doris::format::lance {

// A FORMAT_LANCE table reader. Unlike file formats such as Parquet, a Lance split is not a
// physical-file range. It either selects fragments from a fixed snapshot or scans the whole
// latest snapshot, so the dataset is owned by this table reader and each split owns its scanner.
class LanceTableReader final : public TableReaderRuntime {
public:
    ~LanceTableReader() override;

    // Old FEs carry dataset identity in the range; new FEs use common scan parameters.
    // Version zero opens latest for backend-local TVF schema discovery.
    Status fetch_schema(const TFileRangeDesc& range, const TFileScanRangeParams& scan_params,
                        std::vector<std::string>* column_names,
                        std::vector<DataTypePtr>* column_types) const;

    Status init(TableReadOptions&& options) override;
    Status prepare_split(const SplitReadOptions& options) override;
    Status get_block(Block* block, bool* eos) override;
    // Fetch top-level projected columns by native Lance row IDs from one fixed dataset snapshot.
    // Input order and duplicates are preserved by lance-c. Missing rows are rejected because row
    // IDs produced by phase one must still exist in the same snapshot during materialization.
    Status read_by_row_ids(const TFileRangeDesc& range, const std::vector<uint64_t>& row_ids,
                           Block* block);
    Status abort_split() override;
    Status close() override;

private:
    Status _resolve_dataset_key(const TFileRangeDesc& range);
    Status _ensure_dataset_open();
    // Names the opened snapshot in execution errors, since several share one URI or version.
    std::string _snapshot_description() const;
    Status _prepare_fts_query_context();
    Status _open_scanner(const TFileRangeDesc& range, ShardedKVCache* runtime_filter_cache);
    Status _configure_scan_options(LanceScanner* scanner) const;
    Status _configure_split(LanceScanner* scanner, const TLanceFileDesc& split_params);
    Status _configure_normal_scan(LanceScanner* scanner, const TLanceFileDesc& split_params,
                                  const LanceSplit& split) const;
    void _close_scanner();
    void _close_dataset();
    Status _fill_block_from_lance_batch(LanceBatch* batch, Block* block, size_t* rows);

    // Query-level state outlives native callbacks and all splits.
    LanceReaderProfile _lance_profile;
    LanceSearchRequest _search_request;
    LanceRecordBatchConverter _record_batch_converter;

    // One snapshot per reader, shared by scanning and row-ID fetch.
    LanceDatasetKey _dataset_key;
    std::unique_ptr<LanceDataset, LanceDatasetDeleter> _dataset;
    std::unique_ptr<LanceFtsQueryContext, LanceFtsQueryContextDeleter> _fts_query_context;
    std::shared_ptr<arrow::Schema> _dataset_schema;
    // A requested version of zero resolves to a concrete snapshot when the dataset opens.
    int64_t _opened_version = 0;

    // Only the scanner belongs to the current split.
    std::unique_ptr<LanceScanner, LanceScannerDeleter> _scanner;
    size_t _scanner_batch_size = 0;
    bool _eof = false;
};

} // namespace doris::format::lance
