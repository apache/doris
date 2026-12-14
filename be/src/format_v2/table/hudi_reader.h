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

#include <functional>
#include <memory>
#include <utility>
#include <vector>

#include "format_v2/native_table_reader.h"

namespace doris::format::hudi {

class HudiReader final : public format::NativeTableReader {
public:
    ENABLE_FACTORY_CREATOR(HudiReader);
    ~HudiReader() final = default;

    Status init(format::TableReadOptions&& options) override;
    Status prepare_split(const format::SplitReadOptions& options) override;

#ifdef BE_TEST
    format::TableColumnMappingMode TEST_mapping_mode() const { return mapping_mode(); }
    std::string TEST_parquet_int96_time_zone() const { return parquet_int96_time_zone(); }
    Status TEST_annotate_file_schema(std::vector<format::ColumnDefinition>* file_schema) {
        return annotate_file_schema(file_schema);
    }
#endif

protected:
    Status plan_file_mapping(format::TableFileMappingPlan* plan) override {
        RETURN_IF_ERROR(annotate_file_schema(&plan->schema));
        plan->options.mode = mapping_mode();
        return Status::OK();
    }

    format::TableColumnMappingMode mapping_mode() const;
    std::string parquet_int96_time_zone() const;
    Status annotate_file_schema(std::vector<format::ColumnDefinition>* file_schema);

private:
    static bool annotate_uuid_leaves(const format::ColumnDefinition& table_column,
                                     format::ColumnDefinition* file_column,
                                     format::TableColumnMappingMode mode);
    int64_t _split_schema_id = -1;
};

// Hudi MOR scans can contain both JNI splits that need log-file merge semantics and native
// data-file splits without delta logs in the same SplitSource. FileScannerV2 owns one table reader
// for the scanner lifetime, so this reader keeps native and JNI child readers internally and
// dispatches each split to the matching child reader.
class HudiHybridReader final : public format::TableReaderRuntime {
public:
    ~HudiHybridReader() override = default;

    Status init(format::TableReadOptions&& options) override;
    Status prepare_split(const format::SplitReadOptions& options) override;
    Status build_physical_splits(const FileScanSplit& source_split,
                                 std::vector<FileScanSplit>* splits, bool* was_split) override;
    Status refresh_conjuncts(
            VExprContextSPtrs conjuncts,
            std::optional<uint64_t> condition_cache_digest = std::nullopt,
            bool all_runtime_filters_applied = false,
            std::shared_ptr<const format::PredicateSnapshot> predicate_snapshot = nullptr) override;
    Status get_block(Block* block, bool* eos) override;
    bool current_split_pruned() const override;
    bool current_split_uses_aggregate_pushdown() const override;
    Status abort_split() override;
    Status close() override;
    void set_batch_size(size_t batch_size) override;
    int64_t condition_cache_hit_count() const override;

#ifdef BE_TEST
    void TEST_install_batch_size_children() {
        _native_reader = std::make_unique<format::NativeTableReader>();
        _jni_reader = std::make_unique<format::NativeTableReader>();
    }
    std::pair<size_t, size_t> TEST_child_batch_sizes() const {
        return {static_cast<format::TableReaderRuntime*>(_native_reader.get())->TEST_batch_size(),
                static_cast<format::TableReaderRuntime*>(_jni_reader.get())->TEST_batch_size()};
    }
    void TEST_set_child_condition_cache_hits(int64_t native_hits, int64_t jni_hits) {
        static_cast<format::TableReaderRuntime*>(_native_reader.get())
                ->TEST_set_condition_cache_hit_count(native_hits);
        static_cast<format::TableReaderRuntime*>(_jni_reader.get())
                ->TEST_set_condition_cache_hit_count(jni_hits);
    }
    void TEST_set_child_reader_factories(
            std::function<std::unique_ptr<format::ITableReader>()> native_factory,
            std::function<std::unique_ptr<format::ITableReader>()> jni_factory) {
        _test_native_reader_factory = std::move(native_factory);
        _test_jni_reader_factory = std::move(jni_factory);
    }
#endif

private:
    Status _ensure_current_split_reader(const format::SplitReadOptions& options);
    Status _init_child_reader(format::ITableReader* reader, format::FileFormat file_format);
    Status _clone_conjuncts(VExprContextSPtrs* conjuncts) const;
    static TFileFormatType::type _range_format_type(const TFileScanRangeParams& params,
                                                    const TFileRangeDesc& range);
    static bool _is_jni_split(const TFileScanRangeParams& params, const TFileRangeDesc& range);
    static Status _to_file_format(const TFileScanRangeParams& params, const TFileRangeDesc& range,
                                  format::FileFormat* file_format);

    std::unique_ptr<format::ITableReader> _native_reader; // handle native parquet/orc splits
    std::unique_ptr<format::ITableReader> _jni_reader;    // handle MOR JNI splits
    format::ITableReader* _current_split_reader = nullptr;
#ifdef BE_TEST
    std::function<std::unique_ptr<format::ITableReader>()> _test_native_reader_factory;
    std::function<std::unique_ptr<format::ITableReader>()> _test_jni_reader_factory;
#endif
};

} // namespace doris::format::hudi
