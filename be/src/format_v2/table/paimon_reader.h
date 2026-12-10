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
#include <optional>
#include <utility>

#include "format_v2/native_table_reader.h"

namespace doris {
struct DeleteFileDesc;
}
namespace doris::format::paimon {

class PaimonBlobScan;

class PaimonReader final : public format::NativeTableReader {
public:
    ENABLE_FACTORY_CREATOR(PaimonReader);
    PaimonReader();
    ~PaimonReader() final;
    Status init(format::TableReadOptions&& options) override;
    Status prepare_split(const format::SplitReadOptions& options) override;
    Status abort_split() override;
    Status close() override;

#ifdef BE_TEST
    void TEST_set_scan_params(TFileScanRangeParams* params) { _scan_params = params; }
    void TEST_set_projected_columns(std::vector<format::ColumnDefinition> columns) {
        _projected_columns = std::move(columns);
    }
    void TEST_set_format(format::FileFormat format) { _format = format; }
    format::TableColumnMappingMode TEST_mapping_mode() const { return mapping_mode(); }
    Status TEST_annotate_file_schema(std::vector<format::ColumnDefinition>* file_schema) {
        return annotate_file_schema(file_schema);
    }
    Status TEST_customize_file_scan_request(format::FileScanRequest* request) {
        return customize_file_scan_request(request);
    }
    Status TEST_parse_deletion_vector_file(const TTableFormatFileDesc& t_desc, DeleteFileDesc* desc,
                                           bool* has_delete_file) {
        return _parse_deletion_vector_file(t_desc, desc, has_delete_file);
    }
#endif

protected:
    Status plan_file_mapping(format::TableFileMappingPlan* plan) override {
        RETURN_IF_ERROR(annotate_file_schema(&plan->schema));
        plan->options.mode = mapping_mode();
        configure_mapper_options(&plan->options);
        return Status::OK();
    }

    format::TableColumnMappingMode mapping_mode() const;
    Status annotate_file_schema(std::vector<format::ColumnDefinition>* file_schema);
    Status customize_file_scan_request(format::FileScanRequest* file_request) override;
    void configure_mapper_options(format::TableColumnMapperOptions* options) const;
    Status materialize_virtual_columns(Block* table_block) override;

    Status _parse_deletion_vector_file(const TTableFormatFileDesc& t_desc, DeleteFileDesc* desc,
                                       bool* has_delete_file) override;

private:
    const std::string& _data_file_path() const;
    Status _append_row_position_output_column(format::FileScanRequest* request);
    Status _materialize_file_path(Block* table_block, size_t column_idx);
    Status _materialize_row_position(Block* table_block, size_t column_idx);
    bool _need_metadata_columns() const;

    int64_t _split_schema_id = -1;
    size_t _row_position_block_position = 0;
    std::string _original_file_path;
    std::vector<format::LocalColumnIndex> _variant_schema_overrides;
    std::unique_ptr<PaimonBlobScan> _blob_scan;
};

// Paimon scans can contain both native data-file splits and serialized JNI splits in the same
// SplitSource. FileScannerV2 owns one table reader for the scanner lifetime, so this reader keeps
// native and JNI child readers internally and dispatches each split to the matching child reader.
class PaimonHybridReader final : public format::TableReaderRuntime {
public:
    ~PaimonHybridReader() override = default;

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
    bool current_split_uses_metadata_count() const override;
    Status abort_split() override;
    Status close() override;
    void set_batch_size(size_t batch_size) override;
    int64_t condition_cache_hit_count() const override;

#ifdef BE_TEST
    static bool TEST_is_jni_split(const TFileRangeDesc& range) { return _is_jni_split(range); }
    static bool TEST_is_rust_split(const TFileRangeDesc& range) { return _is_rust_split(range); }
    static Status TEST_to_file_format(const TFileRangeDesc& range,
                                      format::FileFormat* file_format) {
        return _to_file_format(range, file_format);
    }
    void TEST_install_batch_size_children() {
        _native_reader = std::make_unique<format::NativeTableReader>();
        _jni_reader = std::make_unique<format::NativeTableReader>();
        _rust_reader = std::make_unique<format::NativeTableReader>();
    }
    std::tuple<size_t, size_t, size_t> TEST_child_batch_sizes() const {
        return {static_cast<format::TableReaderRuntime*>(_native_reader.get())->TEST_batch_size(),
                static_cast<format::TableReaderRuntime*>(_jni_reader.get())->TEST_batch_size(),
                static_cast<format::TableReaderRuntime*>(_rust_reader.get())->TEST_batch_size()};
    }
    void TEST_set_child_condition_cache_hits(int64_t native_hits, int64_t jni_hits,
                                             int64_t rust_hits) {
        static_cast<format::TableReaderRuntime*>(_native_reader.get())
                ->TEST_set_condition_cache_hit_count(native_hits);
        static_cast<format::TableReaderRuntime*>(_jni_reader.get())
                ->TEST_set_condition_cache_hit_count(jni_hits);
        static_cast<format::TableReaderRuntime*>(_rust_reader.get())
                ->TEST_set_condition_cache_hit_count(rust_hits);
    }
    void TEST_set_child_reader_factories(
            std::function<std::unique_ptr<format::ITableReader>()> native_factory,
            std::function<std::unique_ptr<format::ITableReader>()> jni_factory,
            std::function<std::unique_ptr<format::ITableReader>()> rust_factory) {
        _test_native_reader_factory = std::move(native_factory);
        _test_jni_reader_factory = std::move(jni_factory);
        _test_rust_reader_factory = std::move(rust_factory);
    }
#endif

private:
    Status _ensure_current_split_reader(const format::SplitReadOptions& options);
    Status _init_child_reader(format::ITableReader* reader, format::FileFormat file_format);
    Status _clone_conjuncts(VExprContextSPtrs* conjuncts) const;
    static bool _is_jni_split(const TFileRangeDesc& range);
    static bool _is_rust_split(const TFileRangeDesc& range);
    static Status _to_file_format(const TFileRangeDesc& range, format::FileFormat* file_format);

    std::unique_ptr<format::ITableReader> _native_reader; // handle parquet/orc native splits
    std::unique_ptr<format::ITableReader> _jni_reader;    // handle serialized JNI splits
    std::unique_ptr<format::ITableReader> _rust_reader;   // handle serialized rust splits
    format::ITableReader* _current_split_reader = nullptr;
#ifdef BE_TEST
    std::function<std::unique_ptr<format::ITableReader>()> _test_native_reader_factory;
    std::function<std::unique_ptr<format::ITableReader>()> _test_jni_reader_factory;
    std::function<std::unique_ptr<format::ITableReader>()> _test_rust_reader_factory;
#endif
};

} // namespace doris::format::paimon
