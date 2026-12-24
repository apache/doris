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

#include "format_v2/file_reader.h"

#include <sstream>

#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "format_v2/column_mapper.h"
#include "format_v2/predicate_snapshot.h"
#include "io/fs/buffered_reader.h"
#include "io/fs/tracing_file_reader.h"
#include "runtime/runtime_state.h"

namespace doris::format {
Status normalize_projection(LocalColumnIndex* projection) {
    if (projection->children.empty()) {
        return Status::OK();
    }
    if (projection->is_null_only()) {
        return Status::InvalidArgument("Nullability projection cannot select child values");
    }
    auto& children = projection->children;
    // A duplicate would be picked once by schema lookup but twice by positional decoders.
    // The builder merges independent requests. Within one tree each id must be unique.
    if (!std::ranges::is_sorted(children, {}, &LocalColumnIndex::index)) {
        std::ranges::sort(children, {}, &LocalColumnIndex::index);
    }
    int32_t previous = -1;
    for (auto& child : children) {
        if (child.index <= previous) {
            return Status::InvalidArgument("Invalid or repeated projection child {}", child.index);
        }
        previous = child.index;
        RETURN_IF_ERROR(normalize_projection(&child));
    }
    return Status::OK();
}

Status FileReader::open(std::shared_ptr<FileScanRequest> request) {
    // A direct request can bypass the mapper. A single cursor would leave the output slot empty.
    if (!request->non_predicate_positions.empty() &&
        !projection_capabilities().independent_predicate_projection) {
        return Status::NotSupported(
                "File reader cannot decode separate predicate and output slots");
    }
    if (request->row_ids.has_value()) {
        if (!supports_rowid_fetch()) {
            return Status::NotSupported("File reader does not support row-id fetch");
        }
        const auto& row_ids = *request->row_ids;
        if (std::ranges::any_of(row_ids, [](int64_t row_id) { return row_id < 0; }) ||
            std::ranges::adjacent_find(row_ids, std::greater_equal<>()) != row_ids.end()) {
            return Status::InvalidArgument(
                    "Row-id fetch requires non-negative, strictly increasing file row ids");
        }
    }
    // Direct scan requests can bypass FileScanRequestBuilder.
    for (auto* columns : {&request->predicate_columns, &request->non_predicate_columns}) {
        for (auto& projection : *columns) {
            RETURN_IF_ERROR(normalize_projection(&projection));
        }
    }
    _request = std::move(request);
    return Status::OK();
}

Status FileReader::infer_schema(RuntimeState* state, std::vector<ColumnDefinition>* schema) {
    RETURN_IF_ERROR(init(state));
    return get_schema(schema);
}

namespace {

template <typename T, typename Formatter>
std::string join_debug_strings(const std::vector<T>& values, Formatter formatter) {
    std::ostringstream out;
    out << "[";
    for (size_t i = 0; i < values.size(); ++i) {
        if (i > 0) {
            out << ", ";
        }
        out << formatter(values[i]);
    }
    out << "]";
    return out.str();
}

bool contains_lambda_call(const VExprSPtr& expr) {
    if (const auto impl = expr->get_impl()) {
        return contains_lambda_call(impl);
    }
    return expr->node_type() == TExprNodeType::LAMBDA_FUNCTION_CALL_EXPR ||
           std::ranges::any_of(expr->children(), contains_lambda_call);
}

} // namespace

PredicateSnapshot::PredicateSnapshot(VExprContextSPtrs conjuncts)
        : _conjuncts(std::move(conjuncts)),
          _scanner_only(std::ranges::any_of(_conjuncts, [](const auto& conjunct) {
              return contains_lambda_call(conjunct->root());
          })) {}

std::optional<uint64_t> PredicateSnapshot::digest() const {
    std::call_once(_digest_once, [this] {
        // Independent of the optional Condition Cache seed; zero disables adaptive sharing for
        // predicates whose full semantics cannot be represented. Cache that outcome as well.
        uint64_t digest = 0xcbf29ce484222325ULL;
        for (const auto& conjunct : _conjuncts) {
            digest = conjunct->get_digest(digest);
            if (digest == 0) {
                return;
            }
        }
        _digest = digest;
    });
    return _digest;
}

std::string FileScanRequest::debug_string() const {
    std::ostringstream out;
    out << "FileScanRequest{predicate_columns="
        << join_debug_strings(
                   predicate_columns,
                   [](const LocalColumnIndex& projection) { return projection.debug_string(); })
        << ", non_predicate_columns="
        << join_debug_strings(
                   non_predicate_columns,
                   [](const LocalColumnIndex& projection) { return projection.debug_string(); })
        << ", predicate_only_columns="
        << join_debug_strings(
                   predicate_only_columns,
                   [](LocalColumnId column_id) { return std::to_string(column_id.value()); })
        << ", local_positions={";
    size_t position_idx = 0;
    for (const auto& [column_id, block_position] : local_positions) {
        if (position_idx++ > 0) {
            out << ", ";
        }
        out << column_id << ":" << block_position;
    }
    out << "}, non_predicate_positions={";
    position_idx = 0;
    for (const auto& [column_id, block_position] : non_predicate_positions) {
        if (position_idx++ > 0) {
            out << ", ";
        }
        out << column_id << ":" << block_position;
    }
    out << "}, row_ids=";
    if (row_ids.has_value()) {
        out << join_debug_strings(*row_ids, [](int64_t row_id) { return std::to_string(row_id); });
    } else {
        out << "nullopt";
    }
    out << ", conjunct_count=" << conjuncts.size() << ", residual_predicate_columns="
        << join_debug_strings(
                   residual_predicate_columns,
                   [](LocalColumnId column_id) { return std::to_string(column_id.value()); })
        << ", metadata_pruning_safe_conjunct_count=" << metadata_pruning_safe_conjunct_count
        << ", constant_pruning_safe_table_filter_count=" << constant_pruning_safe_table_filter_count
        << ", delete_conjunct_count=" << delete_conjuncts.size() << ", variant_schema_overrides="
        << join_debug_strings(
                   variant_schema_overrides,
                   [](const LocalColumnIndex& projection) { return projection.debug_string(); })
        << ", count_star_placeholder_columns={";
    const char* delimiter = "";
    for (const auto column_id : count_star_placeholder_columns) {
        out << delimiter << column_id.value();
        delimiter = ",";
    }
    out << "}}";
    return out.str();
}

Status FileReader::init(RuntimeState* state) {
    // Concrete readers initialize their counters before starting their lifecycle timers.
    SCOPED_RAW_TIMER(&_reader_statistics.file_reader_create_time);
    ++_reader_statistics.open_file_num;
    io::FileReaderOptions reader_options =
            FileFactory::get_reader_options(state->query_options(), *_file_description);
    _file_reader = DORIS_TRY(io::DelegateReader::create_file_reader(
            _profile, *_system_properties, *_file_description, reader_options,
            io::DelegateReader::AccessMode::RANDOM, _io_ctx));
    // IOContext can be present without file_reader_stats in standalone tests or callers that only
    // need extra IO state. TracingFileReader dereferences the stats pointer on every read, so only
    // wrap the physical reader when stats collection is actually available.
    _tracing_file_reader = _io_ctx && _io_ctx->file_reader_stats
                                   ? std::make_shared<io::TracingFileReader>(
                                             _file_reader, _io_ctx->file_reader_stats)
                                   : _file_reader;
    _eof = false;
    return Status::OK();
}

std::unique_ptr<TableColumnMapper> FileReader::create_column_mapper(
        TableColumnMapperOptions options) const {
    return std::make_unique<TableColumnMapper>(options, projection_capabilities());
}

} // namespace doris::format
