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

// CLucene's conversion warnings must not depend on the unity include order.
#ifdef __clang__
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wconversion"
#endif
#include <CLucene.h>
#ifdef __clang__
#pragma clang diagnostic pop
#endif
#include <gen_cpp/Exprs_types.h>

#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "core/block/block.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_number.h"
#include "core/types.h"
#include "exprs/function/function.h"
#include "exprs/function/search/variant_inverted_index_search.h"
#include "storage/index/index_query_context.h"
#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/query/engine/boolean_query/operator_boolean_query.h"

CL_NS_USE(index)
namespace doris {
class TabletColumn;

using namespace doris::segment_v2;

class IndexExecContext;

class FunctionSearch : public IFunction {
public:
    static constexpr auto name = "search";

    static FunctionPtr create() { return std::make_shared<FunctionSearch>(); }

    String get_name() const override { return name; }

    bool is_variadic() const override { return true; }

    size_t get_number_of_arguments() const override { return 0; }

    // We manage nulls explicitly for index pushdown only.
    bool use_default_implementation_for_nulls() const override { return false; }
    bool is_use_default_implementation_for_constants() const override { return false; }

    bool use_default_implementation_for_constants() const override { return false; }

    DataTypePtr get_return_type_impl(const DataTypes& /*arguments*/) const override {
        return std::make_shared<DataTypeUInt8>();
    }

    Status execute_impl(FunctionContext* /*context*/, Block& /*block*/,
                        const ColumnNumbers& /*arguments*/, uint32_t /*result*/,
                        size_t /*input_rows_count*/) const override;

    bool can_push_down_to_index() const override { return true; }

    Status evaluate_inverted_index(
            const ColumnsWithTypeAndName& arguments,
            const std::vector<IndexFieldNameAndTypePair>& data_type_with_names,
            std::vector<IndexIterator*> iterators, uint32_t num_rows,
            const InvertedIndexAnalyzerCtx* /*analyzer_ctx*/,
            InvertedIndexResultBitmap& bitmap_result) const override;

    Status evaluate_inverted_index_with_search_param(
            const TSearchParam& search_param,
            const std::unordered_map<std::string, IndexFieldNameAndTypePair>& data_type_with_names,
            std::unordered_map<std::string, IndexIterator*> iterators, uint32_t num_rows,
            InvertedIndexResultBitmap& bitmap_result, bool enable_cache = true) const;

    Status evaluate_inverted_index_with_search_param(
            const TSearchParam& search_param,
            const std::unordered_map<std::string, IndexFieldNameAndTypePair>& data_type_with_names,
            std::unordered_map<std::string, IndexIterator*> iterators, uint32_t num_rows,
            InvertedIndexResultBitmap& bitmap_result, bool enable_cache,
            const IndexExecContext* index_exec_ctx, const TabletColumn* nested_column,
            const std::shared_ptr<IndexQueryContext>& index_query_context = nullptr,
            const InvertedIndexAnalyzerCtx* search_analyzer = nullptr) const;

    // Lowers `clause` to the logical IR and compiles it: every leaf goes to the
    // compiler of the index its field resolved to. `binding_key` receives the
    // binding of a leaf clause and stays empty for a compound one.
    Status build_query_recursive(const TSearchClause& clause,
                                 const std::shared_ptr<IndexQueryContext>& context,
                                 FieldReaderResolver& resolver,
                                 inverted_index::query_v2::QueryPtr* out, std::string* binding_key,
                                 const std::string& default_operator, int32_t minimum_should_match,
                                 uint32_t num_rows = 0, bool scoring = true,
                                 const InvertedIndexAnalyzerCtx* search_analyzer = nullptr) const;

    // Pin the query analyzer once for both statistics collection and leaf compilation.
    static std::shared_ptr<const InvertedIndexAnalyzerCtx> bind_search_analyzer(
            const TSearchAnalyzer& binding);

    // The signature of `search_param` in the DSL result cache, empty when it cannot be serialized.
    static std::string dsl_cache_signature(const TSearchParam& search_param,
                                           const IndexQueryContext* context);

#ifdef BE_TEST
    using SingleFlightObserver = void (*)(void*) noexcept;
    // Called when an evaluation leads a shared SEARCH run, before it computes, and when one joins
    // a run another evaluation leads. They are process-wide: a function carries no member data.
    static void set_single_flight_observers_for_test(SingleFlightObserver leader_before_compute,
                                                     SingleFlightObserver follower_joined,
                                                     void* opaque);
#endif

private:
    Status _evaluate_search_param(
            const TSearchParam& search_param,
            const std::unordered_map<std::string, IndexFieldNameAndTypePair>& data_type_with_names,
            std::unordered_map<std::string, IndexIterator*> iterators, uint32_t num_rows,
            InvertedIndexResultBitmap& bitmap_result, bool enable_cache,
            const IndexExecContext* index_exec_ctx, const TabletColumn* nested_column,
            const std::shared_ptr<IndexQueryContext>& index_query_context,
            const InvertedIndexAnalyzerCtx* search_analyzer) const;
};

} // namespace doris
