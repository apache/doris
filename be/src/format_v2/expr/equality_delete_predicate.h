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
#include <span>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "exprs/function_context.h"
#include "exprs/vexpr.h"
#include "format_v2/expr/equality_delete_hash_index.h"

namespace doris {
class RowDescriptor;
class RuntimeState;
class VExprContext;
} // namespace doris

namespace doris::format {

struct EqualityDeleteKeyGuard {
    Status error;
    // Equal instants can share a comparable carrier. A matching non-NULL carrier
    // still requires the precision guard.
    bool compare_carrier = false;

    bool hash_by_nullness() const { return !error.ok() && !compare_carrier; }
};

class EqualityDeletePredicate final : public VExpr {
    ENABLE_FACTORY_CREATOR(EqualityDeletePredicate);

public:
    // A supplied hash index must use this predicate's ordered nullness hash mask.
    EqualityDeletePredicate(
            Block delete_block, std::vector<int> field_ids,
            std::shared_ptr<const EqualityDeleteHashIndex> delete_hash_index = nullptr,
            std::vector<EqualityDeleteKeyGuard> key_guards = {});
    ~EqualityDeletePredicate() override = default;

    Status execute(VExprContext* context, Block* block, int* result_column_id) const override;
    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override;
    Status prepare(RuntimeState* state, const RowDescriptor& desc, VExprContext* context) override;
    Status open(RuntimeState* state, VExprContext* context,
                FunctionContext::FunctionStateScope scope) override;
    void close(VExprContext* context, FunctionContext::FunctionStateScope scope) override;
    std::string debug_string() const override;
    uint64_t get_digest(uint64_t seed) const override { return 0; }
    const std::string& expr_name() const override { return _expr_name; }

    bool has_precision_guards() const { return !_key_guards.empty(); }
    // A guarded match is provisional until every delete predicate has seen the row.
    // Error pointers refer to this expression's immutable key guards.
    Status evaluate_guarded_matches(VExprContext* context, const Block* block,
                                    const IColumn::Filter& keep_filter,
                                    std::span<const Status*> precision_errors,
                                    ColumnPtr& deleted) const;

    // Guarded keys without comparable carriers hash by NULLness. All remaining keys
    // hash by value, including deterministic carriers that may have lost precision.
    static std::shared_ptr<const EqualityDeleteHashIndex> build_hash_index(
            const Block& delete_block, const std::vector<EqualityDeleteKeyGuard>& key_guards = {});

    /**
     * The distinct rows of a key block, by the same equality this predicate matches with.
     *
     * <p>Which is why it lives here rather than beside its caller: a caller that decided for itself when
     * two keys are the same could call two of them equal where this class would not, and the row it then
     * dropped would be a suppression the predicate no longer performs. Building a predicate from the
     * result answers exactly what building it from the input would -- a delete set is a set -- while the
     * hash map it carries, and any cache holding the block, shrink by whatever the duplicates were.
     */
    static Block distinct_rows(const Block& keys);

private:
    static std::vector<uint64_t> _build_hashes(
            const Block& block, const std::vector<EqualityDeleteKeyGuard>& key_guards = {});
    Status _build_data_key_block(VExprContext* context, const Block* block,
                                 const Selector* selector, size_t count,
                                 Block* data_key_block) const;
    template <bool GuardPrecision>
    Status _evaluate_key_block(const Block& data_key_block, ColumnPtr& result_column,
                               const IColumn::Filter* keep_filter = nullptr,
                               std::span<const Status*> precision_errors = {}) const;
    template <bool GuardPrecision>
    bool _equal(const Block& data_block, size_t data_row, size_t delete_row,
                const Status** precision_error) const;

    std::string _expr_name;
    Block _delete_block;
    std::vector<int> _field_ids;
    std::shared_ptr<const EqualityDeleteHashIndex> _delete_hash_index;
    std::vector<EqualityDeleteKeyGuard> _key_guards;
};

} // namespace doris::format
