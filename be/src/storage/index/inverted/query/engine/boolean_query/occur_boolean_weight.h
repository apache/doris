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

#include <cstdint>
#include <optional>
#include <variant>
#include <vector>

#include "storage/index/inverted/query/engine/boolean_query/occur.h"
#include "storage/index/inverted/query/engine/score_combiner.h"
#include "storage/index/inverted/query/engine/scorer.h"
#include "storage/index/inverted/query/engine/term_query/term_scorer.h"
#include "storage/index/inverted/query/engine/wand/block_wand.h"
#include "storage/index/inverted/query/engine/weight.h"

namespace doris::segment_v2::inverted_index::query_v2 {

using SpecializedScorer = std::variant<std::vector<TermScorerPtr>, ScorerPtr>;

struct Ignored {};
struct Optional {
    SpecializedScorer scorer;
};
struct Required {
    SpecializedScorer scorer;
};
using CombinationMethod = std::variant<Ignored, Optional, Required>;

struct AllAndEmptyScorerCounts {
    size_t num_all_scorers = 0;
    size_t num_empty_scorers = 0;
};

template <typename ScoreCombinerPtrT>
class OccurBooleanWeight : public Weight {
public:
    OccurBooleanWeight(std::vector<std::pair<Occur, WeightPtr>> sub_weights,
                       std::vector<std::string> binding_keys, size_t minimum_number_should_match,
                       bool enable_scoring, ScoreCombinerPtrT score_combiner);
    ~OccurBooleanWeight() override = default;

    ScorerPtr scorer(const QueryExecutionContext& context) override;
    ScorerPtr scorer(const QueryExecutionContext& context, const std::string& binding_key) override;

    void for_each_pruning(const QueryExecutionContext& context, float threshold,
                          PruningCallback callback) override;
    void for_each_pruning(const QueryExecutionContext& context, const std::string& binding_key,
                          float threshold, PruningCallback callback) override;
    // A row the Boolean does not match is FALSE, even where a clause's field is NULL.
    bool is_two_valued() const override { return true; }

    // Unscored, a Boolean of two or more clauses, one of which lists its rows, lists its own
    // among a set of candidates when it is an OR of SHOULD clauses one match satisfies, or an
    // AND of MUST clauses. It reads its clauses each only on the rows still undecided: those no
    // clause before matched for an OR, those every clause before kept for an AND (see
    // listed_steps for the order).
    bool lists_rows(const QueryExecutionContext& context,
                    const std::string& binding_key) const override;
    std::optional<uint64_t> estimated_cost(const QueryExecutionContext& context,
                                           const std::string& binding_key) const override;
    index_query::TruthSet listed_rows(const QueryExecutionContext& context,
                                      const std::string& binding_key,
                                      const roaring::Roaring* candidates) override;

private:
    // A clause listed_rows reads: through its scorer, or listing its own rows when it has none.
    struct ListedStep {
        size_t clause = 0;
        uint64_t cost = 0;
        ScorerPtr scorer;
    };
    // The clauses listed_rows reads, in order, or none when a clause decides every row: one
    // matching every row for an OR, an empty one for an AND.
    std::optional<std::vector<ListedStep>> listed_steps(const QueryExecutionContext& context,
                                                        const std::string& binding_key,
                                                        bool conjunction);

    // The binding key clause `i` reads its field under.
    const std::string& clause_key(size_t i, const std::string& binding_key) const {
        return _binding_keys[i].empty() ? binding_key : _binding_keys[i];
    }

    std::unordered_map<Occur, std::vector<ScorerPtr>> per_occur_scorers(
            const QueryExecutionContext& context, const std::string& binding_key = {});
    AllAndEmptyScorerCounts remove_and_count_all_and_empty_scorers(std::vector<ScorerPtr>& scorers,
                                                                   bool preserve_all = false);

    template <typename CombinerT>
    SpecializedScorer complex_scorer(const QueryExecutionContext& context, CombinerT combiner,
                                     const std::string& binding_key = {});

    template <typename CombinerT>
    std::optional<CombinationMethod> build_should_opt(std::vector<ScorerPtr>& must_scorers,
                                                      std::vector<ScorerPtr> should_scorers,
                                                      CombinerT combiner, size_t num_all_scorers);

    ScorerPtr effective_must_scorer(std::vector<ScorerPtr> must_scorers,
                                    size_t must_num_all_scorers);

    template <typename CombinerT>
    SpecializedScorer effective_should_scorer_for_union(SpecializedScorer should_scorer,
                                                        size_t should_num_all_scorers,
                                                        CombinerT combiner);

    template <typename CombinerT>
    SpecializedScorer build_positive_opt(CombinationMethod& should_opt,
                                         std::vector<ScorerPtr> must_scorers, CombinerT combiner,
                                         const AllAndEmptyScorerCounts& must_special_counts,
                                         const AllAndEmptyScorerCounts& should_special_counts);

    template <typename CombinerT>
    SpecializedScorer scorer_union(std::vector<ScorerPtr> scorers, CombinerT combiner);
    template <typename CombinerT>
    SpecializedScorer scorer_disjunction(std::vector<ScorerPtr> scorers, CombinerT combiner,
                                         size_t minimum_match_required);

    template <typename CombinerT>
    ScorerPtr into_box_scorer(SpecializedScorer&& specialized, CombinerT combiner);

    ScorerPtr build_exclude_opt(std::vector<ScorerPtr> must_not_scorers);

    std::vector<std::pair<Occur, WeightPtr>> _sub_weights;
    std::vector<std::string> _binding_keys;
    size_t _minimum_number_should_match = 1;
    bool _enable_scoring = false;
    ScoreCombinerPtrT _score_combiner;

    uint32_t _max_doc = 0;
};

template <typename ScoreCombinerPtrT>
void OccurBooleanWeight<ScoreCombinerPtrT>::for_each_pruning(const QueryExecutionContext& context,
                                                             float threshold,
                                                             PruningCallback callback) {
    for_each_pruning(context, {}, threshold, std::move(callback));
}

template <typename ScoreCombinerPtrT>
void OccurBooleanWeight<ScoreCombinerPtrT>::for_each_pruning(const QueryExecutionContext& context,
                                                             const std::string& binding_key,
                                                             float threshold,
                                                             PruningCallback callback) {
    if (_sub_weights.empty()) {
        return;
    }

    _max_doc = context.segment_num_rows;
    auto specialized = complex_scorer(context, _score_combiner, binding_key);

    std::visit(
            [&](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, std::vector<TermScorerPtr>>) {
                    block_wand(std::move(arg), threshold, std::move(callback));
                } else {
                    for_each_pruning_scorer(std::move(arg), threshold, std::move(callback));
                }
            },
            std::move(specialized));
}

/// Instantiated once in occur_boolean_weight.cpp; suppresses per-TU implicit instantiation.
extern template class OccurBooleanWeight<SumCombinerPtr>;
extern template class OccurBooleanWeight<DoNothingCombinerPtr>;

} // namespace doris::segment_v2::inverted_index::query_v2