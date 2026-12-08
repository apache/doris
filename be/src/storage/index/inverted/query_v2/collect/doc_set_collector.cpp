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

#include "storage/index/inverted/query_v2/collect/doc_set_collector.h"

#include "storage/index/inverted/query_v2/collect/multi_segment_util.h"

namespace doris::segment_v2::inverted_index::query_v2 {

// Adds the scorer's rows that are among the candidates, shifted by doc_base. A few candidates
// are reached by seeking the scorer to each of them; many are kept by reading the scorer through.
static void collect_within_candidates(const ScorerPtr& scorer, uint32_t doc_base,
                                      const roaring::Roaring& candidates,
                                      roaring::Roaring* roaring) {
    uint32_t doc = scorer->doc();
    if (candidates.cardinality() * 4 >= scorer->cost()) {
        while (doc != TERMINATED) {
            if (candidates.contains(doc + doc_base)) {
                roaring->add(doc + doc_base);
            }
            doc = scorer->advance();
        }
        return;
    }
    auto it = candidates.begin();
    it.equalorlarger(doc_base);
    while (doc != TERMINATED && it != candidates.end()) {
        const uint32_t target = *it - doc_base;
        if (doc < target) {
            doc = scorer->seek(target);
            if (doc == TERMINATED) {
                break;
            }
        }
        if (doc == target) {
            roaring->add(*it);
            ++it;
        } else {
            it.equalorlarger(doc + doc_base);
        }
    }
}

void collect_single_scorer(const WeightPtr& weight, const QueryExecutionContext& context,
                           const std::string& binding_key,
                           const std::shared_ptr<roaring::Roaring>& roaring,
                           const CollectionSimilarityPtr& similarity, bool enable_scoring,
                           const roaring::Roaring* candidates) {
    auto scorer = weight->scorer(context, binding_key);
    if (!scorer) {
        return;
    }
    if (candidates != nullptr) {
        collect_within_candidates(scorer, 0, *candidates, roaring.get());
        return;
    }

    uint32_t doc = scorer->doc();
    while (doc != TERMINATED) {
        roaring->add(doc);
        if (enable_scoring && similarity) {
            similarity->collect(doc, scorer->score());
        }
        doc = scorer->advance();
    }
}

void collect_multi_segment_doc_set(const WeightPtr& weight, const QueryExecutionContext& context,
                                   const std::string& binding_key,
                                   const std::shared_ptr<roaring::Roaring>& roaring,
                                   const CollectionSimilarityPtr& similarity, bool enable_scoring,
                                   const roaring::Roaring* candidates) {
    // Candidates restrict an unscored collection only; the caller reads its rows within them.
    DCHECK(candidates == nullptr || !enable_scoring);
    if (enable_scoring) {
        candidates = nullptr;
    }
    if (context.readers.empty()) {
        collect_single_scorer(weight, context, binding_key, roaring, similarity, enable_scoring,
                              candidates);
        return;
    }

    for_each_index_segment(
            context, binding_key, [&](const QueryExecutionContext& seg_ctx, uint32_t doc_base) {
                auto scorer = weight->scorer(seg_ctx, binding_key);
                if (!scorer) {
                    return;
                }
                if (candidates != nullptr) {
                    collect_within_candidates(scorer, doc_base, *candidates, roaring.get());
                    return;
                }

                uint32_t doc = scorer->doc();
                while (doc != TERMINATED) {
                    uint32_t global_doc = doc + doc_base;
                    roaring->add(global_doc);
                    if (enable_scoring && similarity) {
                        similarity->collect(global_doc, scorer->score());
                    }
                    doc = scorer->advance();
                }
            });
}

} // namespace doris::segment_v2::inverted_index::query_v2
