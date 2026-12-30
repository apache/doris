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
#include <utility>
#include <variant>
#include <vector>

#include "storage/index/inverted/common/query_info.h"

// Stores an analyzed query with resolved operators and leaves bound to physical indexes.
// The logical tree is independent of posting formats.
namespace doris::index_query::logical {

// One analyzed token: a term (or several alternative terms) at a position.
using Token = segment_v2::TermInfo;

// The physical index a leaf was bound to. `binding` is the resolver's opaque
// key; it is empty for an unbound leaf.
struct FieldRef {
    std::string name;
    std::string binding;
};

// One dictionary term taken verbatim from a clause value that was not analyzed.
struct Term {
    FieldRef field;
    std::string term;
};

// The analyzed tokens of a clause value, one or more, combined as any-of
// (`require_all` false), all-of, or at least `min_should_match` of them.
// `min_should_match` is 0 when there is no threshold; a single term never has one.
struct TermSet {
    FieldRef field;
    std::vector<std::string> terms;
    bool require_all = false;
    uint32_t min_should_match = 0;
    // Where the terms of each position end in `terms`, set only when a position holds several.
    // Those are alternatives, so all-of and the threshold count positions instead of terms.
    std::vector<size_t> position_ends {};

    // What all-of and the threshold count: the terms of a position, or each term by itself.
    std::vector<std::span<const std::string>> alternatives() const {
        std::vector<std::span<const std::string>> groups;
        if (position_ends.empty()) {
            for (const auto& term : terms) {
                groups.emplace_back(&term, 1);
            }
            return groups;
        }
        size_t begin = 0;
        for (const size_t end : position_ends) {
            groups.emplace_back(std::span(terms).subspan(begin, end - begin));
            begin = end;
        }
        return groups;
    }
};

// Groups alternatives by token position, with slop and ordering rules for phrase matches.
// Prefix and suffix expansion apply to the last and first slots respectively.
struct Phrase {
    FieldRef field;
    std::vector<Token> slots;
    int32_t slop = 0;
    bool ordered = false;
    bool prefix = false;
    bool suffix = false;
};

enum class ExpandKind : uint8_t { kPrefix, kWildcard, kRegexp, kContains };

// Every dictionary term matching `pattern`: a prefix matches the terms that start with it, a glob
// whole terms, a regular expression matches anywhere in a term unless the pattern anchors it, and
// a contains pattern the terms that hold it anywhere. The session caps how many terms a pattern
// expands to, except a contains pattern, which takes every such term.
struct Expand {
    FieldRef field;
    ExpandKind kind = ExpandKind::kWildcard;
    std::string pattern;
};

enum class CompareOp : uint8_t { kEqual };

// A scalar comparison on a non-text index. The value stays a string; the field
// index parses it with the column type it owns.
struct Compare {
    FieldRef field;
    CompareOp op = CompareOp::kEqual;
    std::string value;
};

// Every document whose field is not NULL.
struct Exists {
    FieldRef field;
};

// No document matches and none is UNKNOWN: both formats answer it with an empty bit set.
struct Empty {
    FieldRef field;
};

// UNKNOWN for every document: the field has no usable index in this segment
// (`field.binding` is empty) or its index cannot answer the clause.
struct Unknown {
    FieldRef field;
};

// Every document.
struct All {};

enum class Occur : uint8_t { kMust, kShould, kMustNot };
enum class BoolOp : uint8_t { kAnd, kOr, kNot, kOccur };

struct Node;
using NodePtr = std::shared_ptr<const Node>;

// AND / OR / NOT ignore the per-clause occur (it is kMust); kOccur uses it and
// `min_should_match` counts the kShould clauses that have to match.
struct Bool {
    BoolOp op = BoolOp::kAnd;
    std::vector<std::pair<Occur, NodePtr>> clauses;
    uint32_t min_should_match = 0;
};

struct Node {
    std::variant<Term, TermSet, Phrase, Expand, Compare, Exists, Empty, Unknown, All, Bool> value;

    template <typename T>
    const T* as() const {
        return std::get_if<T>(&value);
    }

    // The field of a leaf; nullptr for Bool and All.
    const FieldRef* field() const {
        return std::visit(
                [](const auto& leaf) -> const FieldRef* {
                    if constexpr (requires { leaf.field; }) {
                        return &leaf.field;
                    } else {
                        return nullptr;
                    }
                },
                value);
    }
};

template <typename T>
NodePtr make_node(T value) {
    return std::make_shared<const Node>(Node {.value = std::move(value)});
}

} // namespace doris::index_query::logical
