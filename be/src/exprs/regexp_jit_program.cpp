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

#include "exprs/regexp_jit_program.h"

#include <re2/re2.h>
#include <re2/regexp.h>

#include <utility>

namespace doris::regexp_jit {
namespace {

constexpr size_t MAX_OPS = 24;
constexpr int MAX_LITERAL_SIZE = 64;
constexpr int MAX_AST_DEPTH = 8;
constexpr int MAX_OPTIONALS = 4;

bool has_unsupported_flags(re2::Regexp* node) {
    return node->parse_flags() &
           (re2::Regexp::FoldCase | re2::Regexp::NonGreedy | re2::Regexp::Latin1);
}

bool read_literal(re2::Regexp* node, std::string& literal) {
    if (has_unsupported_flags(node)) {
        return false;
    }
    if (node->op() == re2::kRegexpLiteral && node->rune() < 128) {
        literal.push_back(static_cast<char>(node->rune()));
        return true;
    }
    if (node->op() != re2::kRegexpLiteralString || node->nrunes() > MAX_LITERAL_SIZE) {
        return false;
    }
    for (int i = 0; i < node->nrunes(); ++i) {
        if (node->runes()[i] >= 128) {
            return false;
        }
        literal.push_back(static_cast<char>(node->runes()[i]));
    }
    return !literal.empty();
}

bool lower_node(re2::Regexp* node, int depth, int& optionals, std::vector<MatcherOp>& program) {
    if (depth > MAX_AST_DEPTH || program.size() >= MAX_OPS || has_unsupported_flags(node)) {
        return false;
    }

    switch (node->op()) {
    case re2::kRegexpConcat:
        for (int i = 0; i < node->nsub(); ++i) {
            if (!lower_node(node->sub()[i], depth + 1, optionals, program)) {
                return false;
            }
        }
        return true;
    case re2::kRegexpCapture:
        DCHECK_EQ(node->cap(), 1);
        program.push_back({.kind = OpKind::CAPTURE_BEGIN, .literal = {}});
        if (!lower_node(node->sub()[0], depth + 1, optionals, program)) {
            return false;
        }
        program.push_back({.kind = OpKind::CAPTURE_END, .literal = {}});
        return true;
    case re2::kRegexpLiteral:
    case re2::kRegexpLiteralString:
    case re2::kRegexpQuest: {
        const bool optional = node->op() == re2::kRegexpQuest;
        if (optional && ++optionals > MAX_OPTIONALS) {
            return false;
        }
        auto kind = optional ? OpKind::OPTIONAL_LITERAL : OpKind::LITERAL;
        auto* prefix = optional ? node->sub()[0] : node;
        // Keep the literal and the trailing wildcard in the same optional
        // branch. RE2 represents a dot that excludes newline as a character
        // class, which is not eligible for this operation.
        if (optional && prefix->op() == re2::kRegexpConcat && prefix->nsub() == 2 &&
            !has_unsupported_flags(prefix) && prefix->sub()[1]->op() == re2::kRegexpAnyChar &&
            !has_unsupported_flags(prefix->sub()[1])) {
            kind = OpKind::OPTIONAL_LITERAL_THEN_ANY;
            prefix = prefix->sub()[0];
        }
        std::string literal;
        if (!read_literal(prefix, literal)) {
            return false;
        }
        program.push_back({.kind = kind, .literal = std::move(literal)});
        return true;
    }
    case re2::kRegexpPlus: {
        auto* child = node->sub()[0];
        if (child->op() != re2::kRegexpCharClass || has_unsupported_flags(child)) {
            return false;
        }
        auto* ranges = child->cc();
        auto* first = ranges->begin();
        // For example, [^/] spans [0, '.'] and ['0', U+10FFFF]. The single
        // excluded ASCII byte cannot occur inside any valid UTF-8 code point.
        if (ranges->end() - first != 2 || first[0].lo != 0 || first[0].hi >= 127 ||
            first[1].lo != first[0].hi + 2 || first[1].hi != 0x10ffff) {
            return false;
        }
        program.push_back({.kind = OpKind::UNTIL_DELIMITER,
                           .literal = {},
                           .delimiter = static_cast<uint8_t>(first[0].hi + 1)});
        return true;
    }
    default:
        return false;
    }
}

} // namespace

std::vector<MatcherOp> lower_program(const re2::RE2& regexp) {
    if (regexp.NumberOfCapturingGroups() != 1) {
        return {};
    }
    auto* root = regexp.Regexp();
    if (root->op() != re2::kRegexpConcat || root->nsub() < 3 || has_unsupported_flags(root) ||
        root->sub()[0]->op() != re2::kRegexpBeginText ||
        root->sub()[root->nsub() - 1]->op() != re2::kRegexpEndText) {
        return {};
    }

    std::vector<MatcherOp> program;
    int optionals = 0;
    for (int i = 1; i < root->nsub() - 1; ++i) {
        auto* node = root->sub()[i];
        if (i == root->nsub() - 2 && node->op() == re2::kRegexpStar &&
            !has_unsupported_flags(node) && node->sub()[0]->op() == re2::kRegexpAnyChar) {
            // With dot-all, a final .* can consume all remaining valid UTF-8.
            program.push_back({.kind = OpKind::TAIL, .literal = {}});
        } else if (!lower_node(node, 0, optionals, program)) {
            return {};
        }
    }

    bool has_scan = false;
    for (size_t i = 0; i < program.size(); ++i) {
        if (program[i].kind != OpKind::UNTIL_DELIMITER) {
            continue;
        }
        size_t next = i + 1;
        if (next < program.size() && program[next].kind == OpKind::CAPTURE_END) {
            ++next;
        }
        // The next literal must start with the excluded byte. In ([^/]+)/,
        // giving back any consumed byte cannot help the literal '/' match.
        if (next == program.size() || program[next].kind != OpKind::LITERAL ||
            static_cast<uint8_t>(program[next].literal[0]) != program[i].delimiter) {
            return {};
        }
        has_scan = true;
    }
    return has_scan ? std::move(program) : std::vector<MatcherOp> {};
}

} // namespace doris::regexp_jit
