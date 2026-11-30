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

#include "storage/index/inverted/analysis/analyzer/ik/core/CJKSegmenter.h"

namespace doris::segment_v2 {
#include "common/compile_check_begin.h"

CJKSegmenter::CJKSegmenter(const Dictionary& dictionary) : dictionary_(dictionary) {}

void CJKSegmenter::analyze(AnalyzeContext& context) {
    if (context.getCurrentCharType() != CharacterUtil::CHAR_USELESS) {
        // Prioritize processing the prefixes that have already been matched. A hit that is still
        // a prefix moves down to the next kept slot, so the kept hits stay in their order: in
        // ABCD, four Han characters, the hits at D started at A, B and C; BCD leads to no word
        // and is dropped, and the hits from A and C stay first and second.
        size_t kept = 0;
        for (Hit& hit : tmp_hits_) {
            dictionary_.matchWithHit(context.getTypedRuneArray(), context.getCursor(), hit);
            if (hit.isMatch()) {
                Lexeme newLexeme(context.getBufferOffset(), hit.getByteBegin(),
                                 hit.getByteEnd() - hit.getByteBegin(), Lexeme::Type::CNWord,
                                 hit.getCharBegin(), hit.getCharEnd());
                context.addLexeme(newLexeme);
            }
            // A hit that is no longer a prefix, a word that ends here or no word, is dropped.
            if (hit.isPrefix()) {
                tmp_hits_[kept++] = hit;
            }
        }
        tmp_hits_.resize(kept);
        // Perform a single-character match at the current pointer position.
        auto singleCharHit =
                dictionary_.matchInMainDict(context.getTypedRuneArray(), context.getCursor(), 1);
        if (singleCharHit.isMatch()) {
            Lexeme newLexeme(context.getBufferOffset(), context.getCurrentCharOffset(),
                             context.getCurrentCharLen(), Lexeme::Type::CNChar,
                             singleCharHit.getCharBegin(), singleCharHit.getCharEnd());
            context.addLexeme(newLexeme);
        }
        if (singleCharHit.isPrefix()) {
            tmp_hits_.push_back(singleCharHit);
        }
    } else {
        tmp_hits_.clear();
    }

    if (context.isBufferConsumed()) {
        tmp_hits_.clear();
    }

    if (tmp_hits_.empty()) {
        context.unlockBuffer(CJKSegmenter::SEGMENTER_TYPE);
    } else {
        context.lockBuffer(CJKSegmenter::SEGMENTER_TYPE);
    }
}

void CJKSegmenter::reset() {
    tmp_hits_.clear();
}

#include "common/compile_check_end.h"
} // namespace doris::segment_v2
