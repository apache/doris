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

#include "storage/index/inverted/analysis/gram/gram_extractor.h"

#include <functional>
#include <limits>

#include "common/logging.h"
#include "storage/index/inverted/analysis/scratch.h"

namespace doris::segment_v2::gram {

// The BE storage target enables CMake unity builds (several .cpp files are compiled together,
// see UNITY_BUILD_BATCH_SIZE in be/src/storage/CMakeLists.txt), so every anonymous namespace in
// a batch is merged into one translation unit. A bare anonymous namespace then redefines any
// symbol whose name another file of the same batch happens to reuse (even in a different .cpp),
// and the batching changes as files are added to or removed from the directory, so "this batch
// only holds these files" cannot be assumed for long. Hence the extra named namespace private
// to this file, which isolates this file's anonymous namespace; the symbols inside it still
// have internal linkage (anonymous-namespace semantics are unaffected by a named enclosing
// namespace).
namespace gram_extractor_detail {

namespace {

// Mix each byte pair with splitmix64 to keep sparse boundaries deterministic.
inline uint64_t mix64(uint64_t x) {
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    x ^= x >> 31;
    return x;
}

// Byte length (1/2/3/4) of the UTF-8 sequence starting with lead byte c; an illegal lead byte
// counts as 1.
inline int utf8_len(unsigned char c) {
    if (c < 0x80) {
        return 1;
    }
    if ((c >> 5) == 0x6) {
        return 2;
    }
    if ((c >> 4) == 0xE) {
        return 3;
    }
    if ((c >> 3) == 0x1E) {
        return 4;
    }
    return 1;
}

// Byte length of one valid UTF-8 code point starting at p; a truncated sequence or an invalid
// continuation byte (not 10xxxxxx) counts as illegal and returns 1 (handled as a single byte,
// emitted as a 1-gram).
inline size_t codepoint_len(const char* p, size_t remain) {
    int l = utf8_len((unsigned char)p[0]);
    if (l == 1 || (size_t)l > remain) {
        return 1;
    }
    for (int k = 1; k < l; k++) {
        if (((unsigned char)p[k] & 0xC0) != 0x80) {
            return 1;
        }
    }
    return l;
}

} // namespace

} // namespace gram_extractor_detail

GramExtractor::GramExtractor(const GramScheme& scheme)
        : _scheme(scheme),
          _boundary_threshold(static_cast<uint64_t>(scheme.density_permille) * 65536 / 1000) {}

void GramExtractor::release_oversized() {
    inverted_index::release_oversized_scratch(_folded);
    inverted_index::release_oversized_scratch(_is_boundary_at);
    inverted_index::release_oversized_scratch(_dedupe_slots);
}

void GramExtractor::set_density_permille(uint16_t density_permille) {
    _scheme.density_permille = density_permille;
    _boundary_threshold = static_cast<uint64_t>(density_permille) * 65536 / 1000;
}

uint16_t boundary_hash16(uint8_t a, uint8_t b) {
    const uint64_t key = ((static_cast<uint64_t>(a) << 8) | b) ^ 0x5bd1e995ULL;
    return static_cast<uint16_t>(gram_extractor_detail::mix64(key) & 0xFFFF);
}

bool GramExtractor::is_boundary(uint8_t a, uint8_t b) const {
    return boundary_hash16(a, b) < _boundary_threshold;
}

void GramExtractor::_ascii_segment(std::string_view seg, std::vector<std::string_view>* out) {
    const size_t L = seg.size();
    const size_t n = _scheme.min_len;
    if (L < n) {
        return;
    }
    if (_scheme.mode == GramMode::DENSE) {
        for (size_t i = 0; i + n <= L; i++) {
            // Skip NUL-containing windows; other window boundaries remain unchanged.
            std::string_view g = seg.substr(i, n);
            if (g.find('\0') == std::string_view::npos) {
                out->push_back(g);
            }
        }
        return;
    }
    // SPARSE: content-defined chunking (CDC). Starting at boundary k, extend to the first later
    // boundary j with j+2-k >= min_len, giving gram = [k, j+2); if no such boundary exists
    // within max_len, take the full window [k, k+max_len); if even the full window does not fit
    // (fewer than max_len bytes left before the end), this start position emits nothing.
    const size_t maxlen = _scheme.max_len;
    _is_boundary_at.assign(L, 0);
    for (size_t i = 0; i + 1 < L; i++) {
        _is_boundary_at[i] = is_boundary((uint8_t)seg[i], (uint8_t)seg[i + 1]);
    }
    for (size_t k = 0; k + 1 < L; k++) {
        if (!_is_boundary_at[k]) {
            continue;
        }
        size_t end = 0;
        for (size_t j = k + 1; j + 1 < L && j + 2 - k <= maxlen; j++) {
            if (_is_boundary_at[j] && j + 2 - k >= n) {
                end = j + 2;
                break;
            }
        }
        if (end == 0) {
            if (k + maxlen <= L) {
                end = k + maxlen;
            } else {
                continue;
            }
        }
        // Skip NUL-containing windows without changing chunk boundaries.
        std::string_view g = seg.substr(k, end - k);
        if (g.find('\0') == std::string_view::npos) {
            out->push_back(g);
        }
    }
}

// Keep each gram's first occurrence in output order. Reuse an open-addressed slot
// table to avoid per-row allocations.
void GramExtractor::_dedupe(std::vector<std::string_view>* out) {
    constexpr uint32_t kEmpty = std::numeric_limits<uint32_t>::max();
    const size_t n = out->size();
    if (n < 2) {
        return;
    }
    // A candidate gram is at least one byte long, so n never exceeds the row length, and the row
    // length is an int32_t on the tokenizer path (GramTokenizer::reset). Indices therefore always
    // fit in a uint32_t, and kEmpty can never collide with a real one.
    DCHECK_LT(n, static_cast<size_t>(kEmpty));
    size_t capacity = 8;
    while (capacity < n * 2) {
        capacity <<= 1;
    }
    // assign() on a buffer that is already large enough fills in place; only a row longer than
    // every row before it reallocates.
    _dedupe_slots.assign(capacity, kEmpty);
    const size_t mask = capacity - 1;
    const std::hash<std::string_view> hasher;
    size_t kept = 0;
    for (size_t r = 0; r < n; r++) {
        const std::string_view gram = (*out)[r];
        size_t slot = hasher(gram) & mask;
        while (true) {
            const uint32_t occupant = _dedupe_slots[slot];
            if (occupant == kEmpty) {
                // A slot stores the COMPACTED index, not the read cursor. Since kept <= r, the
                // survivor has already been written to its final position by the time anyone can
                // look it up, so (*out)[occupant] below is always a valid, settled gram -- which
                // is what lets the whole dedupe run in one in-place pass.
                _dedupe_slots[slot] = static_cast<uint32_t>(kept);
                (*out)[kept++] = gram;
                break;
            }
            if ((*out)[occupant] == gram) {
                break; // already seen: drop this occurrence, keep the earlier one
            }
            slot = (slot + 1) & mask;
        }
    }
    out->resize(kept);
}

void GramExtractor::extract(std::string_view value, std::vector<std::string_view>* out) {
    out->clear();
    if (_scheme.lower_case) {
        _folded.assign(value.data(), value.size());
        for (auto& ch : _folded) {
            if (ch >= 'A' && ch <= 'Z') {
                ch = (char)(ch - 'A' + 'a');
            }
        }
        value = _folded;
    }
    size_t i = 0;
    const size_t L = value.size();
    while (i < L) {
        if ((unsigned char)value[i] < 0x80) {
            // ASCII segment: scan forward to the first non-ASCII byte (or the end of the
            // string) and split the whole segment into grams at once.
            size_t j = i;
            while (j < L && (unsigned char)value[j] < 0x80) {
                j++;
            }
            _ascii_segment(value.substr(i, j - i), out);
            i = j;
        } else {
            // Non-ASCII text has no gram postings; row predicates still check candidates.
            i += gram_extractor_detail::codepoint_len(value.data() + i, L - i);
        }
    }
    _dedupe(out);
}

void GramExtractor::grams_of_literal(std::string_view s, std::vector<std::string>* out) {
    std::vector<std::string_view> tmp;
    extract(s, &tmp);
    out->assign(tmp.begin(), tmp.end());
}

} // namespace doris::segment_v2::gram
