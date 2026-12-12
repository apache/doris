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

// Rewrites parts of an SNII container image so that their checksums stay valid while their values
// are wrong, for tests of what the reader must reject.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/snii/common/slice.h"
#include "storage/index/inverted/snii/encoding/byte_sink.h"
#include "storage/index/inverted/snii/encoding/crc32c.h"
#include "storage/index/inverted/snii/format/core_metadata.h"
#include "storage/index/inverted/snii/format/dict_block_directory.h"
#include "storage/index/inverted/snii/format/dict_entry.h"
#include "storage/index/inverted/snii/format/format_constants.h"
#include "storage/index/inverted/snii/format/frq_prelude.h"
#include "storage/index/inverted/snii/format/metadata_blob.h"
#include "storage/index/inverted/snii/format/metadata_directory.h"
#include "storage/index/inverted/snii/format/tail_pointer.h"
#include "storage/index/inverted/snii/reader/logical_index_reader.h"
#include "storage/index/inverted/snii/reader/snii_segment_reader.h"
#include "storage/index/inverted/snii/reader/windowed_posting.h"
#include "storage/index/inverted/snii/snii_query_test_util.h"

namespace doris::snii::snii_test {

// The metadata group of one text index, decoded so that a test can change it.
struct TextIndexMetadata {
    format::LogicalIndexMetadataRef entry;
    format::CoreMetadata core;
    std::vector<uint8_t> sampled_term_index; // the stored blob, written back unchanged
    std::vector<format::BlockRef> blocks;
};

inline Slice image_slice(const std::vector<uint8_t>& image, const format::MetadataBlobRef& ref) {
    return {image.data() + ref.offset, static_cast<size_t>(ref.length)};
}

inline format::MetadataBlobRef append_blob(std::vector<uint8_t>* image,
                                           const std::vector<uint8_t>& bytes) {
    const format::MetadataBlobRef ref {.offset = image->size(), .length = bytes.size()};
    image->insert(image->end(), bytes.begin(), bytes.end());
    return ref;
}

inline Status read_metadata_directory(const std::vector<uint8_t>& image, format::TailPointer* tail,
                                      format::MetadataDirectory* directory) {
    const size_t footer = format::tail_pointer_size();
    RETURN_IF_ERROR(
            format::decode_tail_pointer(Slice(image.data() + image.size() - footer, footer), tail));
    return format::MetadataDirectory::decode(Slice(image.data() + tail->directory_offset,
                                                   static_cast<size_t>(tail->directory_length)),
                                             directory);
}

// Where the metadata groups of a text-only container begin; every section lies before it.
inline Status metadata_area_begin(const std::vector<uint8_t>& image, uint64_t* out) {
    format::TailPointer tail;
    format::MetadataDirectory directory;
    RETURN_IF_ERROR(read_metadata_directory(image, &tail, &directory));
    *out = tail.directory_offset;
    for (const format::LogicalIndexMetadataRef& entry : directory.entries()) {
        *out = std::min(*out, entry.core_metadata.offset);
    }
    return Status::OK();
}

// Writes the metadata area of a text-only container again after `change` edits the decoded
// groups, which it receives in the order they were written. The sections keep their bytes and
// offsets, and `appended` follows them as more section bytes.
inline Status rewrite_metadata(const std::vector<uint8_t>& image,
                               const std::function<void(std::vector<TextIndexMetadata>*)>& change,
                               std::vector<uint8_t>* out,
                               const std::vector<uint8_t>& appended = {}) {
    format::TailPointer tail;
    format::MetadataDirectory directory;
    RETURN_IF_ERROR(read_metadata_directory(image, &tail, &directory));
    uint64_t sections_end = 0;
    RETURN_IF_ERROR(metadata_area_begin(image, &sections_end));

    std::vector<TextIndexMetadata> groups;
    for (const format::LogicalIndexMetadataRef& entry : directory.entries()) {
        TextIndexMetadata group;
        group.entry = entry;
        RETURN_IF_ERROR(
                format::decode_core_metadata(image_slice(image, entry.core_metadata), &group.core));
        const Slice sampled = image_slice(image, entry.sampled_term_index);
        group.sampled_term_index.assign(sampled.data(), sampled.data() + sampled.size());
        std::vector<uint8_t> scratch;
        Slice frame;
        RETURN_IF_ERROR(format::materialize_metadata_blob(
                image_slice(image, entry.dict_block_directory),
                format::SectionType::kDictBlockDirectory,
                format::SectionType::kDictBlockDirectoryZstd, &scratch, &frame));
        format::DictBlockDirectoryReader blocks;
        RETURN_IF_ERROR(format::DictBlockDirectoryReader::open(frame, &blocks));
        group.blocks.resize(blocks.n_blocks());
        for (uint32_t ordinal = 0; ordinal < blocks.n_blocks(); ++ordinal) {
            RETURN_IF_ERROR(blocks.get(ordinal, &group.blocks[ordinal]));
        }
        groups.push_back(std::move(group));
    }
    std::ranges::sort(groups, {}, [](const TextIndexMetadata& group) {
        return group.entry.core_metadata.offset;
    });
    change(&groups);

    out->assign(image.begin(), image.begin() + static_cast<std::ptrdiff_t>(sections_end));
    out->insert(out->end(), appended.begin(), appended.end());
    std::vector<format::LogicalIndexMetadataRef> entries;
    for (const TextIndexMetadata& group : groups) {
        ByteSink core;
        RETURN_IF_ERROR(format::encode_core_metadata(group.core, &core));
        format::DictBlockDirectoryBuilder builder;
        for (const format::BlockRef& block : group.blocks) {
            builder.add(block);
        }
        ByteSink blocks;
        builder.finish(&blocks);
        format::LogicalIndexMetadataRef entry = group.entry;
        entry.core_metadata = append_blob(out, core.buffer());
        entry.sampled_term_index = append_blob(out, group.sampled_term_index);
        entry.dict_block_directory = append_blob(out, blocks.buffer());
        entries.push_back(std::move(entry));
    }
    ByteSink directory_bytes;
    RETURN_IF_ERROR(format::encode_metadata_directory(entries, &directory_bytes));
    const format::TailPointer new_tail {.directory_offset = out->size(),
                                        .directory_length = directory_bytes.size(),
                                        .directory_crc32c = crc32c(directory_bytes.view())};
    append_blob(out, directory_bytes.buffer());
    ByteSink tail_bytes;
    RETURN_IF_ERROR(format::encode_tail_pointer(new_tail, &tail_bytes));
    append_blob(out, tail_bytes.buffer());
    return Status::OK();
}

// Writes the window rows of a windowed term again after `change` edits them, in place and at the
// same size. The prelude checksum leaves the window rows out, so every checksum still passes.
inline Status patch_window_rows(
        std::vector<uint8_t>* image, uint64_t index_id, const std::string& suffix,
        std::string_view term,
        const std::function<Status(std::vector<format::WindowMeta>*)>& change) {
    MemoryFile file;
    RETURN_IF_ERROR(file.append(Slice(*image)));
    reader::SniiSegmentReader segment;
    RETURN_IF_ERROR(reader::SniiSegmentReader::open(&file, &segment));
    reader::LogicalIndexReader index;
    RETURN_IF_ERROR(segment.open_index(index_id, suffix, &index));
    bool found = false;
    format::DictEntry entry;
    uint64_t frq_base = 0;
    uint64_t prx_base = 0;
    RETURN_IF_ERROR(index.lookup(term, &found, &entry, &frq_base, &prx_base));
    if (!found || entry.enc != format::DictEntryEnc::kWindowed) {
        return Status::InternalError("{} is not a windowed term", term);
    }
    uint64_t offset = 0;
    RETURN_IF_ERROR(reader::prelude_abs_offset(index, entry, frq_base, &offset));
    const std::span<uint8_t> original(image->data() + offset,
                                      static_cast<size_t>(entry.prelude_len));
    format::FrqPreludeReader prelude;
    RETURN_IF_ERROR(
            format::FrqPreludeReader::open(Slice(original.data(), original.size()), &prelude));

    format::FrqPreludeColumns columns {
            .has_prx = prelude.has_prx(), .group_size = prelude.group_size_, .windows = {}};
    for (uint32_t window = 0; window < prelude.n_windows(); ++window) {
        format::WindowMeta meta;
        RETURN_IF_ERROR(prelude.window(window, &meta));
        columns.windows.push_back(meta);
    }
    // The rows rebuild to the same bytes, so the patch below changes only what `change` edits.
    ByteSink rebuilt;
    RETURN_IF_ERROR(format::build_frq_prelude(columns, &rebuilt));
    if (!std::ranges::equal(rebuilt.buffer(), original)) {
        return Status::InternalError("the prelude of {} does not rebuild to its bytes", term);
    }
    RETURN_IF_ERROR(change(&columns.windows));
    ByteSink patched;
    RETURN_IF_ERROR(format::build_frq_prelude(columns, &patched));
    if (patched.size() != original.size()) {
        return Status::InternalError("the patched prelude of {} changed its size", term);
    }
    std::ranges::copy(patched.buffer(), original.begin());
    return Status::OK();
}

// Finds the one window of a windowed term that misses rows of its range.
inline Status find_sparse_window(const std::vector<format::WindowMeta>& windows,
                                 std::string_view term, uint32_t* out) {
    std::optional<uint32_t> sparse;
    for (uint32_t window = 0; window < windows.size(); ++window) {
        bool full = false;
        RETURN_IF_ERROR(reader::is_dense_full_window(windows[window], window, &full));
        if (!full) {
            if (sparse.has_value()) {
                return Status::InternalError("{} misses rows in more than one window", term);
            }
            sparse = window;
        }
    }
    if (!sparse.has_value()) {
        return Status::InternalError("{} misses no row", term);
    }
    *out = *sparse;
    return Status::OK();
}

// Raises by one the document count of the one window of a windowed term that misses rows of its
// range, so that window claims a row the term does not hold.
inline Status raise_sparse_window_doc_count(std::vector<uint8_t>* image, uint64_t index_id,
                                            const std::string& suffix, std::string_view term) {
    return patch_window_rows(image, index_id, suffix, term,
                             [term](std::vector<format::WindowMeta>* windows) {
                                 uint32_t sparse = 0;
                                 RETURN_IF_ERROR(find_sparse_window(*windows, term, &sparse));
                                 ++(*windows)[sparse].doc_count;
                                 return Status::OK();
                             });
}

} // namespace doris::snii::snii_test
