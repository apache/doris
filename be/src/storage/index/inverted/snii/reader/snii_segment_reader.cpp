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

#include "storage/index/inverted/snii/reader/snii_segment_reader.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <string_view>
#include <utility>
#include <vector>

#include "storage/index/inverted/snii/encoding/crc32c.h"
#include "storage/index/inverted/snii/format/bootstrap_header.h"
#include "storage/index/inverted/snii/format/core_metadata.h"
#include "storage/index/inverted/snii/format/tail_pointer.h"

namespace doris::snii::reader {
namespace {

Status corrupted(std::string_view message) {
    return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(message);
}

Status read_tail_pointer(io::FileReader* reader, format::TailPointer* tail,
                         uint64_t* footer_offset) {
    const size_t footer_size = format::tail_pointer_size();
    const uint64_t total = reader->size();
    if (total < footer_size) {
        return corrupted("segment: file smaller than tail pointer");
    }
    *footer_offset = total - footer_size;
    std::vector<uint8_t> bytes;
    RETURN_IF_ERROR(reader->read_at(*footer_offset, footer_size, &bytes));
    return format::decode_tail_pointer(Slice(bytes), tail);
}

// Proves Core -> STI -> DBD are adjacent and end at or before directory_offset, so open_index() can
// cover the whole group with one range read. It also bounds core.length + sti.length + dbd.length by
// directory_offset (itself bounded by the file size), which is why open_index() may sum and narrow
// those on-disk 64-bit lengths to size_t without a further overflow check.
Status validate_metadata_group(const format::LogicalIndexMetadataRef& entry,
                               uint64_t directory_offset) {
    const auto& core = entry.core_metadata;
    const auto& sti = entry.sampled_term_index;
    const auto& dbd = entry.dict_block_directory;
    if (core.offset > directory_offset || core.length > directory_offset - core.offset) {
        return corrupted("segment: Core metadata reference is outside metadata area");
    }
    const uint64_t sti_offset = core.offset + core.length;
    if (sti.offset != sti_offset) {
        return corrupted("segment: STI metadata is not adjacent to Core metadata");
    }
    if (sti.length > directory_offset - sti.offset) {
        return corrupted("segment: STI metadata reference is outside metadata area");
    }
    const uint64_t dbd_offset = sti.offset + sti.length;
    if (dbd.offset != dbd_offset) {
        return corrupted("segment: DBD metadata is not adjacent to STI metadata");
    }
    if (dbd.length > directory_offset - dbd.offset) {
        return corrupted("segment: DBD metadata reference is outside metadata area");
    }
    return Status::OK();
}

// Blob entries carry no metadata group; their files must simply live before
// the directory. (Cold files sit in the data area, hot files between the text
// metadata groups and the directory -- the reader only needs the upper bound.)
Status validate_blob_files(const format::LogicalIndexMetadataRef& entry,
                           uint64_t directory_offset) {
    for (const format::NamedBlobFileRef& file : entry.files) {
        if (file.offset > directory_offset || file.length > directory_offset - file.offset) {
            return corrupted("segment: blob file reference is outside the container data area");
        }
    }
    return Status::OK();
}

Status find_metadata_ref(const format::MetadataDirectory& directory, uint64_t index_id,
                         std::string_view suffix, const format::LogicalIndexMetadataRef** out) {
    *out = directory.find(index_id, suffix);
    if (*out == nullptr) {
        return Status::Error<ErrorCode::INVERTED_INDEX_SNII_NOT_FOUND, false>(
                "segment: logical index not found");
    }
    return Status::OK();
}

// Guards a text-only entry point against a blob entry (and vice versa): the
// caller reached the wrong reader for this entry's kind, which is a usage
// error, not corruption.
Status require_inverted(const format::LogicalIndexMetadataRef& entry) {
    if (entry.kind != format::LogicalIndexKind::kInverted) {
        return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, false>(
                "segment: logical index is not a text inverted index");
    }
    return Status::OK();
}

// Blob logical indexes are outside the physical-prefix inherit model: their
// HOT files live inside the metadata area (between the text metadata groups
// and the directory), which a prefix copy does not cover, and their zeroed
// core_metadata offsets would collapse the metadata_area_begin computation.
// A rewrite over such a container must fail loudly BEFORE reading any group,
// whichever keys the caller keeps -- silently dropping or mis-copying an index
// is never acceptable. Lifting this needs a hot-file re-emission step in
// SniiCompoundWriter::inherit (mirroring how metadata groups are re-emitted at
// new offsets).
Status reject_blob_container_for_rewrite(const format::MetadataDirectory& directory) {
    for (const format::LogicalIndexMetadataRef& entry : directory.entries()) {
        if (entry.kind != format::LogicalIndexKind::kInverted) {
            return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, false>(
                    "segment: rewrite snapshot over a container with blob logical indexes is "
                    "not supported");
        }
    }
    return Status::OK();
}

} // namespace

Status SniiSegmentReader::open(io::FileReader* const reader, SniiSegmentReader* const out) {
    if (reader == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: null reader");
    }
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: null out");
    }
    *out = {};

    // The per-segment bootstrap header at offset zero remains an inspect-tool record and is
    // intentionally not read here. The footer validates the exact format version and its own CRC,
    // and it locates the metadata directory. Reading only the file tail avoids an otherwise
    // redundant offset-zero cache block or remote round trip on cold queries. Future incompatible
    // evolution must bump the footer format version rather than rely on a min-reader-version change
    // under a stable format version.
    format::TailPointer tail;
    uint64_t footer_offset = 0;
    RETURN_IF_ERROR(read_tail_pointer(reader, &tail, &footer_offset));
    if (tail.directory_offset > footer_offset ||
        tail.directory_length > footer_offset - tail.directory_offset) {
        return corrupted("segment: metadata directory reference overlaps footer or EOF");
    }
    if (tail.directory_length > static_cast<uint64_t>(std::numeric_limits<int>::max())) {
        return corrupted("segment: metadata directory exceeds protobuf parse limit");
    }
    // The protobuf parse limit above already bounds the length, so narrowing it is safe.
    const auto directory_length = static_cast<size_t>(tail.directory_length);

    std::vector<uint8_t> directory_bytes;
    RETURN_IF_ERROR(reader->read_at(tail.directory_offset, directory_length, &directory_bytes));
    if (crc32c(Slice(directory_bytes)) != tail.directory_crc32c) {
        return corrupted("segment: metadata directory crc32c mismatch");
    }

    format::MetadataDirectory directory;
    RETURN_IF_ERROR(format::MetadataDirectory::decode(Slice(directory_bytes), &directory));
    for (const auto& entry : directory.entries()) {
        if (entry.kind == format::LogicalIndexKind::kInverted) {
            RETURN_IF_ERROR(validate_metadata_group(entry, tail.directory_offset));
        } else {
            RETURN_IF_ERROR(validate_blob_files(entry, tail.directory_offset));
        }
    }

    out->reader_ = reader;
    out->directory_offset_ = tail.directory_offset;
    out->directory_ = std::move(directory);
    return Status::OK();
}

Status SniiSegmentReader::index_exists(uint64_t index_id, std::string_view suffix,
                                       bool* const exists) const {
    if (exists == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: null exists out");
    }
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: not opened");
    }
    *exists = directory_.find(index_id, suffix) != nullptr;
    return Status::OK();
}

Status SniiSegmentReader::open_index(uint64_t index_id, std::string_view suffix,
                                     LogicalIndexReader* const out,
                                     LogicalIndexOpenMode open_mode) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: null index out");
    }
    *out = {};
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: not opened");
    }
    const format::LogicalIndexMetadataRef* entry = nullptr;
    RETURN_IF_ERROR(find_metadata_ref(directory_, index_id, suffix, &entry));
    RETURN_IF_ERROR(require_inverted(*entry));

    // Safe to sum and narrow: open() ran validate_metadata_group on every directory entry.
    const auto core_length = static_cast<size_t>(entry->core_metadata.length);
    const auto sti_length = static_cast<size_t>(entry->sampled_term_index.length);
    const auto dbd_length = static_cast<size_t>(entry->dict_block_directory.length);
    const size_t group_length = core_length + sti_length + dbd_length;
    std::vector<uint8_t> group;
    RETURN_IF_ERROR(reader_->read_at(entry->core_metadata.offset, group_length, &group));
    DORIS_CHECK_EQ(group.size(), group_length);
    const Slice bytes(group);
    return LogicalIndexReader::open(
            reader_, bytes.subslice(0, core_length), bytes.subslice(core_length, sti_length),
            bytes.subslice(core_length + sti_length, dbd_length), out, open_mode);
}

// Loads one kept logical index into *out and extends *physical_prefix_end to
// cover every section it references. Fails -- never silently drops an index --
// on a missing key, a corrupt metadata blob, a section reference outside the
// physical area, or a doc-count disagreement with the segment.
Status SniiSegmentReader::load_inherited_index(const LogicalIndexKey& key,
                                               uint64_t segment_doc_count,
                                               uint64_t metadata_area_begin,
                                               InheritedLogicalIndex* const out,
                                               uint64_t* const physical_prefix_end) const {
    const format::LogicalIndexMetadataRef* entry = nullptr;
    RETURN_IF_ERROR(find_metadata_ref(directory_, key.index_id, key.index_suffix, &entry));

    // Safe to sum and narrow: open() ran validate_metadata_group on every entry.
    out->index_id = entry->index_id;
    out->index_suffix = entry->index_suffix;
    out->dropped_postings = entry->dropped_postings;
    out->core_length = static_cast<size_t>(entry->core_metadata.length);
    out->sampled_term_index_length = static_cast<size_t>(entry->sampled_term_index.length);
    out->dict_block_directory_length = static_cast<size_t>(entry->dict_block_directory.length);
    const size_t group_length =
            out->core_length + out->sampled_term_index_length + out->dict_block_directory_length;
    RETURN_IF_ERROR(
            reader_->read_at(entry->core_metadata.offset, group_length, &out->metadata_group));
    DORIS_CHECK_EQ(out->metadata_group.size(), group_length);

    // Decoding validates the frame crc, so a damaged live index fails the whole
    // rewrite instead of being silently carried over or dropped.
    format::CoreMetadata core;
    RETURN_IF_ERROR(format::decode_core_metadata(
            Slice(out->metadata_group.data(), out->core_length), &core));
    if (core.stats.doc_count != segment_doc_count) {
        return corrupted("segment: inherited logical index doc count disagrees with segment");
    }
    out->section_refs = core.section_refs;
    out->doc_count = core.stats.doc_count;

    for (const format::RegionRef& region :
         {core.section_refs.dict_region, core.section_refs.posting_region, core.section_refs.norms,
          core.section_refs.null_bitmap, core.section_refs.bsbf, core.section_refs.sparse_norms,
          core.section_refs.dict_gram_summary}) {
        if (region.offset > metadata_area_begin ||
            region.length > metadata_area_begin - region.offset) {
            return corrupted("segment: inherited section reference is outside the physical area");
        }
        *physical_prefix_end = std::max(*physical_prefix_end, region.offset + region.length);
    }
    return Status::OK();
}

Status SniiSegmentReader::prepare_rewrite_snapshot(const std::vector<LogicalIndexKey>& keep,
                                                   uint64_t segment_doc_count,
                                                   SniiRewriteSnapshot* const out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: null snapshot out");
    }
    *out = {};
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: not opened");
    }

    RETURN_IF_ERROR(reject_blob_container_for_rewrite(directory_));

    // The query path skips the bootstrap header because the tail already gates the
    // container version. A rewrite copies those bytes into the new container, so it
    // must not carry a header it never checked.
    std::vector<uint8_t> bootstrap_bytes;
    RETURN_IF_ERROR(reader_->read_at(0, format::kBootstrapHeaderSize, &bootstrap_bytes));
    format::BootstrapHeader bootstrap;
    RETURN_IF_ERROR(format::decode_bootstrap_header(Slice(bootstrap_bytes), &bootstrap));

    // Metadata groups follow every physical section, so the first one marks the end
    // of the physical area. Sections must live strictly before it.
    uint64_t metadata_area_begin = directory_offset_;
    for (const auto& entry : directory_.entries()) {
        metadata_area_begin = std::min(metadata_area_begin, entry.core_metadata.offset);
    }

    // The bootstrap header is part of every inherited prefix, even when the kept
    // indexes reference no section at all.
    uint64_t physical_prefix_end = format::kBootstrapHeaderSize;
    std::vector<InheritedLogicalIndex> inherited;
    inherited.reserve(keep.size());
    for (const LogicalIndexKey& key : keep) {
        for (const InheritedLogicalIndex& seen : inherited) {
            if (seen.index_id == key.index_id && seen.index_suffix == key.index_suffix) {
                return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                        "segment: logical index requested twice in one rewrite snapshot");
            }
        }
        InheritedLogicalIndex kept;
        RETURN_IF_ERROR(load_inherited_index(key, segment_doc_count, metadata_area_begin, &kept,
                                             &physical_prefix_end));
        inherited.push_back(std::move(kept));
    }

    out->physical_prefix_end_ = physical_prefix_end;
    out->inherited_ = std::move(inherited);
    return Status::OK();
}

bool SniiSegmentReader::has_blob_index() const {
    return std::any_of(directory_.entries().begin(), directory_.entries().end(),
                       [](const format::LogicalIndexMetadataRef& entry) {
                           return entry.kind != format::LogicalIndexKind::kInverted;
                       });
}

Status SniiSegmentReader::blob_entry(uint64_t index_id, std::string_view suffix,
                                     const format::LogicalIndexMetadataRef** out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: null entry out");
    }
    *out = nullptr;
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: not opened");
    }
    const format::LogicalIndexMetadataRef* entry = nullptr;
    RETURN_IF_ERROR(find_metadata_ref(directory_, index_id, suffix, &entry));
    if (entry->kind == format::LogicalIndexKind::kInverted) {
        return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, false>(
                "segment: logical index is not a blob index");
    }
    *out = entry;
    return Status::OK();
}

Status SniiSegmentReader::section_refs_for_index(uint64_t index_id, std::string_view suffix,
                                                 format::SectionRefs* const out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: null section refs out");
    }
    format::CoreMetadata core;
    RETURN_IF_ERROR(core_metadata_for_index(index_id, suffix, &core));
    *out = core.section_refs;
    return Status::OK();
}

Status SniiSegmentReader::core_metadata_for_index(uint64_t index_id, std::string_view suffix,
                                                  format::CoreMetadata* const out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: null core metadata out");
    }
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("segment: not opened");
    }
    const format::LogicalIndexMetadataRef* entry = nullptr;
    RETURN_IF_ERROR(find_metadata_ref(directory_, index_id, suffix, &entry));
    RETURN_IF_ERROR(require_inverted(*entry));
    std::vector<uint8_t> core_bytes;
    RETURN_IF_ERROR(reader_->read_at(entry->core_metadata.offset, entry->core_metadata.length,
                                     &core_bytes));
    format::CoreMetadata core;
    RETURN_IF_ERROR(format::decode_core_metadata(Slice(core_bytes), &core));
    *out = core;
    return Status::OK();
}

} // namespace doris::snii::reader
