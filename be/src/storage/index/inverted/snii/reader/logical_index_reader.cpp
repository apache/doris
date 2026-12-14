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

#include "storage/index/inverted/snii/reader/logical_index_reader.h"

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <future>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <roaring/roaring.hh>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/compiler_util.h"
#include "runtime/thread_context.h"
#include "storage/index/inverted/snii/encoding/crc32c.h"
#include "storage/index/inverted/snii/encoding/zstd_codec.h"
#include "storage/index/inverted/snii/format/dict_block.h"
#include "storage/index/inverted/snii/format/dict_block_directory.h"
#include "storage/index/inverted/snii/format/dict_gram_summary.h"
#include "storage/index/inverted/snii/format/metadata_blob.h"
#include "storage/index/inverted/snii/format/norms_pod.h"
#include "storage/index/inverted/snii/format/null_bitmap.h"
#include "storage/index/inverted/snii/io/batch_range_fetcher.h"
#include "storage/index/inverted/snii/reader/dict_block_cache.h"

namespace doris::snii::reader {

struct LogicalIndexReader::NormsCacheState {
    struct Data {
        // The dense section as read, or the sparse norms expanded to one byte per row.
        std::vector<uint8_t> bytes;
        format::NormsPodReader reader;
    };

    std::mutex mutex;
    std::unique_ptr<Data> ready;
    std::shared_future<Status> in_flight;
};

// Exact lookup results of an on-demand dictionary, least recently used last.
struct LogicalIndexReader::TermLookupCache {
    using Kept = std::pair<std::string, BatchLookupResult>;

    std::mutex mutex;
    std::list<Kept> order;
    std::unordered_map<std::string_view, std::list<Kept>::iterator> index;
};

using format::BlockRef;
using format::bsbf_hash;
using format::DictBlockDirectoryReader;
using format::DictBlockReader;
using format::DictEntry;
using format::IndexTier;
using format::kBsbfBytesPerBlock;
using format::kBsbfHeaderSize;
using format::RegionRef;
using format::SampledTermIndexReader;

namespace {
constexpr uint64_t kMaxDictBlockUncompBytes = 256ULL * 1024 * 1024;
constexpr uint64_t kDefaultDictResidentMaxBytes = 256ULL * 1024;
constexpr size_t kMaxDictLookupBatchRuns = 16;
constexpr uint64_t kMaxDictLookupBatchBytes = 4ULL * 1024 * 1024;
// Conservatively covers make_shared's control block and allocator bookkeeping
// for the state/data/vector allocations. The loaded norms bytes are charged
// separately: a dense section at its validated length, sparse norms at one
// byte per row, the size they are expanded to.
constexpr size_t kNormsAllocationOverheadCharge = 128;

// Charges bytes held in plain allocations to the current task until it goes away.
class TaskMemoryCharge {
public:
    TaskMemoryCharge() = default;
    explicit TaskMemoryCharge(int64_t bytes) { charge(bytes); }
    TaskMemoryCharge(const TaskMemoryCharge&) = delete;
    TaskMemoryCharge& operator=(const TaskMemoryCharge&) = delete;
    ~TaskMemoryCharge() { RELEASE_THREAD_MEM_TRACKER(_bytes); }

    void charge(int64_t bytes) {
        DCHECK_EQ(_bytes, 0);
        _bytes = bytes;
        CONSUME_THREAD_MEM_TRACKER(_bytes);
    }

private:
    int64_t _bytes = 0;
};

// The term lookup cache keeps at most this many terms per reader, each at most this long and with
// at most this many bytes of inline postings, so its footprint has a fixed bound.
constexpr size_t kTermLookupCacheTerms = 32;
constexpr size_t kTermLookupMaxTermBytes = 64;
constexpr size_t kTermLookupMaxInlineBytes = 256;
// One kept term at those bounds: its list node (links and the key/result pair), its hash node and
// bucket, the heap of the key and of the entry's term, the inline postings, and allocator
// bookkeeping for each of those allocations.
constexpr size_t kTermLookupEntryCharge =
        sizeof(std::pair<std::string, LogicalIndexReader::BatchLookupResult>) + 2 * sizeof(void*) +
        64 + 2 * (kTermLookupMaxTermBytes + 1) + kTermLookupMaxInlineBytes + 6 * 16;

#ifdef BE_TEST
// Blocks opened by prefix walks, for tests only (see prefix_walk_block_count). Relaxed atomic:
// never a sync point.
std::atomic<uint64_t>& prefix_walk_block_atomic() {
    static std::atomic<uint64_t> counter {0};
    return counter;
}
#endif

// L0/L1 tiering threshold (bytes). Defaults to kBsbfResidentMaxBytes; the env
// SNII_BSBF_RESIDENT_MAX overrides it for tuning and for exercising the
// on-demand L1 path in tests without a 250K-term corpus. Read fresh each open.
uint64_t bsbf_resident_max_bytes() {
    const char* s = std::getenv("SNII_BSBF_RESIDENT_MAX");
    if (s != nullptr) {
        char* end = nullptr;
        const unsigned long long v = std::strtoull(s, &end, 10);
        if (end != s) {
            return v;
        }
    }
    return format::kBsbfResidentMaxBytes;
}

uint64_t dict_resident_max_bytes() {
    const char* s = std::getenv("SNII_DICT_RESIDENT_MAX");
    if (s != nullptr) {
        char* end = nullptr;
        const unsigned long long v = std::strtoull(s, &end, 10);
        if (end != s) {
            return v;
        }
    }
    return kDefaultDictResidentMaxBytes;
}

Status checked_size(uint64_t value, const char* error, size_t* out) {
    if (value > std::numeric_limits<size_t>::max()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(error);
    }
    *out = static_cast<size_t>(value);
    return Status::OK();
}

Status validate_norms_region(io::FileReader* reader, const RegionRef& norms, uint64_t doc_count,
                             size_t* length) {
    *length = 0;
    if (norms.length == 0) {
        return Status::OK();
    }
    const uint64_t file_size = reader->size();
    if (norms.offset > file_size || norms.length > file_size - norms.offset) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: norms region past end of file");
    }
    if (doc_count > std::numeric_limits<uint32_t>::max()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: norms doc count exceeds uint32");
    }
    if (norms.length != format::NormsPodWriter::dense_section_size(doc_count)) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: norms region length mismatch");
    }
    if (norms.length > std::numeric_limits<size_t>::max()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: norms region exceeds cache charge bounds");
    }
    *length = static_cast<size_t>(norms.length);
    return Status::OK();
}

// Opening an index reads no norm bytes, so this checks only what the core metadata fixes: a sparse
// section holds one byte per non-NULL row, or one byte that all of them share.
Status validate_sparse_norms_region(io::FileReader* reader, const RegionRef& norms,
                                    uint64_t doc_count, uint64_t null_count) {
    if (norms.length == 0) {
        return Status::OK();
    }
    const uint64_t file_size = reader->size();
    if (norms.offset > file_size || norms.length > file_size - norms.offset) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: sparse norms region past end of file");
    }
    if (doc_count > std::numeric_limits<uint32_t>::max() || null_count > doc_count) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: sparse norms doc count {} with {} NULL rows", doc_count,
                null_count);
    }
    const uint64_t value_count = doc_count - null_count;
    const bool one_byte_per_row = norms.length == format::NormsPodWriter::sparse_section_size(
                                                          doc_count, value_count, false);
    const bool shared_byte =
            value_count != 0 && norms.length == format::NormsPodWriter::sparse_section_size(
                                                        doc_count, value_count, true);
    if (!one_byte_per_row && !shared_byte) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: sparse norms region length mismatch");
    }
    return Status::OK();
}

Status dict_block_memory_bytes(const BlockRef& ref, uint64_t* out) {
    if ((ref.flags & format::block_ref_flags::kZstd) == 0) {
        *out = ref.length;
        return Status::OK();
    }
    if (ref.uncomp_len == 0 || ref.uncomp_len > kMaxDictBlockUncompBytes) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict block: zstd uncomp_len out of range");
    }
    *out = ref.uncomp_len;
    return Status::OK();
}

Status checked_memory_add(uint64_t lhs, uint64_t rhs, const char* message, uint64_t* out) {
    if (rhs > std::numeric_limits<uint64_t>::max() - lhs) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(message);
    }
    *out = lhs + rhs;
    return Status::OK();
}

Status checked_memory_mul(uint64_t lhs, uint64_t rhs, const char* message, uint64_t* out) {
    if (lhs != 0 && rhs > std::numeric_limits<uint64_t>::max() / lhs) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(message);
    }
    *out = lhs * rhs;
    return Status::OK();
}

// Decompresses a zstd dict block from its on-disk bytes into *out.
Status zstd_decompress_dict_block(Slice on_disk, const BlockRef& ref, std::vector<uint8_t>* out) {
    uint64_t memory_bytes = 0;
    RETURN_IF_ERROR(dict_block_memory_bytes(ref, &memory_bytes));
    size_t uncomp_len = 0;
    RETURN_IF_ERROR(
            checked_size(memory_bytes, "dict block: zstd length out of range", &uncomp_len));
    return zstd_decompress(on_disk, uncomp_len, out);
}

// Materializes the usable (uncompressed) bytes of a dict block from a view over
// its on-disk bytes -- a raw block is copied, a zstd block is decompressed. Used
// by the resident single-range path, where on_disk is a sub-slice of the shared
// region buffer (so a raw block must be copied, not aliased).
Status decompress_dict_block_payload(Slice on_disk, const BlockRef& ref,
                                     std::vector<uint8_t>* out) {
    if ((ref.flags & format::block_ref_flags::kZstd) == 0) {
        out->assign(on_disk.data(), on_disk.data() + on_disk.size());
        return Status::OK();
    }
    return zstd_decompress_dict_block(on_disk, ref, out);
}

Status read_dict_block_bytes(io::FileReader* reader, const BlockRef& ref,
                             std::vector<uint8_t>* out) {
    size_t read_len = 0;
    RETURN_IF_ERROR(checked_size(ref.length, "dict block: on-disk length out of range", &read_len));

    std::vector<uint8_t> block_bytes;
    RETURN_IF_ERROR(reader->read_at(ref.offset, read_len, &block_bytes));
    if (block_bytes.size() != read_len) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict block: short read");
    }

    // Raw on-demand block: move the freshly read buffer in (no copy).
    if ((ref.flags & format::block_ref_flags::kZstd) == 0) {
        *out = std::move(block_bytes);
        return Status::OK();
    }
    return zstd_decompress_dict_block(Slice(block_bytes), ref, out);
}

Status open_dict_block(io::FileReader* reader, const BlockRef& ref, IndexTier tier,
                       bool has_positions, std::vector<uint8_t>* bytes, DictBlockReader* out) {
    RETURN_IF_ERROR(read_dict_block_bytes(reader, ref, bytes));
    return DictBlockReader::open(Slice(*bytes), tier, has_positions, out);
}

// Validates that block `ref` lies fully within dict_region and returns its byte
// range relative to the start of the region. Defends the single-range resident
// read against a corrupt directory ref (offset before the region, or a range
// that runs past it) before it is used to index the region buffer.
Status slice_dict_block_in_region(const BlockRef& ref, const RegionRef& dict_region,
                                  size_t region_len, size_t* rel_off, size_t* len) {
    if (ref.offset < dict_region.offset) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict block: ref before dict region");
    }
    size_t rel = 0;
    size_t block_len = 0;
    RETURN_IF_ERROR(
            checked_size(ref.offset - dict_region.offset, "dict block: ref offset OOR", &rel));
    RETURN_IF_ERROR(checked_size(ref.length, "dict block: ref length OOR", &block_len));
    if (rel > region_len || block_len > region_len - rel) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict block: ref past dict region");
    }
    *rel_off = rel;
    *len = block_len;
    return Status::OK();
}

// A directory ref outside the dict region reads another index's block, and lookups answer from it.
// The refs ascend without overlap, so the first and the last block bound them all.
Status check_dict_blocks_in_region(const DictBlockDirectoryReader& dbd,
                                   const RegionRef& dict_region) {
    // An index without terms has no blocks.
    if (dbd.n_blocks() == 0) {
        return Status::OK();
    }
    BlockRef first {};
    BlockRef last {};
    RETURN_IF_ERROR(dbd.get(0, &first));
    RETURN_IF_ERROR(dbd.get(dbd.n_blocks() - 1, &last));
    // Neither end wraps: the directory bounds its refs and the region lies in the physical area.
    if (first.offset < dict_region.offset ||
        last.offset + last.length > dict_region.offset + dict_region.length) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: dict block outside the dict region");
    }
    return Status::OK();
}
} // namespace

Status check_section_refs(const format::SectionRefs& sections, uint64_t sections_end) {
    for (const RegionRef& section :
         {sections.dict_region, sections.posting_region, sections.norms, sections.null_bitmap,
          sections.bsbf, sections.sparse_norms, sections.dict_gram_summary}) {
        if (section.offset > sections_end || section.length > sections_end - section.offset) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                    "logical_index: section reference is outside the physical area");
        }
    }
    return Status::OK();
}

Status LogicalIndexReader::check_dict_block(uint32_t ordinal, const BlockRef& ref,
                                            const DictBlockReader& block) const {
    if (block.n_entries() != ref.n_entries || !block.first_term_is(sti_.sample_term(ordinal))) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: dict block {} is not the block its directory entry names", ordinal);
    }
    return Status::OK();
}

Status LogicalIndexReader::resolve_batch_lookup_entries(
        const std::vector<std::string>& terms, const std::vector<BatchLookupCandidate>& candidates,
        const BatchLookupGroup& group, const DictBlockReader& block_reader,
        std::vector<LogicalIndexReader::BatchLookupResult>* results) {
    for (size_t i = group.begin; i < group.end; ++i) {
        const size_t term_index = candidates[i].term_index;
        auto& result = (*results)[term_index];
        RETURN_IF_ERROR(block_reader.find_term(terms[term_index], &result.found, &result.entry));
        if (result.found) {
            result.frq_base = block_reader.frq_base();
            result.prx_base = block_reader.prx_base();
        }
    }
    return Status::OK();
}

Status LogicalIndexReader::load_resident_dict_blocks() {
    resident_dict_blocks_.clear();

    const uint64_t max_bytes = dict_resident_max_bytes();
    if (max_bytes == 0 || dbd_.n_blocks() == 0) {
        return Status::OK();
    }

    uint64_t total_bytes = 0;
    for (uint32_t ord = 0; ord < dbd_.n_blocks(); ++ord) {
        BlockRef ref {};
        RETURN_IF_ERROR(dbd_.get(ord, &ref));
        uint64_t block_bytes = 0;
        RETURN_IF_ERROR(dict_block_memory_bytes(ref, &block_bytes));
        if (block_bytes > max_bytes - total_bytes) {
            return Status::OK();
        }
        total_bytes += block_bytes;
    }

    // The resident blocks are physically contiguous within dict_region, so read
    // the whole region in a SINGLE range read (was one read_at per block -> up to
    // ~4 serial S3 rounds on a cold open) and decode each block from a sub-slice.
    // The region buffer is <= the resident byte cap (<=256KB) and freed on return;
    // each ResidentDictBlock keeps its own decoded copy.
    const RegionRef& dict_region = section_refs().dict_region;
    size_t region_len = 0;
    RETURN_IF_ERROR(
            checked_size(dict_region.length, "dict region: length out of range", &region_len));
    std::vector<uint8_t> region;
    RETURN_IF_ERROR(reader_->read_at(dict_region.offset, region_len, &region));
    if (region.size() != region_len) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict region: short read");
    }

    resident_dict_blocks_.reserve(dbd_.n_blocks());
    for (uint32_t ord = 0; ord < dbd_.n_blocks(); ++ord) {
        BlockRef ref {};
        RETURN_IF_ERROR(dbd_.get(ord, &ref));
        size_t rel_off = 0;
        size_t block_len = 0;
        RETURN_IF_ERROR(
                slice_dict_block_in_region(ref, dict_region, region_len, &rel_off, &block_len));
        const Slice on_disk(region.data() + rel_off, block_len);
        ResidentDictBlock block;
        RETURN_IF_ERROR(decompress_dict_block_payload(on_disk, ref, &block.bytes));
        RETURN_IF_ERROR(
                DictBlockReader::open(Slice(block.bytes), tier_, has_positions_, &block.reader));
        RETURN_IF_ERROR(check_dict_block(ord, ref, block.reader));
        resident_dict_blocks_.push_back(std::move(block));
    }
    return Status::OK();
}

Status LogicalIndexReader::dict_block_reader_for_ordinal(
        uint32_t ordinal, DictBlockCache* cache, std::shared_ptr<const DecodedDictBlock>* pin,
        const DictBlockReader** out) const {
    pin->reset();
    if (!resident_dict_blocks_.empty()) {
        if (resident_dict_blocks_.size() != dbd_.n_blocks() ||
            ordinal >= resident_dict_blocks_.size()) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                    "logical_index: incomplete resident dict");
        }
        // Resident blocks live for the reader lifetime: no pin needed.
        *out = &resident_dict_blocks_[ordinal].reader;
        return Status::OK();
    }

    // On-demand: decode into a heap-allocated DecodedDictBlock held by *pin so the
    // reader's Slice never dangles. The loader (file read + optional zstd + CRC +
    // anchor parse) runs OUTSIDE any cache bookkeeping; on a cache hit it is not
    // called, so a block shared by several terms of one query decodes only once.
    DictBlockCache::Loader loader = [&](std::shared_ptr<const DecodedDictBlock>* slot) -> Status {
        BlockRef ref {};
        RETURN_IF_ERROR(dbd_.get(ordinal, &ref));
        auto block = std::make_shared<DecodedDictBlock>();
        RETURN_IF_ERROR(open_dict_block(reader_, ref, tier_, has_positions_, &block->bytes,
                                        &block->reader));
        RETURN_IF_ERROR(check_dict_block(ordinal, ref, block->reader));
        *slot = std::move(block);
        return Status::OK();
    };
    if (cache != nullptr) {
        RETURN_IF_ERROR(cache->get_or_load(ordinal, loader, pin));
    } else {
        RETURN_IF_ERROR(loader(pin));
    }
    *out = &(*pin)->reader;
    return Status::OK();
}

Status LogicalIndexReader::load_resident_bsbf() {
    // Load and use the bloom filter only when it fits the resident metadata cap. Larger filters are skipped so cold lookups proceed directly through the sampled term index and DICT blocks.
    const RegionRef& bsbf = core_.section_refs.bsbf;
    if (open_mode_ != LogicalIndexOpenMode::kQuery || bsbf.length == 0 ||
        bsbf.length > bsbf_resident_max_bytes()) {
        return Status::OK();
    }
    if (bsbf.length <= kBsbfHeaderSize) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: bsbf section too small");
    }
    const uint64_t num_bytes = bsbf.length - kBsbfHeaderSize;
    std::vector<uint8_t> head;
    RETURN_IF_ERROR(reader_->read_at(bsbf.offset, bsbf.length, &head));
    if (head.size() < bsbf.length) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: short bsbf resident read");
    }
    RETURN_IF_ERROR(format::BsbfHeader::parse(Slice(head.data(), kBsbfHeaderSize), bsbf.offset,
                                              &bsbf_header_));
    // Cross-check the header geometry against the section ref.
    if (bsbf_header_.num_bytes != num_bytes) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: bsbf header/section size mismatch");
    }
    const Slice bitset(head.data() + kBsbfHeaderSize, bsbf_header_.num_bytes);
    if (crc32c(bitset) != bsbf_header_.bitset_crc) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: bsbf bitset crc mismatch");
    }
    bsbf_resident_bitset_.assign(bitset.data(), bitset.data() + bitset.size());
    has_bsbf_ = true;
    bsbf_resident_ = true;
    return Status::OK();
}

Status LogicalIndexReader::open(io::FileReader* file_reader, Slice core_frame, Slice sti_blob,
                                Slice dbd_blob, uint64_t sections_end, LogicalIndexReader* out,
                                LogicalIndexOpenMode open_mode) {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: null out");
    }
    *out = LogicalIndexReader {};
    if (file_reader == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: null file reader");
    }
    if (core_frame.empty() || sti_blob.empty() || dbd_blob.empty()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: empty mandatory metadata blob");
    }

    LogicalIndexReader candidate;
    candidate.reader_ = file_reader;
    candidate.open_mode_ = open_mode;
    RETURN_IF_ERROR(format::decode_core_metadata(core_frame, &candidate.core_));
    RETURN_IF_ERROR(check_section_refs(candidate.core_.section_refs, sections_end));
    candidate.tier_ = format::tier_of(candidate.core_.index_config);
    candidate.has_positions_ = format::has_positions(candidate.core_.index_config);
    size_t norms_length = 0;
    RETURN_IF_ERROR(validate_norms_region(file_reader, candidate.core_.section_refs.norms,
                                          candidate.core_.stats.doc_count, &norms_length));
    RETURN_IF_ERROR(validate_sparse_norms_region(
            file_reader, candidate.core_.section_refs.sparse_norms, candidate.core_.stats.doc_count,
            candidate.core_.stats.null_count));
    if (candidate.has_norms()) {
        // Dense norms stay in memory as the section read; sparse norms are expanded to one byte
        // per row, which can be far more than their section on disk.
        const size_t loaded_bytes = norms_length != 0
                                            ? norms_length
                                            : static_cast<size_t>(candidate.core_.stats.doc_count);
        constexpr size_t fixed_charge = sizeof(NormsCacheState) + sizeof(NormsCacheState::Data) +
                                        kNormsAllocationOverheadCharge;
        if (loaded_bytes > std::numeric_limits<size_t>::max() - fixed_charge) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                    "logical_index: norms cache charge overflow");
        }
        candidate.norms_reserved_charge_ = fixed_charge + loaded_bytes;
        candidate.norms_cache_ = std::make_shared<NormsCacheState>();
    }
    // Raw frames alias the group read and compressed carriers materialize into
    // transient scratch. Both readers own their decoded state.
    {
        std::vector<uint8_t> scratch;
        Slice frame;
        RETURN_IF_ERROR(format::materialize_metadata_blob(
                sti_blob, format::SectionType::kSampledTermIndex,
                format::SectionType::kSampledTermIndexZstd, &scratch, &frame));
        RETURN_IF_ERROR(SampledTermIndexReader::open(frame, &candidate.sti_));
    }
    {
        std::vector<uint8_t> scratch;
        Slice frame;
        RETURN_IF_ERROR(format::materialize_metadata_blob(
                dbd_blob, format::SectionType::kDictBlockDirectory,
                format::SectionType::kDictBlockDirectoryZstd, &scratch, &frame));
        RETURN_IF_ERROR(DictBlockDirectoryReader::open(frame, &candidate.dbd_));
    }
    if (candidate.sti_.n_blocks() != candidate.dbd_.n_blocks()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: sampled-term index and block directory count mismatch");
    }
    RETURN_IF_ERROR(
            check_dict_blocks_in_region(candidate.dbd_, candidate.core_.section_refs.dict_region));
    if (open_mode == LogicalIndexOpenMode::kQuery) {
        RETURN_IF_ERROR(candidate.load_resident_dict_blocks());
    }
    RETURN_IF_ERROR(candidate.load_resident_bsbf());
    *out = std::move(candidate);
    return Status::OK();
}

size_t LogicalIndexReader::memory_usage() const {
    size_t bytes = sizeof(*this) + bsbf_resident_bitset_.capacity();
    bytes += sti_.heap_bytes();
    bytes += dbd_.heap_bytes();
    for (const auto& block : resident_dict_blocks_) {
        bytes += sizeof(block) + block.bytes.capacity() + block.reader.heap_bytes();
    }
    // The term lookup cache fills lazily as well, so its bounded footprint is reserved in full.
    if (term_lookups_ != nullptr) {
        bytes += sizeof(TermLookupCache) + kTermLookupCacheTerms * kTermLookupEntryCharge;
    }
    // Norms are loaded lazily, but the searcher-cache charge is fixed when this
    // reader is inserted. Reserve their complete framed size and heap state up
    // front so later allocation is already accounted for. Saturation prevents
    // an already-large resident metadata charge from wrapping around.
    if (norms_reserved_charge_ > std::numeric_limits<size_t>::max() - bytes) {
        return std::numeric_limits<size_t>::max();
    }
    bytes += norms_reserved_charge_;
    // The high-df digest is decoded with the core metadata and stays resident for as long as
    // this reader does. sizeof(*this) covers only the two vector headers, so add what they
    // hold: at the writer's cap that is 4,096 hashes and frequencies, about 48 KiB.
    const size_t digest = core_.high_df_terms.term_hash.capacity() * sizeof(uint64_t) +
                          core_.high_df_terms.df.capacity() * sizeof(uint32_t);
    if (digest > std::numeric_limits<size_t>::max() - bytes) {
        return std::numeric_limits<size_t>::max();
    }
    bytes += digest;
    return bytes;
}

void LogicalIndexReader::enable_term_lookup_cache() {
    if (resident_dict_blocks_.empty() && dbd_.n_blocks() != 0) {
        term_lookups_ = std::make_shared<TermLookupCache>();
    }
}

Status LogicalIndexReader::open_norms(format::NormsPodReader* out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null norms reader");
    }
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }
    if (!has_norms()) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: index has no norms");
    }
    DORIS_CHECK(norms_cache_ != nullptr);

    std::shared_future<Status> in_flight;
    std::shared_ptr<std::promise<Status>> completion;
    {
        std::lock_guard lock(norms_cache_->mutex);
        if (norms_cache_->ready != nullptr) {
            *out = norms_cache_->ready->reader;
            return Status::OK();
        }
        if (norms_cache_->in_flight.valid()) {
            in_flight = norms_cache_->in_flight;
        } else {
            completion = std::make_shared<std::promise<Status>>();
            in_flight = completion->get_future().share();
            norms_cache_->in_flight = in_flight;
        }
    }

    if (completion == nullptr) {
        const Status status = in_flight.get();
        RETURN_IF_ERROR(status);
        std::lock_guard lock(norms_cache_->mutex);
        DORIS_CHECK(norms_cache_->ready != nullptr);
        *out = norms_cache_->ready->reader;
        return Status::OK();
    }

    auto data = std::make_unique<NormsCacheState::Data>();
    Status status = section_refs().sparse_norms.length != 0
                            ? read_sparse_norms(&data->bytes, &data->reader)
                            : read_dense_norms(&data->bytes, &data->reader);
    {
        std::lock_guard lock(norms_cache_->mutex);
        if (status.ok()) {
            norms_cache_->ready = std::move(data);
            *out = norms_cache_->ready->reader;
        }
        norms_cache_->in_flight = std::shared_future<Status> {};
    }
    completion->set_value(status);
    return status;
}

Status LogicalIndexReader::read_dense_norms(std::vector<uint8_t>* bytes,
                                            format::NormsPodReader* out) const {
    const RegionRef& norms = section_refs().norms;
    const auto read_len = static_cast<size_t>(norms.length);
    RETURN_IF_ERROR(reader_->read_at(norms.offset, read_len, bytes));
    if (bytes->size() != read_len) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: short norms read");
    }
    return format::NormsPodReader::open(Slice(*bytes), out);
}

Status LogicalIndexReader::read_sparse_norms(std::vector<uint8_t>* dense,
                                             format::NormsPodReader* out) const {
    const RegionRef& norms = section_refs().sparse_norms;
    const auto read_len = static_cast<size_t>(norms.length);
    // The section and the null bitmap are plain allocations freed once the norms are expanded,
    // and the searcher cache charge covers only the expanded bytes, so charge them to the task
    // while they live.
    const TaskMemoryCharge section_charge(static_cast<int64_t>(read_len));
    std::vector<uint8_t> section;
    RETURN_IF_ERROR(reader_->read_at(norms.offset, read_len, &section));
    if (section.size() != read_len) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: short sparse norms read");
    }
    TaskMemoryCharge null_bitmap_charge;
    format::NullBitmapReader nulls;
    bool has_nulls = false;
    // Called once the null bitmap frame is read and checked, with the size of its decoded form.
    const auto charge_null_bitmap = [this, &null_bitmap_charge](uint64_t decoded_bytes) {
        null_bitmap_charge.charge(
                static_cast<int64_t>(section_refs().null_bitmap.length + decoded_bytes));
        return Status::OK();
    };
    RETURN_IF_ERROR(open_null_bitmap(charge_null_bitmap, &nulls, &has_nulls));
    // Validated against uint32 when the index was opened.
    const auto doc_count = static_cast<uint32_t>(stats().doc_count);
    return format::NormsPodReader::open_sparse(Slice(section), doc_count,
                                               has_nulls ? &nulls : nullptr, dense, out);
}

void LogicalIndexReader::release_compaction_norms() const {
    DORIS_CHECK(open_mode_ == LogicalIndexOpenMode::kCompaction);
    DORIS_CHECK(norms_cache_ != nullptr);
    std::lock_guard lock(norms_cache_->mutex);
    DORIS_CHECK(!norms_cache_->in_flight.valid());
    norms_cache_->ready.reset();
}

Status LogicalIndexReader::read_null_docids(
        std::vector<uint32_t>* out, const NullDocidsDecodeReservation& reserve_decode) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null null-docids output");
    }
    out->clear();
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }

    format::NullBitmapReader null_bitmap_reader;
    bool present = false;
    RETURN_IF_ERROR(open_null_bitmap(reserve_decode, &null_bitmap_reader, &present));
    if (!present) {
        return Status::OK();
    }
    out->reserve(null_bitmap_reader.null_count());
    // The docids come in ascending order, so the last one bounds them all.
    null_bitmap_reader.append_docids(*out);
    if (!out->empty()) {
        if (Status status = check_last_null_row(out->back()); !status.ok()) {
            out->clear();
            return status;
        }
    }
    return Status::OK();
}

Status LogicalIndexReader::read_null_bitmap(roaring::Roaring* out) const {
    *out = roaring::Roaring();
    format::NullBitmapReader null_bitmap_reader;
    bool present = false;
    RETURN_IF_ERROR(open_null_bitmap(NullDocidsDecodeReservation(), &null_bitmap_reader, &present));
    if (!present) {
        return Status::OK();
    }
    null_bitmap_reader.copy_to(out);
    if (!out->isEmpty()) {
        RETURN_IF_ERROR(check_last_null_row(out->maximum()));
    }
    return Status::OK();
}

Status LogicalIndexReader::check_last_null_row(uint32_t last_null_row) const {
    if (last_null_row >= stats().doc_count) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: null docid outside document domain");
    }
    return Status::OK();
}

Status LogicalIndexReader::open_null_bitmap(const NullDocidsDecodeReservation& reserve_decode,
                                            format::NullBitmapReader* out, bool* present) const {
    *present = false;
    const RegionRef& ref = section_refs().null_bitmap;
    if (ref.length == 0) {
        if (stats().null_count != 0) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                    "logical_index: null bitmap section missing");
        }
        return Status::OK();
    }

    const uint64_t file_size = reader_->size();
    if (ref.offset > file_size || ref.length > file_size - ref.offset) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: null bitmap region past end of file");
    }
    size_t read_len = 0;
    RETURN_IF_ERROR(
            checked_size(ref.length, "logical_index: null bitmap length out of range", &read_len));
    std::vector<uint8_t> bytes;
    RETURN_IF_ERROR(reader_->read_at(ref.offset, read_len, &bytes));
    if (bytes.size() != read_len) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: short null bitmap read");
    }
    // NullBitmapReader checks the frame (crc32c, type, lengths) and the Roaring payload. The
    // decoded size takes one more parse, so only a caller that reserves memory first pays it:
    // read_null_bitmap parses the frame once, compaction and the sparse norms load twice.
    if (reserve_decode) {
        uint64_t decoded_memory_bytes = 0;
        RETURN_IF_ERROR(format::NullBitmapReader::decoded_memory_bytes(Slice(bytes),
                                                                       &decoded_memory_bytes));
        RETURN_IF_ERROR(reserve_decode(decoded_memory_bytes));
    }
    RETURN_IF_ERROR(format::NullBitmapReader::open(Slice(bytes), out));
    // Readers walk the NULL rows in order and take the last one as the largest.
    RETURN_IF_ERROR(out->check_structure());
    if (out->doc_count() != stats().doc_count) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: null bitmap doc count mismatch");
    }
    if (out->null_count() != stats().null_count) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: null bitmap cardinality mismatch");
    }
    *present = true;
    return Status::OK();
}

Status LogicalIndexReader::null_docids_scan_memory(NullDocidsScanMemory* out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null null-docids scan memory out");
    }
    *out = NullDocidsScanMemory {};
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }
    const RegionRef& ref = section_refs().null_bitmap;
    if (ref.length == 0) {
        if (stats().null_count != 0) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                    "logical_index: null bitmap section missing");
        }
        return Status::OK();
    }
    const uint64_t file_size = reader_->size();
    if (ref.offset > file_size || ref.length > file_size - ref.offset) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: null bitmap region past end of file");
    }
    size_t frame_bytes = 0;
    RETURN_IF_ERROR(checked_size(ref.length, "logical_index: null bitmap length out of range",
                                 &frame_bytes));
    RETURN_IF_ERROR(checked_memory_mul(stats().null_count, sizeof(uint32_t),
                                       "logical_index: null docids output memory overflows",
                                       &out->output_bytes));

    out->frame_bytes = frame_bytes;
    return Status::OK();
}

Status LogicalIndexReader::lookup(std::string_view term, bool* found, DictEntry* entry,
                                  uint64_t* frq_base, uint64_t* prx_base,
                                  DictBlockCache* cache) const {
    *found = false;
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }

    bool maybe = false;
    uint32_t ordinal = 0;
    RETURN_IF_ERROR(locate_candidate_dict_block(term, &maybe, &ordinal));
    if (!maybe) {
        return Status::OK();
    }
    if (term_lookups_ != nullptr) {
        BatchLookupResult kept;
        if (find_kept_lookup(term, &kept)) {
            *found = kept.found;
            if (kept.found) {
                *entry = std::move(kept.entry);
                *frq_base = kept.frq_base;
                *prx_base = kept.prx_base;
            }
            return Status::OK();
        }
    }

    // Use a resident small-DICT block when present; otherwise read the DICT
    // block on demand and parse it with the same validation path used at open.
    // `pin` keeps an on-demand block alive through find_term (resident: null).
    const DictBlockReader* br = nullptr;
    std::shared_ptr<const DecodedDictBlock> pin;
    RETURN_IF_ERROR(dict_block_reader_for_ordinal(ordinal, cache, &pin, &br));

    bool hit = false;
    RETURN_IF_ERROR(br->find_term(term, &hit, entry));
    if (hit) {
        *found = true;
        *frq_base = br->frq_base();
        *prx_base = br->prx_base();
    }
    keep_lookup(term, hit, *entry, br->frq_base(), br->prx_base());
    return Status::OK();
}

bool LogicalIndexReader::find_kept_lookup(std::string_view term, BatchLookupResult* out) const {
    TermLookupCache& cache = *term_lookups_;
    std::lock_guard lock(cache.mutex);
    const auto it = cache.index.find(term);
    if (it == cache.index.end()) {
        return false;
    }
    cache.order.splice(cache.order.begin(), cache.order, it->second);
    *out = it->second->second;
    return true;
}

void LogicalIndexReader::keep_lookup(std::string_view term, bool found, const DictEntry& entry,
                                     uint64_t frq_base, uint64_t prx_base) const {
    // Within these bounds the charge memory_usage() reserved covers the cache at its fullest.
    if (term_lookups_ == nullptr || term.size() > kTermLookupMaxTermBytes ||
        (found && (entry.term.size() > kTermLookupMaxTermBytes ||
                   entry.frq_bytes.size() + entry.prx_bytes.size() > kTermLookupMaxInlineBytes))) {
        return;
    }
    BatchLookupResult result;
    if (found) {
        result.found = true;
        result.entry = entry;
        result.frq_base = frq_base;
        result.prx_base = prx_base;
    }
    TermLookupCache& cache = *term_lookups_;
    std::lock_guard lock(cache.mutex);
    if (cache.index.contains(term)) {
        return;
    }
    cache.order.emplace_front(std::string(term), std::move(result));
    cache.index.emplace(cache.order.front().first, cache.order.begin());
    if (cache.order.size() > kTermLookupCacheTerms) {
        cache.index.erase(cache.order.back().first);
        cache.order.pop_back();
    }
}

void LogicalIndexReader::keep_group_lookups(const BatchLookupState& state,
                                            const BatchLookupGroup& group) const {
    if (term_lookups_ == nullptr) {
        return;
    }
    for (size_t i = group.begin; i < group.end; ++i) {
        const size_t term_index = state.candidates_[i].term_index;
        const BatchLookupResult& result = (*state.results_)[term_index];
        keep_lookup((*state.terms_)[term_index], result.found, result.entry, result.frq_base,
                    result.prx_base);
    }
}

Status LogicalIndexReader::may_contain(std::string_view term, bool* maybe_present) const {
    uint32_t ordinal = 0;
    return locate_candidate_dict_block(term, maybe_present, &ordinal);
}

Status LogicalIndexReader::locate_candidate_dict_block(std::string_view term, bool* maybe_present,
                                                       uint32_t* ordinal) const {
    *maybe_present = false;
    // A DEFINITELY-ABSENT term returns without a DICT read. The bloom is
    // consulted only when resident; otherwise STI/DICT remains authoritative.
    if (has_bsbf_) {
        const uint64_t h = bsbf_hash(term);
        bool maybe = true;
        if (bsbf_resident_) {
            const uint32_t blk = format::bsbf_block_index(h, bsbf_header_.num_blocks);
            maybe = format::bsbf_block_contains(
                    h,
                    bsbf_resident_bitset_.data() + static_cast<size_t>(blk) * kBsbfBytesPerBlock);
        }
        if (!maybe) {
            return Status::OK();
        }
    }
    return sti_.locate(term, maybe_present, ordinal);
}

Status LogicalIndexReader::collect_batch_lookup_groups(
        const std::vector<std::string>& terms, std::vector<BatchLookupCandidate>* candidates,
        std::vector<BatchLookupGroup>* groups, std::vector<BatchLookupResult>* kept_results) const {
    candidates->clear();
    candidates->reserve(terms.size());
    for (size_t i = 0; i < terms.size(); ++i) {
        bool maybe = false;
        uint32_t ordinal = 0;
        RETURN_IF_ERROR(locate_candidate_dict_block(terms[i], &maybe, &ordinal));
        if (maybe &&
            (kept_results == nullptr || !find_kept_lookup(terms[i], &(*kept_results)[i]))) {
            candidates->push_back({i, ordinal});
        }
    }

    auto by_ordinal = [](const BatchLookupCandidate& lhs, const BatchLookupCandidate& rhs) {
        return lhs.ordinal < rhs.ordinal;
    };
    if (!std::ranges::is_sorted(*candidates, by_ordinal)) {
        std::ranges::sort(*candidates, by_ordinal);
    }

    groups->clear();
    for (size_t begin = 0; begin < candidates->size();) {
        const uint32_t ordinal = (*candidates)[begin].ordinal;
        size_t end = begin + 1;
        while (end < candidates->size() && (*candidates)[end].ordinal == ordinal) {
            ++end;
        }
        groups->push_back({ordinal, begin, end});
        begin = end;
    }
    return Status::OK();
}

Status LogicalIndexReader::prepare_lookup_batch(const std::vector<std::string>& terms,
                                                std::vector<BatchLookupResult>* results,
                                                BatchLookupState* state) const {
    DORIS_CHECK(results != nullptr);
    DORIS_CHECK(state != nullptr);
    DCHECK(std::ranges::is_sorted(terms));
    DCHECK(std::adjacent_find(terms.begin(), terms.end()) == terms.end());
    *state = BatchLookupState {};
    results->assign(terms.size(), BatchLookupResult {});
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }
    state->owner_ = this;
    state->terms_ = &terms;
    state->results_ = results;
    if (terms.size() == 1 && !resident_dict_blocks_.empty()) {
        BatchLookupResult& result = results->front();
        return lookup(terms.front(), &result.found, &result.entry, &result.frq_base,
                      &result.prx_base);
    }
    RETURN_IF_ERROR(collect_batch_lookup_groups(terms, &state->candidates_, &state->groups_,
                                                term_lookups_ != nullptr ? results : nullptr));
    if (!resident_dict_blocks_.empty()) {
        for (const BatchLookupGroup& group : state->groups_) {
            const DictBlockReader* block_reader = nullptr;
            std::shared_ptr<const DecodedDictBlock> pin;
            RETURN_IF_ERROR(dict_block_reader_for_ordinal(group.ordinal, /*cache=*/nullptr, &pin,
                                                          &block_reader));
            RETURN_IF_ERROR(resolve_batch_lookup_entries(terms, state->candidates_, group,
                                                         *block_reader, results));
        }
        state->next_group_ = state->groups_.size();
    }
    return Status::OK();
}

namespace {

// A fetcher that already holds another state's blocks takes this state's blocks
// only while the shared read stays within the dictionary wave limits.
ALWAYS_INLINE inline Status register_dictionary_blocks(auto& pending,
                                                       io::BatchRangeFetcher* fetcher) {
    if (fetcher->pending() == 0) {
        for (auto& block : pending) {
            block.handle = fetcher->add(block.ref.offset, block.ref.length);
        }
        return Status::OK();
    }
    size_t accepted_blocks = 0;
    for (auto& block : pending) {
        bool accepted = false;
        RETURN_IF_ERROR(fetcher->try_add(block.ref.offset, block.ref.length,
                                         kMaxDictLookupBatchBytes, kMaxDictLookupBatchRuns,
                                         &accepted, &block.handle));
        if (!accepted) {
            break;
        }
        ++accepted_blocks;
    }
    pending.resize(accepted_blocks);
    return Status::OK();
}

} // namespace

Status LogicalIndexReader::prepare_lookup_wave(BatchLookupState* state,
                                               io::BatchRangeFetcher* fetcher) const {
    DORIS_CHECK(state != nullptr);
    DORIS_CHECK(state->owner_ == this);
    DORIS_CHECK(state->wave_ == nullptr);
    DORIS_CHECK(!state->done());
    DORIS_CHECK(fetcher != nullptr);
    DORIS_CHECK(fetcher->reader() == reader_);
    auto& pending = state->pending_;
    pending.clear();
    pending.reserve(kMaxDictLookupBatchRuns);
    uint64_t pending_bytes = 0;
    uint64_t pending_end = 0;
    size_t pending_runs = 0;
    size_t wave_end = state->next_group_;
    while (wave_end < state->groups_.size()) {
        BlockRef ref {};
        RETURN_IF_ERROR(dbd_.get(state->groups_[wave_end].ordinal, &ref));
        const uint64_t ref_end = ref.offset + ref.length;
        const bool starts_new_run = pending.empty() || ref.offset > pending_end;
        if (!pending.empty() && ((starts_new_run && pending_runs == kMaxDictLookupBatchRuns) ||
                                 ref.length > kMaxDictLookupBatchBytes ||
                                 pending_bytes > kMaxDictLookupBatchBytes - ref.length)) {
            break;
        }
        pending.push_back({wave_end, ref, 0});
        pending_bytes += ref.length;
        if (starts_new_run) {
            ++pending_runs;
        }
        pending_end = std::max(pending_end, ref_end);
        ++wave_end;
    }
    DORIS_CHECK(!pending.empty());
    RETURN_IF_ERROR(register_dictionary_blocks(pending, fetcher));
    state->wave_ = fetcher;
    return Status::OK();
}

Status LogicalIndexReader::consume_lookup_wave(BatchLookupState* state,
                                               const io::BatchRangeFetcher& fetcher) const {
    DORIS_CHECK(state != nullptr);
    DORIS_CHECK(state->owner_ == this);
    DORIS_CHECK(state->wave_ == &fetcher);
    for (const PendingBatchLookupBlock& block : state->pending_) {
        const Slice on_disk = fetcher.get(block.handle);
        std::vector<uint8_t> decoded;
        Slice payload = on_disk;
        if ((block.ref.flags & format::block_ref_flags::kZstd) != 0) {
            RETURN_IF_ERROR(zstd_decompress_dict_block(on_disk, block.ref, &decoded));
            payload = Slice(decoded);
        }
        DictBlockReader block_reader;
        RETURN_IF_ERROR(DictBlockReader::open(payload, tier_, has_positions_, &block_reader));
        RETURN_IF_ERROR(check_dict_block(state->groups_[block.group_index].ordinal, block.ref,
                                         block_reader));
        RETURN_IF_ERROR(resolve_batch_lookup_entries(*state->terms_, state->candidates_,
                                                     state->groups_[block.group_index],
                                                     block_reader, state->results_));
        keep_group_lookups(*state, state->groups_[block.group_index]);
    }
    if (!state->pending_.empty()) {
        state->next_group_ = state->pending_.back().group_index + 1;
    }
    state->pending_.clear();
    state->wave_ = nullptr;
    return Status::OK();
}

Status LogicalIndexReader::lookup_batch(const std::vector<std::string>& terms,
                                        std::vector<BatchLookupResult>* results) const {
    BatchLookupState state;
    RETURN_IF_ERROR(prepare_lookup_batch(terms, results, &state));
    if (state.done()) {
        return Status::OK();
    }
    // Preserve the direct read path for one cold block.
    if (state.groups_.size() == 1) {
        const BatchLookupGroup& group = state.groups_.front();
        const DictBlockReader* block_reader = nullptr;
        std::shared_ptr<const DecodedDictBlock> pin;
        RETURN_IF_ERROR(dict_block_reader_for_ordinal(group.ordinal, /*cache=*/nullptr, &pin,
                                                      &block_reader));
        RETURN_IF_ERROR(resolve_batch_lookup_entries(terms, state.candidates_, group, *block_reader,
                                                     results));
        keep_group_lookups(state, group);
        return Status::OK();
    }
    while (!state.done()) {
        io::BatchRangeFetcher fetcher(reader_, /*coalesce_gap=*/0);
        RETURN_IF_ERROR(prepare_lookup_wave(&state, &fetcher));
        RETURN_IF_ERROR(fetcher.fetch());
        RETURN_IF_ERROR(consume_lookup_wave(&state, fetcher));
    }
    return Status::OK();
}

Status LogicalIndexReader::decode_dict_block(uint32_t ordinal, std::vector<DictEntry>* entries,
                                             uint64_t* frq_base, uint64_t* prx_base) const {
    if (entries == nullptr || frq_base == nullptr || prx_base == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null decode_dict_block out");
    }
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }
    entries->clear();
    // Same resolution path lookup() uses (resident block or one on-demand range
    // read + zstd + CRC); `pin` keeps an on-demand block alive through
    // decode_all. No request-scoped cache: a sequential full scan touches each
    // block exactly once.
    const DictBlockReader* br = nullptr;
    std::shared_ptr<const DecodedDictBlock> pin;
    RETURN_IF_ERROR(dict_block_reader_for_ordinal(ordinal, /*cache=*/nullptr, &pin, &br));
    RETURN_IF_ERROR(br->decode_all(entries));
    *frq_base = br->frq_base();
    *prx_base = br->prx_base();
    return Status::OK();
}

Status LogicalIndexReader::dict_block_scan_memory(uint32_t ordinal,
                                                  DictBlockScanMemory* out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null dict block scan memory out");
    }
    *out = DictBlockScanMemory {};
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }

    BlockRef ref {};
    RETURN_IF_ERROR(dbd_.get(ordinal, &ref));
    uint64_t plain_bytes = 0;
    RETURN_IF_ERROR(dict_block_memory_bytes(ref, &plain_bytes));

    // During a compressed decode the fetched bytes coexist with the plain block.
    // The reader then owns the plain bytes plus anchor vectors/strings. Counting
    // every entry as an anchor is conservative for all valid anchor intervals.
    uint64_t anchor_slots = 0;
    RETURN_IF_ERROR(checked_memory_mul(ref.n_entries, sizeof(uint32_t) + sizeof(std::string),
                                       "logical_index: dict decode anchor memory overflows",
                                       &anchor_slots));
    uint64_t decode_bytes = 0;
    RETURN_IF_ERROR(checked_memory_add(ref.length, plain_bytes,
                                       "logical_index: dict decode bytes overflow", &decode_bytes));
    RETURN_IF_ERROR(checked_memory_add(decode_bytes, anchor_slots,
                                       "logical_index: dict decode slots overflow", &decode_bytes));
    RETURN_IF_ERROR(checked_memory_add(decode_bytes, plain_bytes,
                                       "logical_index: dict decode terms overflow", &decode_bytes));

    uint64_t entry_slots = 0;
    RETURN_IF_ERROR(checked_memory_mul(ref.n_entries, sizeof(DictEntry),
                                       "logical_index: dict entry slots overflow", &entry_slots));
    uint64_t entry_payload = 0;
    RETURN_IF_ERROR(checked_memory_mul(plain_bytes, 2, "logical_index: dict entry payload overflow",
                                       &entry_payload));
    RETURN_IF_ERROR(checked_memory_add(entry_slots, entry_payload,
                                       "logical_index: dict entries memory overflow",
                                       &out->entries_bytes));
    out->decode_bytes = decode_bytes;
    return Status::OK();
}

Status LogicalIndexReader::visit_prefix_terms(
        std::string_view prefix, const PrefixHitVisitor& visitor, DictBlockCache* cache,
        const std::function<bool(std::string_view term)>& accept_key,
        std::string_view required_text, bool bounded) const {
    if (!visitor) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null prefix visitor");
    }
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }

    // Seek the start block: the SampledTermIndex block whose first term <= prefix
    // (terms with `prefix` are >= prefix, so they begin in that block or later).
    // If the prefix sorts before every sample (or is empty), start at block 0.
    uint32_t start = 0;
    if (!prefix.empty()) {
        bool maybe = false;
        uint32_t ordinal = 0;
        RETURN_IF_ERROR(sti_.locate(prefix, &maybe, &ordinal));
        if (maybe) {
            start = ordinal;
        }
    }

    // The gram summary names the blocks that can hold the required text; once it is read, the
    // walk opens no other block. A walk of the whole dictionary reads it first. A walk that may
    // end early (a bounded visitor or a prefix range) opens its first block before it reads the
    // summary, so a bounded expansion whose matches fill that block never reads it. `candidates`
    // stays empty without a summary (or with one of a version this reader does not know) or with
    // a text shorter than a gram, and is all zero when no block can hold the text.
    uint32_t summary_ordinal = std::numeric_limits<uint32_t>::max();
    if (resident_dict_blocks_.empty() && required_text.size() >= format::kDictGramBytes &&
        section_refs().dict_gram_summary.length != 0) {
        summary_ordinal = bounded || !prefix.empty() ? start + 1 : start;
    }
    std::vector<uint64_t> candidates;

    for (uint32_t ord = start; ord < dbd_.n_blocks(); ++ord) {
        if (ord == summary_ordinal) {
            RETURN_IF_ERROR(dict_gram_candidates(required_text, &candidates));
        }
        if (!candidates.empty() && (candidates[ord / 64] & (uint64_t {1} << (ord % 64))) == 0) {
            continue;
        }
#ifdef BE_TEST
        prefix_walk_block_atomic().fetch_add(1, std::memory_order_relaxed);
#endif
        const DictBlockReader* br = nullptr;
        std::shared_ptr<const DecodedDictBlock> pin;
        RETURN_IF_ERROR(dict_block_reader_for_ordinal(ord, cache, &pin, &br));

        // Stream this block's prefix range: anchor-jump past pre-prefix segments,
        // decode only the bodies we keep, and stop at the first term past the
        // range (decode_all materialized every entry of every scanned block).
        // `accept_key` rejects a term before its body is decoded; the visitor sees only accepted
        // terms. `br`/`pin` stay alive across this synchronous call.
        bool prefix_exhausted = false;
        bool visitor_stopped = false;
        RETURN_IF_ERROR(br->visit_prefix_range(
                prefix, accept_key,
                [&](DictEntry&& e, bool* stop) -> Status {
                    PrefixHit hit;
                    hit.term = e.term;
                    hit.entry = std::move(e);
                    hit.frq_base = br->frq_base();
                    hit.prx_base = br->prx_base();
                    RETURN_IF_ERROR(visitor(std::move(hit), stop));
                    visitor_stopped = *stop;
                    return Status::OK();
                },
                &prefix_exhausted));
        if (visitor_stopped || prefix_exhausted) {
            return Status::OK();
        }
    }
    return Status::OK();
}

Status LogicalIndexReader::dict_gram_candidates(std::string_view text,
                                                std::vector<uint64_t>* blocks) const {
    const RegionRef& ref = section_refs().dict_gram_summary;
    size_t length = 0;
    RETURN_IF_ERROR(checked_size(ref.length, "dict gram summary: length out of range", &length));
    std::vector<uint8_t> section;
    RETURN_IF_ERROR(reader_->read_at(ref.offset, length, &section));
    if (section.size() != length) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict gram summary: short read");
    }
    // A later version of the section is not an error for this reader: it walks every block.
    if (section.empty() || section[0] != format::kDictGramSummaryVersion) {
        blocks->clear();
        return Status::OK();
    }
    format::DictGramSummaryReader summary;
    RETURN_IF_ERROR(format::DictGramSummaryReader::open(std::move(section), &summary));
    if (summary.n_blocks() != dbd_.n_blocks()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict gram summary: block count differs from the block directory");
    }
    bool any = false;
    return summary.candidate_blocks(text, blocks, &any);
}

uint64_t prefix_walk_block_count() {
#ifdef BE_TEST
    return prefix_walk_block_atomic().load(std::memory_order_relaxed);
#else
    return 0;
#endif
}

Status LogicalIndexReader::visit_term_range(std::string_view lower_inclusive,
                                            std::optional<std::string_view> upper_exclusive,
                                            const PrefixHitVisitor& visitor,
                                            DictBlockCache* cache) const {
    if (!visitor) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null range visitor");
    }
    if (reader_ == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: not opened");
    }
    if (upper_exclusive.has_value() && *upper_exclusive <= lower_inclusive) {
        return Status::OK();
    }
    if (upper_exclusive.has_value()) {
        bool upper_reaches_dictionary = false;
        uint32_t upper_ordinal = 0;
        RETURN_IF_ERROR(sti_.locate(*upper_exclusive, &upper_reaches_dictionary, &upper_ordinal));
        if (!upper_reaches_dictionary) {
            return Status::OK();
        }
    }

    uint32_t start = 0;
    if (!lower_inclusive.empty()) {
        bool maybe = false;
        uint32_t ordinal = 0;
        RETURN_IF_ERROR(sti_.locate(lower_inclusive, &maybe, &ordinal));
        if (maybe) {
            start = ordinal;
        }
    }

    for (uint32_t ord = start; ord < dbd_.n_blocks(); ++ord) {
        const DictBlockReader* block_reader = nullptr;
        std::shared_ptr<const DecodedDictBlock> pin;
        RETURN_IF_ERROR(dict_block_reader_for_ordinal(ord, cache, &pin, &block_reader));

        bool range_exhausted = false;
        bool visitor_stopped = false;
        RETURN_IF_ERROR(block_reader->visit_term_range(
                lower_inclusive, upper_exclusive, /*accept_key=*/ {},
                [&](DictEntry&& entry, bool* stop) -> Status {
                    PrefixHit hit;
                    hit.term = entry.term;
                    hit.entry = std::move(entry);
                    hit.frq_base = block_reader->frq_base();
                    hit.prx_base = block_reader->prx_base();
                    RETURN_IF_ERROR(visitor(std::move(hit), stop));
                    visitor_stopped = *stop;
                    return Status::OK();
                },
                &range_exhausted));
        if (visitor_stopped || range_exhausted) {
            return Status::OK();
        }
    }
    return Status::OK();
}

Status LogicalIndexReader::prefix_terms(std::string_view prefix, std::vector<PrefixHit>* const out,
                                        int32_t max_terms, DictBlockCache* cache) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("logical_index: null out");
    }
    out->clear();
    return visit_prefix_terms(
            prefix,
            [&](PrefixHit&& hit, bool* stop) {
                out->push_back(std::move(hit));
                *stop = max_terms > 0 && out->size() >= static_cast<size_t>(max_terms);
                return Status::OK();
            },
            cache);
}

namespace {

// Validates a pod_ref window locator against the posting region and returns the
// absolute window range (after the prelude). Rejects corrupt locators rather
// than letting size_t underflow / uint64 overflow reach read_at.
Status resolve_window(const format::RegionRef& section, uint64_t base, uint64_t off_delta,
                      uint64_t total_len, uint64_t prelude_len, uint64_t* abs_off, uint64_t* len) {
    if (prelude_len > total_len) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: prelude_len exceeds window len");
    }
    const uint64_t in_region = base + off_delta;
    if (in_region < base) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: locator overflow");
    }
    if (in_region > section.length || total_len > section.length - in_region) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "logical_index: window past posting region");
    }
    *abs_off = section.offset + in_region + prelude_len;
    *len = total_len - prelude_len;
    return Status::OK();
}

} // namespace

Status LogicalIndexReader::resolve_frq_window(const format::DictEntry& entry, uint64_t frq_base,
                                              uint64_t* abs_off, uint64_t* len) const {
    // Second guard on the stop-gram contract, for the readers that reach a posting without
    // going through the query planner (the docid union, scoring, the compaction cursor).
    // A dropped entry's locator fields are all zero, so without this the caller would be
    // handed a zero-length window at the region base and read it as an empty posting --
    // "matches nothing", the exact inversion of what a dropped term means. Refusing is
    // what lets the caller fall back to reading rows.
    if (entry.posting_dropped) {
        return Status::Error<ErrorCode::INVERTED_INDEX_EVALUATE_SKIPPED, false>(
                "logical_index: term '{}' has a dropped posting list (stop-gram)", entry.term);
    }
    return resolve_window(section_refs().posting_region, frq_base, entry.frq_off_delta,
                          entry.frq_len, entry.prelude_len, abs_off, len);
}

Status LogicalIndexReader::resolve_prx_window(const format::DictEntry& entry, uint64_t prx_base,
                                              uint64_t* abs_off, uint64_t* len) const {
    // .prx windows carry no prelude (prelude_len = 0); both spans live in the
    // same posting region (prx span precedes frq span for the same term).
    return resolve_window(section_refs().posting_region, prx_base, entry.prx_off_delta,
                          entry.prx_len, 0, abs_off, len);
}

} // namespace doris::snii::reader
