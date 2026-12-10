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

#include "storage/index/index_file_reader.h"

#include <fmt/format.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

#include "common/cast_set.h"
#include "common/config.h"
#include "cpp/sync_point.h"
#include "runtime/runtime_state.h"
#include "storage/index/ann/ann_index_storage.h"
#include "storage/index/index_compound_reader.h"
#include "storage/index/index_fs_directory.h"
#include "storage/index/index_query_context.h"
#include "storage/index/inverted/clucene/lucene_ann_store.h"
#include "storage/index/inverted/snii/snii_ann_store.h"
#include "storage/tablet/tablet_schema.h"
#include "util/debug_points.h"

namespace doris::segment_v2 {

IndexFileReader::IndexFileReader(io::FileSystemSPtr fs, std::string index_path_prefix,
                                 InvertedIndexStorageFormatPB storage_format,
                                 InvertedIndexFileInfo idx_file_info, int64_t tablet_id)
        : _fs(std::move(fs)),
          _index_path_prefix(std::move(index_path_prefix)),
          _storage_format(storage_format),
          _idx_file_info(std::move(idx_file_info)),
          _tablet_id(tablet_id) {}

IndexFileReader::~IndexFileReader() = default;

Status IndexFileReader::init(int32_t read_buffer_size, const io::IOContext* io_ctx) {
    std::unique_lock<std::shared_mutex> lock(_mutex); // Lock for writing
    if (!_inited) {
        _read_buffer_size = read_buffer_size;
        if (_storage_format == InvertedIndexStorageFormatPB::SNII) {
            RETURN_IF_ERROR(_init_snii(io_ctx));
        } else if (_storage_format >= InvertedIndexStorageFormatPB::V2) {
            RETURN_IF_ERROR(_init_from(read_buffer_size, io_ctx));
        }
        _inited = true;
    }
    return Status::OK();
}

Status IndexFileReader::_init_from(int32_t read_buffer_size, const io::IOContext* io_ctx) {
    auto index_file_full_path = InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix);

    try {
        CLuceneError err;
        CL_NS(store)::IndexInput* index_input = nullptr;

        // 1. get file size from meta
        int64_t file_size = -1;
        if (_idx_file_info.has_index_size()) {
            file_size = _idx_file_info.index_size();
        }
        file_size = file_size == 0 ? -1 : file_size;

        DBUG_EXECUTE_IF("file_size_not_in_rowset_meta ", {
            if (file_size == -1) {
                return Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                        "CLuceneError occur file size = -1, file is {}", index_file_full_path);
            }
        })

        DCHECK(_fs != nullptr) << "file system is nullptr, index_file_full_path: "
                               << index_file_full_path;
        // 2. open file
        auto ok =
                DorisFSDirectory::FSIndexInput::open(_fs, index_file_full_path.c_str(), index_input,
                                                     err, read_buffer_size, file_size, _tablet_id);
        if (!ok) {
            if (err.number() == CL_ERR_FileNotFound) {
                return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                        "inverted index file {} is not found.", index_file_full_path);
            } else if (err.number() == CL_ERR_EmptyIndexSegment) {
                // Small ANN segments and all-NULL VARIANT columns can legitimately leave an
                // empty container. It has no index data, so use the missing-index fallback policy.
                return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                        "inverted index file {} is empty.", index_file_full_path);
            }
            return Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                    "CLuceneError occur when open idx file {}, error msg: {}", index_file_full_path,
                    err.what());
        }
        _stream = std::unique_ptr<CL_NS(store)::IndexInput>(index_input);
        _stream->setIoContext(io_ctx);
        _stream->setIndexFile(true);

        // 3. read file
        int32_t version = _stream->readInt(); // Read version number
        if (version >= InvertedIndexStorageFormatPB::V2) {
            DCHECK(version == _storage_format);
            int32_t numIndices = _stream->readInt(); // Read number of indices

            for (int32_t i = 0; i < numIndices; ++i) {
                int64_t indexId = _stream->readLong();      // Read index ID
                int32_t suffix_length = _stream->readInt(); // Read suffix length
                std::vector<uint8_t> suffix_data(suffix_length);
                _stream->readBytes(suffix_data.data(), suffix_length);
                std::string suffix_str(suffix_data.begin(), suffix_data.end());

                int32_t numFiles = _stream->readInt(); // Read number of files in the index

                auto fileEntries = std::make_unique<EntriesType>();
                fileEntries->reserve(numFiles);

                for (int32_t j = 0; j < numFiles; ++j) {
                    int32_t file_name_length = _stream->readInt();
                    std::string file_name(file_name_length, '\0');
                    _stream->readBytes(reinterpret_cast<uint8_t*>(file_name.data()),
                                       file_name_length);
                    auto entry = std::make_unique<ReaderFileEntry>();
                    entry->file_name = std::move(file_name);
                    entry->offset = _stream->readLong();
                    entry->length = _stream->readLong();
                    fileEntries->emplace(entry->file_name, std::move(entry));
                }

                _indices_entries.emplace(std::make_pair(indexId, std::move(suffix_str)),
                                         std::move(fileEntries));
            }
        } else {
            return Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                    "unknown inverted index format {}", version);
        }
    } catch (CLuceneError& err) {
        if (_stream != nullptr) {
            try {
                _stream->close();
            } catch (CLuceneError& err) {
                return Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                        "CLuceneError occur when close idx file {}, error msg: {}",
                        index_file_full_path, err.what());
            }
        }
        // Lazy open can surface a missing file as a read error; keep NotFound distinguishable
        if (err.number() == CL_ERR_FileNotFound) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                    "inverted index file {} is not found.", index_file_full_path);
        }
        return Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                "CLuceneError occur when init idx file {}, error msg: {}", index_file_full_path,
                err.what());
    }
    return Status::OK();
}

Status IndexFileReader::_init_snii(const io::IOContext* io_ctx) {
    auto index_file_full_path = InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix);
    int64_t file_size = -1;
    if (_idx_file_info.has_index_size()) {
        file_size = _idx_file_info.index_size();
    }
    file_size = file_size == 0 ? -1 : file_size;

    io::FileReaderOptions opts;
    opts.cache_type = config::enable_file_cache ? io::FileCachePolicy::FILE_BLOCK_CACHE
                                                : io::FileCachePolicy::NO_CACHE;
    opts.is_doris_table = true;
    opts.file_size = file_size;
    opts.tablet_id = _tablet_id;
    io::FileReaderSPtr reader;
    // A rowset written before any index existed has no container at all. The
    // filesystem reports that as a plain NOT_FOUND; translate it to the
    // index-specific code the way the V1/V2 path does, because callers
    // (IndexBuilder's BUILD INDEX rewrite) distinguish "no container yet, build
    // everything fresh" from a real IO failure by exactly that code.
    if (const Status open_status = _fs->open_file(index_file_full_path, &reader, &opts);
        !open_status.ok()) {
        if (open_status.is<ErrorCode::NOT_FOUND>()) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, false>(
                    "inverted index file {} is not found.", index_file_full_path);
        }
        return open_status;
    }
    // With NO_CACHE on a remote filesystem there is no CachedRemoteFileReader to
    // account physical remote bytes, so the adapter must count its own reads.
    const bool direct_remote_io = opts.cache_type == io::FileCachePolicy::NO_CACHE &&
                                  _fs->type() != io::FileSystemType::LOCAL;
    _snii_file_reader = std::make_shared<snii_doris::DorisSniiFileReader>(
            std::move(reader), /*io_ctx=*/nullptr, direct_remote_io,
            /*local_fs=*/_fs->type() == io::FileSystemType::LOCAL);
    _snii_segment_reader = std::make_unique<doris::snii::reader::SniiSegmentReader>();
    io::IOContext meta_io_ctx;
    if (io_ctx != nullptr) {
        meta_io_ctx = *io_ctx;
    }
    meta_io_ctx.is_inverted_index = true;
    meta_io_ctx.is_index_data = true;
    snii_doris::DorisSniiFileReader::ScopedIOContext io_context_scope(&meta_io_ctx);
    RETURN_IF_ERROR(doris::snii::reader::SniiSegmentReader::open(_snii_file_reader.get(),
                                                                 _snii_segment_reader.get()));
    // The reader needs every bkd_data extent to tell which file cache blocks hold checked bkd_data.
    std::vector<snii_doris::DorisSniiFileReader::FileExtent> bkd_data_extents;
    for (const doris::snii::format::LogicalIndexMetadataRef& entry :
         _snii_segment_reader->logical_indexes()) {
        for (const doris::snii::format::NamedBlobFileRef& blob : entry.files) {
            if (blob.name == "bkd_data") {
                bkd_data_extents.push_back({.offset = blob.offset, .length = blob.length});
            }
        }
    }
    _snii_file_reader->set_bkd_data_extents(std::move(bkd_data_extents));
    return Status::OK();
}

Result<InvertedIndexDirectoryMap> IndexFileReader::get_all_directories() {
    if (_storage_format == InvertedIndexStorageFormatPB::SNII) {
        return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
                "SNII format does not expose CLucene directories"));
    }
    InvertedIndexDirectoryMap res;
    std::shared_lock<std::shared_mutex> lock(_mutex); // Lock for reading
    for (auto& [index, _] : _indices_entries) {
        auto&& [index_id, index_suffix] = index;
        VLOG_DEBUG << "index_id:" << index_id << " index_suffix:" << index_suffix;
        auto ret = _open(index_id, index_suffix);
        if (!ret.has_value()) {
            return ResultError(ret.error());
        }
        res.emplace(std::make_pair(index_id, index_suffix), std::move(ret.value()));
    }
    return res;
}

int64_t IndexFileReader::get_inverted_file_size() const {
    if (_storage_format == InvertedIndexStorageFormatPB::SNII) {
        return _snii_file_reader == nullptr ? 0 : _snii_file_reader->size();
    }
    return _stream == nullptr ? 0 : _stream->length();
}

Result<std::unique_ptr<DorisCompoundReader, DirectoryDeleter>> IndexFileReader::_open(
        int64_t index_id, const std::string& index_suffix, const io::IOContext* io_ctx) const {
    // No SNII index is a CLucene directory: text and BKD indexes have readers of
    // their own, and an ANN index is read through open_ann_source().
    if (_storage_format == InvertedIndexStorageFormatPB::SNII) {
        return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
                "SNII format does not open CLucene directories"));
    }
    std::unique_ptr<DorisCompoundReader, DirectoryDeleter> compound_reader;

    if (_storage_format == InvertedIndexStorageFormatPB::V1) {
        auto index_file_path = InvertedIndexDescriptor::get_index_file_path_v1(
                _index_path_prefix, index_id, index_suffix);
        try {
            CLuceneError err;
            CL_NS(store)::IndexInput* index_input = nullptr;

            // 1. get file size from meta
            int64_t file_size = -1;
            if (_idx_file_info.index_info_size() > 0) {
                for (const auto& idx_info : _idx_file_info.index_info()) {
                    if (index_id == idx_info.index_id() &&
                        index_suffix == idx_info.index_suffix()) {
                        file_size = idx_info.index_file_size();
                        break;
                    }
                }
            }
            file_size = file_size == 0 ? -1 : file_size;
            DBUG_EXECUTE_IF("file_size_not_in_rowset_meta ", {
                if (file_size == -1) {
                    return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                            "CLuceneError occur file size = -1, file is {}", index_file_path));
                }
            })
            DCHECK(_fs != nullptr)
                    << "file system is nullptr, index_file_path: " << index_file_path;
            // 2. open file
            auto ok = DorisFSDirectory::FSIndexInput::open(_fs, index_file_path.c_str(),
                                                           index_input, err, _read_buffer_size,
                                                           file_size, _tablet_id);
            if (!ok) {
                // now index_input = nullptr
                if (err.number() == CL_ERR_FileNotFound) {
                    return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                            "inverted index file {} is not found.", index_file_path));
                }
                return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                        "CLuceneError occur when open idx file {}, error msg: {}", index_file_path,
                        err.what()));
            }

            // 3. read file in DorisCompoundReader with the caller's IO context
            compound_reader.reset(new DorisCompoundReader(index_input, _read_buffer_size, io_ctx));
        } catch (CLuceneError& err) {
            // Lazy open can surface a missing file as a read error; keep NotFound distinguishable
            if (err.number() == CL_ERR_FileNotFound) {
                return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                        "inverted index file {} is not found.", index_file_path));
            }
            return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>(
                    "CLuceneError occur when open idx file {}, error msg: {}", index_file_path,
                    err.what()));
        }
    } else {
        std::shared_lock<std::shared_mutex> lock(_mutex); // Lock for reading
        if (_stream == nullptr) {
            return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                    "CLuceneError occur when open idx file {}, stream is nullptr",
                    InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix)));
        }

        // Check if the specified index exists
        auto index_it = _indices_entries.find(std::make_pair(index_id, index_suffix));
        if (index_it == _indices_entries.end()) {
            std::ostringstream errMsg;
            errMsg << "No index with id " << index_id << " found";
            return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                    "CLuceneError occur when open idx file {}, error msg: {}",
                    InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix),
                    errMsg.str()));
        }
        // Need to clone resource here, because index searcher cache need it.
        compound_reader.reset(new DorisCompoundReader(_stream->clone(), *index_it->second,
                                                      _read_buffer_size, io_ctx));
    }
    return compound_reader;
}

Result<std::unique_ptr<doris::snii::reader::LogicalIndexReader>> IndexFileReader::open_snii_index(
        const TabletIndex* index_meta, const io::IOContext* io_ctx,
        doris::snii::reader::LogicalIndexOpenMode open_mode) const {
    return open_snii_logical_index(cast_set<uint64_t>(index_meta->index_id()),
                                   index_meta->get_index_suffix(), io_ctx, open_mode);
}

Result<std::unique_ptr<doris::snii::reader::LogicalIndexReader>>
IndexFileReader::open_snii_logical_index(
        uint64_t index_id, std::string_view suffix, const io::IOContext* io_ctx,
        doris::snii::reader::LogicalIndexOpenMode open_mode) const {
    DCHECK(_storage_format == InvertedIndexStorageFormatPB::SNII);
    std::shared_lock<std::shared_mutex> lock(_mutex);
    if (_snii_segment_reader == nullptr) {
        return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                "SNII index file {} is not opened",
                InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix)));
    }
    io::IOContext meta_io_ctx;
    if (io_ctx != nullptr) {
        meta_io_ctx = *io_ctx;
    }
    meta_io_ctx.is_inverted_index = true;
    meta_io_ctx.is_index_data = true;
    snii_doris::DorisSniiFileReader::ScopedIOContext io_context_scope(&meta_io_ctx);

    auto logical_reader = std::make_unique<doris::snii::reader::LogicalIndexReader>();
    RETURN_IF_ERROR_RESULT(
            _snii_segment_reader->open_index(index_id, suffix, logical_reader.get(), open_mode));
    return logical_reader;
}

Result<std::vector<doris::snii::format::LogicalIndexMetadataRef>>
IndexFileReader::snii_logical_indexes() const {
    DCHECK(_storage_format == InvertedIndexStorageFormatPB::SNII);
    std::shared_lock<std::shared_mutex> lock(_mutex);
    if (_snii_segment_reader == nullptr) {
        return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                "SNII index file {} is not opened",
                InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix)));
    }
    return _snii_segment_reader->logical_indexes();
}

Result<std::optional<doris::snii::format::LogicalIndexKind>>
IndexFileReader::snii_logical_index_kind(uint64_t index_id, std::string_view suffix) const {
    DCHECK(_storage_format == InvertedIndexStorageFormatPB::SNII);
    std::shared_lock<std::shared_mutex> lock(_mutex);
    if (_snii_segment_reader == nullptr) {
        return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                "SNII index file {} is not opened",
                InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix)));
    }
    const auto* entry = _snii_segment_reader->find_logical_index(index_id, suffix);
    if (entry == nullptr) {
        return std::nullopt;
    }
    return entry->kind;
}

Status IndexFileReader::snii_core_metadata(uint64_t index_id, std::string_view suffix,
                                           doris::snii::format::CoreMetadata* out,
                                           const io::IOContext* io_ctx) const {
    DCHECK(_storage_format == InvertedIndexStorageFormatPB::SNII);
    std::shared_lock<std::shared_mutex> lock(_mutex);
    if (_snii_segment_reader == nullptr) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                "SNII index file {} is not opened",
                InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix));
    }
    io::IOContext meta_io_ctx = io_ctx != nullptr ? *io_ctx : io::IOContext {};
    meta_io_ctx.is_inverted_index = true;
    meta_io_ctx.is_index_data = true;
    snii_doris::DorisSniiFileReader::ScopedIOContext io_context_scope(&meta_io_ctx);
    return _snii_segment_reader->core_metadata_for_index(index_id, suffix, out);
}

namespace {

// Reports a failed read as INVERTED_INDEX_FILE_CORRUPTED, so the scan answers the predicate from the
// column instead of failing the query, and the next query reads again because a failed open is not
// cached. The codes listed are those failed local, object storage and HDFS reads return, such as
// NETWORK_ERROR when object storage does not answer; CANCELLED and resource limits pass through.
Status fall_back_on_read_failure(Status status, std::string_view failed_read) {
    switch (status.code()) {
    case ErrorCode::IO_ERROR:
    case ErrorCode::INTERNAL_ERROR:
    case ErrorCode::NETWORK_ERROR:
    case ErrorCode::NOT_FOUND:
    case ErrorCode::PERMISSION_DENIED:
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "{}: {}", failed_read, status.to_string_no_stack());
    default:
        return status;
    }
}

// The cancel reason of a cancelled query, OK otherwise. A null `runtime_state` is never cancelled.
Status query_cancel_reason(RuntimeState* runtime_state) {
    if (runtime_state == nullptr || !runtime_state->is_cancelled()) {
        return Status::OK();
    }
    return runtime_state->cancel_reason();
}

// Checks bkd_data against its crc32c under a payload IO context, as the ANN reader does, so a cold
// check does not fill the file cache's index queue. The check skips peer reads, as the leaf reads of
// a checked index do, and reads one file cache block at a time, so each block comes from the copy a
// leaf read inside it would use: the cached copy, or remote storage when the block is not cached.
// A cancelled query stops the check before its next read and sets `*cancelled`. A failed read is
// returned as it is.
Status check_bkd_data(const doris::snii::bkd::BkdReader& reader, uint32_t crc32c,
                      const io::IOContext* io_ctx, RuntimeState* runtime_state, bool* cancelled) {
    io::IOContext data_io_ctx = io_ctx != nullptr ? *io_ctx : io::IOContext {};
    data_io_ctx.is_inverted_index = true;
    data_io_ctx.is_index_data = false;
    data_io_ctx.bypass_peer_read = true;
    snii_doris::DorisSniiFileReader::ScopedIOContext io_context_scope(&data_io_ctx);
    // Remote index files are read through the file cache only when it is enabled.
    const uint64_t cache_block_size =
            config::enable_file_cache ? static_cast<uint64_t>(config::file_cache_each_block_size)
                                      : 0;
    return reader.check_data_crc32c(
            crc32c,
            [runtime_state, cancelled]() {
                TEST_SYNC_POINT("IndexFileReader::check_bkd_data::before_read");
                Status reason = query_cancel_reason(runtime_state);
                *cancelled = !reason.ok();
                return reason;
            },
            cache_block_size);
}

// Checks bkd_data unless it passed through `check`, the index has no bkd_data,
// snii_bkd_data_crc_check_max_bytes is 0, or bkd_data is above that limit, which keeps a cold
// 100 MiB read off the first answer. Sets `*checked` when the query relies on that check, passed
// or not, which also decides that its leaf reads skip peer reads as the check reads do.
// Concurrent callers share one check through `check`, and only a pass is remembered, so a skipped,
// failed or cancelled check runs again next time. A caller waiting for another query's check stops
// waiting once its own query is cancelled. A query cancelled by the time its check or its wait ends
// gets its cancel reason back unconverted, whatever its code. A failed read becomes
// INVERTED_INDEX_FILE_CORRUPTED only here, after the shared check, so it stays with the query whose
// read failed.
Status check_bkd_data_once(const doris::snii::bkd::BkdReader& reader,
                           std::optional<uint32_t> crc32c, const io::IOContext* io_ctx,
                           RuntimeState* runtime_state, doris::snii::bkd::BkdDataCheck* check,
                           bool* checked) {
    *checked = crc32c.has_value() && snii_doris::bkd_data_check_covers(reader.data_length());
    if (!*checked || check->passed()) {
        return Status::OK();
    }
    bool cancelled = false;
    Status status = check->run(
            [&](bool* stopped) {
                Status result = check_bkd_data(reader, *crc32c, io_ctx, runtime_state, &cancelled);
                *stopped = cancelled;
                return result;
            },
            [runtime_state, &cancelled]() {
                TEST_SYNC_POINT("IndexFileReader::check_bkd_data_once::wait");
                Status reason = query_cancel_reason(runtime_state);
                cancelled = !reason.ok();
                return reason;
            });
    if (cancelled) {
        return status;
    }
    // The last read of a check follows its last cancel poll. A query cancelled during that read
    // returns its cancel reason here instead of reading leaves; a pass is still kept for the others.
    RETURN_IF_ERROR(query_cancel_reason(runtime_state));
    return fall_back_on_read_failure(std::move(status),
                                     "reading bkd_data to check its crc32c failed, which is a read "
                                     "failure and not a checksum mismatch");
}

// Opens the BKD reader with the segment's row count as the bound on leaf doc ids, then checks
// bkd_data. With the searcher cache off every query opens the index again, so the check of the
// segment's reader keeps a passed check from running at every open.
Status open_bkd_reader(doris::snii::io::FileReader* file,
                       const doris::snii::bkd::BkdSections& sections, uint32_t rows_of_segment,
                       std::optional<uint32_t> data_crc32c, const io::IOContext* io_ctx,
                       RuntimeState* runtime_state, doris::snii::bkd::BkdDataCheck* bkd_data_check,
                       bool* bkd_data_checked, std::unique_ptr<doris::snii::bkd::BkdReader>* out) {
    std::unique_ptr<doris::snii::bkd::BkdReader> reader;
    RETURN_IF_ERROR(doris::snii::bkd::BkdReader::open(file, sections, rows_of_segment, &reader));
    RETURN_IF_ERROR(check_bkd_data_once(*reader, data_crc32c, io_ctx, runtime_state, bkd_data_check,
                                        bkd_data_checked));
    *out = std::move(reader);
    return Status::OK();
}

} // namespace

Result<std::unique_ptr<doris::snii::bkd::BkdSearcher>> IndexFileReader::open_snii_bkd_index(
        const TabletIndex* index_meta, const io::IOContext* io_ctx, uint32_t rows_of_segment,
        doris::snii::bkd::BkdDataCheck* bkd_data_check, RuntimeState* runtime_state,
        bool* bkd_data_checked) const {
    DCHECK(_storage_format == InvertedIndexStorageFormatPB::SNII);
    const doris::snii::format::LogicalIndexMetadataRef* entry = nullptr;
    doris::snii::io::FileReader* file = nullptr;
    {
        std::shared_lock<std::shared_mutex> lock(_mutex);
        if (_snii_segment_reader == nullptr) {
            return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                    "SNII index file {} is not opened",
                    InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix)));
        }
        RETURN_IF_ERROR_RESULT(
                _snii_segment_reader->blob_entry(cast_set<uint64_t>(index_meta->index_id()),
                                                 index_meta->get_index_suffix(), &entry));
        file = _snii_segment_reader->reader();
    }
    // The reads below run without _mutex, so a long bkd_data check does not block every init() on
    // this file. Callers open an index only after init() succeeded, and the segment reader never
    // changes after that.
    io::IOContext meta_io_ctx;
    if (io_ctx != nullptr) {
        meta_io_ctx = *io_ctx;
    }
    meta_io_ctx.is_inverted_index = true;
    meta_io_ctx.is_index_data = true;
    snii_doris::DorisSniiFileReader::ScopedIOContext io_context_scope(&meta_io_ctx);

    // Placement is the container's decision, so every extent comes from the
    // sealed directory rather than from anything the producer remembered.
    doris::snii::bkd::BkdSections sections;
    const doris::snii::format::NamedBlobFileRef* data = nullptr;
    const doris::snii::format::NamedBlobFileRef* nulls = nullptr;
    for (const doris::snii::format::NamedBlobFileRef& blob : entry->files) {
        if (blob.name == "bkd_data") {
            sections.data_offset = blob.offset;
            sections.data_length = blob.length;
            data = &blob;
        } else if (blob.name == "bkd_index") {
            sections.index_offset = blob.offset;
            sections.index_length = blob.length;
        } else if (blob.name == "bkd_nulls") {
            nulls = &blob;
        }
    }
    // Every SNII BKD writer stores bkd_nulls, which read_null_bitmap reads, so an entry without it is
    // damaged.
    if (nulls == nullptr) {
        return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "SNII BKD index {} in {} has no bkd_nulls", index_meta->index_id(),
                InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix)));
    }
    auto searcher = std::make_unique<doris::snii::bkd::BkdSearcher>();
    searcher->null_bitmap_offset = nulls->offset;
    searcher->null_bitmap_length = nulls->length;
    if (data != nullptr) {
        searcher->data_crc32c = data->crc32c;
    }
    // The segment iterator only logs this status before it evaluates the predicate row by row, so
    // the status names the file to rebuild. The query's cancel reason is no error of this file and
    // goes back as it is, so the scan still tells it from one.
    if (Status status =
                open_bkd_reader(file, sections, rows_of_segment, searcher->data_crc32c, io_ctx,
                                runtime_state, bkd_data_check, bkd_data_checked, &searcher->reader);
        !status.ok()) {
        if (is_query_cancel_reason(runtime_state, status)) {
            return ResultError(std::move(status));
        }
        return ResultError(std::move(status.prepend(
                fmt::format("SNII BKD index {} in {}: ", index_meta->index_id(),
                            InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix)))));
    }
    // The searcher reads the file this segment's reader saw pass, so once cached it does not
    // check that file again.
    if (bkd_data_check->passed()) {
        searcher->data_check.mark_passed();
    }
    return searcher;
}

Status IndexFileReader::check_cached_snii_bkd_data(doris::snii::bkd::BkdSearcher* searcher,
                                                   const io::IOContext* io_ctx,
                                                   RuntimeState* runtime_state,
                                                   bool* bkd_data_checked) {
    return check_bkd_data_once(*searcher->reader, searcher->data_crc32c, io_ctx, runtime_state,
                               &searcher->data_check, bkd_data_checked);
}

Status IndexFileReader::prepare_snii_rewrite_snapshot(
        const std::vector<doris::snii::reader::LogicalIndexKey>& keep, uint64_t segment_doc_count,
        doris::snii::reader::SniiRewriteSnapshot* out) const {
    DCHECK(_storage_format == InvertedIndexStorageFormatPB::SNII);
    std::shared_lock<std::shared_mutex> lock(_mutex);
    if (_snii_segment_reader == nullptr) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                "SNII index file {} is not opened",
                InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix));
    }
    return _snii_segment_reader->prepare_rewrite_snapshot(keep, segment_doc_count, out);
}

Result<std::unique_ptr<DorisCompoundReader, DirectoryDeleter>> IndexFileReader::open(
        const TabletIndex* index_meta, const io::IOContext* io_ctx) const {
    auto index_id = index_meta->index_id();
    auto index_suffix = index_meta->get_index_suffix();
    return _open(index_id, index_suffix, io_ctx);
}

Result<std::unique_ptr<AnnIndexSource>> IndexFileReader::open_ann_source(
        const TabletIndex* index_meta, const io::IOContext* io_ctx) const {
    if (_storage_format == InvertedIndexStorageFormatPB::SNII) {
        // SNII keeps an ANN index as a blob in the container init() opened, and
        // reads its sub-files through that container's reader: no second open
        // of the file. Nothing is read here; the directory entry is in memory.
        std::shared_lock<std::shared_mutex> lock(_mutex);
        if (_snii_segment_reader == nullptr) {
            return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                    "SNII index file {} is not opened",
                    InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix)));
        }
        const doris::snii::format::LogicalIndexMetadataRef* entry = nullptr;
        RETURN_IF_ERROR_RESULT(
                _snii_segment_reader->blob_entry(cast_set<uint64_t>(index_meta->index_id()),
                                                 index_meta->get_index_suffix(), &entry));
        DORIS_CHECK(entry != nullptr);
        // A BKD blob has its own reader and must not be reachable this way, or a
        // caller would get files no ANN code can parse.
        if (entry->kind != doris::snii::format::LogicalIndexKind::kAnn) {
            return ResultError(Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>(
                    "SNII logical index {} is not an ANN blob", index_meta->index_id()));
        }
        return std::make_unique<snii_doris::SniiAnnSource>(_snii_file_reader, *entry,
                                                           cast_set<size_t>(_read_buffer_size));
    }
    // V1 and V2 serve an ANN index through the compound reader of their files:
    // V1 its per-index file, V2 its entry table over the one index file.
    auto compound_reader = open(index_meta, io_ctx);
    if (!compound_reader.has_value()) {
        return ResultError(compound_reader.error());
    }
    return std::make_unique<LuceneAnnSource>(
            std::shared_ptr<lucene::store::Directory>(std::move(compound_reader.value())));
}

std::string IndexFileReader::get_index_file_cache_key(const TabletIndex* index_meta) const {
    return InvertedIndexDescriptor::get_index_file_cache_key(
            _index_path_prefix, index_meta->index_id(), index_meta->get_index_suffix());
}

std::string IndexFileReader::get_index_file_path(const TabletIndex* index_meta) const {
    if (_storage_format == InvertedIndexStorageFormatPB::V1) {
        return InvertedIndexDescriptor::get_index_file_path_v1(
                _index_path_prefix, index_meta->index_id(), index_meta->get_index_suffix());
    }
    return InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix);
}

Status IndexFileReader::index_file_exist(const TabletIndex* index_meta, bool* res) const {
    if (_storage_format == InvertedIndexStorageFormatPB::V1) {
        auto index_file_path = InvertedIndexDescriptor::get_index_file_path_v1(
                _index_path_prefix, index_meta->index_id(), index_meta->get_index_suffix());
        return _fs->exists(index_file_path, res);
    } else if (_storage_format == InvertedIndexStorageFormatPB::SNII) {
        auto index_file_path = InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix);
        RETURN_IF_ERROR(_fs->exists(index_file_path, res));
        if (!*res) {
            return Status::OK();
        }
        std::shared_lock<std::shared_mutex> lock(_mutex);
        if (_snii_segment_reader == nullptr) {
            // The container is on disk but this reader never opened it, so we
            // cannot tell whether the index is in there. Answering "absent"
            // would make a BUILD INDEX rewrite drop it silently; report the real
            // condition instead, as the V2 branch below does.
            *res = false;
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                    "SNII idx file {} exists but is not opened",
                    InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix));
        }
        return _snii_segment_reader->index_exists(cast_set<uint64_t>(index_meta->index_id()),
                                                  index_meta->get_index_suffix(), res);
    } else {
        std::shared_lock<std::shared_mutex> lock(_mutex); // Lock for reading
        if (_stream == nullptr) {
            *res = false;
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                    "idx file {} is not opened",
                    InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix));
        }
        // Check if the specified index exists
        auto index_it = _indices_entries.find(
                std::make_pair(index_meta->index_id(), index_meta->get_index_suffix()));
        if (index_it == _indices_entries.end()) {
            *res = false;
        } else {
            *res = true;
        }
    }
    return Status::OK();
}

Status IndexFileReader::has_null(const TabletIndex* index_meta, bool* res) const {
    if (_storage_format == InvertedIndexStorageFormatPB::V1) {
        *res = true;
        return Status::OK();
    }
    if (_storage_format == InvertedIndexStorageFormatPB::SNII) {
        std::shared_lock<std::shared_mutex> lock(_mutex);
        if (_snii_segment_reader == nullptr) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                    "SNII index file {} is not opened",
                    InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix));
        }
        io::IOContext meta_io_ctx;
        meta_io_ctx.is_inverted_index = true;
        meta_io_ctx.is_index_data = true;
        snii_doris::DorisSniiFileReader::ScopedIOContext io_context_scope(&meta_io_ctx);

        doris::snii::format::SectionRefs section_refs;
        RETURN_IF_ERROR(_snii_segment_reader->section_refs_for_index(
                cast_set<uint64_t>(index_meta->index_id()), index_meta->get_index_suffix(),
                &section_refs));
        *res = section_refs.null_bitmap.length > 0;
        return Status::OK();
    }
    std::shared_lock<std::shared_mutex> lock(_mutex); // Lock for reading
    if (_stream == nullptr) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>(
                "idx file {} is not opened",
                InvertedIndexDescriptor::get_index_file_path_v2(_index_path_prefix));
    }
    // Check if the specified index exists
    auto index_it = _indices_entries.find(
            std::make_pair(index_meta->index_id(), index_meta->get_index_suffix()));
    if (index_it == _indices_entries.end()) {
        *res = false;
    } else {
        const auto& entries = index_it->second;
        auto entry_it =
                entries->find(InvertedIndexDescriptor::get_temporary_null_bitmap_file_name());
        if (entry_it == entries->end()) {
            *res = false;
            return Status::OK();
        }
        const auto& e = entry_it->second;
        // roaring bitmap cookie header size is 5
        if (e->length <= 5) {
            *res = false;
        } else {
            *res = true;
        }
    }
    return Status::OK();
}

void IndexFileReader::debug_file_entries() {
    std::shared_lock<std::shared_mutex> lock(_mutex); // Lock for reading
    for (const auto& index : _indices_entries) {
        LOG(INFO) << "index_id:" << index.first.first;
        const auto& index_entries = index.second;
        for (const auto& entry : *index_entries) {
            const auto& file_entry = entry.second;
            LOG(INFO) << "file entry name:" << file_entry->file_name
                      << " length:" << file_entry->length << " offset:" << file_entry->offset;
        }
    }
}

} // namespace doris::segment_v2
