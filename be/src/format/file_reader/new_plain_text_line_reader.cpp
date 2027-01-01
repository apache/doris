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

#include "format/file_reader/new_plain_text_line_reader.h"

#include <gen_cpp/Metrics_types.h>
#include <glog/logging.h>

#include "util/debug_points.h"
#ifdef __AVX2__
#include <immintrin.h>
#endif
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstring>
#include <ostream>
#include <utility>

#include "io/fs/file_reader.h"
#include "util/decompressor.h"
#include "util/slice.h"

// INPUT_CHUNK must
//  larger than 15B for correct lz4 file decompressing
//  larger than 300B for correct lzo header decompressing
#define INPUT_CHUNK (2 * 1024 * 1024)
// #define INPUT_CHUNK  (34)
// align with prefetch buffer size
#define OUTPUT_CHUNK (4 * 1024 * 1024)
// #define OUTPUT_CHUNK (32)
// leave these 2 size small for debugging

namespace doris {
const uint8_t* EncloseCsvLineReaderCtx::read_line_impl(const uint8_t* start, const size_t length) {
    if (_skip_utf8_bom && !_first_record_prefix_checked && _idx == 0) {
        constexpr uint8_t UTF8_BOM[] = {0xEF, 0xBB, 0xBF};
        constexpr size_t UTF8_BOM_SIZE = sizeof(UTF8_BOM);
        const size_t prefix_size = std::min(length, UTF8_BOM_SIZE);
        if (std::memcmp(start, UTF8_BOM, prefix_size) != 0) {
            _first_record_prefix_checked = true;
        } else if (length < UTF8_BOM_SIZE) {
            // The input buffer can end inside the BOM. Wait for the remaining prefix bytes instead
            // of feeding a partial BOM into START, which would permanently select NORMAL state.
            return nullptr;
        } else {
            // Keep offsets relative to the original buffer. CsvReader removes these three bytes
            // from the returned line and shifts separator positions by the same amount.
            _idx = UTF8_BOM_SIZE;
            _first_record_prefix_checked = true;
        }
    }
    // At a refill, rescan partial column or record separators outside quoted fields.
    // For example, a buffer can end at the CR of a CRLF record delimiter.
    if (_state.curr_state == ReaderState::NORMAL ||
        _state.curr_state == ReaderState::MATCH_ENCLOSE) {
        const size_t last_column_sep_end =
                _column_sep_positions.empty() ? 0 : _column_sep_positions.back() + _column_sep_len;
        DORIS_CHECK_LE(last_column_sep_end, _idx);
        const size_t delimiter_width = std::max(_column_sep_len, line_delimiter_len);
        _idx -= std::min(delimiter_width - 1, _idx - last_column_sep_end);
    }
    _total_len = length;
    size_t bound = update_reading_bound(start);

    while (_idx != bound) {
        switch (_state.curr_state) {
        case ReaderState::START: {
            _on_start(start, bound);
            break;
        }
        case ReaderState::NORMAL: {
            _on_normal(start, bound);
            break;
        }
        case ReaderState::PRE_MATCH_ENCLOSE: {
            _on_pre_match_enclose(start, bound);
            break;
        }
        case ReaderState::MATCH_ENCLOSE: {
            _on_match_enclose(start, bound);
            break;
        }
        }
    }

    return _result;
}

void EncloseCsvLineReaderCtx::on_col_sep_found(const uint8_t* start, const uint8_t* col_sep_pos) {
    const uint8_t* field_start = start + _idx;
    // record column separator's position
    _column_sep_positions.push_back(col_sep_pos - start);
    const size_t forward_distance = col_sep_pos + _column_sep_len - field_start;
    _idx += forward_distance;
}

size_t EncloseCsvLineReaderCtx::update_reading_bound(const uint8_t* start) {
    _result = call_find_line_sep(start + _idx, _total_len - _idx);
    if (_result == nullptr) {
        return _total_len;
    }
    return _result - start + line_delimiter_length();
}

template <bool SingleChar>
const uint8_t* EncloseCsvLineReaderCtx::look_for_column_sep_pos(const uint8_t* curr_start,
                                                                size_t curr_len,
                                                                const char* column_sep,
                                                                size_t column_sep_len) {
    const uint8_t* col_sep_pos = nullptr;

    if constexpr (SingleChar) {
        const auto sep = static_cast<uint8_t>(column_sep[0]);
        // note(tsy): tests show that simple `for + if` performs better than native memchr or memmem under normal `short feilds` case.
        for (size_t i = 0; i < curr_len; ++i) {
            if (curr_start[i] == sep) {
                return curr_start + i;
            }
        }
    } else {
        // note(tsy): can be optimized, memmem has relatively large overhaed when used multiple times in short pattern.
        col_sep_pos = (uint8_t*)memmem(curr_start, curr_len, column_sep, column_sep_len);
    }
    return col_sep_pos;
}

template const uint8_t* EncloseCsvLineReaderCtx::look_for_column_sep_pos<true>(
        const uint8_t* curr_start, size_t curr_len, const char* column_sep, size_t column_sep_len);

template const uint8_t* EncloseCsvLineReaderCtx::look_for_column_sep_pos<false>(
        const uint8_t* curr_start, size_t curr_len, const char* column_sep, size_t column_sep_len);

void EncloseCsvLineReaderCtx::_on_start(const uint8_t* start, size_t& len) {
    if (start[_idx] == _enclose) [[unlikely]] {
        _state.forward_to(ReaderState::PRE_MATCH_ENCLOSE);
        ++_idx;
    } else {
        _state.forward_to(ReaderState::NORMAL);
    }
}

void EncloseCsvLineReaderCtx::_on_normal(const uint8_t* start, size_t& len) {
    const uint8_t* curr_start = start + _idx;
    const size_t field_search_bound = _result == nullptr ? len : _result - start;
    const size_t curr_len = field_search_bound - _idx;
    const uint8_t* col_sep_pos =
            find_col_sep_func(curr_start, curr_len, _column_sep.c_str(), _column_sep_len);

    if (col_sep_pos != nullptr) [[likely]] {
        on_col_sep_found(start, col_sep_pos);
        _state.forward_to(ReaderState::START);
        return;
    }
    _idx = len;
}

void EncloseCsvLineReaderCtx::_on_pre_match_enclose(const uint8_t* start, size_t& len) {
    do {
        do {
            // When escape and enclose are the same, only use quote-escape logic (double quote escaping)
            // to avoid conflicts between escape and enclose handling
            if (_escape != _enclose && start[_idx] == _escape) [[unlikely]] {
                _should_escape = !_should_escape;
            } else if (_should_escape) [[unlikely]] {
                _should_escape = false;
            } else if (_quote_escape) {
                // the last char is quote, so we need to check if the current char is quote to determine if it is escaped by quote
                if (start[_idx] == _enclose) {
                    // double quote, escaped by quote
                    _quote_escape = false;
                } else {
                    // match enclose
                    _quote_escape = false;
                    _state.forward_to(ReaderState::MATCH_ENCLOSE);
                    return;
                }
            } else if (start[_idx] == _enclose) {
                _quote_escape = true;
            } else {
                _quote_escape = false;
            }

            ++_idx;
        } while (_idx != len);

        if (_idx != _total_len) {
            len = update_reading_bound(start);
        } else {
            // It needs to set the result to nullptr for matching enclose may not be read
            // after reading the output buf.
            // Therefore, if the result is not set to nullptr,
            // the parser will consider reading a line as there is a line delimiter.
            _result = nullptr;
            break;
        }
    } while (true);
}

void EncloseCsvLineReaderCtx::_on_match_enclose(const uint8_t* start, size_t& len) {
    const uint8_t* curr_start = start + _idx;
    const size_t field_search_bound = _result == nullptr ? len : _result - start;
    const size_t curr_len = field_search_bound - _idx;
    const uint8_t* delim_pos =
            find_col_sep_func(curr_start, curr_len, _column_sep.c_str(), _column_sep_len);

    if (delim_pos != nullptr) [[likely]] {
        on_col_sep_found(start, delim_pos);
        _state.forward_to(ReaderState::START);
        return;
    }
    // corner case(suppose `,` is delimiter and `"` is enclose): ,"part1"part2 will be treated as incompleted enclose
    _idx = len;
}

NewPlainTextLineReader::NewPlainTextLineReader(RuntimeProfile* profile,
                                               io::FileReaderSPtr file_reader,
                                               Decompressor* decompressor,
                                               TextLineReaderCtxPtr line_reader_ctx, size_t length,
                                               size_t current_offset)
        : _profile(profile),
          _file_reader(std::move(file_reader)),
          _decompressor(decompressor),
          _min_length(length),
          _total_read_bytes(0),
          _line_reader_ctx(std::move(line_reader_ctx)),
          _input_buf(new uint8_t[INPUT_CHUNK]),
          _input_buf_size(INPUT_CHUNK),
          _input_buf_pos(0),
          _input_buf_limit(0),
          _output_buf(new uint8_t[OUTPUT_CHUNK]),
          _output_buf_size(OUTPUT_CHUNK),
          _output_buf_pos(0),
          _output_buf_limit(0),
          _file_eof(false),
          _eof(false),
          _more_input_bytes(0),
          _more_output_bytes(0),
          _current_offset(current_offset),
          _bytes_decompress_counter(nullptr),
          _decompress_timer(nullptr) {
    _bytes_decompress_counter = ADD_COUNTER(_profile, "BytesDecompressed", TUnit::BYTES);
    _decompress_timer = ADD_TIMER(_profile, "DecompressTime");

    DBUG_EXECUTE_IF("NewPlainTextLineReader.shrink_output_buf", {
        size_t new_size = dp->param<int64_t>("output_buf_size", 64 * 1024);
        delete[] _output_buf;
        _output_buf = new uint8_t[new_size];
        _output_buf_size = new_size;
    });
}

NewPlainTextLineReader::~NewPlainTextLineReader() {
    close();
}

void NewPlainTextLineReader::close() {
    if (_input_buf != nullptr) {
        delete[] _input_buf;
        _input_buf = nullptr;
    }

    if (_output_buf != nullptr) {
        delete[] _output_buf;
        _output_buf = nullptr;
    }
}

inline bool NewPlainTextLineReader::update_eof() {
    if (done()) {
        _eof = true;
    } else if (_decompressor == nullptr && (_total_read_bytes >= _min_length)) {
        _eof = true;
    }
    return _eof;
}

Status NewPlainTextLineReader::skip_split_prefix(size_t split_start, const std::string& delimiter,
                                                 bool* eof, const io::IOContext* io_ctx,
                                                 size_t* skipped_lines) {
    DCHECK_EQ(_total_read_bytes, 0);
    DCHECK_EQ(_output_buf_limit, 0);
    bool overlaps = false;
    if (delimiter.size() > 1) {
        // Compute the KMP prefix function once for this split in linear time. A nonempty
        // proper prefix that is also a suffix of the whole delimiter permits overlapping matches.
        std::vector<size_t> prefix_lengths(delimiter.size());
        for (size_t i = 1, matched = 0; i < delimiter.size(); ++i) {
            while (matched > 0 && delimiter[i] != delimiter[matched]) {
                matched = prefix_lengths[matched - 1];
            }
            if (delimiter[i] == delimiter[matched]) {
                ++matched;
            }
            prefix_lengths[i] = matched;
        }
        overlaps = prefix_lengths.back() > 0;
    }

    if (overlaps && _decompressor == nullptr) {
        // A fixed lookbehind can start in an overlapping delimiter chain (e.g. three newlines
        // with a two-newline delimiter). Find a byte that cannot belong to any delimiter, then
        // replay greedy matches from immediately after it. Keep scratch bounded even for long
        // delimiter runs; ordinary delimiters do not need this extra I/O.
        std::array<bool, 256> delimiter_bytes {};
        for (unsigned char byte : delimiter) {
            delimiter_bytes[byte] = true;
        }
        constexpr size_t max_lookbehind_size = 64 * 1024;
        std::vector<char> buffer(1024);
        size_t sync_offset = _current_offset;
        bool synchronized = false;
        while (sync_offset > 0 && !synchronized) {
            const size_t length = std::min(sync_offset, buffer.size());
            const size_t offset = sync_offset - length;
            size_t bytes_read = 0;
            RETURN_IF_ERROR(_file_reader->read_at(offset, Slice(buffer.data(), length), &bytes_read,
                                                  io_ctx));
            if (bytes_read != length) {
                return Status::IOError("Short read while aligning text split at offset {}",
                                       split_start);
            }
            sync_offset = offset;
            for (size_t i = length; i > 0; --i) {
                if (!delimiter_bytes[static_cast<unsigned char>(buffer[i - 1])]) {
                    sync_offset = offset + i;
                    synchronized = true;
                    break;
                }
            }
            if (!synchronized && sync_offset > 0) {
                // Extend backward into new bytes; do not reread the already searched suffix.
                buffer.resize(std::min(buffer.size() * 2, max_lookbehind_size));
            }
        }
        _min_length += _current_offset - sync_offset;
        _current_offset = sync_offset;
    }

    const size_t prefix_length = split_start - _current_offset;
    const uint8_t* line = nullptr;
    size_t size = 0;
    size_t skipped = 0;
    do {
        RETURN_IF_ERROR(read_line(&line, &size, eof, io_ctx));
        skipped += !*eof;
    } while (!*eof && _total_read_bytes < prefix_length);
    if (skipped_lines != nullptr) {
        *skipped_lines = skipped;
    }
    return Status::OK();
}

// extend input buf if necessary only when _more_input_bytes > 0
void NewPlainTextLineReader::extend_input_buf() {
    DCHECK(_more_input_bytes > 0);

    // left capacity
    size_t capacity = _input_buf_size - _input_buf_limit;

    // we want at least _more_input_bytes capacity left
    do {
        if (capacity >= _more_input_bytes) {
            // enough
            break;
        }

        capacity = capacity + _input_buf_pos;
        if (capacity >= _more_input_bytes) {
            // move the read remaining to the beginning of the current input buf,
            memmove(_input_buf, _input_buf + _input_buf_pos, input_buf_read_remaining());
            _input_buf_limit -= _input_buf_pos;
            _input_buf_pos = 0;
            break;
        }

        while (_input_buf_size - input_buf_read_remaining() < _more_input_bytes) {
            _input_buf_size = _input_buf_size * 2;
        }

        auto* new_input_buf = new uint8_t[_input_buf_size];
        memmove(new_input_buf, _input_buf + _input_buf_pos, input_buf_read_remaining());
        delete[] _input_buf;

        _input_buf = new_input_buf;
        _input_buf_limit -= _input_buf_pos;
        _input_buf_pos = 0;
    } while (false);
}

Status NewPlainTextLineReader::extend_output_buf() {
    DBUG_EXECUTE_IF("NewPlainTextLineReader.read_line.limit_output_buf_size",
                    { _output_buf_size = 4294967296; });

    if (_output_buf_size >= config::max_csv_line_reader_output_buffer_size) [[unlikely]] {
        return Status::InternalError(
                "Output buffer size exceeds configured limit of " +
                std::to_string(config::max_csv_line_reader_output_buffer_size /
                               (1024 * 1024 * 1024)) +
                "GB. "
                "It may be due to a configuration error or a very large row of data.");
    }

    // left capacity
    size_t capacity = _output_buf_size - _output_buf_limit;
    // we want at least 1024 bytes capacity left
    size_t target = std::max<size_t>(1024, capacity + _more_output_bytes);

    do {
        // 1. if left capacity is enough, return;
        if (capacity >= target) {
            break;
        }

        // 2. try reuse buf
        capacity = capacity + _output_buf_pos;
        if (capacity >= target) {
            // move the read remaining to the beginning of the current output buf,
            memmove(_output_buf, _output_buf + _output_buf_pos, output_buf_read_remaining());
            _output_buf_limit -= _output_buf_pos;
            _output_buf_pos = 0;
            break;
        }

        // 3. extend buf size to meet the target
        while (_output_buf_size - output_buf_read_remaining() < target) {
            _output_buf_size = _output_buf_size * 2;
        }

        auto* new_output_buf = new uint8_t[_output_buf_size];
        memmove(new_output_buf, _output_buf + _output_buf_pos, output_buf_read_remaining());
        delete[] _output_buf;

        _output_buf = new_output_buf;
        _output_buf_limit -= _output_buf_pos;
        _output_buf_pos = 0;
    } while (false);

    return Status::OK();
}

Status NewPlainTextLineReader::read_line(const uint8_t** ptr, size_t* size, bool* eof,
                                         const io::IOContext* io_ctx) {
    if (_eof || update_eof()) {
        *size = 0;
        *eof = true;
        return Status::OK();
    }
    _line_reader_ctx->refresh();
    size_t found_line_delimiter = 0;
    size_t offset = 0;
    bool stream_end = true;
    while (!done()) {
        // find line delimiter in current decompressed data
        uint8_t* cur_ptr = _output_buf + _output_buf_pos;
        const uint8_t* pos = _line_reader_ctx->read_line(cur_ptr, output_buf_read_remaining());

        DBUG_EXECUTE_IF("NewPlainTextLineReader.read_line.limit_output_buf_size",
                        { pos = nullptr; });

        if (pos == nullptr) {
            // didn't find line delimiter, read more data from decompressor
            // for multi bytes delimiter we cannot set offset to avoid incomplete
            // delimiter
            // read from file reader
            offset = output_buf_read_remaining();
            RETURN_IF_ERROR(extend_output_buf());
            if ((_input_buf_limit > _input_buf_pos) && _more_input_bytes == 0) {
                // we still have data in input which is not decompressed.
                // and no more data is required for input
            } else {
                size_t read_len = 0;
                int64_t buffer_len = 0;
                uint8_t* file_buf;

                if (_decompressor == nullptr) {
                    // uncompressed file, read directly into output buf
                    file_buf = _output_buf + _output_buf_limit;
                    buffer_len = _output_buf_size - _output_buf_limit;
                } else {
                    // MARK
                    if (_more_input_bytes > 0) {
                        // we already extend input buf.
                        // current data in input buf should remain unchanged
                        file_buf = _input_buf + _input_buf_limit;
                        buffer_len = _input_buf_size - _input_buf_limit;
                        // leave input pos and limit unchanged
                    } else {
                        // here we are sure that all data in input buf has been consumed.
                        // which means input pos and limit should be reset.
                        file_buf = _input_buf;
                        buffer_len = _input_buf_size;
                        // reset input pos and limit
                        _input_buf_pos = 0;
                        _input_buf_limit = 0;
                    }
                }

                Slice file_slice(file_buf, buffer_len);
                RETURN_IF_ERROR(
                        _file_reader->read_at(_current_offset, file_slice, &read_len, io_ctx));
                _current_offset += read_len;
                if (read_len == 0) {
                    _file_eof = true;
                }
                if (_file_eof || read_len == 0) {
                    if (!stream_end) {
                        return Status::InternalError(
                                "Compressed file has been truncated, which is not allowed");
                    } else {
                        // last loop we meet stream end,
                        // and now we finished reading file, so we are finished
                        // break this loop to see if there is data in buffer
                        break;
                    }
                }

                if (_decompressor == nullptr) {
                    _output_buf_limit += read_len;
                    stream_end = true;
                } else {
                    // only update input limit.
                    // input pos is set at MARK step
                    _input_buf_limit += read_len;
                }

                if (read_len < _more_input_bytes) {
                    // we failed to read enough data, continue to read from file
                    _more_input_bytes = _more_input_bytes - read_len;
                    continue;
                }
            }

            if (_decompressor != nullptr) {
                SCOPED_TIMER(_decompress_timer);
                // decompress
                size_t input_read_bytes = 0;
                size_t decompressed_len = 0;
                _more_input_bytes = 0;
                _more_output_bytes = 0;
                RETURN_IF_ERROR(_decompressor->decompress(
                        _input_buf + _input_buf_pos,                           /* input */
                        cast_set<uint32_t>(_input_buf_limit - _input_buf_pos), /* input_len */
                        &input_read_bytes, _output_buf + _output_buf_limit,    /* output */
                        cast_set<uint32_t>(_output_buf_size -
                                           _output_buf_limit), /* output_max_len */
                        &decompressed_len, &stream_end, &_more_input_bytes, &_more_output_bytes));

                VLOG_DEBUG << "after decompress:"
                           << " stream_end: " << stream_end
                           << " input_read_bytes: " << input_read_bytes
                           << " decompressed_len: " << decompressed_len
                           << " more_input_bytes: " << _more_input_bytes
                           << " more_output_bytes: " << _more_output_bytes;

                // update pos and limit
                _input_buf_pos += input_read_bytes;
                _output_buf_limit += decompressed_len;
                COUNTER_UPDATE(_bytes_decompress_counter, decompressed_len);

                // TODO(cmy): watch this case
                if (input_read_bytes == 0 && decompressed_len == 0 && _more_input_bytes == 0 &&
                    _more_output_bytes == 0) {
                    // decompress made no progress, may be
                    // A. input data is not enough to decompress data to output
                    // B. output buf is too small to save decompressed output
                    // this is very unlikely to happen
                    // print the log and just go to next loop to read more data or extend output buf.

                    // (cmy), for now, return failed to avoid potential endless loop
                    std::stringstream ss;
                    ss << "decompress made no progress."
                       << " input_read_bytes: " << input_read_bytes
                       << " decompressed_len: " << decompressed_len
                       << " input len: " << (_input_buf_limit - _input_buf_pos);
                    LOG(WARNING) << ss.str();
                    return Status::InternalError(ss.str());
                }

                if (_more_input_bytes > 0) {
                    extend_input_buf();
                }
            }
        } else {
            // we found a complete line
            // ready to return
            offset = pos - cur_ptr;
            found_line_delimiter = _line_reader_ctx->line_delimiter_length();
            break;
        }
    } // while (!done())

    *ptr = _output_buf + _output_buf_pos;
    *size = offset;

    // Skip offset and _line_delimiter size;
    _output_buf_pos += offset + found_line_delimiter;
    if (offset == 0 && found_line_delimiter == 0) {
        *eof = true;
    } else {
        *eof = false;
    }

    // update total read bytes
    _total_read_bytes += *size + found_line_delimiter;

    return Status::OK();
}

void NewPlainTextLineReader::_collect_profile_before_close() {
    if (_file_reader != nullptr) {
        _file_reader->collect_profile_before_close();
    }
}

} // namespace doris
