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

#include "storage/segment/parsed_page.h"

#include <algorithm>
#include <cstring>
#include <utility>

#include "common/cast_set.h"
#include "common/compiler_util.h"
#include "common/exception.h"
#include "common/logging.h"
#include "core/assert_cast.h"
#include "core/column/column_nullable.h"
#include "storage/segment/binary_dict_page.h"
#include "storage/segment/encoding_info.h"
#include "util/bitmap.h"

namespace doris::segment_v2 {

namespace {

// Runs `decode`, a page decoder call that appends values to the column it is given. The decoders
// append to the column of the type, as ScalarColumnWriter::append peels the Nullable off before
// the values reach a page, so a Nullable dst lends them its nested column and the rows they
// append are marked not NULL here. A dictionary page decoder may replace the column it appends to
// (a ColumnDictI32 becomes a ColumnString when a page falls back to plain encoding or reads
// offsets only), and the replacement goes back into dst.
template <typename Decode>
Status decode_non_null_values(MutableColumnPtr& dst, const Decode& decode) {
    if (!is_column_nullable(*dst)) {
        return decode(dst);
    }
    auto& nullable = static_cast<ColumnNullable&>(*dst);
    MutableColumnPtr nested = nullable.get_nested_column_ptr();
    const IColumn* const lent = nested.get();
    const size_t rows = lent->size();
    Status st = decode(nested);
    nullable.push_false_to_nullmap(nested->size() - rows);
    if (nested.get() != lent) {
        ColumnPtr replacement = std::move(nested);
        nullable.change_nested_column(replacement);
    }
    return st;
}

} // namespace

Status ParsedPage::create(PageHandle handle, const Slice& body, const DataPageFooterPB& footer,
                          const EncodingInfo* encoding, const PagePointer& page_pointer,
                          uint32_t page_index, ParsedPage* result, PageDecoderOptions opts,
                          DenseNullBitmapView* prepared_bitmap) {
    result->~ParsedPage();
    ParsedPage* page = new (result)(ParsedPage);
    if (prepared_bitmap) {
        page->dense_null_view = std::move(*prepared_bitmap);
    }
    page->page_handle = std::move(handle);

    const size_t null_size = footer.nullmap_size();
    const size_t positions_size = footer.sparse_positions_size();
    const auto layout = footer.sparse_layout();
    if (static_cast<uint64_t>(null_size) + positions_size > body.size ||
        (layout != DataPageFooterPB::NO_SPARSE_LAYOUT &&
         (null_size != 0 || footer.is_dense_null() || footer.num_values() > UINT32_MAX)) ||
        (layout == DataPageFooterPB::NO_SPARSE_LAYOUT && positions_size != 0)) {
        return Status::Corruption("Invalid sparse page footer");
    }
    if (footer.is_dense_null() && !prepared_bitmap) {
        return Status::Corruption("Dense NULL page flag set on ineligible column encoding {}",
                                  EncodingTypePB_Name(encoding->encoding()));
    }
    page->dense_nulls = footer.is_dense_null();
    page->has_null = null_size > 0;
    if (page->dense_nulls &&
        (footer.num_values() == 0 || null_size > BitmapSize(footer.num_values()))) {
        return Status::Corruption("Invalid dense NULL size {} for {} rows in {} bytes", null_size,
                                  footer.num_values(), body.size);
    }
    page->null_bitmap = Slice(body.data + body.size - null_size, null_size);

    if (page->dense_nulls) {
        // PageIO already inflated LZ4 on a miss or bypass. Cache hits and raw maps
        // still need a view over this page.
        if (page->has_null && !page->dense_null_view.has_null()) {
            RETURN_IF_ERROR(page->dense_null_view.init(page->null_bitmap, footer.num_values(),
                                                       /*validate_flags=*/false));
        }
    } else if (page->has_null) {
        page->null_decoder =
                RleDecoder<bool>(reinterpret_cast<const uint8_t*>(page->null_bitmap.data),
                                 cast_set<int>(footer.nullmap_size()), 1);
    }

    Slice positions(body.data + body.size - positions_size, positions_size);
    Slice data_slice(body.data, body.size - null_size - positions_size);
    if (layout == DataPageFooterPB::SPARSE_BOOL) {
        if (encoding->type() != FieldType::OLAP_FIELD_TYPE_BOOL || !data_slice.empty()) {
            return Status::Corruption("Sparse BOOL page has an unexpected type or payload");
        }
        RETURN_IF_ERROR(create_sparse_bool_decoder(
                positions, cast_set<uint32_t>(footer.num_values()), &page->data_decoder));
    } else if (layout == DataPageFooterPB::SPARSE_ZERO) {
        if (encoding->type() != FieldType::OLAP_FIELD_TYPE_SMALLINT ||
            encoding->encoding() != PLAIN_ENCODING) {
            return Status::Corruption("Sparse zero page requires plain SMALLINT");
        }
        RETURN_IF_ERROR(create_sparse_smallint_decoder(data_slice, positions,
                                                       cast_set<uint32_t>(footer.num_values()),
                                                       &page->data_decoder));
    } else {
        RETURN_IF_ERROR(encoding->create_page_decoder(data_slice, opts, page->data_decoder));
        RETURN_IF_ERROR(page->data_decoder->init());
    }
    if (layout == DataPageFooterPB::SPARSE_NULL) {
        page->sparse_null = true;
        RETURN_IF_ERROR(
                page->sparse_positions.init(positions, cast_set<uint32_t>(footer.num_values())));
        if (page->data_decoder->count() != page->sparse_positions.size()) {
            return Status::Corruption("Sparse non-NULL position count differs from payload");
        }
        page->has_null = page->sparse_positions.size() != footer.num_values();
    }

    if (page->dense_nulls && page->data_decoder->count() != footer.num_values()) {
        return Status::Corruption("Dense NULL page has {} slots for {} rows",
                                  page->data_decoder->count(), footer.num_values());
    }
    if (encoding->encoding() == DICT_ENCODING) {
        auto* dict_decoder = static_cast<BinaryDictPageDecoder*>(page->data_decoder.get());
        page->is_dict_encoding = dict_decoder->is_dict_encoding();
    }

    page->first_ordinal = footer.first_ordinal();
    page->num_rows = footer.num_values();

    page->page_pointer = page_pointer;
    page->page_index = page_index;

    page->next_array_item_ordinal = footer.next_array_item_ordinal();

    return Status::OK();
}

Status ParsedPage::seek(ordinal_t target_offset, bool null_map_only) {
    if (offset_in_page == target_offset) {
        // fast path, do nothing
        return Status::OK();
    }

    if (dense_nulls) {
        if (!null_map_only) {
            RETURN_IF_ERROR(data_decoder->seek_to_position_in_page(target_offset));
        }
        offset_in_page = target_offset;
        return Status::OK();
    }

    if (sparse_null) {
        const ordinal_t pos_in_data = sparse_positions.seek(cast_set<uint32_t>(target_offset));
        RETURN_IF_ERROR(data_decoder->seek_to_position_in_page(pos_in_data));
    } else if (has_null) {
        // Commit the bitmap cursor only after the data decoder has also reached the target.
        auto next_null_decoder = null_decoder;
        ordinal_t offset_in_data = 0;
        ordinal_t skips = target_offset;

        if (target_offset > offset_in_page) {
            // forward, reuse null bitmap
            skips = target_offset - offset_in_page;
            offset_in_data = data_decoder->current_index();
        } else {
            // rewind null bitmap
            next_null_decoder = RleDecoder<bool>(reinterpret_cast<const uint8_t*>(null_bitmap.data),
                                                 cast_set<int>(null_bitmap.size), 1);
        }

        size_t skip_nulls = 0;
        RETURN_IF_CATCH_EXCEPTION({
            if (!next_null_decoder.SkipAndCount(skips, &skip_nulls)) [[unlikely]] {
                return Status::Corruption("Truncated null bitmap while seeking to position {}",
                                          target_offset);
            }
        });
        RETURN_IF_ERROR(
                data_decoder->seek_to_position_in_page(offset_in_data + skips - skip_nulls));
        null_decoder = next_null_decoder;
    } else {
        RETURN_IF_ERROR(data_decoder->seek_to_position_in_page(target_offset));
    }

    offset_in_page = target_offset;
    return Status::OK();
}

Status ParsedPage::_read_dense_batch(size_t count, MutableColumnPtr& dst, bool* has_null_out,
                                     bool null_map_only) {
    if (null_map_only) {
        auto& nullable = assert_cast<ColumnNullable&>(*dst);
        auto& map = nullable.get_null_map_data();
        const size_t start = map.size();
        map.resize(start + count);
        if (has_null) {
            if (dense_null_view.expand_range(offset_in_page, count, map.data() + start)) {
                *has_null_out = true;
            }
        } else {
            memset(map.data() + start, 0, count);
        }
        offset_in_page += count;
        return Status::OK();
    }

    if (auto* nullable = check_and_get_column<ColumnNullable>(dst.get()); nullable != nullptr) {
        const size_t start = nullable->size();
        MutableColumnPtr nested = nullable->get_nested_column_ptr();
        const IColumn* const orig_nested = nested.get();
        size_t decoded = count;
        RETURN_IF_ERROR(data_decoder->next_batch(&decoded, nested));
        DCHECK_EQ(decoded, count);
        DCHECK_EQ(nested->size(), start + count);
        // BinaryDictPageDecoder replaces ColumnDictI32 with ColumnString on plain fallback
        // pages or OFFSET_ONLY reads; propagate the replacement back to the Nullable wrapper.
        if (nested.get() != orig_nested) {
            ColumnPtr replacement = std::move(nested);
            nullable->change_nested_column(replacement);
        }
        auto& map = nullable->get_null_map_data();
        map.resize(start + count);
        if (has_null) {
            if (dense_null_view.expand_range(offset_in_page, count, map.data() + start)) {
                *has_null_out = true;
            }
        } else {
            memset(map.data() + start, 0, count);
        }
    } else {
        if (has_null && dense_null_view.has_null_in_range(offset_in_page, count)) {
            return Status::InternalError("unexpected column type in column reader");
        }
        const size_t start = dst->size();
        size_t decoded = count;
        RETURN_IF_ERROR(data_decoder->next_batch(&decoded, dst));
        DCHECK_EQ(decoded, count);
        DCHECK_EQ(dst->size(), start + count);
    }
    offset_in_page += count;
    return Status::OK();
}

Status ParsedPage::read_batch(size_t count, MutableColumnPtr& dst, bool* has_null_out,
                              bool null_map_only) {
    DCHECK_LE(count, remaining());
    if (dense_nulls) {
        return _read_dense_batch(count, dst, has_null_out, null_map_only);
    }

    if (null_map_only) {
        auto& nullable_col = assert_cast<ColumnNullable&>(*dst);
        auto& null_map_data = nullable_col.get_null_map_data();
        size_t nrows_to_read = count;
        if (sparse_null) {
            const size_t start = null_map_data.size();
            null_map_data.resize(start + nrows_to_read);
            *has_null_out |=
                    sparse_positions.decode(null_map_data.data() + start, nrows_to_read, true);
            offset_in_page += nrows_to_read;
        } else if (has_null) {
            while (nrows_to_read > 0) {
                bool is_null = false;
                size_t this_run = null_decoder.GetNextRun(&is_null, nrows_to_read);
                const size_t cur_size = null_map_data.size();
                null_map_data.resize(cur_size + this_run);
                memset(null_map_data.data() + cur_size, is_null ? 1 : 0, this_run);
                if (is_null) {
                    *has_null_out = true;
                }
                nrows_to_read -= this_run;
                offset_in_page += this_run;
            }
        } else {
            const size_t cur_size = null_map_data.size();
            null_map_data.resize(cur_size + nrows_to_read);
            memset(null_map_data.data() + cur_size, 0, nrows_to_read);
            offset_in_page += nrows_to_read;
        }
        return Status::OK();
    }

    size_t nrows_to_read = count;
    if (has_null) {
        while (nrows_to_read > 0) {
            bool is_null = false;
            size_t this_run = next_null_run(&is_null, nrows_to_read);
            size_t num_rows_read = this_run;
            if (!is_null) {
                RETURN_IF_ERROR(decode_non_null_values(dst, [&](MutableColumnPtr& values) {
                    return data_decoder->next_batch(&num_rows_read, values);
                }));
                DCHECK_EQ(this_run, num_rows_read);
            } else {
                *has_null_out = true;
                auto* null_col = check_and_get_column<ColumnNullable>(dst.get());
                if (null_col != nullptr) {
                    null_col->insert_many_defaults(this_run);
                } else {
                    return Status::InternalError("unexpected column type in column reader");
                }
            }

            nrows_to_read -= this_run;
            offset_in_page += this_run;
        }
    } else {
        RETURN_IF_ERROR(decode_non_null_values(dst, [&](MutableColumnPtr& values) {
            return data_decoder->next_batch(&nrows_to_read, values);
        }));
        DCHECK_EQ(nrows_to_read, count);
        offset_in_page += nrows_to_read;
    }
    return Status::OK();
}

Status ParsedPage::_read_dense_by_rowids(const rowid_t* rowids, size_t* count,
                                         MutableColumnPtr& dst, uint8_t* null_only_output) {
    size_t rows = 0;
    if (null_only_output) {
        while (rows < *count && contains(rowids[rows])) {
            null_only_output[rows] =
                    has_null && dense_null_view.bit_at(rowids[rows] - first_ordinal);
            ++rows;
        }
    } else if (auto* nullable = check_and_get_column<ColumnNullable>(dst.get())) {
        // The decoder stops at the first out-of-page ID. Probe exponentially to
        // bound its scratch for sparse multi-page batches without scanning every ID.
        rows = 1;
        while (rows < *count && contains(rowids[rows])) {
            rows *= 2;
        }
        rows = std::min(rows, *count);
        const size_t start = nullable->size();
        MutableColumnPtr nested = nullable->get_nested_column_ptr();
        const IColumn* const orig_nested = nested.get();
        RETURN_IF_ERROR(data_decoder->read_by_rowids(rowids, first_ordinal, &rows, nested));
        DCHECK_GT(rows, 0);
        DCHECK_EQ(nested->size(), start + rows);
        if (nested.get() != orig_nested) {
            ColumnPtr replacement = std::move(nested);
            nullable->change_nested_column(replacement);
        }
        auto& map = nullable->get_null_map_data();
        map.resize(start + rows);
        auto* output = map.data() + start;
        if (has_null) {
            for (size_t i = 0; i < rows; ++i) {
                output[i] = dense_null_view.bit_at(rowids[i] - first_ordinal);
            }
        } else {
            memset(output, 0, rows);
        }
    } else {
        // Reject NULLs before appending any value to a non-nullable destination.
        while (rows < *count && contains(rowids[rows])) {
            if (has_null && dense_null_view.bit_at(rowids[rows] - first_ordinal)) {
                return Status::InternalError("unexpected column type in column reader");
            }
            ++rows;
        }
        const size_t start = dst->size();
        size_t decoded = rows;
        RETURN_IF_ERROR(data_decoder->read_by_rowids(rowids, first_ordinal, &decoded, dst));
        DCHECK_EQ(decoded, rows);
        DCHECK_EQ(dst->size(), start + rows);
    }

    // Most value decoders (BitShuffle, Plain, BinaryPlain, BinaryDict) do not advance
    // current_index() during read_by_rowids(). Keep decoder position aligned so a
    // following next_batch() without an intervening seek starts at last_rowid + 1.
    const ordinal_t next = rowids[rows - 1] - first_ordinal + 1;
    if (!null_only_output) {
        RETURN_IF_ERROR(data_decoder->seek_to_position_in_page(next));
    }
    offset_in_page = next;
    *count = rows;
    return Status::OK();
}

Status ParsedPage::read_by_rowids(const rowid_t* rowids, size_t* count, MutableColumnPtr& dst,
                                  uint8_t* null_only_output) {
    DCHECK_GT(*count, 0);
    DCHECK(contains(rowids[0]));
    if (dense_nulls) {
        return _read_dense_by_rowids(rowids, count, dst, null_only_output);
    }

    size_t nrows_to_read = std::min(*count, remaining());
    if (null_only_output != nullptr) {
        if (sparse_null) {
            const size_t read = sparse_positions.gather(rowids, first_ordinal, nrows_to_read,
                                                        null_only_output, true);
            offset_in_page = sparse_positions.row();
            *count = read;
            return Status::OK();
        }
        if (has_null) {
            size_t already_read = 0;
            while ((nrows_to_read - already_read) > 0) {
                bool is_null = false;
                size_t this_run = std::min(nrows_to_read - already_read, remaining());
                if (UNLIKELY(this_run == 0)) {
                    break;
                }
                this_run = null_decoder.GetNextRun(&is_null, this_run);

                size_t this_read_count = 0;
                rowid_t current_ordinal_in_page =
                        cast_set<uint32_t>(offset_in_page + first_ordinal);
                for (size_t i = 0; i < this_run; ++i) {
                    if (rowids[already_read + i] - current_ordinal_in_page >= this_run) {
                        break;
                    }
                    this_read_count++;
                }

                if (this_read_count > 0) {
                    memset(null_only_output + already_read, is_null ? 1 : 0, this_read_count);
                }

                already_read += this_read_count;
                offset_in_page += this_run;
            }
            *count = already_read;
        } else {
            rowid_t current_ordinal_in_page = cast_set<uint32_t>(offset_in_page + first_ordinal);
            size_t rows_in_current_page = 0;
            for (size_t i = 0; i < nrows_to_read; ++i) {
                if (rowids[i] - current_ordinal_in_page >= nrows_to_read) {
                    break;
                }
                ++rows_in_current_page;
            }
            DCHECK_GT(rows_in_current_page, 0);
            memset(null_only_output, 0, rows_in_current_page);
            offset_in_page += rows_in_current_page;
            *count = rows_in_current_page;
        }
        return Status::OK();
    }

    if (has_null) {
        size_t already_read = 0;
        while ((nrows_to_read - already_read) > 0) {
            bool is_null = false;
            size_t this_run = std::min(nrows_to_read - already_read, remaining());
            if (UNLIKELY(this_run == 0)) {
                break;
            }
            // A sparse trailer supports direct seek. Let the outer loop jump to
            // the next requested row instead of stepping through an unselected gap.
            if (sparse_null && rowids[already_read] != first_ordinal + offset_in_page) {
                break;
            }
            this_run = next_null_run(&is_null, this_run);
            size_t this_read_count = 0;
            rowid_t current_ordinal_in_page = cast_set<uint32_t>(offset_in_page + first_ordinal);
            for (size_t i = 0; i < this_run; ++i) {
                if (rowids[already_read + i] - current_ordinal_in_page >= this_run) {
                    break;
                }
                this_read_count++;
            }

            auto origin_index = data_decoder->current_index();
            if (this_read_count > 0) {
                if (is_null) {
                    auto* null_col = check_and_get_column<ColumnNullable>(dst.get());
                    if (UNLIKELY(null_col == nullptr)) {
                        return Status::InternalError("unexpected column type in column reader");
                    }
                    null_col->insert_many_defaults(this_read_count);
                } else {
                    size_t read_count = this_read_count;
                    // Ordinal in nullable columns' data buffer is not continuous (it omits NULL
                    // rows), so compute the effective page start ordinal for data_decoder.
                    size_t page_start_off_in_decoder =
                            first_ordinal + offset_in_page - origin_index;
                    RETURN_IF_ERROR(decode_non_null_values(dst, [&](MutableColumnPtr& values) {
                        return data_decoder->read_by_rowids(&rowids[already_read],
                                                            page_start_off_in_decoder, &read_count,
                                                            values);
                    }));
                    DCHECK_EQ(read_count, this_read_count);
                }
            }

            if (!is_null) {
                RETURN_IF_ERROR(data_decoder->seek_to_position_in_page(origin_index + this_run));
            }

            already_read += this_read_count;
            offset_in_page += this_run;
            DCHECK(offset_in_page <= num_rows);
        }
        *count = already_read;
    } else {
        RETURN_IF_ERROR(decode_non_null_values(dst, [&](MutableColumnPtr& values) {
            return data_decoder->read_by_rowids(rowids, first_ordinal, &nrows_to_read, values);
        }));
        offset_in_page = cast_set<ordinal_t>(data_decoder->current_index());
        *count = nrows_to_read;
    }
    return Status::OK();
}

} // namespace doris::segment_v2
