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

#include "storage/segment/column_writer.h"

#include <gen_cpp/segment_v2.pb.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>

#include "common/config.h"
#include "common/logging.h"
#include "core/assert_cast.h"
#include "core/column/column_array.h"
#include "core/column/column_decimal.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/pod_array.h"
#include "core/types.h"
#include "io/fs/file_writer.h"
#include "runtime/thread_context.h"
#include "storage/index/bloom_filter/bloom_filter_index_writer.h"
#include "storage/index/inverted/clucene/inverted_index_writer.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "storage/olap_common.h"
#include "storage/segment/array_index_input.h"
#include "storage/segment/dense_nullmap.h"
#include "storage/segment/encoding_info.h"
#include "storage/segment/options.h"
#include "storage/segment/page_builder.h"
#include "storage/segment/page_io.h"
#include "storage/segment/page_pointer.h"
#include "storage/segment/sparse_page.h"
#include "storage/segment/variant/variant_column_writer_impl.h"
#include "storage/storage_layout.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/types.h"
#include "util/bitmap.h"
#include "util/block_compression.h"
#include "util/coding.h"
#include "util/debug_points.h"
#include "util/faststring.h"
#include "util/rle_encoding.h"
#include "util/simd/bits.h"
#include "util/unaligned.h"

namespace doris::segment_v2 {

struct DenseNullMapBuilder {
    // Lazily materialized: stays empty while null_count == 0 on the current page.
    PaddedPODArray<uint8_t> flags;
    size_t row_count = 0;
    size_t null_count = 0;
    int64_t queued_metadata_bytes = 0;

    void ensure_flags_materialized() {
        if (flags.empty() && row_count > 0) {
            flags.resize_fill(row_count);
        }
    }

    void add_valid(size_t n) {
        if (!flags.empty()) {
            flags.resize_fill(flags.size() + n);
        }
        row_count += n;
    }

    void reset() {
        flags.clear();
        row_count = 0;
        null_count = 0;
    }

    Status finish(OwnedSlice* result) {
        RETURN_IF_CATCH_EXCEPTION({
            if (null_count != 0) {
                DCHECK_EQ(flags.size(), row_count);
                RETURN_IF_ERROR(encode_dense_nullmap(flags.data(), row_count, result));
            }
            reset();
        });
        return Status::OK();
    }
};

namespace {

template <size_t N>
void mask_null_values_and_normalize_flags(const uint8_t* __restrict source,
                                          const uint8_t* __restrict map, size_t n,
                                          uint8_t* __restrict cells, uint8_t* __restrict flags) {
    static_assert(N == 1 || N == 2 || N == 4 || N == 8 || N == 16 || N == 32);
    if constexpr (N <= 8) {
        using Word = std::conditional_t<
                N == 1, uint8_t,
                std::conditional_t<N == 2, uint16_t,
                                   std::conditional_t<N == 4, uint32_t, uint64_t>>>;
        for (size_t i = 0; i < n; ++i) {
            const uint8_t is_null = map[i] != 0;
            flags[i] = is_null;
            Word val = 0;
            memcpy(&val, source + i * N, N);
            val = is_null ? Word {0} : val;
            memcpy(cells + i * N, &val, N);
        }
    } else {
        constexpr size_t kWords = N / sizeof(uint64_t);
        for (size_t i = 0; i < n; ++i) {
            const uint8_t is_null = map[i] != 0;
            flags[i] = is_null;
            const uint64_t keep_mask = is_null ? 0 : ~uint64_t {0};
            for (size_t w = 0; w < kWords; ++w) {
                uint64_t word = 0;
                memcpy(&word, source + i * N + w * sizeof(uint64_t), sizeof(uint64_t));
                word &= keep_mask;
                memcpy(cells + i * N + w * sizeof(uint64_t), &word, sizeof(uint64_t));
            }
        }
    }
}

void mask_null_fixed_width(const uint8_t* __restrict source, size_t width,
                           const uint8_t* __restrict map, size_t n, uint8_t* __restrict cells,
                           uint8_t* __restrict flags) {
    switch (width) {
    case 1:
        mask_null_values_and_normalize_flags<1>(source, map, n, cells, flags);
        return;
    case 2:
        mask_null_values_and_normalize_flags<2>(source, map, n, cells, flags);
        return;
    case 4:
        mask_null_values_and_normalize_flags<4>(source, map, n, cells, flags);
        return;
    case 8:
        mask_null_values_and_normalize_flags<8>(source, map, n, cells, flags);
        return;
    case 16:
        mask_null_values_and_normalize_flags<16>(source, map, n, cells, flags);
        return;
    case 32:
        mask_null_values_and_normalize_flags<32>(source, map, n, cells, flags);
        return;
    default:
        // Only borrowed BitCast/FloatingPoint layouts take this out-of-place path, and
        // all of them have power-of-two widths in {1,2,4,8,16,32}.
        DORIS_CHECK(false) << "Unexpected borrowed fixed width: " << width;
    }
}

void mask_null_values_in_place(uint8_t* __restrict cells, size_t width,
                               const uint8_t* __restrict map, size_t n, uint8_t* __restrict flags) {
    for (size_t i = 0; i < n; ++i) {
        const uint8_t is_null = map[i] != 0;
        flags[i] = is_null;
        if (is_null) {
            memset(cells + i * width, 0, width);
        }
    }
}

template <typename T>
void update_zone_map_masked(ZoneMapIndexWriter* builder, const uint8_t* __restrict source,
                            const uint8_t* __restrict flags, size_t rows) {
    T min_val {};
    T max_val {};
    bool found = false;
    for (size_t i = 0; i < rows; ++i) {
        if (!flags[i]) {
            const T v = unaligned_load<T>(source + i * sizeof(T));
            if (!found) {
                min_val = v;
                max_val = v;
                found = true;
            } else if (v < min_val) {
                min_val = v;
            } else if (max_val < v) {
                max_val = v;
            }
        }
    }
    if (found) {
        const T bounds[2] = {min_val, max_val};
        builder->add_values(reinterpret_cast<const uint8_t*>(bounds), 2);
    }
}

// Single-pass ZoneMap update for total-order fixed-width BitCast types. Returns false
// for FLOAT/DOUBLE (which must preserve NaN/Inf flags via ZoneMapIndexWriter::add_values),
// V1 repacked types (DATE/DATETIME/DECIMAL), and slice types (which need string truncation).
bool try_update_zone_map_masked(FieldType type, ZoneMapIndexWriter* builder, const uint8_t* data,
                                const uint8_t* flags, size_t rows) {
    switch (type) {
#define DORIS_MASKED_ZM_CASE(FT)                                                        \
    case FieldType::FT:                                                                 \
        update_zone_map_masked<typename StorageTypeTraits<FieldType::FT>::StorageType>( \
                builder, data, flags, rows);                                            \
        return true;
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_BOOL)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_TINYINT)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_SMALLINT)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_INT)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_BIGINT)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_LARGEINT)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_UNSIGNED_INT)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_UNSIGNED_BIGINT)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_DATEV2)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_DATETIMEV2)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_TIMESTAMP_NS)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_TIMESTAMPTZ)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_DECIMAL32)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_DECIMAL64)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_DECIMAL128I)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_DECIMAL256)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_IPV4)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_IPV6)
        DORIS_MASKED_ZM_CASE(OLAP_FIELD_TYPE_UUID)
#undef DORIS_MASKED_ZM_CASE
    default:
        return false;
    }
}

} // namespace

class NullBitmapBuilder {
public:
    NullBitmapBuilder() : _has_null(false), _bitmap_buf(512), _rle_encoder(&_bitmap_buf, 1) {}

    explicit NullBitmapBuilder(size_t reserve_bits)
            : _has_null(false),
              _bitmap_buf(BitmapSize(reserve_bits)),
              _rle_encoder(&_bitmap_buf, 1) {}

    void reserve_for_write(size_t num_rows, size_t non_null_count) {
        if (num_rows == 0) {
            return;
        }
        if (non_null_count == 0 || (non_null_count == num_rows && !_has_null)) {
            if (_bitmap_buf.capacity() < kSmallReserveBytes) {
                _bitmap_buf.reserve(kSmallReserveBytes);
            }
            return;
        }
        size_t raw_bytes = BitmapSize(num_rows);
        size_t run_est = std::min(num_rows, non_null_count * 2 + 1);
        size_t run_bytes_est = run_est * kBytesPerRun + kReserveSlackBytes;
        size_t raw_overhead = raw_bytes / 63 + 1;
        size_t raw_est = raw_bytes + raw_overhead + kReserveSlackBytes;
        size_t reserve_bytes = std::min(raw_est, run_bytes_est);
        if (_bitmap_buf.capacity() < reserve_bytes) {
            const size_t cap = _bitmap_buf.capacity();
            const size_t grow = cap + cap / 2;
            const size_t new_cap = std::max(reserve_bytes, grow);
            _bitmap_buf.reserve(new_cap);
        }
    }

    void add_run(bool value, size_t run) {
        _has_null |= value;
        _rle_encoder.Put(value, run);
    }

    // Returns whether the building nullmap contains nullptr
    bool has_null() const { return _has_null; }

    Status finish(OwnedSlice* slice) {
        _rle_encoder.Flush();
        RETURN_IF_CATCH_EXCEPTION({ *slice = _bitmap_buf.build(); });
        return Status::OK();
    }

    void reset() {
        _has_null = false;
        _rle_encoder.Clear();
    }

    uint64_t size() { return _bitmap_buf.size(); }

private:
    static constexpr size_t kSmallReserveBytes = 64;
    static constexpr size_t kReserveSlackBytes = 16;
    static constexpr size_t kBytesPerRun = 6;

    bool _has_null;
    faststring _bitmap_buf;
    RleEncoder<bool> _rle_encoder;
};

// The TINYINT writer of a composite column's null map.
inline NullMapColumnWriter* get_null_writer(const ColumnWriterOptions& opts,
                                            io::FileWriter* file_writer, uint32_t id) {
    if (!opts.meta->is_nullable()) {
        return nullptr;
    }

    FieldType null_type = FieldType::OLAP_FIELD_TYPE_TINYINT;
    ColumnWriterOptions null_options;
    null_options.meta = opts.meta->add_children_columns();
    null_options.meta->set_column_id(id);
    null_options.meta->set_unique_id(id);
    null_options.meta->set_type(int(null_type));
    null_options.meta->set_is_nullable(false);
    null_options.meta->set_length(
            cast_set<int32_t>(field_type_size(FieldType::OLAP_FIELD_TYPE_TINYINT)));
    null_options.meta->set_compression(opts.meta->compression());

    null_options.need_zone_map = false;
    null_options.need_bloom_filter = false;
    null_options.storage_format = opts.storage_format;

    auto null_column_ptr = std::make_shared<TabletColumn>(
            FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, null_type, false,
            null_options.meta->unique_id(), null_options.meta->length());
    null_column_ptr->set_name("nullable");
    null_column_ptr->set_index_length(-1); // no short key index
    null_options.meta->set_encoding(
            EncodingInfo::resolve_default_encoding(opts.storage_format, *null_column_ptr));
    return new NullMapColumnWriter(null_options, std::move(null_column_ptr), file_writer);
}

ColumnWriter::ColumnWriter(TabletColumnPtr column, bool is_nullable, ColumnMetaPB* meta)
        : _column(std::move(column)), _is_nullable(is_nullable), _column_meta(meta) {}

// Only logical ARRAY/MAP/STRUCT children inherit the dense write policy. Offset and
// NULL streams, and the internal representation of VARIANT and AGG_STATE, do not.
static ColumnWriterOptions child_writer_options(const ColumnWriterOptions& parent,
                                                const TabletColumn& child, int index) {
    ColumnWriterOptions opts {};
    opts.meta = parent.meta->mutable_children_columns(index);
    opts.need_bloom_filter = child.is_bf_column();
    opts.storage_format = parent.storage_format;
    opts.enable_dense_nullmap = parent.enable_dense_nullmap && !child.is_variant_type() &&
                                child.type() != FieldType::OLAP_FIELD_TYPE_AGG_STATE;
    return opts;
}

Status ColumnWriter::create_struct_writer(const ColumnWriterOptions& opts,
                                          const TabletColumn* column, io::FileWriter* file_writer,
                                          std::unique_ptr<ColumnWriter>* writer) {
    // not support empty struct
    DCHECK(column->get_subtype_count() >= 1);
    std::vector<std::unique_ptr<ColumnWriter>> sub_column_writers;
    sub_column_writers.reserve(column->get_subtype_count());
    for (uint32_t i = 0; i < column->get_subtype_count(); i++) {
        const TabletColumn& sub_column = column->get_sub_column(i);
        RETURN_IF_ERROR(sub_column.check_valid());

        // create sub writer
        auto column_options = child_writer_options(opts, sub_column, i);
        std::unique_ptr<ColumnWriter> sub_column_writer;
        RETURN_IF_ERROR(
                ColumnWriter::create(column_options, &sub_column, file_writer, &sub_column_writer));
        sub_column_writers.push_back(std::move(sub_column_writer));
    }

    NullMapColumnWriter* null_writer =
            get_null_writer(opts, file_writer, column->get_subtype_count() + 1);

    *writer = std::unique_ptr<ColumnWriter>(new StructColumnWriter(
            opts, std::make_shared<TabletColumn>(*column), null_writer, sub_column_writers));
    return Status::OK();
}

Status ColumnWriter::create_array_writer(const ColumnWriterOptions& opts,
                                         const TabletColumn* column, io::FileWriter* file_writer,
                                         std::unique_ptr<ColumnWriter>* writer) {
    DCHECK(column->get_subtype_count() == 1);
    const TabletColumn& item_column = column->get_sub_column(0);
    RETURN_IF_ERROR(item_column.check_valid());

    // create item writer
    auto item_options = child_writer_options(opts, item_column, 0);
    std::unique_ptr<ColumnWriter> item_writer;
    RETURN_IF_ERROR(ColumnWriter::create(item_options, &item_column, file_writer, &item_writer));

    // create length writer
    FieldType length_type = FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT;

    ColumnWriterOptions length_options;
    length_options.meta = opts.meta->add_children_columns();
    length_options.meta->set_column_id(2);
    length_options.meta->set_unique_id(2);
    length_options.meta->set_type(int(length_type));
    length_options.meta->set_is_nullable(false);
    length_options.meta->set_length(
            cast_set<int32_t>(field_type_size(FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT)));
    length_options.meta->set_compression(opts.meta->compression());

    length_options.need_zone_map = false;
    length_options.need_bloom_filter = false;
    length_options.storage_format = opts.storage_format;

    auto length_column_ptr = std::make_shared<TabletColumn>(
            FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, length_type,
            length_options.meta->is_nullable(), length_options.meta->unique_id(),
            length_options.meta->length());
    length_column_ptr->set_name("length");
    length_column_ptr->set_index_length(-1); // no short key index
    length_options.meta->set_encoding(
            EncodingInfo::resolve_default_encoding(opts.storage_format, *length_column_ptr));
    auto* length_writer =
            new OffsetColumnWriter(length_options, std::move(length_column_ptr), file_writer);

    NullMapColumnWriter* null_writer = get_null_writer(opts, file_writer, 3);

    *writer = std::unique_ptr<ColumnWriter>(
            new ArrayColumnWriter(opts, std::make_shared<TabletColumn>(*column), length_writer,
                                  null_writer, std::move(item_writer)));
    return Status::OK();
}

Status ColumnWriter::create_map_writer(const ColumnWriterOptions& opts, const TabletColumn* column,
                                       io::FileWriter* file_writer,
                                       std::unique_ptr<ColumnWriter>* writer) {
    DCHECK(column->get_subtype_count() == 2);
    if (column->get_subtype_count() < 2) {
        return Status::InternalError(
                "If you upgraded from version 1.2.*, please DROP the MAP columns and then "
                "ADD the MAP columns back.");
    }
    // create key & value writer
    std::vector<std::unique_ptr<ColumnWriter>> inner_writer_list;
    for (int i = 0; i < 2; ++i) {
        const TabletColumn& item_column = column->get_sub_column(i);
        RETURN_IF_ERROR(item_column.check_valid());

        // create item writer
        auto item_options = child_writer_options(opts, item_column, i);
        std::unique_ptr<ColumnWriter> item_writer;
        RETURN_IF_ERROR(
                ColumnWriter::create(item_options, &item_column, file_writer, &item_writer));
        inner_writer_list.push_back(std::move(item_writer));
    }

    // create offset writer
    FieldType length_type = FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT;

    // Be Cautious: column unique id is used for column reader creation
    ColumnWriterOptions length_options;
    length_options.meta = opts.meta->add_children_columns();
    length_options.meta->set_column_id(column->get_subtype_count() + 1);
    length_options.meta->set_unique_id(column->get_subtype_count() + 1);
    length_options.meta->set_type(int(length_type));
    length_options.meta->set_is_nullable(false);
    length_options.meta->set_length(
            cast_set<int32_t>(field_type_size(FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT)));
    length_options.meta->set_compression(opts.meta->compression());

    length_options.need_zone_map = false;
    length_options.need_bloom_filter = false;
    length_options.storage_format = opts.storage_format;

    auto length_column_ptr = std::make_shared<TabletColumn>(
            FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, length_type,
            length_options.meta->is_nullable(), length_options.meta->unique_id(),
            length_options.meta->length());
    length_column_ptr->set_name("length");
    length_column_ptr->set_index_length(-1); // no short key index
    length_options.meta->set_encoding(
            EncodingInfo::resolve_default_encoding(opts.storage_format, *length_column_ptr));
    auto* length_writer =
            new OffsetColumnWriter(length_options, std::move(length_column_ptr), file_writer);

    NullMapColumnWriter* null_writer =
            get_null_writer(opts, file_writer, column->get_subtype_count() + 2);

    *writer = std::unique_ptr<ColumnWriter>(
            new MapColumnWriter(opts, std::make_shared<TabletColumn>(*column), null_writer,
                                length_writer, inner_writer_list));

    return Status::OK();
}

Status ColumnWriter::create_agg_state_writer(const ColumnWriterOptions& opts,
                                             const TabletColumn* column,
                                             io::FileWriter* file_writer,
                                             std::unique_ptr<ColumnWriter>* writer) {
    auto data_type = DataTypeFactory::instance().create_data_type(*column);
    const auto* agg_state_type = assert_cast<const DataTypeAggState*>(data_type.get());
    auto type = agg_state_type->get_serialized_type()->get_primitive_type();
    // INVALID_TYPE has no storage conversion and is refused below with the other unsupported
    // serialised types.
    if (type == PrimitiveType::TYPE_STRING || type == PrimitiveType::TYPE_FIXED_LENGTH_OBJECT ||
        type == PrimitiveType::TYPE_BITMAP) {
        *writer = std::unique_ptr<ColumnWriter>(
                new ScalarColumnWriter(opts, std::make_shared<TabletColumn>(*column), file_writer));
    } else if (type == PrimitiveType::TYPE_ARRAY) {
        RETURN_IF_ERROR(create_array_writer(opts, column, file_writer, writer));
    } else if (type == PrimitiveType::TYPE_MAP) {
        RETURN_IF_ERROR(create_map_writer(opts, column, file_writer, writer));
    } else {
        throw Exception(ErrorCode::INTERNAL_ERROR,
                        "OLAP_FIELD_TYPE_AGG_STATE meet unsupported type: {}",
                        agg_state_type->get_name());
    }
    return Status::OK();
}

Status ColumnWriter::create_variant_writer(const ColumnWriterOptions& opts,
                                           const TabletColumn* column, io::FileWriter* file_writer,
                                           std::unique_ptr<ColumnWriter>* writer) {
    // Variant extracted columns have two kinds of physical writers:
    // - Doc-value snapshot column (`...__DORIS_VARIANT_DOC_VALUE__...`): use `VariantDocCompactWriter`
    //   to store the doc snapshot in a compact binary form.
    // - Regular extracted subcolumns: use `VariantSubcolumnWriter`.
    // The root VARIANT column itself uses `VariantColumnWriter`.
    if (column->is_extracted_column()) {
        if (column->name().find(DOC_VALUE_COLUMN_PATH) != std::string::npos) {
            *writer = std::make_unique<VariantDocCompactWriter>(
                    opts, std::make_shared<TabletColumn>(*column));
            return Status::OK();
        }
        VLOG_DEBUG << "gen subwriter for " << column->path_info_ptr()->get_path();
        *writer = std::make_unique<VariantSubcolumnWriter>(opts,
                                                           std::make_shared<TabletColumn>(*column));
        return Status::OK();
    }
    *writer = std::make_unique<VariantColumnWriter>(opts, std::make_shared<TabletColumn>(*column));
    return Status::OK();
}

//Todo(Amory): here should according nullable and offset and need sub to simply this function
Status ColumnWriter::create(const ColumnWriterOptions& opts, const TabletColumn* column,
                            io::FileWriter* file_writer, std::unique_ptr<ColumnWriter>* writer) {
    auto column_ptr = std::make_shared<TabletColumn>(*column);
    if (is_scalar_type(column->type())) {
        *writer = std::unique_ptr<ColumnWriter>(
                new ScalarColumnWriter(opts, std::move(column_ptr), file_writer));
        return Status::OK();
    } else {
        switch (column->type()) {
        case FieldType::OLAP_FIELD_TYPE_AGG_STATE: {
            RETURN_IF_ERROR(create_agg_state_writer(opts, column, file_writer, writer));
            return Status::OK();
        }
        case FieldType::OLAP_FIELD_TYPE_STRUCT: {
            RETURN_IF_ERROR(create_struct_writer(opts, column, file_writer, writer));
            return Status::OK();
        }
        case FieldType::OLAP_FIELD_TYPE_ARRAY: {
            RETURN_IF_ERROR(create_array_writer(opts, column, file_writer, writer));
            return Status::OK();
        }
        case FieldType::OLAP_FIELD_TYPE_MAP: {
            RETURN_IF_ERROR(create_map_writer(opts, column, file_writer, writer));
            return Status::OK();
        }
        case FieldType::OLAP_FIELD_TYPE_VARIANT: {
            // Process columns with sparse column
            RETURN_IF_ERROR(create_variant_writer(opts, column, file_writer, writer));
            return Status::OK();
        }
        default:
            return Status::NotSupported("unsupported type for ColumnWriter: {}",
                                        std::to_string(int(column->type())));
        }
    }
}

///////////////////////////////////////////////////////////////////////////////////

ScalarColumnWriter::ScalarColumnWriter(const ColumnWriterOptions& opts, TabletColumnPtr column,
                                       io::FileWriter* file_writer)
        : ColumnWriter(std::move(column), opts.meta->is_nullable(), opts.meta),
          _storage_type(get_column()->type()),
          _opts(opts),
          _file_writer(file_writer),
          _data_size(0) {
    // these opts.meta fields should be set by client
    DCHECK(opts.meta->has_column_id());
    DCHECK(opts.meta->has_unique_id());
    DCHECK(opts.meta->has_type());
    DCHECK(opts.meta->has_length());
    DCHECK(opts.meta->has_encoding());
    DCHECK(opts.meta->has_compression());
    DCHECK(opts.meta->has_is_nullable());
    DCHECK(file_writer != nullptr);
    _inverted_index_builders.resize(_opts.inverted_indexes.size());

    // An AGG_STATE column stores what its aggregate function serialises to: strings as VARCHAR,
    // bitmaps as BITMAP and fixed-length objects through AGG_STATE's own layout.
    if (_storage_type == FieldType::OLAP_FIELD_TYPE_AGG_STATE) {
        const auto data_type = DataTypeFactory::instance().create_data_type(*get_column());
        const auto type = assert_cast<const DataTypeAggState*>(data_type.get())
                                  ->get_serialized_type()
                                  ->get_primitive_type();
        if (type == PrimitiveType::TYPE_STRING) {
            _storage_type = FieldType::OLAP_FIELD_TYPE_VARCHAR;
        } else if (type == PrimitiveType::TYPE_BITMAP) {
            _storage_type = FieldType::OLAP_FIELD_TYPE_BITMAP;
        } else {
            // create_agg_state_writer gives a scalar writer only these three serialised types.
            DORIS_CHECK(type == PrimitiveType::TYPE_FIXED_LENGTH_OBJECT);
        }
    }
}

ScalarColumnWriter::~ScalarColumnWriter() {
    _clear_pages();
}

static bool sparse_page_encoding_enabled(bool smallint) {
    std::lock_guard lock(*config::get_mutable_string_config_lock());
    return config::enable_sparse_page_encoding &&
           (!smallint || config::enable_sparse_smallint_encoding);
}

Status ScalarColumnWriter::init() {
    RETURN_IF_ERROR(get_block_compression_codec(_opts.meta->compression(), &_compress_codec));

    PageBuilder* page_builder = nullptr;

    // Caller must set a concrete (non-DEFAULT) encoding on the meta before init.
    if (_opts.meta->encoding() == DEFAULT_ENCODING) {
        return Status::InternalError(
                "ColumnMetaPB encoding is DEFAULT_ENCODING for column_id={}, type={}; caller must "
                "resolve to a concrete encoding before ScalarColumnWriter::init",
                _opts.meta->column_id(), get_column()->type());
    }
    const auto value_encoding = _opts.meta->encoding();
    const bool adaptive_dense = _opts.enable_dense_nullmap && is_nullable() &&
                                supports_dense_nulls(_storage_type, value_encoding);
    RETURN_IF_ERROR(EncodingInfo::get(get_column()->type(), value_encoding, &_encoding_info));
    // create page builder
    PageBuilderOptions opts;
    opts.data_page_size = _opts.data_page_size;
    opts.dict_page_size = _opts.dict_page_size;
    // V4 uses the V3 tablet setting. Snapshot both switches together for the column.
    // The dictionary pool keeps its own page size. CHAR needs padding removal.
    if (_opts.storage_format == TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3 &&
        value_encoding == DICT_ENCODING &&
        (_storage_type == FieldType::OLAP_FIELD_TYPE_VARCHAR ||
         _storage_type == FieldType::OLAP_FIELD_TYPE_STRING)) {
        std::lock_guard lock(*config::get_mutable_string_config_lock());
        _split_string_pages = config::enable_split_string_pages;
        if (_split_string_pages) {
            opts.split_string_page_target_rows =
                    cast_set<uint32_t>(config::split_string_page_target_rows);
        }
    }
    if (adaptive_dense) {
        opts.dense_page_row_limit = kMaxDensePageRows;
    }
    // V3 segments store the dictionary word page (and the dict-overflow fallback plain page)
    // with the V3 binary plain layout; pre-V3 segments keep V1.
    opts.dict_binary_plain_encoding =
            (_opts.storage_format == TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3)
                    ? PLAIN_ENCODING_V3
                    : PLAIN_ENCODING;
    RETURN_IF_ERROR(_encoding_info->create_page_builder(opts, &page_builder));
    if (page_builder == nullptr) {
        return Status::NotSupported("Failed to create page builder for type {} and encoding {}",
                                    get_column()->type(), value_encoding);
    }
    VLOG_DEBUG << fmt::format(
            "[verbose] scalar column writer init, column_id={}, type={}, encoding={}, "
            "is_nullable={}",
            _opts.meta->column_id(), get_column()->type(), EncodingTypePB_Name(value_encoding),
            _opts.meta->is_nullable());
    _page_builder.reset(page_builder);
    // Snapshot the mutable switch once: a page must collect all its rows or none.
    const bool smallint = !is_nullable() && _storage_type == FieldType::OLAP_FIELD_TYPE_SMALLINT &&
                          value_encoding == PLAIN_ENCODING;
    if (_opts.storage_format == TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3 &&
        (is_nullable() || smallint ||
         (_storage_type == FieldType::OLAP_FIELD_TYPE_BOOL && value_encoding == RLE)) &&
        sparse_page_encoding_enabled(smallint)) {
        _sparse_builder = std::make_unique<SparsePageBuilder>(_opts.data_page_size);
    }
    // create ordinal builder
    _ordinal_index_builder = std::make_unique<OrdinalIndexWriter>();
    if (adaptive_dense) {
        if (!is_adaptive_dense_slice_type(_storage_type) && _opts.data_page_size < cell_size()) {
            return Status::InvalidArgument("Dense NULL pages need space for at least one value");
        }
        _dense_nulls = std::make_unique<DenseNullMapBuilder>();
        _use_dense_page = true;
    } else if (is_nullable()) {
        _null_bitmap_builder = std::make_unique<NullBitmapBuilder>();
    }
    if (_opts.need_zone_map) {
        // Physical helper writers, such as ARRAY/MAP offsets, disable zone maps and do not have a
        // logical IDataType. Create the type only for writers that actually build a zone map.
        auto data_type = DataTypeFactory::instance().create_data_type(*get_column_meta());
        // The V3 table setting writes V4 segments on this branch.
        const auto format = _opts.storage_format == TABLET_STORAGE_FORMAT_V3
                                    ? ZoneMapFormat::V4
                                    : ZoneMapFormat::LEGACY;
        RETURN_IF_ERROR(ZoneMapIndexWriter::create(std::move(data_type), get_column(),
                                                   _zone_map_index_builder, format));
    }

    if (_opts.need_inverted_index) {
        do {
            for (size_t i = 0; i < _opts.inverted_indexes.size(); i++) {
                DBUG_EXECUTE_IF("column_writer.init", {
                    class InvertedIndexColumnWriterEmpty final : public IndexColumnWriter {
                    public:
                        Status init() override { return Status::OK(); }
                        Status add_nulls(uint32_t count) override { return Status::OK(); }
                        Status add_array_nulls(const uint8_t* null_map, size_t num_rows) override {
                            return Status::OK();
                        }
                        Status add_values(const uint8_t* values, size_t count) override {
                            return Status::OK();
                        }
                        Status add_array_values(size_t field_size, const uint8_t* values,
                                                const uint8_t* null_map, const uint64_t* offsets,
                                                size_t num_rows) override {
                            return Status::OK();
                        }
                        Status finish() override { return Status::OK(); }
                        int64_t size() const override { return 0; }
                        void close_on_error() override {}
                    };

                    _inverted_index_builders[i] =
                            std::make_unique<InvertedIndexColumnWriterEmpty>();

                    break;
                });

                RETURN_IF_ERROR(IndexColumnWriter::create(
                        get_column(), &_inverted_index_builders[i], _opts.index_file_writer,
                        _opts.inverted_indexes[i]));
                // After create() (which runs the writer's init()) and before any
                // value lands: forward the write type UNCONDITIONALLY so SNII
                // can select its PRX zstd level -- and the
                // documented "forwarded to every created IndexColumnWriter"
                // contract holds for both values.
                _inverted_index_builders[i]->set_direct_load(_opts.is_direct_load);
            }
        } while (false);
    }
    if (_opts.need_bloom_filter) {
        if (_opts.is_ngram_bf_index) {
            RETURN_IF_ERROR(NGramBloomFilterIndexWriterImpl::create(
                    BloomFilterOptions(), get_column()->type(), _opts.gram_size, _opts.gram_bf_size,
                    &_bloom_filter_index_builder));
        } else {
            RETURN_IF_ERROR(BloomFilterIndexWriter::create(_opts.bf_options, get_column()->type(),
                                                           &_bloom_filter_index_builder));
        }
    }
    return Status::OK();
}

Status ScalarColumnWriter::append_nulls(size_t num_rows) {
    DCHECK(is_nullable());
    if (num_rows == 0) {
        return Status::OK();
    }
    if (_use_dense_page) {
        size_t consumed = 0;
        RETURN_IF_ERROR(_append_dense(nullptr, 0, nullptr, num_rows, &consumed));
        if (consumed == num_rows) {
            return Status::OK();
        }
        // The sealed dense page exceeded the NULL threshold and switched to compact mode.
        DCHECK(!_use_dense_page);
        num_rows -= consumed;
    }
    _null_bitmap_builder->add_run(true, num_rows);
    _next_rowid += num_rows;
    return _append_null_indexes(num_rows);
}

Status ScalarColumnWriter::_append_null_indexes(size_t num_rows) {
    if (_opts.need_zone_map) {
        _zone_map_index_builder->add_nulls(cast_set<uint32_t>(num_rows));
    }
    if (_opts.need_inverted_index) {
        for (const auto& builder : _inverted_index_builders) {
            RETURN_IF_ERROR(builder->add_nulls(cast_set<uint32_t>(num_rows)));
        }
    }
    if (_opts.need_bloom_filter) {
        _bloom_filter_index_builder->add_nulls(cast_set<uint32_t>(num_rows));
    }
    return Status::OK();
}

void ScalarColumnWriter::_reserve_null_bitmap(const uint8_t* null_map, size_t num_rows) {
    if (config::enable_rle_batch_put_optimization && _null_bitmap_builder != nullptr) {
        // Pre-allocate buffer based on estimated size
        const size_t non_null_count =
                simd::count_zero_num(reinterpret_cast<const int8_t*>(null_map), num_rows);
        const size_t current_rows = _next_rowid - _first_rowid;
        const size_t expected_rows = current_rows + num_rows;
        size_t est_non_null = non_null_count;
        if (num_rows > 0 && expected_rows > num_rows) {
            est_non_null = (non_null_count * expected_rows) / num_rows;
        }
        _null_bitmap_builder->reserve_for_write(expected_rows, est_non_null);
    }
}

Status ScalarColumnWriter::append(const IColumn& column, size_t row_pos, size_t num_rows) {
    DCHECK(num_rows > 0);
    DCHECK_LE(row_pos + num_rows, column.size());
    const uint8_t* null_map = nullptr;
    const IColumn* values = nullptr;
    RETURN_IF_CATCH_EXCEPTION({
        values = &peel_nullable(column, row_pos, &null_map);
        // Reject the whole batch before any of its runs is written.
        RETURN_IF_ERROR(
                admit_storage_rows(get_column()->type(), *values, row_pos, num_rows, null_map));
    });
    if (_dense_nulls) {
        // When V4 sparse pages and dense null maps are both enabled, let a very sparse
        // first batch (<= 1/32 non-NULL, the SPARSE_NULL candidate regime) start directly
        // in compact mode so single-page sparse segments do not emit a dense page 0.
        if (_use_dense_page && _sparse_builder && _pages.empty() && _next_rowid == _first_rowid &&
            null_map != nullptr) {
            const size_t non_nulls =
                    simd::count_zero_num(reinterpret_cast<const int8_t*>(null_map), num_rows);
            if (non_nulls > 0 && non_nulls <= num_rows / kSparseNullCandidateDenominator) {
                if (_null_bitmap_builder == nullptr) {
                    RETURN_IF_CATCH_EXCEPTION(
                            { _null_bitmap_builder = std::make_unique<NullBitmapBuilder>(); });
                }
                _use_dense_page = false;
            }
        }
        size_t pos = 0;
        while (pos < num_rows) {
            size_t consumed = 0;
            const uint8_t* map = null_map != nullptr ? null_map + pos : nullptr;
            if (_use_dense_page) {
                RETURN_IF_ERROR(
                        _append_dense(values, row_pos + pos, map, num_rows - pos, &consumed));
            } else {
                RETURN_IF_ERROR(
                        _append_compact(values, row_pos + pos, map, num_rows - pos, &consumed));
            }
            DCHECK_GT(consumed, 0);
            pos += consumed;
        }
        return Status::OK();
    }
    size_t consumed = 0;
    return _append_compact(values, row_pos, null_map, num_rows, &consumed);
}

Status ScalarColumnWriter::_append_compact(const IColumn* values, size_t row_pos,
                                           const uint8_t* null_map, size_t num_rows,
                                           size_t* consumed) {
    if (null_map == nullptr) {
        RETURN_IF_ERROR(append_values(*values, row_pos, num_rows));
        *consumed = num_rows;
        return Status::OK();
    }
    // In adaptive dense mode, compact mode may switch back to dense mid-batch, so skip
    // whole-suffix pre-reservation to avoid repeated suffix scans and oversized RLE buffers
    // transferred to queued uncompressed pages.
    if (!_dense_nulls) {
        _reserve_null_bitmap(null_map, num_rows);
    }
    // The null bitmap is run-length encoded and a NULL row has no cell in a page, so the batch
    // is written as its alternating NULL and value runs; only the value runs are converted.
    size_t offset = 0;
    while (offset < num_rows && !_use_dense_page) {
        const bool is_null = null_map[offset] != 0;
        const size_t remaining = num_rows - offset;
        const auto* run_end =
                static_cast<const uint8_t*>(memchr(null_map + offset, is_null ? 0 : 1, remaining));
        const size_t len = run_end != nullptr ? run_end - (null_map + offset) : remaining;
        if (is_null) {
            _null_bitmap_builder->add_run(true, len);
            _next_rowid += len;
            // Alternating NULLs make compact runs one row long. Inline only the per-run
            // calls, not the same helpers in the dense index path.
#ifdef __clang__
            [[clang::always_inline]]
#endif
            RETURN_IF_ERROR(_append_null_indexes(len));
        } else {
            RETURN_IF_ERROR(append_values(*values, row_pos + offset, len));
        }
        offset += len;
    }
    *consumed = offset;
    return Status::OK();
}

Status ScalarColumnWriter::append_values(const IColumn& values, size_t row_pos, size_t num_rows) {
    const uint8_t* cells = nullptr;
    RETURN_IF_CATCH_EXCEPTION({
        if (_storage_type == FieldType::OLAP_FIELD_TYPE_CHAR) {
            // Padded to the column's length, which is what the segment stores.
            cells = StorageLayout<FieldType::OLAP_FIELD_TYPE_CHAR>::column_to_storage(
                    values, row_pos, num_rows, get_column()->length(), /*null_map=*/nullptr,
                    _buffers);
        } else {
            cells = column_to_storage(_storage_type, values, row_pos, num_rows, _buffers);
        }
    });
    return append_data(cells, num_rows);
}

Status ScalarColumnWriter::append_data(const uint8_t* cells, size_t num_rows) {
    size_t pos = 0;
    while (pos < num_rows) {
        size_t num_written = num_rows - pos;
        if (_use_dense_page) {
            // A compact page can recover to dense mode mid-run; keep dense pages capped
            // at kMaxDensePageRows even for builders like RlePageBuilder<BOOL>.
            DCHECK_LT(_dense_nulls->row_count, kMaxDensePageRows);
            num_written = std::min(num_written, kMaxDensePageRows - _dense_nulls->row_count);
        }
        RETURN_IF_ERROR(append_data_in_current_page(cells + pos * cell_size(), &num_written));
        pos += num_written;
        if (_page_builder->is_page_full() ||
            (_use_dense_page && _dense_nulls->row_count >= kMaxDensePageRows)) {
            RETURN_IF_ERROR(finish_current_page());
        }
    }
    return Status::OK();
}

Status ScalarColumnWriter::_internal_append_data_in_current_page(const uint8_t* data,
                                                                 size_t* num_written) {
    RETURN_IF_ERROR(_page_builder->add(data, num_written));
#ifdef __clang__
    [[clang::always_inline]]
#endif
    RETURN_IF_ERROR(_append_value_indexes(data, *num_written));
    if (_sparse_builder && !_use_dense_page) {
        const size_t first = _next_rowid - _first_rowid;
        if (is_nullable()) {
            // Every cell in this run is present, including a nullable false.
            _sparse_builder->add_non_nulls(first, *num_written);
        } else if (_storage_type == FieldType::OLAP_FIELD_TYPE_BOOL) {
            _sparse_builder->add_bools(first, data, *num_written);
        }
    }
    _next_rowid += *num_written;
    if (_use_dense_page) {
        _dense_nulls->add_valid(*num_written);
    } else if (_null_bitmap_builder) {
        _null_bitmap_builder->add_run(false, *num_written);
    }
    return Status::OK();
}

Status ScalarColumnWriter::_append_value_indexes(const uint8_t* data, size_t num_rows) {
    if (_opts.need_zone_map) {
        _zone_map_index_builder->add_values(data, num_rows);
    }
    if (_opts.need_inverted_index) {
        for (const auto& builder : _inverted_index_builders) {
            RETURN_IF_ERROR(builder->add_values(data, num_rows));
        }
    }
    if (_opts.need_bloom_filter) {
        RETURN_IF_ERROR(_bloom_filter_index_builder->add_values(data, num_rows));
    }
    return Status::OK();
}

Status ScalarColumnWriter::_append_dense_indexes(const uint8_t* data, const uint8_t* flags,
                                                 size_t rows, size_t null_count) {
    if (!_opts.need_zone_map && !_opts.need_inverted_index && !_opts.need_bloom_filter) {
        return Status::OK();
    }
    const size_t width = cell_size();
    if (!_opts.need_inverted_index) {
        // ZoneMap and BloomFilter are order-independent within a page: record NULLs once,
        // update ZoneMap in a single typed scan when supported, and feed only non-NULL runs
        // to BloomFilter (and to ZoneMap for FLOAT/DOUBLE, V1 DATE/DATETIME/DECIMAL, and strings).
        if (null_count != 0) {
            RETURN_IF_ERROR(_append_null_indexes(null_count));
        }
        bool need_zm_runs = false;
        if (_opts.need_zone_map) {
            need_zm_runs = !try_update_zone_map_masked(_storage_type, _zone_map_index_builder.get(),
                                                       data, flags, rows);
        }
        if (need_zm_runs || _opts.need_bloom_filter) {
            for (size_t i = 0; i < rows;) {
                if (flags[i] != 0) {
                    const auto* next_valid =
                            static_cast<const uint8_t*>(memchr(flags + i, 0, rows - i));
                    if (next_valid == nullptr) {
                        break;
                    }
                    i = static_cast<size_t>(next_valid - flags);
                }
                const auto* next_null = static_cast<const uint8_t*>(memchr(flags + i, 1, rows - i));
                const size_t end =
                        next_null != nullptr ? static_cast<size_t>(next_null - flags) : rows;
                if (need_zm_runs) {
                    _zone_map_index_builder->add_values(data + i * width, end - i);
                }
                if (_opts.need_bloom_filter) {
                    RETURN_IF_ERROR(
                            _bloom_filter_index_builder->add_values(data + i * width, end - i));
                }
                i = end;
            }
        }
        return Status::OK();
    }
    // Both kinds of runs advance inverted index rowids. Never index the zero/empty
    // placeholders, or group NULLs after the values.
    for (size_t i = 0; i < rows;) {
        const bool is_null = flags[i] != 0;
        const auto* run_end =
                static_cast<const uint8_t*>(memchr(flags + i, is_null ? 0 : 1, rows - i));
        const size_t end = run_end != nullptr ? static_cast<size_t>(run_end - flags) : rows;
        if (is_null) {
            RETURN_IF_ERROR(_append_null_indexes(end - i));
        } else {
            RETURN_IF_ERROR(_append_value_indexes(data + i * width, end - i));
        }
        i = end;
    }
    return Status::OK();
}

const uint8_t* ScalarColumnWriter::_prepare_dense_cells(const IColumn* values, size_t row_pos,
                                                        const uint8_t* map, size_t n, size_t valid,
                                                        uint8_t* dst) {
    if (is_adaptive_dense_slice_type(_storage_type)) {
        if (valid == 0) {
            _buffers.cells.resize(n);
            std::fill_n(_buffers.cells.data(), n, Slice());
            memset(dst, 1, n);
            return reinterpret_cast<const uint8_t*>(_buffers.cells.data());
        }
        if (_storage_type == FieldType::OLAP_FIELD_TYPE_CHAR) {
            // StorageLayout<CHAR> pads only non-NULL rows and leaves NULL rows as
            // empty Slices without inspecting potentially oversized NULL payloads.
            const uint8_t* cells =
                    StorageLayout<FieldType::OLAP_FIELD_TYPE_CHAR>::column_to_storage(
                            *values, row_pos, n, get_column()->length(), map, _buffers);
            for (size_t i = 0; i < n; ++i) {
                dst[i] = map[i] != 0;
            }
            return cells;
        }
        const uint8_t* cells = column_to_storage(_storage_type, *values, row_pos, n, _buffers);
        auto* slices = _buffers.cells.data();
        for (size_t i = 0; i < n; ++i) {
            const uint8_t is_null = map[i] != 0;
            dst[i] = is_null;
            if (is_null) {
                slices[i] = Slice();
            }
        }
        return cells;
    }

    const size_t width = cell_size();
    auto& cells = _buffers.bytes;
    if (valid == 0) {
        cells.resize(n * width);
        memset(cells.data(), 0, cells.size());
        memset(dst, 1, n);
        return cells.data();
    }
    const uint8_t* source = column_to_storage(_storage_type, *values, row_pos, n, _buffers);
    if (source == cells.data()) {
        // FloatingPoint (when a NaN is present) and V1 DATE/DATETIME/DECIMAL
        // write converted cells into _buffers.bytes; zero NULL slots in place.
        mask_null_values_in_place(cells.data(), width, map, n, dst);
    } else {
        DCHECK(source < cells.data() || source >= cells.data() + cells.size());
        cells.resize(n * width);
        mask_null_fixed_width(source, width, map, n, cells.data(), dst);
    }
    return cells.data();
}

Status ScalarColumnWriter::_append_dense_prepared(const uint8_t* cells, const uint8_t* flags,
                                                  size_t n, size_t valid, bool flags_in_place,
                                                  size_t* consumed) {
    const size_t width = cell_size();
    size_t off = 0;
    while (off < n && _use_dense_page) {
        DCHECK_LT(_dense_nulls->row_count, kMaxDensePageRows);
        size_t written = std::min(n - off, kMaxDensePageRows - _dense_nulls->row_count);
        const uint8_t* slice_cells = cells + off * width;
        const uint8_t* slice_flags = flags + off;
        RETURN_IF_ERROR(_page_builder->add(slice_cells, &written));
        DCHECK_GT(written, 0);
        DCHECK(!flags_in_place || written == n);
        const size_t written_nulls =
                (valid == 0) ? written
                : (written == n && off == 0)
                        ? (n - valid)
                        : (written -
                           simd::count_zero_num(reinterpret_cast<const int8_t*>(slice_flags),
                                                written));
        if (!flags_in_place) {
            if (written_nulls != 0) {
                _dense_nulls->ensure_flags_materialized();
                const size_t start = _dense_nulls->flags.size();
                _dense_nulls->flags.resize(start + written);
                memcpy(_dense_nulls->flags.data() + start, slice_flags, written);
            } else if (!_dense_nulls->flags.empty()) {
                const size_t start = _dense_nulls->flags.size();
                _dense_nulls->flags.resize(start + written);
                memset(_dense_nulls->flags.data() + start, 0, written);
            }
        }
        if (written_nulls == written) {
            RETURN_IF_ERROR(_append_null_indexes(written));
        } else if (written_nulls == 0) {
            RETURN_IF_ERROR(_append_value_indexes(slice_cells, written));
        } else {
            RETURN_IF_ERROR(
                    _append_dense_indexes(slice_cells, slice_flags, written, written_nulls));
        }
        _dense_nulls->row_count += written;
        _dense_nulls->null_count += written_nulls;
        _next_rowid += written;
        off += written;
        if (_page_builder->is_page_full() || _dense_nulls->row_count >= kMaxDensePageRows) {
            RETURN_IF_ERROR(finish_current_page());
        }
    }
    *consumed = off;
    return Status::OK();
}

Status ScalarColumnWriter::_append_dense(const IColumn* values, size_t row_pos,
                                         const uint8_t* null_map, size_t num_rows,
                                         size_t* consumed) {
    DORIS_CHECK(is_supported_adaptive_dense_field_type(_storage_type));
    const bool is_slice = is_adaptive_dense_slice_type(_storage_type);
    const size_t width = cell_size();
    const EncodingTypePB value_encoding = _encoding_info->encoding();
    const bool fixed_slot_builder =
            !is_slice && (value_encoding == BIT_SHUFFLE || value_encoding == PLAIN_ENCODING);
    std::array<uint8_t, kDenseChunkRows> chunk_flags;
    size_t pos = 0;
    RETURN_IF_CATCH_EXCEPTION({
        while (pos < num_rows && _use_dense_page) {
            DCHECK_LT(_dense_nulls->row_count, kMaxDensePageRows);
            size_t n = 0;
            if (fixed_slot_builder) {
                const size_t capacity = _opts.data_page_size / width;
                DCHECK_GT(capacity, _page_builder->count());
                n = std::min({num_rows - pos, kMaxDensePageRows - _dense_nulls->row_count,
                              capacity - _page_builder->count()});
            } else {
                n = std::min(num_rows - pos, kDenseChunkRows);
            }

            const uint8_t* map = null_map ? null_map + pos : nullptr;
            const size_t valid = map ? simd::count_zero_num(reinterpret_cast<const int8_t*>(map), n)
                                     : (values ? n : 0);
            if (valid == n) {
                // Prepare the chunk once and feed it across page seals without re-converting
                // or re-padding unconsumed rows.
                const uint8_t* source =
                        (_storage_type == FieldType::OLAP_FIELD_TYPE_CHAR)
                                ? StorageLayout<FieldType::OLAP_FIELD_TYPE_CHAR>::column_to_storage(
                                          *values, row_pos + pos, n, get_column()->length(),
                                          /*null_map=*/nullptr, _buffers)
                                : column_to_storage(_storage_type, *values, row_pos + pos, n,
                                                    _buffers);
                size_t off = 0;
                while (off < n && _use_dense_page) {
                    size_t written = std::min(n - off, kMaxDensePageRows - _dense_nulls->row_count);
                    RETURN_IF_ERROR(
                            _internal_append_data_in_current_page(source + off * width, &written));
                    DCHECK_GT(written, 0);
                    off += written;
                    pos += written;
                    if (_page_builder->is_page_full() ||
                        _dense_nulls->row_count >= kMaxDensePageRows) {
                        RETURN_IF_ERROR(finish_current_page());
                    }
                }
            } else if (fixed_slot_builder) {
                // Fixed-slot builders consume the entire n rows in one add() call, so write
                // normalized flags directly into _dense_nulls->flags without an extra copy.
                _dense_nulls->ensure_flags_materialized();
                auto& flags = _dense_nulls->flags;
                const size_t start = flags.size();
                flags.resize(start + n);
                auto* dst = flags.data() + start;
                const uint8_t* cell_bytes =
                        _prepare_dense_cells(values, row_pos + pos, map, n, valid, dst);
                size_t chunk_consumed = 0;
                RETURN_IF_ERROR(_append_dense_prepared(cell_bytes, dst, n, valid,
                                                       /*flags_in_place=*/true, &chunk_consumed));
                pos += chunk_consumed;
            } else {
                // Variable-width / RLE builders may split a chunk across multiple pages.
                // Prepare cells and normalized flags once and reuse them across page seals.
                const uint8_t* cell_bytes = _prepare_dense_cells(values, row_pos + pos, map, n,
                                                                 valid, chunk_flags.data());
                size_t chunk_consumed = 0;
                RETURN_IF_ERROR(_append_dense_prepared(cell_bytes, chunk_flags.data(), n, valid,
                                                       /*flags_in_place=*/false, &chunk_consumed));
                pos += chunk_consumed;
            }
        }
    });
    *consumed = pos;
    return Status::OK();
}

size_t ScalarColumnWriter::_dense_buffer_size() const {
    return _dense_nulls->flags.allocated_bytes() + _buffers.bytes.allocated_bytes() +
           _buffers.cells.allocated_bytes();
}

void ScalarColumnWriter::_push_back_page(std::unique_ptr<Page> page) {
    const auto& stored = *_pages.emplace_back(std::move(page));
    for (const auto& payload : stored.payloads) {
        _data_size += payload.body.slice().size + kEstimatedPageOverhead + sizeof(PagePointer);
    }
    if (stored.payloads.size() > 1) {
        _data_size += stored.payloads.size() * sizeof(uint32_t);
    }
    for (const auto& data : stored.data) {
        _data_size += data.slice().size;
    }
    if (_dense_nulls) {
        // _pages and Page::data are DorisVectors tracked by Allocator. Charge the
        // remaining plain heap descriptors (Page + protobuf DataPageFooterPB).
        constexpr auto kDescriptorBytes =
                static_cast<int64_t>(sizeof(Page) + sizeof(DataPageFooterPB));
        _dense_nulls->queued_metadata_bytes += kDescriptorBytes;
        CONSUME_THREAD_MEM_TRACKER(kDescriptorBytes);
        // PageIO appends the serialized footer, its length and a checksum.
        _data_size += stored.footer.ByteSizeLong() + 2 * sizeof(uint32_t);
    } else {
        _data_size += kEstimatedPageOverhead;
    }
}

void ScalarColumnWriter::_clear_pages() {
    if (_dense_nulls) {
        // write_block keeps the writer alive for its indexes. Free the backing
        // array too, so DorisVector and manual descriptor charges release together.
        decltype(_pages)().swap(_pages);
        RELEASE_THREAD_MEM_TRACKER(_dense_nulls->queued_metadata_bytes);
        _dense_nulls->queued_metadata_bytes = 0;
    } else {
        _pages.clear();
    }
}

uint64_t ScalarColumnWriter::_estimate_dense_buffer_size() const {
    // Disk admission and segment splitting use this estimate. Sealed pages are already in
    // _data_size; retained scratch capacity is never written.
    uint64_t size = _data_size;
    // OrdinalIndexWriter only gets the pointers in write_data(), after admission. One page
    // is inline; otherwise each entry has a length byte, an 8-byte key and varint64/32
    // offset/size (at most 10/5 bytes).
    if (_pages.size() > 1) {
        constexpr size_t max_entry = 1 + sizeof(ordinal_t) + 10 + 5;
        // Page type and size (2+6), nested leaf footer (2+6+2), length and CRC.
        constexpr size_t max_overhead = 2 + 6 + 2 + 6 + 2 + 2 * sizeof(uint32_t);
        size += _pages.size() * max_entry + max_overhead;
    }
    const EncodingTypePB enc = _encoding_info->encoding();
    const bool has_open_page =
            _use_dense_page ? (_dense_nulls->row_count > 0) : (_next_rowid > _first_rowid);
    if (has_open_page) {
        // BitShuffle reports only its header before finish(). BinaryDict includes
        // the pending IDs or plain fallback, but its word page has a separate footer.
        size += _page_builder->size() + kEstimatedPageOverhead;
        if (enc == BIT_SHUFFLE) {
            size += _page_builder->get_raw_data_size();
        } else if (enc == DICT_ENCODING) {
            size += kEstimatedPageOverhead;
        }
        if (_use_dense_page) {
            if (_dense_nulls->null_count != 0) {
                size += BitmapSize(_dense_nulls->row_count);
            }
        } else if (_null_bitmap_builder) {
            size += _null_bitmap_builder->size();
        }
    } else if (enc == DICT_ENCODING) {
        // Sealing data pages clears open rows, but write_data() still emits the pending
        // column dictionary page; BinaryDictPageBuilder::size() includes _dict_builder->size().
        size += _page_builder->size() + kEstimatedPageOverhead;
    }
    return size;
}

uint64_t ScalarColumnWriter::estimate_buffer_size() {
    uint64_t size = _dense_nulls
                            ? _estimate_dense_buffer_size()
                            : _data_size + _page_builder->size() +
                                      (_null_bitmap_builder ? _null_bitmap_builder->size() : 0);
    size += _ordinal_index_builder->size();
    if (_opts.need_zone_map) {
        size += _zone_map_index_builder->size();
    }
    if (_opts.need_bloom_filter) {
        size += _bloom_filter_index_builder->size();
    }
    return size;
}

Status ScalarColumnWriter::finish() {
    RETURN_IF_ERROR(finish_current_page());
    _opts.meta->set_num_rows(_next_rowid);
    return Status::OK();
}

Status ScalarColumnWriter::write_data() {
    auto offset = _file_writer->bytes_appended();
    auto collect_uncompressed_bytes = [](const PageFooterPB& footer) {
        return footer.uncompressed_size() + footer.ByteSizeLong() +
               sizeof(uint32_t) /* footer size */ + sizeof(uint32_t) /* checksum */;
    };
    // Group payloads together before the ordinal pages. A sequential length
    // scan (including read-ahead) then sees a contiguous run of small pages.
    if (_split_string_pages) {
        for (auto& page : _pages) {
            // For lengths [3, 0, 5] split after "abc", the starts are 0 and 3.
            uint32_t start = 0;
            for (const auto& payload : page->payloads) {
                PagePointerPB* link;
                if (page->payloads.size() == 1) {
                    link = page->footer.mutable_string_payload();
                } else {
                    auto* entry = page->footer.add_string_payloads();
                    entry->set_start_offset(start);
                    link = entry->mutable_page_pointer();
                    start += payload.raw_size;
                }
                RETURN_IF_ERROR(
                        _write_string_payload(payload.body.slice(), payload.raw_size, link));
            }
        }
    }
    for (auto& page : _pages) {
        _total_uncompressed_data_pages_size += collect_uncompressed_bytes(page->footer);
        RETURN_IF_ERROR(_write_data_page(page.get()));
    }
    _clear_pages();
    // write column dict
    if (_encoding_info->encoding() == DICT_ENCODING) {
        OwnedSlice dict_body;
        OwnedSlice dict_payload;
        RETURN_IF_ERROR(_page_builder->get_dictionary_page(
                &dict_body, _split_string_pages ? &dict_payload : nullptr));
        EncodingTypePB dict_word_page_encoding;
        RETURN_IF_ERROR(_page_builder->get_dictionary_page_encoding(&dict_word_page_encoding));

        PageFooterPB footer;
        footer.set_type(DICTIONARY_PAGE);
        footer.set_uncompressed_size(cast_set<uint32_t>(dict_body.slice().get_size()));
        if (!dict_payload.slice().empty()) {
            const auto bytes = cast_set<uint32_t>(dict_payload.slice().size);
            OwnedSlice compressed;
            RETURN_IF_ERROR(PageIO::compress_page_body(_compress_codec,
                                                       _opts.compression_min_space_saving,
                                                       {dict_payload.slice()}, &compressed));
            RETURN_IF_ERROR(_write_string_payload(
                    compressed.slice().empty() ? dict_payload.slice() : compressed.slice(), bytes,
                    footer.mutable_string_payload()));
            dict_word_page_encoding = SPLIT_BINARY_ENCODING;
        }
        footer.mutable_dict_page_footer()->set_encoding(dict_word_page_encoding);
        _total_uncompressed_data_pages_size += collect_uncompressed_bytes(footer);

        PagePointer dict_pp;
        RETURN_IF_ERROR(PageIO::compress_and_write_page(
                _compress_codec, _opts.compression_min_space_saving, _file_writer,
                {dict_body.slice()}, footer, &dict_pp));
        dict_pp.to_proto(_opts.meta->mutable_dict_page());
    }
    _total_compressed_data_pages_size += _file_writer->bytes_appended() - offset;
    _page_builder.reset();
    // write_block keeps finished writers for their indexes, not their page scratch.
    if (_dense_nulls) {
        _dense_nulls->flags = PaddedPODArray<uint8_t>();
        _buffers.bytes = PaddedPODArray<uint8_t>();
        _buffers.cells = PaddedPODArray<Slice>();
        _null_bitmap_builder.reset();
    }
    return Status::OK();
}

Status ScalarColumnWriter::write_ordinal_index() {
    return _ordinal_index_builder->finish(_file_writer, _opts.meta->add_indexes());
}

Status ScalarColumnWriter::write_zone_map() {
    if (_opts.need_zone_map) {
        return _zone_map_index_builder->finish(_file_writer, _opts.meta);
    }
    return Status::OK();
}

Status ScalarColumnWriter::write_inverted_index() {
    if (_opts.need_inverted_index) {
        for (const auto& builder : _inverted_index_builders) {
            RETURN_IF_ERROR(builder->finish());
        }
    }
    return Status::OK();
}

Status ScalarColumnWriter::write_bloom_filter_index() {
    if (_opts.need_bloom_filter) {
        return _bloom_filter_index_builder->finish(_file_writer, _opts.meta->add_indexes());
    }
    return Status::OK();
}

// Only lengths participate in the column ordinal index. Each character page has its own CRC.
Status ScalarColumnWriter::_write_string_payload(const Slice& body, uint32_t raw_size,
                                                 PagePointerPB* link) {
    PageFooterPB footer;
    footer.set_type(STRING_PAYLOAD_PAGE);
    footer.set_uncompressed_size(raw_size);
    PagePointer pp;
    RETURN_IF_ERROR(PageIO::write_page(_file_writer, {body}, footer, &pp));
    pp.to_proto(link);
    _total_uncompressed_data_pages_size += raw_size + footer.ByteSizeLong() + 2 * sizeof(uint32_t);
    return Status::OK();
}

// write a data page into file and update ordinal index
Status ScalarColumnWriter::_write_data_page(Page* page) {
    PagePointer pp;
    std::vector<Slice> compressed_body;
    for (auto& data : page->data) {
        compressed_body.push_back(data.slice());
    }
    RETURN_IF_ERROR(PageIO::write_page(_file_writer, compressed_body, page->footer, &pp));
    _ordinal_index_builder->append_entry(page->footer.data_page_footer().first_ordinal(), pp);
    return Status::OK();
}

Status ScalarColumnWriter::finish_current_page() {
    if (_next_rowid == _first_rowid) {
        return Status::OK();
    }
    if (_opts.need_zone_map) {
        // If the number of rows in the current page is less than the threshold,
        // we will invalidate zone map index for this page by set pass_all to true.
        if (_next_rowid - _first_rowid < config::zone_map_row_num_threshold) {
            _zone_map_index_builder->invalid_page_zone_map();
        }
        RETURN_IF_ERROR(_zone_map_index_builder->flush());
    }

    if (_opts.need_bloom_filter) {
        RETURN_IF_ERROR(_bloom_filter_index_builder->flush());
    }

    const size_t page_rows = _next_rowid - _first_rowid;
    const bool dense_page = _use_dense_page;
    size_t page_nulls = 0;
    if (dense_page) {
        DORIS_CHECK(_page_builder->count() == _dense_nulls->row_count);
        DORIS_CHECK(_dense_nulls->row_count == page_rows);
        page_nulls = _dense_nulls->null_count;
        // Scan and compaction sizing use non-NULL bytes, not the physical slot count.
        // Slice types write 0-byte empty Slices for NULLs so get_raw_data_size() already
        // sums only non-NULL payload bytes.
        if (is_adaptive_dense_slice_type(_storage_type)) {
            _raw_data_bytes += _page_builder->get_raw_data_size();
        } else {
            _raw_data_bytes += (page_rows - page_nulls) * cell_size();
        }
    } else {
        DCHECK_LE(_page_builder->count(), page_rows);
        page_nulls = page_rows - _page_builder->count();
        _raw_data_bytes += _page_builder->get_raw_data_size();
    }

    // Finish the ordinary layout before choosing the position representation.
    OwnedSlice encoded_values;
    DorisVector<OwnedSlice> payloads;
    RETURN_IF_ERROR(_page_builder->finish_with_payload(&encoded_values,
                                                       _split_string_pages ? &payloads : nullptr));
    RETURN_IF_ERROR(_page_builder->reset());

    OwnedSlice nullmap;
    if (dense_page) {
        RETURN_IF_ERROR(_dense_nulls->finish(&nullmap));
    } else if (_null_bitmap_builder) {
        if (_null_bitmap_builder->has_null()) {
            RETURN_IF_ERROR(_null_bitmap_builder->finish(&nullmap));
        }
        _null_bitmap_builder->reset();
    }

    // prepare data page footer
    std::unique_ptr<Page> page(new Page());
    page->footer.set_type(DATA_PAGE);
    auto* data_page_footer = page->footer.mutable_data_page_footer();
    data_page_footer->set_first_ordinal(_first_rowid);
    data_page_footer->set_num_values(page_rows);
    data_page_footer->set_nullmap_size(cast_set<uint32_t>(nullmap.slice().size));
    if (dense_page) {
        data_page_footer->set_is_dense_null(true);
    }
    if (_new_page_callback != nullptr) {
        _new_page_callback->put_extra_info_in_page(data_page_footer);
    }
    if (_sparse_builder && !dense_page) {
        // SMALLINT positions are collected from the finished plain page. This
        // lets us stop as soon as the final page's exception budget is exhausted.
        const bool smallint =
                !is_nullable() && _storage_type == FieldType::OLAP_FIELD_TYPE_SMALLINT;
        auto& stream = is_nullable() ? nullmap : encoded_values;
        bool sparse;
        RETURN_IF_CATCH_EXCEPTION({
            sparse = smallint ? _sparse_builder->finish_smallint(data_page_footer, &stream)
                              : _sparse_builder->finish(data_page_footer, stream.slice().size,
                                                        is_nullable(), &stream);
        });
        if (sparse) {
            _opts.meta->set_sparse_value_encoding(_encoding_info->encoding());
            _opts.meta->set_encoding(smallint ? SPARSE_SMALLINT_ENCODING : SPARSE_ENCODING);
        }
    }

    page->payloads.reserve(payloads.size());
    for (auto& payload : payloads) {
        auto& part = page->payloads.emplace_back();
        part.raw_size = cast_set<uint32_t>(payload.slice().size);
        RETURN_IF_ERROR(PageIO::compress_page_body(_compress_codec,
                                                   _opts.compression_min_space_saving,
                                                   {payload.slice()}, &part.body));
        if (part.body.slice().empty()) {
            part.body = std::move(payload);
        }
    }
    std::vector<Slice> body {encoded_values.slice()};
    if (!nullmap.slice().empty()) {
        body.push_back(nullmap.slice());
    }
    page->footer.set_uncompressed_size(cast_set<uint32_t>(Slice::compute_total_size(body)));
    OwnedSlice compressed_body;
    RETURN_IF_ERROR(PageIO::compress_page_body(_compress_codec, _opts.compression_min_space_saving,
                                               body, &compressed_body));
    RETURN_IF_CATCH_EXCEPTION({
        if (compressed_body.slice().empty()) {
            // BitShuffle transfers its compression-bound allocation to the slice.
            // Avoid queuing page-sized buffers of padding for highly compressible
            // dense slots. Keep small savings and outer-compressed pages zero-copy.
            if (dense_page && _encoding_info->encoding() == BIT_SHUFFLE) {
                const size_t slot_bytes = page_rows * cell_size();
                const size_t bytes = encoded_values.slice().size;
                if (slot_bytes >= 4096 && bytes < slot_bytes / 2) {
                    OwnedSlice tight(bytes);
                    memcpy(tight.data(), encoded_values.data(), bytes);
                    encoded_values = std::move(tight);
                }
            }
            page->data.reserve(2);
            page->data.emplace_back(std::move(encoded_values));
            page->data.emplace_back(std::move(nullmap));
        } else {
            // page body is compressed
            page->data.emplace_back(std::move(compressed_body));
        }

        _push_back_page(std::move(page));
    });
    _first_rowid = _next_rowid;
    if (_dense_nulls) {
        if (dense_page) {
            // When the finished page exceeds 80% NULLs, switch the next page back
            // to compact RLE layout so sparse runs collapse instead of multiplying pages.
            if (page_nulls * kAdaptiveNullDenominator > page_rows * kDenseToCompactNullNumerator) {
                if (_null_bitmap_builder == nullptr) {
                    RETURN_IF_CATCH_EXCEPTION(
                            { _null_bitmap_builder = std::make_unique<NullBitmapBuilder>(); });
                }
                _use_dense_page = false;
            }
        } else if (page_nulls * kAdaptiveNullDenominator <=
                   page_rows * kCompactToDenseNullNumerator) {
            // Hysteresis recovery: once a compact page drops to <=60% NULLs, resume
            // dense pages for subsequent batches.
            _use_dense_page = true;
        }
    }
    return Status::OK();
}

////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////
// offset column writer
////////////////////////////////////////////////////////////////////////////////

OffsetColumnWriter::OffsetColumnWriter(const ColumnWriterOptions& opts, TabletColumnPtr column,
                                       io::FileWriter* file_writer)
        : ScalarColumnWriter(opts, std::move(column), file_writer) {
    // now we only explain data in offset column as uint64
    DCHECK(get_column()->type() == FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT);
}

OffsetColumnWriter::~OffsetColumnWriter() = default;

Status OffsetColumnWriter::init() {
    RETURN_IF_ERROR(ScalarColumnWriter::init());
    register_flush_page_callback(this);
    _next_offset = 0;
    return Status::OK();
}

Status OffsetColumnWriter::append(const IColumn& column, size_t row_pos, size_t num_rows) {
    const auto* offsets = assert_cast<const ColumnOffset64&>(column).get_data().data() + row_pos;
    size_t pos = 0;
    while (pos < num_rows) {
        size_t num_written = num_rows - pos;
        RETURN_IF_ERROR(append_data_in_current_page(reinterpret_cast<const uint8_t*>(offsets + pos),
                                                    &num_written));
        pos += num_written;
        // Callers provide one extra tail offset after the written rows so the page footer can
        // store the next array item ordinal for the current page.
        _next_offset = offsets[pos];
        if (_page_builder->is_page_full()) {
            // get next data for next array_item_rowid
            RETURN_IF_ERROR(finish_current_page());
        }
    }
    return Status::OK();
}

void OffsetColumnWriter::put_extra_info_in_page(DataPageFooterPB* footer) {
    footer->set_next_array_item_ordinal(_next_offset);
}

Status NullMapColumnWriter::append(const IColumn& null_map, size_t row_pos, size_t num_rows) {
    // The flags are UInt8 and the column TINYINT; their bytes are the stored cells as they are.
    return append_data(assert_cast<const ColumnUInt8&>(null_map).get_data().data() + row_pos,
                       num_rows);
}

StructColumnWriter::StructColumnWriter(
        const ColumnWriterOptions& opts, TabletColumnPtr column, NullMapColumnWriter* null_writer,
        std::vector<std::unique_ptr<ColumnWriter>>& sub_column_writers)
        : ColumnWriter(std::move(column), opts.meta->is_nullable(), opts.meta), _opts(opts) {
    for (auto& sub_column_writer : sub_column_writers) {
        _sub_column_writers.push_back(std::move(sub_column_writer));
    }
    _num_sub_column_writers = _sub_column_writers.size();
    DCHECK(_num_sub_column_writers >= 1);
    if (is_nullable()) {
        _null_writer.reset(null_writer);
    }
}

Status StructColumnWriter::init() {
    for (auto& column_writer : _sub_column_writers) {
        RETURN_IF_ERROR(column_writer->init());
    }
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->init());
    }
    return Status::OK();
}

Status StructColumnWriter::write_inverted_index() {
    if (_opts.need_inverted_index) {
        for (auto& column_writer : _sub_column_writers) {
            RETURN_IF_ERROR(column_writer->write_inverted_index());
        }
    }
    return Status::OK();
}

Status StructColumnWriter::append(const IColumn& column, size_t row_pos, size_t num_rows) {
    const uint8_t* null_map = nullptr;
    const IColumn& nested = peel_nullable(column, row_pos, &null_map);
    const auto* col_struct = assert_cast<const ColumnStruct*>(&nested);
    for (size_t i = 0; i < _num_sub_column_writers; ++i) {
        RETURN_IF_ERROR(
                _sub_column_writers[i]->append(*col_struct->get_column_ptr(i), row_pos, num_rows));
    }
    if (is_nullable()) {
        DORIS_CHECK(null_map != nullptr);
        RETURN_IF_ERROR(_null_writer->append(
                assert_cast<const ColumnNullable&>(column).get_null_map_column(), row_pos,
                num_rows));
    }
    return Status::OK();
}

uint64_t StructColumnWriter::estimate_buffer_size() {
    uint64_t size = 0;
    for (auto& column_writer : _sub_column_writers) {
        size += column_writer->estimate_buffer_size();
    }
    size += is_nullable() ? _null_writer->estimate_buffer_size() : 0;
    return size;
}

Status StructColumnWriter::finish() {
    for (auto& column_writer : _sub_column_writers) {
        RETURN_IF_ERROR(column_writer->finish());
    }
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->finish());
    }
    _opts.meta->set_num_rows(get_next_rowid());
    return Status::OK();
}

Status StructColumnWriter::write_data() {
    for (auto& column_writer : _sub_column_writers) {
        RETURN_IF_ERROR(column_writer->write_data());
    }
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->write_data());
    }
    return Status::OK();
}

Status StructColumnWriter::write_ordinal_index() {
    for (auto& column_writer : _sub_column_writers) {
        RETURN_IF_ERROR(column_writer->write_ordinal_index());
    }
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->write_ordinal_index());
    }
    return Status::OK();
}

Status StructColumnWriter::finish_current_page() {
    return Status::NotSupported("struct writer has no data, can not finish_current_page");
}

Status StructColumnWriter::seal_dense_pages() {
    for (auto& column_writer : _sub_column_writers) {
        RETURN_IF_ERROR(column_writer->seal_dense_pages());
    }
    return Status::OK();
}

ArrayColumnWriter::ArrayColumnWriter(const ColumnWriterOptions& opts, TabletColumnPtr column,
                                     OffsetColumnWriter* offset_writer,
                                     NullMapColumnWriter* null_writer,
                                     std::unique_ptr<ColumnWriter> item_writer)
        : ColumnWriter(std::move(column), opts.meta->is_nullable(), opts.meta),
          _item_writer(std::move(item_writer)),
          _opts(opts) {
    _offset_writer.reset(offset_writer);
    if (is_nullable()) {
        _null_writer.reset(null_writer);
    }
}

Status ArrayColumnWriter::init() {
    RETURN_IF_ERROR(_offset_writer->init());
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->init());
    }
    RETURN_IF_ERROR(_item_writer->init());
    if (_opts.need_inverted_index) {
        auto* writer = dynamic_cast<ScalarColumnWriter*>(_item_writer.get());
        if (writer != nullptr) {
            RETURN_IF_ERROR(IndexColumnWriter::create(get_column(), &_inverted_index_writer,
                                                      _opts.index_file_writer,
                                                      _opts.inverted_indexes[0]));
            // Same unconditional forwarding as the scalar path: after
            // create()/init(), before any array value is added.
            _inverted_index_writer->set_direct_load(_opts.is_direct_load);
        }
    }
    if (_opts.need_ann_index) {
        if (dynamic_cast<ScalarColumnWriter*>(_item_writer.get()) == nullptr) {
            return Status::NotSupported(
                    "Ann index can only be build on array with scalar type. but got {} as nested",
                    get_column()->get_sub_column(0).type());
        }
        _ann_index_writer =
                std::make_unique<AnnIndexColumnWriter>(_opts.index_file_writer, _opts.ann_index);
        RETURN_IF_ERROR(_ann_index_writer->init());
    }
    return Status::OK();
}

Status ArrayColumnWriter::write_inverted_index() {
    if (_opts.need_inverted_index) {
        return _inverted_index_writer->finish();
    }
    return Status::OK();
}

Status ArrayColumnWriter::write_ann_index() {
    if (_opts.need_ann_index) {
        return _ann_index_writer->finish();
    }
    return Status::OK();
}

Status ArrayColumnWriter::append(const IColumn& column, size_t row_pos, size_t num_rows) {
    const uint8_t* null_map = nullptr;
    const IColumn& nested = peel_nullable(column, row_pos, &null_map);
    const auto* col_array = assert_cast<const ColumnArray*>(&nested);

    size_t element_cnt = 0;
    RETURN_IF_CATCH_EXCEPTION({
        element_cnt = rebase_offsets(col_array->get_offsets(), row_pos, num_rows,
                                     _item_writer->get_next_rowid(), _offsets_buffer.get());
    });
    const size_t first_item = col_array->offset_at(cast_set<ssize_t, size_t, false>(row_pos));
    const IColumn& items = col_array->get_data();
    if (element_cnt > 0) {
        RETURN_IF_ERROR(_item_writer->append(items, first_item, element_cnt));
    }

    const auto& item_column = get_column()->get_sub_column(0);
    if (_inverted_index_writer != nullptr) {
        RETURN_IF_ERROR(feed_array_index(_inverted_index_writer.get(), item_column.type(), items,
                                         first_item, *_offsets_buffer, null_map, _index_buffers,
                                         item_column.length()));
    }
    if (_ann_index_writer != nullptr) {
        RETURN_IF_ERROR(feed_array_index(_ann_index_writer.get(), item_column.type(), items,
                                         first_item, *_offsets_buffer, nullptr, _index_buffers,
                                         item_column.length()));
    }

    RETURN_IF_ERROR(_offset_writer->append(*_offsets_buffer, 0, num_rows));

    if (is_nullable()) {
        DORIS_CHECK(null_map != nullptr);
        RETURN_IF_ERROR(_null_writer->append(
                assert_cast<const ColumnNullable&>(column).get_null_map_column(), row_pos,
                num_rows));
    }
    return Status::OK();
}

uint64_t ArrayColumnWriter::estimate_buffer_size() {
    return _offset_writer->estimate_buffer_size() +
           (is_nullable() ? _null_writer->estimate_buffer_size() : 0) +
           _item_writer->estimate_buffer_size();
}

Status ArrayColumnWriter::finish() {
    RETURN_IF_ERROR(_offset_writer->finish());
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->finish());
    }
    RETURN_IF_ERROR(_item_writer->finish());
    _opts.meta->set_num_rows(get_next_rowid());
    return Status::OK();
}

Status ArrayColumnWriter::write_data() {
    RETURN_IF_ERROR(_offset_writer->write_data());
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->write_data());
    }
    RETURN_IF_ERROR(_item_writer->write_data());
    return Status::OK();
}

Status ArrayColumnWriter::write_ordinal_index() {
    RETURN_IF_ERROR(_offset_writer->write_ordinal_index());
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->write_ordinal_index());
    }
    if (!has_empty_items()) {
        RETURN_IF_ERROR(_item_writer->write_ordinal_index());
    }
    return Status::OK();
}

Status ArrayColumnWriter::append_nulls(size_t num_rows) {
    // Every NULL row is an empty array: num_rows + 1 offsets at the next item ordinal.
    _offsets_buffer->get_data().assign(num_rows + 1,
                                       cast_set<UInt64>(_item_writer->get_next_rowid()));
    RETURN_IF_ERROR(_offset_writer->append(*_offsets_buffer, 0, num_rows));
    if (!is_nullable()) {
        return Status::OK();
    }
    const auto nulls = ColumnUInt8::create(num_rows, 1);
    return _null_writer->append(*nulls, 0, num_rows);
}

Status ArrayColumnWriter::finish_current_page() {
    return Status::NotSupported("array writer has no data, can not finish_current_page");
}

Status ArrayColumnWriter::seal_dense_pages() {
    return _item_writer->seal_dense_pages();
}

/// ============================= MapColumnWriter =====================////
MapColumnWriter::MapColumnWriter(const ColumnWriterOptions& opts, TabletColumnPtr column,
                                 NullMapColumnWriter* null_writer,
                                 OffsetColumnWriter* offset_writer,
                                 std::vector<std::unique_ptr<ColumnWriter>>& kv_writers)
        : ColumnWriter(std::move(column), opts.meta->is_nullable(), opts.meta), _opts(opts) {
    CHECK_EQ(kv_writers.size(), 2);
    _offsets_writer.reset(offset_writer);
    if (is_nullable()) {
        _null_writer.reset(null_writer);
    }
    for (auto& sub_writers : kv_writers) {
        _kv_writers.push_back(std::move(sub_writers));
    }
}

Status MapColumnWriter::init() {
    RETURN_IF_ERROR(_offsets_writer->init());
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->init());
    }
    // here register_flush_page_callback to call this.put_extra_info_in_page()
    // when finish cur data page
    for (auto& sub_writer : _kv_writers) {
        RETURN_IF_ERROR(sub_writer->init());
    }
    return Status::OK();
}

uint64_t MapColumnWriter::estimate_buffer_size() {
    size_t estimate = 0;
    for (auto& sub_writer : _kv_writers) {
        estimate += sub_writer->estimate_buffer_size();
    }
    estimate += _offsets_writer->estimate_buffer_size();
    if (is_nullable()) {
        estimate += _null_writer->estimate_buffer_size();
    }
    return estimate;
}

Status MapColumnWriter::finish() {
    RETURN_IF_ERROR(_offsets_writer->finish());
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->finish());
    }
    for (auto& sub_writer : _kv_writers) {
        RETURN_IF_ERROR(sub_writer->finish());
    }
    _opts.meta->set_num_rows(get_next_rowid());
    return Status::OK();
}

Status MapColumnWriter::append(const IColumn& column, size_t row_pos, size_t num_rows) {
    const uint8_t* null_map = nullptr;
    const IColumn& nested = peel_nullable(column, row_pos, &null_map);
    const auto* col_map = assert_cast<const ColumnMap*>(&nested);

    size_t elem_size = 0;
    RETURN_IF_CATCH_EXCEPTION({
        elem_size = rebase_offsets(col_map->get_offsets(), row_pos, num_rows,
                                   _kv_writers[0]->get_next_rowid(), _map_offsets_buffer.get());
    });

    if (elem_size > 0) {
        const size_t first_item = col_map->offset_at(cast_set<ssize_t, size_t, false>(row_pos));
        RETURN_IF_ERROR(_kv_writers[0]->append(*col_map->get_keys_ptr(), first_item, elem_size));
        RETURN_IF_ERROR(_kv_writers[1]->append(*col_map->get_values_ptr(), first_item, elem_size));
    }

    RETURN_IF_ERROR(_offsets_writer->append(*_map_offsets_buffer, 0, num_rows));

    if (is_nullable()) {
        DORIS_CHECK(null_map != nullptr);
        RETURN_IF_ERROR(_null_writer->append(
                assert_cast<const ColumnNullable&>(column).get_null_map_column(), row_pos,
                num_rows));
    }
    return Status::OK();
}

Status MapColumnWriter::write_data() {
    RETURN_IF_ERROR(_offsets_writer->write_data());
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->write_data());
    }
    for (auto& sub_writer : _kv_writers) {
        RETURN_IF_ERROR(sub_writer->write_data());
    }
    return Status::OK();
}

Status MapColumnWriter::write_ordinal_index() {
    RETURN_IF_ERROR(_offsets_writer->write_ordinal_index());
    if (is_nullable()) {
        RETURN_IF_ERROR(_null_writer->write_ordinal_index());
    }
    for (auto& sub_writer : _kv_writers) {
        if (sub_writer->get_next_rowid() != 0) {
            RETURN_IF_ERROR(sub_writer->write_ordinal_index());
        }
    }
    return Status::OK();
}

Status MapColumnWriter::finish_current_page() {
    return Status::NotSupported("map writer has no data, can not finish_current_page");
}

Status MapColumnWriter::seal_dense_pages() {
    for (auto& sub_writer : _kv_writers) {
        RETURN_IF_ERROR(sub_writer->seal_dense_pages());
    }
    return Status::OK();
}

Status MapColumnWriter::write_inverted_index() {
    if (_opts.need_inverted_index) {
        return _index_builder->finish();
    }
    return Status::OK();
}

VariantColumnWriter::VariantColumnWriter(const ColumnWriterOptions& opts, TabletColumnPtr column)
        : ColumnWriter(std::move(column), opts.meta->is_nullable(), opts.meta) {
    _impl = std::make_unique<VariantColumnWriterImpl>(opts, get_column());
}

Status VariantColumnWriter::init() {
    return _impl->init();
}

Status VariantColumnWriter::append(const IColumn& column, size_t row_pos, size_t num_rows) {
    const uint8_t* null_map = nullptr;
    const IColumn& nested = peel_nullable(column, row_pos, &null_map);
    RETURN_IF_ERROR(_impl->append(nested, row_pos, num_rows, null_map));
    _next_rowid += num_rows;
    return Status::OK();
}

uint64_t VariantColumnWriter::estimate_buffer_size() {
    return _impl->estimate_buffer_size();
}

uint64_t VariantColumnWriter::get_raw_data_bytes() const {
    return _impl->get_total_data_pages_bytes(&ColumnWriter::get_raw_data_bytes);
}

uint64_t VariantColumnWriter::get_total_uncompressed_data_pages_bytes() const {
    return _impl->get_total_data_pages_bytes(
            &ColumnWriter::get_total_uncompressed_data_pages_bytes);
}

uint64_t VariantColumnWriter::get_total_compressed_data_pages_bytes() const {
    return _impl->get_total_data_pages_bytes(&ColumnWriter::get_total_compressed_data_pages_bytes);
}

Status VariantColumnWriter::finish() {
    return _impl->finish();
}
Status VariantColumnWriter::write_data() {
    return _impl->write_data();
}
Status VariantColumnWriter::write_ordinal_index() {
    return _impl->write_ordinal_index();
}

Status VariantColumnWriter::write_zone_map() {
    return _impl->write_zone_map();
}

Status VariantColumnWriter::write_inverted_index() {
    return _impl->write_inverted_index();
}
Status VariantColumnWriter::write_bloom_filter_index() {
    return _impl->write_bloom_filter_index();
}

} // namespace doris::segment_v2
