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

#include "format/table/iceberg_delete_file_reader_helper.h"

#include <fmt/format.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <stdexcept>
#include <unordered_map>

#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column_dictionary.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exec/common/endian.h"
#include "exec/scan/file_scan_io_context.h"
#include "format/table/deletion_vector_reader.h"
#include "format_v2/native_table_reader.h"
#include "io/file_factory.h"
#include "io/hdfs_builder.h"
#include "runtime/runtime_state.h"
#include "util/debug_points.h"
#include "util/hash_util.hpp"

namespace doris {

namespace {

constexpr const char* ICEBERG_FILE_PATH = "file_path";
constexpr const char* ICEBERG_ROW_POS = "pos";
constexpr size_t ICEBERG_DELETION_VECTOR_MIN_BYTES = 12;

// The unprojected deleted row still belongs to Iceberg's writer schema. Civil nanos must
// survive schema admission even when the visitor reads only file_path and pos.
class IcebergPositionDeleteTableReader final : public format::NativeTableReader {
public:
    IcebergPositionDeleteTableReader() : NativeTableReader(format::FileReadSemantics::iceberg()) {}
};

Status get_position_delete_file_format(const TIcebergDeleteFileDesc& delete_file,
                                       format::FileFormat* file_format) {
    if (file_format == nullptr) {
        return Status::InvalidArgument("position delete file format output is null");
    }
    if (!delete_file.__isset.file_format) {
        return Status::InternalError("Iceberg position delete file is missing file format");
    }
    // A v3 DELETE/MERGE may rewrite old Avro position deletes into Puffin. The input format
    // remains Avro even when the new deletion vector uses a different output format.
    switch (delete_file.file_format) {
    case TFileFormatType::FORMAT_PARQUET:
        *file_format = format::FileFormat::PARQUET;
        return Status::OK();
    case TFileFormatType::FORMAT_ORC:
        *file_format = format::FileFormat::ORC;
        return Status::OK();
    case TFileFormatType::FORMAT_AVRO:
        *file_format = format::FileFormat::AVRO;
        return Status::OK();
    default:
        return Status::NotSupported("Unsupported Iceberg delete file format {}",
                                    delete_file.file_format);
    }
}

Status visit_position_delete_block(const Block& block, size_t read_rows,
                                   IcebergPositionDeleteVisitor* visitor) {
    if (visitor == nullptr) {
        return Status::InvalidArgument("position delete visitor is null");
    }
    if (read_rows == 0) {
        return Status::OK();
    }

    auto name_to_pos_map = block.get_name_to_pos_map();
    auto path_it = name_to_pos_map.find(ICEBERG_FILE_PATH);
    auto pos_it = name_to_pos_map.find(ICEBERG_ROW_POS);
    if (path_it == name_to_pos_map.end() || pos_it == name_to_pos_map.end()) {
        return Status::InternalError("Position delete block is missing required columns");
    }

    ColumnPtr path_column_ptr = block.get_by_position(path_it->second).column;
    ColumnPtr pos_column_ptr = block.get_by_position(pos_it->second).column;
    if (const auto* nullable_col = check_and_get_column<ColumnNullable>(*path_column_ptr);
        nullable_col != nullptr) {
        if (nullable_col->has_null(0, read_rows)) {
            return Status::Corruption(
                    "Iceberg position delete column file_path contains null values");
        }
        path_column_ptr = remove_nullable(path_column_ptr);
    }
    if (const auto* nullable_col = check_and_get_column<ColumnNullable>(*pos_column_ptr);
        nullable_col != nullptr) {
        if (nullable_col->has_null(0, read_rows)) {
            return Status::Corruption("Iceberg position delete column pos contains null values");
        }
        pos_column_ptr = remove_nullable(pos_column_ptr);
    }

    const auto* pos_column = assert_cast<const ColumnInt64*>(pos_column_ptr.get());
    const auto* path_column = path_column_ptr.get();

    if (const auto* string_column = check_and_get_column<ColumnString>(path_column);
        string_column != nullptr) {
        for (size_t i = 0; i < read_rows; ++i) {
            RETURN_IF_ERROR(visitor->visit(string_column->get_data_at(i).to_string(),
                                           pos_column->get_element(i)));
        }
        return Status::OK();
    }

    if (const auto* dict_column = check_and_get_column<ColumnDictI32>(path_column);
        dict_column != nullptr) {
        const auto& codes = dict_column->get_data();
        for (size_t i = 0; i < read_rows; ++i) {
            RETURN_IF_ERROR(visitor->visit(dict_column->get_value(codes[i]).to_string(),
                                           pos_column->get_element(i)));
        }
        return Status::OK();
    }

    return Status::InternalError("Unsupported file_path column type in position delete block");
}

Status decode_deletion_vector_buffer(const char* buf, size_t buffer_size,
                                     roaring::Roaring64Map* rows_to_delete) {
    if (buf == nullptr || rows_to_delete == nullptr) {
        return Status::InvalidArgument("invalid deletion vector decode arguments");
    }
    if (buffer_size < ICEBERG_DELETION_VECTOR_MIN_BYTES) {
        return Status::DataQualityError("Deletion vector file size too small: {}", buffer_size);
    }

    const uint32_t total_length = BigEndian::Load32(buf);
    if (static_cast<uint64_t>(total_length) + 8 != buffer_size) {
        return Status::DataQualityError("Deletion vector length mismatch, expected: {}, actual: {}",
                                        static_cast<uint64_t>(total_length) + 8, buffer_size);
    }

    constexpr static char MAGIC_NUMBER[] = {'\xD1', '\xD3', '\x39', '\x64'};
    if (memcmp(buf + sizeof(total_length), MAGIC_NUMBER, 4) != 0) {
        return Status::DataQualityError("Deletion vector magic number mismatch");
    }

    const uint32_t expected_crc = BigEndian::Load32(buf + sizeof(total_length) + total_length);
    const uint32_t actual_crc =
            HashUtil::zlib_crc_hash(buf + sizeof(total_length), total_length, 0);
    if (actual_crc != expected_crc) {
        return Status::DataQualityError("Deletion vector CRC32 mismatch, expected: {}, actual: {}",
                                        expected_crc, actual_crc);
    }

    try {
        *rows_to_delete |= roaring::Roaring64Map::readSafe(
                buf + 8, buffer_size - ICEBERG_DELETION_VECTOR_MIN_BYTES);
    } catch (const std::runtime_error& e) {
        return Status::DataQualityError("Decode roaring bitmap failed, {}", e.what());
    }
    return Status::OK();
}

} // namespace

IcebergDeleteFileIOContext::IcebergDeleteFileIOContext(RuntimeState* state,
                                                       const io::IOContext* parent) {
    io_ctx.file_cache_stats = &file_cache_stats;
    io_ctx.file_reader_stats = &file_reader_stats;
    if (state != nullptr) {
        init_file_scan_io_context(state, &io_ctx);
    }
    // Query-side delete reads belong to the scanner's LIMIT lifetime while retaining their own
    // I/O statistics. Sink rewrites have no parent scanner and keep an independent context.
    if (parent != nullptr) {
        io_ctx.scan_stop_token = parent->scan_stop_token;
        // Prefer the atomic token: try_stop can concurrently update the parent's legacy flag.
        io_ctx.should_stop = parent->scan_stopped();
    }
}

TFileScanRangeParams build_iceberg_delete_scan_range_params(
        const std::map<std::string, std::string>& hadoop_conf, TFileType::type file_type,
        const std::vector<TNetworkAddress>& broker_addresses) {
    TFileScanRangeParams params;
    params.__set_file_type(file_type);
    params.__set_properties(hadoop_conf);
    // Rewrites can read older HDFS deletes while their output goes to object storage.
    params.__set_hdfs_params(parse_properties(hadoop_conf));
    if (!broker_addresses.empty()) {
        params.__set_broker_addresses(broker_addresses);
    }
    return params;
}

TFileRangeDesc build_iceberg_delete_file_range(const std::string& path, int64_t file_size,
                                               TFileType::type fallback_type,
                                               const std::string& fallback_fs_name) {
    TFileRangeDesc range;
    range.path = path;
    range.start_offset = 0;
    range.size = -1;
    range.file_size = file_size;
    range.__set_file_type(fallback_type);
    range.__set_fs_name(fallback_fs_name);
    FileFactory::resolve_file_location(range.path, range.file_type, range.fs_name);
    return range;
}

bool is_iceberg_deletion_vector(const TIcebergDeleteFileDesc& delete_file) {
    return delete_file.__isset.content && delete_file.content == 3;
}

std::string build_iceberg_deletion_vector_cache_key(const std::string& data_file_path,
                                                    const TIcebergDeleteFileDesc& delete_file) {
    return fmt::format("delete_dv_{}:{}{}:{}#{}#{}", data_file_path.size(), data_file_path,
                       delete_file.path.size(), delete_file.path, delete_file.content_offset,
                       delete_file.content_size_in_bytes);
}

Status validate_iceberg_deletion_vector_descriptor(const TIcebergDeleteFileDesc& delete_file,
                                                   size_t& bytes_read) {
    if (!delete_file.__isset.path || !delete_file.__isset.content_offset ||
        !delete_file.__isset.content_size_in_bytes) {
        return Status::DataQualityError(
                "Iceberg deletion vector descriptor misses "
                "path/content_offset/content_size_in_bytes");
    }
    return validate_iceberg_deletion_vector_read_range(
            delete_file.content_offset, delete_file.content_size_in_bytes, bytes_read);
}

Status read_iceberg_position_delete_file(const TIcebergDeleteFileDesc& delete_file,
                                         const IcebergDeleteFileReaderOptions& options,
                                         IcebergPositionDeleteVisitor* visitor) {
    if (options.state == nullptr || options.profile == nullptr || options.scan_params == nullptr ||
        options.io_ctx == nullptr || visitor == nullptr) {
        return Status::InvalidArgument("invalid position delete reader options");
    }

    TFileRangeDesc delete_range = build_iceberg_delete_file_range(
            delete_file.path, delete_file.__isset.file_size ? delete_file.file_size : -1,
            options.scan_params->__isset.file_type ? options.scan_params->file_type
                                                   : TFileType::FILE_LOCAL,
            options.fs_name != nullptr ? *options.fs_name : std::string());

    format::FileFormat physical_format;
    RETURN_IF_ERROR(get_position_delete_file_format(delete_file, &physical_format));
    auto params = *options.scan_params;
    params.__set_format_type(delete_file.file_format);
    // Delete files have their own schema and row numbering; data-file predicates and table
    // wrappers must not filter delete records before the visitor resolves their target files.
    std::vector<format::ColumnDefinition> columns(2);
    columns[0].identifier = Field::create_field<TYPE_STRING>(ICEBERG_FILE_PATH);
    columns[0].name = ICEBERG_FILE_PATH;
    columns[0].type = make_nullable(std::make_shared<DataTypeString>());
    columns[1].identifier = Field::create_field<TYPE_STRING>(ICEBERG_ROW_POS);
    columns[1].name = ICEBERG_ROW_POS;
    columns[1].type = make_nullable(std::make_shared<DataTypeInt64>());
    auto io_ctx = std::shared_ptr<io::IOContext>(options.io_ctx, [](io::IOContext*) {});
    IcebergPositionDeleteTableReader reader;
    RETURN_IF_ERROR(reader.init({.projected_columns = columns,
                                 .conjuncts = {},
                                 .format = physical_format,
                                 .scan_params = &params,
                                 .io_ctx = std::move(io_ctx),
                                 .runtime_state = options.state,
                                 .scanner_profile = options.profile}));
    // Rewrites request 102400 rows, but native Parquet selections use 16-bit row counts.
    // Split large delete-file row groups rather than overflowing the physical batch contract.
    reader.set_batch_size(
            std::min<size_t>(options.batch_size, std::numeric_limits<uint16_t>::max()));
    format::SplitReadOptions split;
    split.current_range = std::move(delete_range);
    split.current_split_format = physical_format;
    // A rewrite reads the old delete resource, whose key is independent of the data files.
    split.file_encryption = delete_file.__isset.encryption_info
                                    ? std::optional(delete_file.encryption_info)
                                    : std::nullopt;
    RETURN_IF_ERROR(reader.prepare_split(split));
    bool eof = false;
    while (!eof) {
        Block block;
        block.insert(ColumnWithTypeAndName(columns[0].type, ICEBERG_FILE_PATH));
        block.insert(ColumnWithTypeAndName(columns[1].type, ICEBERG_ROW_POS));
        RETURN_IF_ERROR(reader.get_block(&block, &eof));
        // Native readers report cooperative stop as OK/EOF. A rewrite must not commit a prefix
        // of the old positions as if it had reached the physical end of the delete file.
        if (options.state->is_cancelled()) {
            return options.state->cancel_reason();
        }
        if (options.io_ctx->scan_stopped()) {
            return Status::EndOfFile("Iceberg position delete rewrite stopped");
        }
        RETURN_IF_ERROR(visit_position_delete_block(block, block.rows(), visitor));
    }
    return reader.close();
}

Status read_iceberg_deletion_vector(const TIcebergDeleteFileDesc& delete_file,
                                    const IcebergDeleteFileReaderOptions& options,
                                    DeletionVector* rows_to_delete) {
    if (options.state == nullptr || options.profile == nullptr || options.scan_params == nullptr ||
        options.io_ctx == nullptr || rows_to_delete == nullptr) {
        return Status::InvalidArgument("invalid deletion vector reader options");
    }
    size_t bytes_read = 0;
    RETURN_IF_ERROR(validate_iceberg_deletion_vector_descriptor(delete_file, bytes_read));
    DBUG_EXECUTE_IF("IcebergDeleteFileReader.read_deletion_vector.io_error",
                    { return Status::IOError("injected Iceberg deletion vector read failure"); });
    DBUG_EXECUTE_IF("IcebergDeleteFileReader.read_deletion_vector.should_stop",
                    { return Status::EndOfFile("stop read."); });

    DeleteFileDesc desc;
    desc.path = delete_file.path;
    desc.file_size = delete_file.__isset.file_size ? delete_file.file_size : -1;
    desc.fs_name = options.fs_name == nullptr ? "" : *options.fs_name;
    desc.start_offset = delete_file.content_offset;
    desc.size = delete_file.content_size_in_bytes;
    desc.format = DeleteFileDesc::Format::ICEBERG;
    desc.encryption_info =
            delete_file.__isset.encryption_info ? &delete_file.encryption_info : nullptr;
    // Puffin ranges address decrypted bytes; the shared reader translates them to authenticated AGS1 blocks.
    DeletionVectorReader dv_reader(options.state, options.profile, *options.scan_params, desc,
                                   options.io_ctx, options.cache);
    RETURN_IF_ERROR(dv_reader.open());

    std::vector<char> buf(bytes_read);
    const auto read_status = dv_reader.read_at(desc.start_offset, {buf.data(), bytes_read});
    if (options.deletion_vector_file_cache_stats != nullptr) {
        options.deletion_vector_file_cache_stats->merge_from(dv_reader.file_cache_statistics());
    }
    RETURN_IF_ERROR(read_status);
    return decode_deletion_vector_buffer(buf.data(), bytes_read, rows_to_delete);
}

Status decode_iceberg_deletion_vector_buffer(const char* buf, size_t buffer_size,
                                             DeletionVector* rows_to_delete) {
    return decode_deletion_vector_buffer(buf, buffer_size, rows_to_delete);
}

} // namespace doris
