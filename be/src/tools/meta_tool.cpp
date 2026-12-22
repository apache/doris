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

#include <cctz/time_zone.h>
#include <crc32c/crc32c.h>
#include <gen_cpp/olap_file.pb.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gflags/gflags.h>

#include <cctype>
#include <charconv>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "common/logging.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "core/value/large_int_value.h"
#include "cpp/private_member_accessor.hpp"
#include "io/fs/file_reader.h"
#include "io/fs/local_file_system.h"
#include "json2pb/pb_to_json.h"
#include "runtime/exec_env.h"
#include "runtime/memory/cache_manager.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "storage/data_dir.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/olap_common.h"
#include "storage/options.h"
#include "storage/segment/column_meta_accessor.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/common.h"
#include "storage/segment/dense_nullmap.h"
#include "storage/segment/encoding_info.h"
#include "storage/segment/page_pointer.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_column_object_pool.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_meta_manager.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/tablet/tablet_schema_cache.h"
#include "storage/types.h"
#include "util/bitmap.h"
#include "util/block_compression.h"
#include "util/coding.h"
#include "util/mem_info.h"
#include "util/unaligned.h"

using doris::DataDir;
using doris::StorageEngine;
using doris::Status;
using doris::TabletMeta;
using doris::TabletMetaManager;
using doris::Slice;
using doris::segment_v2::SegmentFooterPB;
using doris::io::FileReaderSPtr;

using namespace doris::segment_v2;
using namespace doris;
using namespace doris;

DEFINE_string(root_path, "", "storage root path");
DEFINE_string(operation, "get_meta",
              "valid operation: get_meta, flag, load_meta, delete_meta, show_meta, "
              "show_segment_footer, show_segment_data, check_page_crc, scan_page_crc, "
              "gen_empty_segment");
DEFINE_int64(tablet_id, 0, "tablet_id for tablet meta");
DEFINE_int32(num_rows_per_block, 1024, "num rows per block");
DEFINE_int32(schema_hash, 0, "schema_hash for tablet meta");
DEFINE_string(json_meta_path, "", "absolute json meta file path");
DEFINE_string(pb_meta_path, "", "pb meta file path");
DEFINE_string(tablet_file, "", "file to save a set of tablets");
DEFINE_string(file, "", "segment file path");
DEFINE_string(output_path, "", "output directory path (default: current directory)");
DEFINE_int32(num_short_key_columns, 0, "number of short key columns");
DEFINE_bool(has_sequence_col, false, "whether has sequence column");
DEFINE_bool(enable_unique_key_merge_on_write, false, "whether enable unique key merge on write");
DEFINE_bool(scan_segment_pages, false,
            "scan ordinal-indexed data pages and dictionary pages and report checksum ranges");
DEFINE_int64(rows, 10,
             "maximum logical rows to read per column for show_segment_data; -1 means all rows");
DEFINE_uint64(row_start, 0, "first logical row ordinal to read for show_segment_data");
DEFINE_uint64(batch_rows, 4096, "maximum rows per read batch for show_segment_data");
DEFINE_bool(check_only, false, "decode rows without printing values for show_segment_data");
DEFINE_bool(verify_checksum, true,
            "verify page checksums while decoding data for show_segment_data");
DEFINE_string(page_ranges, "",
              "comma-separated OFFSET:SIZE ranges for the check_page_crc operation");
DEFINE_string(page_ranges_file, "",
              "file containing OFFSET SIZE pairs for the check_page_crc operation");
DEFINE_uint64(page_scan_start, 0, "known first page offset for the scan_page_crc operation");
DEFINE_uint64(page_scan_end, 0, "exclusive scan end offset for the scan_page_crc operation");
DEFINE_string(page_output, "all", "page CRC output level: all, errors, or summary");

std::string get_usage(const std::string& progname) {
    std::stringstream ss;
    ss << progname << " is the Doris BE Meta tool.\n";
    ss << "Stop BE first before use this tool.\n";
    ss << "Usage:\n";
    ss << "./meta_tool --operation=get_meta --root_path=/path/to/storage/path "
          "--tablet_id=tabletid --schema_hash=schemahash\n";
    ss << "./meta_tool --operation=load_meta --root_path=/path/to/storage/path "
          "--json_meta_path=path\n";
    ss << "./meta_tool --operation=delete_meta "
          "--root_path=/path/to/storage/path --tablet_id=tabletid "
          "--schema_hash=schemahash\n";
    ss << "./meta_tool --operation=batch_delete_meta --tablet_file=file_path\n";
    ss << "./meta_tool --operation=show_meta --pb_meta_path=path\n";
    ss << "./meta_tool --operation=show_segment_footer --file=/path/to/segment/file\n";
    ss << "./meta_tool --operation=show_segment_data --file=/path/to/segment/file "
          "[--row_start=N] [--rows=N|-1] [--batch_rows=N] [--check_only] "
          "[--verify_checksum]\n";
    ss << "./meta_tool --operation=check_page_crc --file=/path/to/segment/file "
          "(--page_ranges=OFFSET:SIZE,... | --page_ranges_file=/path/to/ranges) "
          "[--page_output=all|errors|summary]\n";
    ss << "./meta_tool --operation=scan_page_crc --file=/path/to/segment/file "
          "--page_scan_start=OFFSET --page_scan_end=OFFSET "
          "[--page_output=all|errors|summary]\n";
    ss << "./meta_tool --operation=gen_empty_segment [--output_path=/path/to/output]\n";
    ss << "  Generates an empty segment file (0 rows) at specified path or current directory\n";
    ss << "  Default output file name: empty.dat\n";
    return ss.str();
}

void show_meta() {
    TabletMeta tablet_meta;
    Status s = tablet_meta.create_from_file(FLAGS_pb_meta_path);
    if (!s.ok()) {
        std::cout << "load pb meta file:" << FLAGS_pb_meta_path << " failed"
                  << ", status:" << s << std::endl;
        return;
    }
    std::string json_meta;
    json2pb::Pb2JsonOptions json_options;
    json_options.pretty_json = true;
    doris::TabletMetaPB tablet_meta_pb;
    tablet_meta.to_meta_pb(&tablet_meta_pb, false);
    json2pb::ProtoMessageToJson(tablet_meta_pb, &json_meta, json_options);
    std::cout << json_meta << std::endl;
}

void get_meta(DataDir* data_dir) {
    std::string value;
    Status s =
            TabletMetaManager::get_json_meta(data_dir, FLAGS_tablet_id, FLAGS_schema_hash, &value);
    if (!s.ok()) {
        if (s.is<doris::ErrorCode::META_KEY_NOT_FOUND>()) {
            std::cout << "no tablet meta for tablet_id:" << FLAGS_tablet_id
                      << ", schema_hash:" << FLAGS_schema_hash << std::endl;
        } else {
            std::cout << "get meta failed: " << s.to_string() << std::endl;
        }
        return;
    }
    std::cout << value << std::endl;
}

void load_meta(DataDir* data_dir) {
    // load json tablet meta into meta
    Status s = TabletMetaManager::load_json_meta(data_dir, FLAGS_json_meta_path);
    if (!s.ok()) {
        std::cout << "load meta failed, status:" << s << std::endl;
        return;
    }
    std::cout << "load meta successfully" << std::endl;
}

void delete_meta(DataDir* data_dir) {
    Status s = TabletMetaManager::remove(data_dir, FLAGS_tablet_id, FLAGS_schema_hash);
    if (!s.ok()) {
        std::cout << "delete tablet meta failed for tablet_id:" << FLAGS_tablet_id
                  << ", schema_hash:" << FLAGS_schema_hash << ", status:" << s << std::endl;
        return;
    }
    std::cout << "delete meta successfully" << std::endl;
}

Status init_data_dir(StorageEngine& engine, const std::string& dir, std::unique_ptr<DataDir>* ret) {
    std::string root_path;
    RETURN_IF_ERROR(doris::io::global_local_filesystem()->canonicalize(dir, &root_path));
    doris::StorePath path;
    auto res = parse_root_path(root_path, &path);
    if (!res.ok()) {
        std::cout << "parse root path failed:" << root_path << std::endl;
        return Status::InternalError("parse root path failed");
    }

    auto p = std::make_unique<DataDir>(engine, path.path, path.capacity_bytes, path.storage_medium);
    if (p == nullptr) {
        std::cout << "new data dir failed" << std::endl;
        return Status::InternalError("new data dir failed");
    }
    res = p->init();
    if (!res.ok()) {
        std::cout << "data_dir load failed: " << res.to_string() << std::endl;
        return res;
    }

    p.swap(*ret);
    return Status::OK();
}

void batch_delete_meta(const std::string& tablet_file) {
    // each line in tablet file indicate a tablet to delete, format is:
    //      data_dir,tablet_id,schema_hash
    // eg:
    //      /data1/palo.HDD,100010,11212389324
    //      /data2/palo.HDD,100010,23049230234
    std::ifstream infile(tablet_file);
    std::string line = "";
    int err_num = 0;
    int delete_num = 0;
    int total_num = 0;
    StorageEngine engine(doris::EngineOptions {});
    std::unordered_map<std::string, std::unique_ptr<DataDir>> dir_map;
    while (std::getline(infile, line)) {
        total_num++;
        std::vector<std::string> v = absl::StrSplit(line, ",");
        if (v.size() != 3) {
            std::cout << "invalid line in tablet_file: " << line << std::endl;
            err_num++;
            continue;
        }
        // 1. get dir
        std::string dir;
        Status st = doris::io::global_local_filesystem()->canonicalize(v[0], &dir);
        if (!st.ok()) {
            std::cout << "invalid root dir in tablet_file: " << line << std::endl;
            err_num++;
            continue;
        }

        if (dir_map.find(dir) == dir_map.end()) {
            // new data dir, init it
            std::unique_ptr<DataDir> data_dir_p;
            st = init_data_dir(engine, dir, &data_dir_p);
            if (!st.ok()) {
                std::cout << "invalid root path:" << FLAGS_root_path
                          << ", error: " << st.to_string() << std::endl;
                err_num++;
                continue;
            }
            dir_map[dir] = std::move(data_dir_p);
            std::cout << "get a new data dir: " << dir << std::endl;
        }
        DataDir* data_dir = dir_map[dir].get();
        if (data_dir == nullptr) {
            std::cout << "failed to get data dir: " << line << std::endl;
            err_num++;
            continue;
        }

        // 2. get tablet id/schema_hash
        int64_t tablet_id;
        if (!absl::SimpleAtoi(v[1], &tablet_id)) {
            std::cout << "invalid tablet id: " << line << std::endl;
            err_num++;
            continue;
        }
        int64_t schema_hash;
        if (!absl::SimpleAtoi(v[2], &schema_hash)) {
            std::cout << "invalid schema hash: " << line << std::endl;
            err_num++;
            continue;
        }

        Status s = TabletMetaManager::remove(data_dir, tablet_id, schema_hash);
        if (!s.ok()) {
            std::cout << "delete tablet meta failed for tablet_id:" << tablet_id
                      << ", schema_hash:" << schema_hash << ", status:" << s << std::endl;
            err_num++;
            continue;
        }

        delete_num++;
    }

    std::cout << "total: " << total_num << ", delete: " << delete_num << ", error: " << err_num
              << std::endl;
    return;
}

Status get_segment_footer(doris::io::FileReader* file_reader, SegmentFooterPB* footer) {
    // Footer := SegmentFooterPB, FooterPBSize(4), FooterPBChecksum(4), MagicNumber(4)
    std::string file_name = file_reader->path();
    uint64_t file_size = file_reader->size();
    if (file_size < 12) {
        return Status::Corruption("Bad segment file {}: file size {} < 12", file_name, file_size);
    }

    size_t bytes_read = 0;
    uint8_t fixed_buf[12];
    Slice slice(fixed_buf, 12);
    RETURN_IF_ERROR(file_reader->read_at(file_size - 12, slice, &bytes_read));

    // validate magic number
    if (memcmp(fixed_buf + 8, doris::segment_v2::k_segment_magic,
               doris::segment_v2::k_segment_magic_length) != 0) {
        return Status::Corruption("Bad segment file {}: magic number not match", file_name);
    }

    // read footer PB
    uint32_t footer_length = doris::decode_fixed32_le(fixed_buf);
    if (file_size < 12 + footer_length) {
        return Status::Corruption("Bad segment file {}: file size {} < {}", file_name, file_size,
                                  12 + footer_length);
    }
    std::string footer_buf;
    footer_buf.resize(footer_length);
    Slice slice2(footer_buf);
    RETURN_IF_ERROR(file_reader->read_at(file_size - 12 - footer_length, slice2, &bytes_read));

    // validate footer PB's checksum
    uint32_t expect_checksum = doris::decode_fixed32_le(fixed_buf + 4);
    uint32_t actual_checksum = crc32c::Crc32c(footer_buf.data(), footer_buf.size());
    if (actual_checksum != expect_checksum) {
        return Status::Corruption(
                "Bad segment file {}: footer checksum not match, actual={} vs expect={}", file_name,
                actual_checksum, expect_checksum);
    }

    // deserialize footer PB
    if (!footer->ParseFromString(footer_buf)) {
        return Status::Corruption("Bad segment file {}: failed to parse SegmentFooterPB",
                                  file_name);
    }
    return Status::OK();
}

void show_segment_footer(const std::string& file_name) {
    doris::io::FileReaderSPtr file_reader;
    Status status = doris::io::global_local_filesystem()->open_file(file_name, &file_reader);
    if (!status.ok()) {
        std::cout << "open file failed: " << status << std::endl;
        return;
    }
    SegmentFooterPB footer;
    status = get_segment_footer(file_reader.get(), &footer);
    if (!status.ok()) {
        std::cout << "get footer failed: " << status.to_string() << std::endl;
        return;
    }
    std::string json_footer;
    json2pb::Pb2JsonOptions json_options;
    json_options.pretty_json = true;
    bool ret = json2pb::ProtoMessageToJson(footer, &json_footer, json_options);
    if (!ret) {
        std::cout << "Convert PB to json failed" << std::endl;
        return;
    }
    std::cout << json_footer << std::endl;
    return;
}

// Helper function to get field type string
std::string get_field_type_string(doris::FieldType type) {
    switch (type) {
    case doris::FieldType::OLAP_FIELD_TYPE_TINYINT:
        return "TINYINT";
    case doris::FieldType::OLAP_FIELD_TYPE_SMALLINT:
        return "SMALLINT";
    case doris::FieldType::OLAP_FIELD_TYPE_INT:
        return "INT";
    case doris::FieldType::OLAP_FIELD_TYPE_BIGINT:
        return "BIGINT";
    case doris::FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT:
        return "UNSIGNED_BIGINT";
    case doris::FieldType::OLAP_FIELD_TYPE_LARGEINT:
        return "LARGEINT";
    case doris::FieldType::OLAP_FIELD_TYPE_FLOAT:
        return "FLOAT";
    case doris::FieldType::OLAP_FIELD_TYPE_DOUBLE:
        return "DOUBLE";
    case doris::FieldType::OLAP_FIELD_TYPE_DECIMAL:
        return "DECIMAL";
    case doris::FieldType::OLAP_FIELD_TYPE_DECIMAL32:
        return "DECIMAL32";
    case doris::FieldType::OLAP_FIELD_TYPE_DECIMAL64:
        return "DECIMAL64";
    case doris::FieldType::OLAP_FIELD_TYPE_DECIMAL128I:
        return "DECIMAL128I";
    case doris::FieldType::OLAP_FIELD_TYPE_CHAR:
        return "CHAR";
    case doris::FieldType::OLAP_FIELD_TYPE_VARCHAR:
        return "VARCHAR";
    case doris::FieldType::OLAP_FIELD_TYPE_STRING:
        return "STRING";
    case doris::FieldType::OLAP_FIELD_TYPE_DATE:
        return "DATE";
    case doris::FieldType::OLAP_FIELD_TYPE_DATETIME:
        return "DATETIME";
    case doris::FieldType::OLAP_FIELD_TYPE_DATEV2:
        return "DATEV2";
    case doris::FieldType::OLAP_FIELD_TYPE_DATETIMEV2:
        return "DATETIMEV2";
    case doris::FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS:
        return "TIMESTAMP_NS";
    case doris::FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ:
        return "TIMESTAMPTZ";
    case doris::FieldType::OLAP_FIELD_TYPE_IPV4:
        return "IPV4";
    case doris::FieldType::OLAP_FIELD_TYPE_IPV6:
        return "IPV6";
    case doris::FieldType::OLAP_FIELD_TYPE_UUID:
        return "UUID";
    case doris::FieldType::OLAP_FIELD_TYPE_BOOL:
        return "BOOLEAN";
    case doris::FieldType::OLAP_FIELD_TYPE_STRUCT:
        return "STRUCT";
    case doris::FieldType::OLAP_FIELD_TYPE_ARRAY:
        return "ARRAY";
    case doris::FieldType::OLAP_FIELD_TYPE_MAP:
        return "MAP";
    case doris::FieldType::OLAP_FIELD_TYPE_JSONB:
        return "JSONB";
    case doris::FieldType::OLAP_FIELD_TYPE_HLL:
        return "HLL";
    case doris::FieldType::OLAP_FIELD_TYPE_BITMAP:
        return "BITMAP";
    case doris::FieldType::OLAP_FIELD_TYPE_QUANTILE_STATE:
        return "QUANTILE_STATE";
    case doris::FieldType::OLAP_FIELD_TYPE_AGG_STATE:
        return "AGG_STATE";
    case doris::FieldType::OLAP_FIELD_TYPE_VARIANT:
        return "VARIANT";
    default:
        return "UNKNOWN";
    }
}

// Helper function to get encoding type string
std::string get_encoding_string(doris::segment_v2::EncodingTypePB encoding) {
    switch (encoding) {
    case doris::segment_v2::PLAIN_ENCODING:
        return "PLAIN";
    case doris::segment_v2::PREFIX_ENCODING:
        return "PREFIX";
    case doris::segment_v2::RLE:
        return "RLE";
    case doris::segment_v2::DICT_ENCODING:
        return "DICT_ENCODING";
    case doris::segment_v2::BIT_SHUFFLE:
        return "BIT_SHUFFLE";
    case doris::segment_v2::FOR_ENCODING:
        return "FOR_ENCODING";
    case doris::segment_v2::PLAIN_ENCODING_V2:
        return "PLAIN_ENCODING_V2";
    case doris::segment_v2::PLAIN_ENCODING_V3:
        return "PLAIN_ENCODING_V3";
    case doris::segment_v2::ADAPTIVE_DENSE_NULLS:
        return "ADAPTIVE_DENSE_NULLS";
    default:
        return "UNKNOWN";
    }
}

// Helper function to get compression type string
std::string get_compression_string(doris::segment_v2::CompressionTypePB compression) {
    switch (compression) {
    case doris::segment_v2::NO_COMPRESSION:
        return "NONE";
    case doris::segment_v2::SNAPPY:
        return "SNAPPY";
    case doris::segment_v2::LZ4:
        return "LZ4";
    case doris::segment_v2::LZ4F:
        return "LZ4F";
    case doris::segment_v2::ZLIB:
        return "ZLIB";
    case doris::segment_v2::ZSTD:
        return "ZSTD";
    case doris::segment_v2::LZ4HC:
        return "LZ4HC";
    default:
        return "UNKNOWN";
    }
}

std::string format_binary_value(StringRef str) {
    std::string result = "'";
    for (size_t i = 0; i < str.size && i < 50; ++i) {
        // Escape quotes and special characters
        char c = str.data[i];
        if (c == '\0') {
            result += "\\0";
        } else if (c == '\n') {
            result += "\\n";
        } else if (c == '\r') {
            result += "\\r";
        } else if (c == '\t') {
            result += "\\t";
        } else if (c == '\'') {
            result += "\\'";
        } else if (c == '\\') {
            result += "\\\\";
        } else if (static_cast<unsigned char>(c) < 32) {
            // Other control characters
            char buf[8];
            snprintf(buf, sizeof(buf), "\\x%02x", static_cast<unsigned char>(c));
            result += buf;
        } else {
            result += c;
        }
    }
    if (str.size > 50) {
        result += "...";
    }
    result += "'";
    return result;
}

// Helper function to format a single value from a column
std::string format_column_value(const doris::IColumn& column, size_t row,
                                doris::FieldType field_type, const IDataType& data_type) {
    try {
        switch (field_type) {
        case FieldType::OLAP_FIELD_TYPE_BOOL: {
            return column.get_bool(row) ? "true" : "false";
        }
        case FieldType::OLAP_FIELD_TYPE_TINYINT:
        case FieldType::OLAP_FIELD_TYPE_SMALLINT:
        case FieldType::OLAP_FIELD_TYPE_INT:
        case FieldType::OLAP_FIELD_TYPE_BIGINT: {
            return std::to_string(column.get_int(row));
        }
        case FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT:
            // ARRAY and MAP starts are physical offsets without a logical SerDe.
            return std::to_string(assert_cast<const ColumnOffset64&>(column).get_element(row));
        case FieldType::OLAP_FIELD_TYPE_LARGEINT: {
            // LargeInt is stored as Int128
            const StringRef& data = column.get_data_at(row);
            if (data.size == sizeof(__int128)) {
                // data.data may not be 16-byte aligned; use unaligned_load to avoid UB.
                __int128 val = unaligned_load<__int128>(data.data);
                return doris::LargeIntValue::to_string(val);
            }
            return "<invalid largeint>";
        }
        case FieldType::OLAP_FIELD_TYPE_FLOAT: {
            const StringRef& data = column.get_data_at(row);
            if (data.size == sizeof(float)) {
                float val = *reinterpret_cast<const float*>(data.data);
                return std::to_string(val);
            }
            return "<invalid float>";
        }
        case FieldType::OLAP_FIELD_TYPE_DOUBLE: {
            const StringRef& data = column.get_data_at(row);
            if (data.size == sizeof(double)) {
                double val = *reinterpret_cast<const double*>(data.data);
                return std::to_string(val);
            }
            return "<invalid double>";
        }
        case FieldType::OLAP_FIELD_TYPE_DATEV2: {
            const StringRef& data = column.get_data_at(row);
            if (data.size == sizeof(uint32_t)) {
                uint32_t val = *reinterpret_cast<const uint32_t*>(data.data);
                return std::to_string(val);
            }
            return "<invalid date>";
        }
        case FieldType::OLAP_FIELD_TYPE_DATETIME:
        case FieldType::OLAP_FIELD_TYPE_DATETIMEV2: {
            const StringRef& data = column.get_data_at(row);
            if (data.size == sizeof(uint64_t)) {
                uint64_t val = *reinterpret_cast<const uint64_t*>(data.data);
                return std::to_string(val);
            }
            return "<invalid datetime>";
        }
        case FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS: {
            const StringRef& data = column.get_data_at(row);
            if (data.size == sizeof(int64_t)) {
                int64_t val = *reinterpret_cast<const int64_t*>(data.data);
                return std::to_string(val);
            }
            return "<invalid timestamp_ns>";
        }
        case FieldType::OLAP_FIELD_TYPE_CHAR:
        case FieldType::OLAP_FIELD_TYPE_VARCHAR:
        case FieldType::OLAP_FIELD_TYPE_STRING:
        case FieldType::OLAP_FIELD_TYPE_JSONB:
            return format_binary_value(column.get_data_at(row));
        case FieldType::OLAP_FIELD_TYPE_HLL:
        case FieldType::OLAP_FIELD_TYPE_BITMAP:
        case FieldType::OLAP_FIELD_TYPE_QUANTILE_STATE: {
            // ColumnComplexType::get_data_at points at the deserialized object,
            // not its bytes. Serialize it before applying the usual display limit.
            const auto bytes =
                    data_type.to_string(column, row, DataTypeSerDe::get_default_format_options());
            return format_binary_value(StringRef(bytes));
        }
        case FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ: {
            // The standalone inspector has no session time zone. Render the stored instant in UTC.
            const auto utc = cctz::utc_time_zone();
            auto options = DataTypeSerDe::get_default_format_options();
            options.timezone = &utc;
            return data_type.to_string(column, row, options);
        }
        // Legacy DATE is unpacked into VecDateTimeValue, not a four-byte DATEV2.
        case FieldType::OLAP_FIELD_TYPE_DATE:
        case FieldType::OLAP_FIELD_TYPE_IPV4:
        case FieldType::OLAP_FIELD_TYPE_IPV6:
        case FieldType::OLAP_FIELD_TYPE_UUID:
        case FieldType::OLAP_FIELD_TYPE_DECIMAL:
        case FieldType::OLAP_FIELD_TYPE_DECIMAL32:
        case FieldType::OLAP_FIELD_TYPE_DECIMAL64:
        case FieldType::OLAP_FIELD_TYPE_DECIMAL128I:
        case FieldType::OLAP_FIELD_TYPE_DECIMAL256:
            // Use the logical type, including the declared width and scale for decimals.
            return data_type.to_string(column, row, DataTypeSerDe::get_default_format_options());
        default:
            return "<unsupported type>";
        }
    } catch (const std::exception& e) {
        return "<error: " + std::string(e.what()) + ">";
    }
}

enum class PageOutputMode { ALL, ERRORS, SUMMARY };

struct RawPageRange {
    uint64_t offset = 0;
    uint64_t size = 0;
};

struct PageChecksumScanResult {
    uint64_t offset = 0;
    uint64_t size = 0;
    bool range_valid = false;
    bool readable = false;
    bool checksum_ok = false;
    bool footer_size_ok = false;
    bool footer_ok = false;
    PageFooterPB footer;
    uint32_t actual_checksum = 0;
    uint32_t expected_checksum = 0;
    uint32_t footer_size = 0;
    std::string error;

    bool ok() const {
        return range_valid && readable && checksum_ok && footer_size_ok && footer_ok;
    }
};

struct PageCrcSummary {
    uint64_t pages_checked = 0;
    uint64_t valid = 0;
    uint64_t bad_crc = 0;
    uint64_t bad_footer = 0;
    uint64_t unreadable = 0;
    uint64_t invalid_range = 0;

    void add(const PageChecksumScanResult& result) {
        ++pages_checked;
        if (result.ok()) {
            ++valid;
            return;
        }
        if (!result.range_valid) {
            ++invalid_range;
        } else if (!result.readable) {
            ++unreadable;
        } else {
            if (!result.checksum_ok) {
                ++bad_crc;
            }
            if (!result.footer_size_ok || !result.footer_ok) {
                ++bad_footer;
            }
        }
    }

    bool ok() const { return pages_checked > 0 && valid == pages_checked; }
};

Status read_file_exact(const FileReaderSPtr& file_reader, uint64_t offset, char* data,
                       size_t size) {
    size_t bytes_read = 0;
    Status status =
            file_reader->read_at(static_cast<size_t>(offset), Slice(data, size), &bytes_read);
    if (!status.ok()) {
        status.prepend("failed to read file at offset " + std::to_string(offset) + ": ");
        return status;
    }
    if (bytes_read != size) {
        return Status::IOError("short read at offset {}: expected={}, actual={}", offset, size,
                               bytes_read);
    }
    return Status::OK();
}

PageChecksumScanResult check_page_checksum(const FileReaderSPtr& file_reader, uint64_t offset,
                                           uint64_t size) {
    PageChecksumScanResult result;
    result.offset = offset;
    result.size = size;
    if (size < 8) {
        result.error = "size_less_than_8";
        return result;
    }

    const uint64_t file_size = file_reader->size();
    if (offset > file_size || size > file_size - offset) {
        result.error = "out_of_range";
        return result;
    }
    result.range_valid = true;

    char trailer[8];
    if (!read_file_exact(file_reader, offset + size - sizeof(trailer), trailer, sizeof(trailer))
                 .ok()) {
        result.error = "read_failed";
        return result;
    }
    result.footer_size = doris::decode_fixed32_le(reinterpret_cast<const uint8_t*>(trailer));
    result.expected_checksum =
            doris::decode_fixed32_le(reinterpret_cast<const uint8_t*>(trailer + 4));

    constexpr size_t crc_chunk_size = 1024 * 1024;
    size_t buffer_size = static_cast<size_t>(std::min<uint64_t>(size - 4, crc_chunk_size));
    std::vector<char> buffer(buffer_size);
    uint64_t cursor = offset;
    uint64_t remaining = size - 4;
    uint32_t checksum = 0;
    while (remaining > 0) {
        size_t bytes_to_read = static_cast<size_t>(std::min<uint64_t>(remaining, buffer.size()));
        if (!read_file_exact(file_reader, cursor, buffer.data(), bytes_to_read).ok()) {
            result.error = "read_failed";
            return result;
        }
        checksum = crc32c::Extend(checksum, reinterpret_cast<const uint8_t*>(buffer.data()),
                                  bytes_to_read);
        cursor += bytes_to_read;
        remaining -= bytes_to_read;
    }
    result.readable = true;
    result.actual_checksum = checksum;
    result.checksum_ok = result.actual_checksum == result.expected_checksum;

    result.footer_size_ok = result.footer_size > 0 && result.footer_size <= size - 8 &&
                            result.footer_size <= std::numeric_limits<int>::max();
    if (result.footer_size_ok) {
        std::vector<char> footer_buffer(result.footer_size);
        uint64_t footer_offset = offset + size - 8 - result.footer_size;
        Status footer_status = read_file_exact(file_reader, footer_offset, footer_buffer.data(),
                                               footer_buffer.size());
        if (footer_status.ok()) {
            result.footer_ok =
                    result.footer.ParseFromArray(footer_buffer.data(),
                                                 static_cast<int>(footer_buffer.size())) &&
                    result.footer.has_type() && result.footer.has_uncompressed_size();
        }
    }

    if (!result.checksum_ok) {
        result.error = "checksum_mismatch";
    } else if (!result.footer_size_ok) {
        result.error = "invalid_footer_size";
    } else if (!result.footer_ok) {
        result.error = "invalid_footer";
    }
    return result;
}

PageChecksumScanResult scan_page_checksum(const FileReaderSPtr& file_reader,
                                          const PagePointer& page_pointer) {
    return check_page_checksum(file_reader, page_pointer.offset, page_pointer.size);
}

std::string_view trim_ascii(std::string_view value) {
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.front()))) {
        value.remove_prefix(1);
    }
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.back()))) {
        value.remove_suffix(1);
    }
    return value;
}

Status parse_uint64_value(std::string_view text, const std::string& field_name, uint64_t& value) {
    text = trim_ascii(text);
    if (text.empty()) {
        return Status::InvalidArgument("{} is empty", field_name);
    }
    auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value, 10);
    if (error != std::errc() || end != text.data() + text.size()) {
        return Status::InvalidArgument("invalid decimal {}: '{}'", field_name, text);
    }
    return Status::OK();
}

Status parse_page_range_token(std::string_view token, RawPageRange& range) {
    token = trim_ascii(token);
    size_t separator = token.find(':');
    if (separator == std::string_view::npos ||
        token.find(':', separator + 1) != std::string_view::npos) {
        return Status::InvalidArgument("invalid page range '{}', expected OFFSET:SIZE", token);
    }
    RETURN_IF_ERROR(parse_uint64_value(token.substr(0, separator), "page offset", range.offset));
    RETURN_IF_ERROR(parse_uint64_value(token.substr(separator + 1), "page size", range.size));
    return Status::OK();
}

Status parse_inline_page_ranges(const std::string& input, std::vector<RawPageRange>& ranges) {
    size_t begin = 0;
    while (begin <= input.size()) {
        size_t end = input.find(',', begin);
        std::string_view token(input.data() + begin,
                               (end == std::string::npos ? input.size() : end) - begin);
        if (trim_ascii(token).empty()) {
            return Status::InvalidArgument("page_ranges contains an empty range");
        }
        RawPageRange range;
        RETURN_IF_ERROR(parse_page_range_token(token, range));
        ranges.push_back(range);
        if (end == std::string::npos) {
            break;
        }
        begin = end + 1;
    }
    return Status::OK();
}

Status parse_page_ranges_file(const std::string& file_name, std::vector<RawPageRange>& ranges) {
    std::ifstream input(file_name);
    if (!input.is_open()) {
        return Status::IOError("failed to open page ranges file {}", file_name);
    }

    std::string line;
    uint64_t line_number = 0;
    while (std::getline(input, line)) {
        ++line_number;
        size_t comment = line.find('#');
        std::string_view content(line.data(), comment == std::string::npos ? line.size() : comment);
        content = trim_ascii(content);
        if (content.empty()) {
            continue;
        }

        std::istringstream line_stream {std::string(content)};
        std::string offset_text;
        std::string size_text;
        std::string extra;
        if (!(line_stream >> offset_text >> size_text) || (line_stream >> extra)) {
            return Status::InvalidArgument("invalid page ranges file line {}: expected OFFSET SIZE",
                                           line_number);
        }
        RawPageRange range;
        RETURN_IF_ERROR(parse_uint64_value(offset_text, "page offset", range.offset));
        RETURN_IF_ERROR(parse_uint64_value(size_text, "page size", range.size));
        ranges.push_back(range);
    }
    if (!input.eof()) {
        return Status::IOError("failed while reading page ranges file {}", file_name);
    }
    return Status::OK();
}

Status load_page_ranges(std::vector<RawPageRange>& ranges) {
    bool has_inline_ranges = !FLAGS_page_ranges.empty();
    bool has_ranges_file = !FLAGS_page_ranges_file.empty();
    if (has_inline_ranges == has_ranges_file) {
        return Status::InvalidArgument(
                "check_page_crc requires exactly one of page_ranges or page_ranges_file");
    }
    if (has_inline_ranges) {
        RETURN_IF_ERROR(parse_inline_page_ranges(FLAGS_page_ranges, ranges));
    } else {
        RETURN_IF_ERROR(parse_page_ranges_file(FLAGS_page_ranges_file, ranges));
    }
    if (ranges.empty()) {
        return Status::InvalidArgument("no page ranges were provided");
    }
    return Status::OK();
}

Status parse_page_output_mode(PageOutputMode& mode) {
    if (FLAGS_page_output == "all") {
        mode = PageOutputMode::ALL;
    } else if (FLAGS_page_output == "errors") {
        mode = PageOutputMode::ERRORS;
    } else if (FLAGS_page_output == "summary") {
        mode = PageOutputMode::SUMMARY;
    } else {
        return Status::InvalidArgument("page_output must be all, errors, or summary, got '{}'",
                                       FLAGS_page_output);
    }
    return Status::OK();
}

bool should_print_page(PageOutputMode mode, const PageChecksumScanResult& result) {
    return mode == PageOutputMode::ALL || (mode == PageOutputMode::ERRORS && !result.ok());
}

void print_page_checksum_result(uint64_t page_index, const PageChecksumScanResult& result) {
    std::cout << "page=" << page_index << " offset=" << result.offset << " size=" << result.size
              << " range_valid=" << (result.range_valid ? "true" : "false")
              << " readable=" << (result.readable ? "true" : "false")
              << " actual=" << result.actual_checksum << " expect=" << result.expected_checksum
              << " checksum_ok=" << (result.checksum_ok ? "true" : "false")
              << " footer_size=" << result.footer_size
              << " footer_ok=" << (result.footer_ok ? "true" : "false")
              << " page_type=" << PageTypePB_Name(result.footer.type());
    if (!result.error.empty()) {
        std::cout << " error=" << result.error;
    }
    std::cout << std::endl;
}

void print_page_crc_summary(const std::string& mode, const PageCrcSummary& summary,
                            const std::string& status) {
    std::cout << "\n=== Page CRC Summary ===" << std::endl;
    std::cout << "Mode: " << mode << std::endl;
    std::cout << "Pages Checked: " << summary.pages_checked << std::endl;
    std::cout << "Valid: " << summary.valid << std::endl;
    std::cout << "Bad CRC: " << summary.bad_crc << std::endl;
    std::cout << "Bad Footer: " << summary.bad_footer << std::endl;
    std::cout << "Unreadable: " << summary.unreadable << std::endl;
    std::cout << "Invalid Range: " << summary.invalid_range << std::endl;
    std::cout << "Status: " << status << std::endl;
}

Status open_page_crc_file(FileReaderSPtr& file_reader) {
    Status status = doris::io::global_local_filesystem()->open_file(FLAGS_file, &file_reader);
    if (!status.ok()) {
        status.prepend("failed to open page CRC input " + FLAGS_file + ": ");
    }
    return status;
}

Status check_page_crc_ranges() {
    PageOutputMode output_mode;
    RETURN_IF_ERROR(parse_page_output_mode(output_mode));
    std::vector<RawPageRange> ranges;
    RETURN_IF_ERROR(load_page_ranges(ranges));

    FileReaderSPtr file_reader;
    RETURN_IF_ERROR(open_page_crc_file(file_reader));
    std::cout << "=== Page CRC Check ===" << std::endl;
    std::cout << "File: " << FLAGS_file << std::endl;
    std::cout << "File Size: " << file_reader->size() << std::endl;
    std::cout << "Ranges: " << ranges.size() << std::endl;

    PageCrcSummary summary;
    for (size_t i = 0; i < ranges.size(); ++i) {
        PageChecksumScanResult result =
                check_page_checksum(file_reader, ranges[i].offset, ranges[i].size);
        summary.add(result);
        if (should_print_page(output_mode, result)) {
            print_page_checksum_result(i, result);
        }
    }

    print_page_crc_summary("ranges", summary, summary.ok() ? "OK" : "CORRUPTION");
    if (!summary.ok()) {
        return Status::Corruption(
                "page CRC check failed: valid={}, checked={}, bad_crc={}, bad_footer={}, "
                "unreadable={}, invalid_range={}",
                summary.valid, summary.pages_checked, summary.bad_crc, summary.bad_footer,
                summary.unreadable, summary.invalid_range);
    }
    return Status::OK();
}

Status find_next_crc_page(const FileReaderSPtr& file_reader, uint64_t page_offset,
                          uint64_t scan_end, PageChecksumScanResult& result, bool& found) {
    constexpr size_t scan_chunk_size = 1024 * 1024;
    std::vector<char> buffer(scan_chunk_size + 4);
    uint64_t cursor = page_offset;
    uint32_t checksum = 0;
    found = false;

    while (scan_end - cursor >= 5) {
        size_t bytes_to_process =
                static_cast<size_t>(std::min<uint64_t>(scan_chunk_size, scan_end - cursor - 4));
        size_t bytes_to_read = bytes_to_process + 4;
        RETURN_IF_ERROR(read_file_exact(file_reader, cursor, buffer.data(), bytes_to_read));
        for (size_t i = 0; i < bytes_to_process; ++i) {
            checksum = crc32c::Extend(checksum, reinterpret_cast<const uint8_t*>(buffer.data() + i),
                                      1);
            uint64_t payload_size = cursor + i - page_offset + 1;
            if (payload_size < 4) {
                continue;
            }
            uint32_t expected = doris::decode_fixed32_le(
                    reinterpret_cast<const uint8_t*>(buffer.data() + i + 1));
            if (checksum != expected) {
                continue;
            }

            PageChecksumScanResult candidate =
                    check_page_checksum(file_reader, page_offset, payload_size + 4);
            if (candidate.ok()) {
                result = std::move(candidate);
                found = true;
                return Status::OK();
            }
        }
        cursor += bytes_to_process;
    }
    return Status::OK();
}

Status scan_page_crc_range() {
    PageOutputMode output_mode;
    RETURN_IF_ERROR(parse_page_output_mode(output_mode));
    if (gflags::GetCommandLineFlagInfoOrDie("page_scan_start").is_default ||
        gflags::GetCommandLineFlagInfoOrDie("page_scan_end").is_default) {
        return Status::InvalidArgument(
                "scan_page_crc requires explicit page_scan_start and page_scan_end");
    }
    if (FLAGS_page_scan_end <= FLAGS_page_scan_start) {
        return Status::InvalidArgument("page_scan_end {} must be greater than page_scan_start {}",
                                       FLAGS_page_scan_end, FLAGS_page_scan_start);
    }

    FileReaderSPtr file_reader;
    RETURN_IF_ERROR(open_page_crc_file(file_reader));
    if (FLAGS_page_scan_end > file_reader->size()) {
        return Status::InvalidArgument("page_scan_end {} exceeds file size {}", FLAGS_page_scan_end,
                                       file_reader->size());
    }

    std::cout << "=== Page CRC Scan ===" << std::endl;
    std::cout << "File: " << FLAGS_file << std::endl;
    std::cout << "File Size: " << file_reader->size() << std::endl;
    std::cout << "Range: [" << FLAGS_page_scan_start << "," << FLAGS_page_scan_end << ")"
              << std::endl;

    PageCrcSummary summary;
    uint64_t page_offset = FLAGS_page_scan_start;
    uint64_t page_index = 0;
    while (page_offset < FLAGS_page_scan_end) {
        PageChecksumScanResult result;
        bool found = false;
        RETURN_IF_ERROR(
                find_next_crc_page(file_reader, page_offset, FLAGS_page_scan_end, result, found));
        if (!found) {
            if (output_mode != PageOutputMode::SUMMARY) {
                std::cout << "no_page_boundary offset=" << page_offset
                          << " remaining=" << (FLAGS_page_scan_end - page_offset) << std::endl;
            }
            print_page_crc_summary("scan", summary, "CORRUPTION");
            return Status::Corruption("no page boundary at offset {}, remaining={}", page_offset,
                                      FLAGS_page_scan_end - page_offset);
        }

        summary.add(result);
        if (should_print_page(output_mode, result)) {
            print_page_checksum_result(page_index, result);
        }
        page_offset += result.size;
        ++page_index;
    }

    print_page_crc_summary("scan", summary, summary.ok() ? "OK" : "CORRUPTION");
    if (!summary.ok()) {
        return Status::Corruption("page CRC scan failed");
    }
    return Status::OK();
}

// CRC covers the page bytes, not the ordinal range or collection that references them.
Status validate_data_page_footer(const ColumnMetaPB& column, const PageChecksumScanResult& page,
                                 uint64_t first, uint64_t end, uint64_t num_rows,
                                 std::optional<uint64_t> items, uint64_t* previous_item_end) {
    const auto& footer = page.footer;
    const auto& data = footer.data_page_footer();
    // An ordinal can point at a checksummed dictionary instead of a data page.
    if (footer.type() != DATA_PAGE || !footer.has_data_page_footer()) {
        return Status::Corruption("invalid data page at {} for column {} (page type={})",
                                  page.offset, column.column_id(), PageTypePB_Name(footer.type()));
    }
    // Compact fallback pages may exceed the dense row limit (e.g. a long NULL run).
    if (data.is_dense_null()) {
        // A compact reader would interpret this bitmap as NULL runs.
        if (column.encoding() != ADAPTIVE_DENSE_NULLS) {
            return Status::Corruption(
                    "Dense NULL page at {} incompatible with column {} (encoding={})", page.offset,
                    column.column_id(), get_encoding_string(column.encoding()));
        }
        RETURN_IF_ERROR(validate_dense_page_rows(data.num_values()));
        // A stored bitmap is raw or smaller (LZ4), and is part of the uncompressed body.
        if (data.nullmap_size() > BitmapSize(data.num_values()) ||
            data.nullmap_size() > footer.uncompressed_size()) {
            return Status::Corruption("invalid dense NULL map size {} at {} for column {}",
                                      data.nullmap_size(), page.offset, column.column_id());
        }
    }
    // The next index key (or the row-count sentinel) is exclusive. A repeated
    // page pointer can have a valid CRC but cannot cover two different ranges.
    if (first >= end || end > num_rows || !data.has_first_ordinal() ||
        data.first_ordinal() != first || data.num_values() != end - first) {
        return Status::Corruption(
                "invalid ordinal range at {} for column {}: expected [{}, {}), got start={} "
                "count={}",
                page.offset, column.column_id(), first, end, data.first_ordinal(),
                data.num_values());
    }
    // At a page boundary the collection reader takes the next offset from this
    // footer. Empty collections may give consecutive pages the same end.
    if (items) {
        const uint64_t next = data.next_array_item_ordinal();
        if (!data.has_next_array_item_ordinal() || next < *previous_item_end || next > *items) {
            return Status::Corruption(
                    "invalid offset page end at {} for column {}: expected [{}, {}]", page.offset,
                    column.column_id(), *previous_item_end, *items);
        }
        *previous_item_end = next;
    }
    return Status::OK();
}

// Keep the forensic scan linear so every counter and printed example follows page order.
// NOLINTNEXTLINE(readability-function-size)
Status print_column_page_checksums(const ColumnMetaPB& column_meta, const OrdinalIndexPB* index,
                                   const FileReaderSPtr& file_reader, uint64_t num_rows,
                                   int indent_level, std::optional<uint64_t> items) {
    std::string indent(indent_level * 2, ' ');
    // Physical pages are independent of logical iteration. An empty element stream
    // can own a dictionary without an ordinal index, and a VARIANT root can own both.
    std::optional<OrdinalIndexReader> ordinal_index;
    int num_pages = 0;
    if (index != nullptr) {
        // A direct root is checked as data below. For an indirect root the
        // reader parses the entries but a missing typed footer defaults to zero entries.
        const auto& root = index->root_page();
        if (!root.is_root_data_page()) {
            const auto page = scan_page_checksum(file_reader, PagePointer(root.root_page()));
            const auto& index_footer = page.footer.index_page_footer();
            if (!page.ok() || page.footer.type() != INDEX_PAGE ||
                index_footer.type() != IndexPageFooterPB::LEAF || !index_footer.has_num_entries()) {
                return Status::Corruption("invalid ordinal index page at {} for column {}: {}",
                                          page.offset, column_meta.column_id(), page.error);
            }
        }
        doris::OlapReaderStatistics stats;
        ordinal_index.emplace(file_reader, num_rows, *index);
        Status status = ordinal_index->load(false, false, &stats);
        if (!status.ok()) {
            status.prepend("failed to load ordinal index for column " +
                           std::to_string(column_meta.column_id()) + ": ");
            return status;
        }
        num_pages = ordinal_index->num_data_pages();
        // Even locally consistent keys 1,2 leave row zero unreachable.
        if (num_rows != 0 && (num_pages == 0 || ordinal_index->get_first_ordinal(0) != 0)) {
            return Status::Corruption("ordinal index does not cover row zero for column {}",
                                      column_meta.column_id());
        }
    }

    constexpr uint64_t s3_part_size = 5 * 1024 * 1024;
    int valid_pages = 0;
    int bad_pages = 0;
    int unreadable_pages = 0;
    int dense_null_pages = 0;
    int noncontiguous_pages = 0;
    int multipart_crossing_pages = 0;
    bool dict_bad = false;
    bool dict_unreadable = false;
    uint64_t span_begin = num_pages == 0 ? 0 : file_reader->size();
    uint64_t span_end = 0;
    uint64_t previous_end = 0;
    bool have_previous = false;
    int bad_examples = 0;
    uint64_t previous_item_end = 0;

    std::cout << indent << "Page checksum scan:" << std::endl;
    for (int i = 0; i < num_pages; ++i) {
        OrdinalPageIndexIterator iter(&*ordinal_index, i);
        const PagePointer& pp = iter.page();
        span_begin = std::min(span_begin, pp.offset);
        span_end = std::max(span_end, pp.offset + pp.size);
        if (have_previous && pp.offset != previous_end) {
            ++noncontiguous_pages;
        }
        previous_end = pp.offset + pp.size;
        have_previous = true;

        bool crosses_part =
                pp.size > 0 && pp.offset / s3_part_size != (pp.offset + pp.size - 1) / s3_part_size;
        if (crosses_part) {
            ++multipart_crossing_pages;
        }

        PageChecksumScanResult page = scan_page_checksum(file_reader, pp);
        if (!page.readable) {
            ++unreadable_pages;
        } else if (page.ok()) {
            RETURN_IF_ERROR(validate_data_page_footer(column_meta, page, iter.first_ordinal(),
                                                      ordinal_index->get_first_ordinal(i + 1),
                                                      num_rows, items, &previous_item_end));
            ++valid_pages;
            dense_null_pages += page.footer.data_page_footer().is_dense_null();
        } else {
            ++bad_pages;
        }

        if (iter.page_index() < 2 || crosses_part || (!page.ok() && bad_examples < 3)) {
            std::cout << indent << "  page=" << iter.page_index()
                      << " ordinals=" << iter.first_ordinal() << ".." << iter.last_ordinal()
                      << " offset=" << pp.offset << " size=" << pp.size
                      << " readable=" << (page.readable ? "true" : "false")
                      << " checksum_ok=" << (page.checksum_ok ? "true" : "false")
                      << " actual=" << page.actual_checksum << " expect=" << page.expected_checksum
                      << " footer_size=" << page.footer_size
                      << " footer_ok=" << (page.footer_ok ? "true" : "false")
                      << " crosses_s3_part=" << (crosses_part ? "true" : "false") << std::endl;
            if (!page.ok()) {
                ++bad_examples;
            }
        }
    }

    if (column_meta.has_dict_page()) {
        PagePointer dict_page(column_meta.dict_page());
        PageChecksumScanResult page = scan_page_checksum(file_reader, dict_page);
        std::cout << indent << "  dict offset=" << dict_page.offset << " size=" << dict_page.size
                  << " readable=" << (page.readable ? "true" : "false")
                  << " checksum_ok=" << (page.checksum_ok ? "true" : "false")
                  << " actual=" << page.actual_checksum << " expect=" << page.expected_checksum
                  << " footer_size=" << page.footer_size
                  << " footer_ok=" << (page.footer_ok ? "true" : "false") << std::endl;
        const auto dict_encoding = page.footer.dict_page_footer().encoding();
        if (!page.readable) {
            dict_unreadable = true;
        } else if (!page.ok()) {
            dict_bad = true;
        } else if (page.footer.type() != DICTIONARY_PAGE ||
                   page.footer.data_page_footer().is_dense_null() ||
                   (dict_encoding != PLAIN_ENCODING && dict_encoding != PLAIN_ENCODING_V2 &&
                    dict_encoding != PLAIN_ENCODING_V3)) {
            // A compact data page also has a clear dense flag. Only binary plain decoders
            // expose dictionary words; a registered value codec such as DICT does not.
            return Status::Corruption(
                    "invalid dictionary page at {} for column {} (page type={}, encoding={})",
                    dict_page.offset, column_meta.column_id(), PageTypePB_Name(page.footer.type()),
                    EncodingTypePB_Name(dict_encoding));
        }
    }

    std::cout << indent << "  summary pages=" << num_pages << " valid=" << valid_pages
              << " bad=" << bad_pages << " unreadable=" << unreadable_pages << " span=["
              << span_begin << "," << span_end << ") noncontiguous=" << noncontiguous_pages
              << " crosses_s3_part=" << multipart_crossing_pages
              << " dense_null_pages=" << dense_null_pages << std::endl;

    if (bad_pages > 0 || unreadable_pages > 0 || dict_bad || dict_unreadable) {
        return Status::Corruption(
                "page checksum scan failed for column {}: data_bad={}, data_unreadable={}, "
                "dict_bad={}, dict_unreadable={}",
                column_meta.column_id(), bad_pages, unreadable_pages, dict_bad, dict_unreadable);
    }
    return Status::OK();
}

Status validate_segment_data_options(uint64_t num_segment_rows, uint64_t* rows_to_read) {
    if (FLAGS_rows < -1) {
        return Status::InvalidArgument("rows must be -1 or non-negative, got {}", FLAGS_rows);
    }
    if (FLAGS_batch_rows == 0 || FLAGS_batch_rows > std::numeric_limits<size_t>::max()) {
        return Status::InvalidArgument("batch_rows must be in [1, {}], got {}",
                                       std::numeric_limits<size_t>::max(), FLAGS_batch_rows);
    }
    if (FLAGS_row_start > num_segment_rows) {
        return Status::InvalidArgument("row_start {} exceeds segment row count {}", FLAGS_row_start,
                                       num_segment_rows);
    }

    uint64_t remaining_rows = num_segment_rows - FLAGS_row_start;
    *rows_to_read = FLAGS_rows == -1
                            ? remaining_rows
                            : std::min<uint64_t>(static_cast<uint64_t>(FLAGS_rows), remaining_rows);
    return Status::OK();
}

// Read and print column data values. Keep reader setup and the bounded decode loop together so
// failures retain exact column/row context.
// NOLINTNEXTLINE(readability-function-size)
Status print_column_data_values(const doris::segment_v2::ColumnMetaPB& column_meta,
                                const FileReaderSPtr& file_reader, uint64_t num_segment_rows,
                                uint64_t row_start, uint64_t rows_to_read, int indent_level) {
    std::string indent(indent_level * 2, ' ');

    auto field_type = static_cast<doris::FieldType>(column_meta.type());

    if (!doris::is_scalar_type(field_type)) {
        return Status::NotSupported("cannot read complex column {} as scalar data",
                                    column_meta.column_id());
    }

    // Create a virtual TabletColumn for the column
    doris::TabletColumn tablet_column;
    tablet_column.set_aggregation_method(
            doris::FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE);
    tablet_column.set_type(field_type);
    tablet_column.set_is_nullable(column_meta.is_nullable());
    tablet_column.set_length(0); // Default length
    tablet_column.set_unique_id(column_meta.column_id());

    // Create column reader
    ColumnReaderOptions reader_opts;
    reader_opts.verify_checksum = FLAGS_verify_checksum;

    std::shared_ptr<ColumnReader> column_reader;
    Status status = ColumnReader::create(reader_opts, column_meta, num_segment_rows, file_reader,
                                         &column_reader);
    if (!status.ok()) {
        status.prepend("failed to create reader for column " +
                       std::to_string(column_meta.column_id()) + ": ");
        return status;
    }

    // Create column iterator
    ColumnIteratorUPtr iterator;
    status = column_reader->new_iterator(&iterator, &tablet_column);
    if (!status.ok()) {
        status.prepend("failed to create iterator for column " +
                       std::to_string(column_meta.column_id()) + ": ");
        return status;
    }

    // Initialize iterator
    ColumnIteratorOptions iter_opts;
    iter_opts.file_reader = file_reader.get();
    doris::OlapReaderStatistics stats; // Dummy statistics
    iter_opts.stats = &stats;

    status = iterator->init(iter_opts);
    if (!status.ok()) {
        status.prepend("failed to initialize iterator for column " +
                       std::to_string(column_meta.column_id()) + ": ");
        return status;
    }

    if (rows_to_read == 0) {
        if (FLAGS_check_only) {
            std::cout << indent << "Data check: rows=0 range=[" << row_start << "," << row_start
                      << ") batches=0 verify_checksum="
                      << (FLAGS_verify_checksum ? "true" : "false") << " status=OK" << std::endl;
        } else {
            std::cout << indent << "Data Values (rows [" << row_start << "," << row_start << ") of "
                      << num_segment_rows << "):" << std::endl;
        }
        return Status::OK();
    }

    status = iterator->seek_to_ordinal(row_start);
    if (!status.ok()) {
        status.prepend("failed to seek column " + std::to_string(column_meta.column_id()) +
                       " to row " + std::to_string(row_start) + ": ");
        return status;
    }

    auto data_type = doris::DataTypeFactory::instance().create_data_type(column_meta);
    if (!data_type) {
        return Status::InternalError("failed to create data type for column {}, field type {}",
                                     column_meta.column_id(), static_cast<int>(field_type));
    }

    if (!FLAGS_check_only) {
        std::cout << indent << "Data Values (rows [" << row_start << ","
                  << (row_start + rows_to_read) << ") of " << num_segment_rows << "):" << std::endl;
    }

    const auto value_type = remove_nullable(data_type);
    uint64_t decoded_rows = 0;
    uint64_t batches = 0;
    while (decoded_rows < rows_to_read) {
        uint64_t current_row = row_start + decoded_rows;
        size_t requested_rows = static_cast<size_t>(
                std::min<uint64_t>(FLAGS_batch_rows, rows_to_read - decoded_rows));
        size_t rows_read = requested_rows;
        doris::MutableColumnPtr dst_column = data_type->create_column();

        status = iterator->next_batch(&rows_read, dst_column);
        if (!status.ok()) {
            status.prepend("failed to read column " + std::to_string(column_meta.column_id()) +
                           " at row " + std::to_string(current_row) + ": ");
            return status;
        }
        if (rows_read == 0) {
            return Status::Corruption(
                    "column {} reached an unexpected EOF at row {}, expected range end {}",
                    column_meta.column_id(), current_row, row_start + rows_to_read);
        }
        if (rows_read > requested_rows || dst_column->size() != rows_read) {
            return Status::Corruption(
                    "column {} returned an invalid batch at row {}: requested={}, read={}, "
                    "values={}",
                    column_meta.column_id(), current_row, requested_rows, rows_read,
                    dst_column->size());
        }

        if (!FLAGS_check_only) {
            for (size_t i = 0; i < rows_read; ++i) {
                std::cout << indent << "  [" << (current_row + i) << "] ";
                if (column_meta.is_nullable()) {
                    const auto& nullable_col =
                            assert_cast<const doris::ColumnNullable&>(*dst_column);
                    if (nullable_col.is_null_at(i)) {
                        std::cout << "NULL";
                    } else {
                        const doris::IColumn& nested_col = nullable_col.get_nested_column();
                        std::cout << format_column_value(nested_col, i, field_type, *value_type);
                    }
                } else {
                    std::cout << format_column_value(*dst_column, i, field_type, *value_type);
                }
                std::cout << std::endl;
            }
        }

        decoded_rows += rows_read;
        ++batches;
    }

    if (FLAGS_check_only) {
        std::cout << indent << "Data check: rows=" << decoded_rows << " range=[" << row_start << ","
                  << (row_start + decoded_rows) << ") batches=" << batches
                  << " verify_checksum=" << (FLAGS_verify_checksum ? "true" : "false")
                  << " status=OK" << std::endl;
    } else if (rows_to_read < num_segment_rows) {
        std::cout << indent << "  ... (" << (num_segment_rows - rows_to_read)
                  << " rows outside selected range)" << std::endl;
    }

    return Status::OK();
}

// A zero count is a valid metadata-only request.
struct ColumnReadRange {
    uint64_t start = 0;
    uint64_t count = 0;
};

// Even an empty ARRAY or MAP needs metadata for its elements and offsets. A STRUCT
// has no offsets but needs at least one field. Nullable containers append a NULL stream.
Status validate_container_streams(const ColumnMetaPB& meta, int element_columns,
                                  uint64_t num_rows) {
    const int children = meta.children_columns_size();
    const int required = element_columns + 1 + meta.is_nullable();
    if (element_columns == 0 ? children < required : children != required) {
        return Status::Corruption("invalid container child count {} for column {}", children,
                                  meta.column_id());
    }
    // A regular field cannot stand in for a missing outer NULL stream. In particular,
    // an empty item stream does not make the parent NULL stream empty.
    if (meta.is_nullable()) {
        const auto& nulls = meta.children_columns(children - 1);
        if (nulls.type() != static_cast<int>(FieldType::OLAP_FIELD_TYPE_TINYINT) ||
            nulls.is_nullable() || nulls.num_rows() != num_rows) {
            return Status::Corruption("invalid outer NULL stream for column {}", meta.column_id());
        }
    }
    return Status::OK();
}

// ARRAY items and MAP keys/values share the range [offset(start), offset(end)).
// Offsets and outer null flags themselves remain in the parent ordinal space.
Status get_element_range(const ColumnMetaPB& meta, int offset_idx,
                         const FileReaderSPtr& file_reader, uint64_t num_rows, ColumnReadRange rows,
                         ColumnReadRange* elements) {
    const auto& offsets = meta.children_columns(offset_idx);
    const uint64_t items = meta.children_columns(0).num_rows();
    if (offsets.type() != static_cast<int>(FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT) ||
        offsets.num_rows() != num_rows ||
        (offset_idx == 2 && meta.children_columns(1).num_rows() != items)) {
        return Status::Corruption("inconsistent nested streams for column {}", meta.column_id());
    }
    // Only a parent with no rows has no final offset page (e.g. an empty nested ARRAY).
    if (num_rows == 0) {
        if (items != 0) {
            return Status::Corruption("empty column {} has {} elements", meta.column_id(), items);
        }
        *elements = {};
        return Status::OK();
    }

    ColumnReaderOptions opts;
    opts.verify_checksum = FLAGS_verify_checksum;
    std::shared_ptr<ColumnReader> reader;
    RETURN_IF_ERROR(ColumnReader::create(opts, offsets, num_rows, file_reader, &reader));
    OlapReaderStatistics stats;
    reader->disable_index_meta_cache();
    OrdinalIndexReader* index = nullptr;
    RETURN_IF_ERROR(reader->get_ordinal_index_reader(index, &stats));
    if (index->num_data_pages() == 0) {
        return Status::Corruption("missing offset pages for column {}", meta.column_id());
    }
    // The final page stores the exclusive end. Always check it for scans and
    // empty payloads (a missing item stream can look empty), but don't require
    // a healthy tail to dump an interior range such as just the first row.
    const bool reaches_end = rows.start + rows.count == num_rows;
    if (FLAGS_scan_segment_pages || items == 0 || reaches_end) {
        OrdinalPageIndexIterator last(index, index->num_data_pages() - 1);
        const auto page = scan_page_checksum(file_reader, last.page());
        // A footer must be readable even when value reads disable checksum verification.
        if (!page.footer_ok ||
            ((FLAGS_scan_segment_pages || FLAGS_verify_checksum) && !page.checksum_ok)) {
            return Status::Corruption("invalid last offset page for column {} at {}: {}",
                                      meta.column_id(), last.page().offset, page.error);
        }
        const auto& data = page.footer.data_page_footer();
        // The terminal offset must account for every item, even without a full scan.
        if (page.footer.type() != DATA_PAGE || !data.has_next_array_item_ordinal() ||
            data.next_array_item_ordinal() != items) {
            return Status::Corruption(
                    "invalid terminal offset for column {}: expected {} items, got {}",
                    meta.column_id(), items,
                    data.has_next_array_item_ordinal()
                            ? std::to_string(data.next_array_item_ordinal())
                            : "missing");
        }
    }
    if (rows.count == 0 || items == 0 || rows.count == num_rows) {
        *elements = {.start = 0, .count = rows.count == 0 ? 0 : items};
        return Status::OK();
    }

    ColumnIteratorOptions iter_opts;
    iter_opts.file_reader = file_reader.get();
    iter_opts.stats = &stats;
    OffsetFileColumnIterator iter(std::make_unique<FileColumnIterator>(reader));
    RETURN_IF_ERROR(iter.init(iter_opts));
    uint64_t begin = 0;
    uint64_t end = items;
    RETURN_IF_ERROR(iter.seek_to_ordinal(rows.start));
    RETURN_IF_ERROR(iter._peek_one_offset(&begin));
    if (!reaches_end) {
        RETURN_IF_ERROR(iter.seek_to_ordinal(rows.start + rows.count));
        RETURN_IF_ERROR(iter._peek_one_offset(&end));
    }
    // A nonzero first offset would silently skip the leading items of a prefix.
    if ((rows.start == 0 && begin != 0) || begin > end || end > items) {
        return Status::Corruption("invalid element range [{}, {}) for {} items in column {}", begin,
                                  end, items, meta.column_id());
    }
    *elements = {.start = begin, .count = end - begin};
    return Status::OK();
}

// Helper function to print column metadata. The output intentionally mirrors protobuf field order
// for forensic readability.
// NOLINTNEXTLINE(readability-function-size)
Status print_column_meta(const doris::segment_v2::ColumnMetaPB& column_meta,
                         const FileReaderSPtr& file_reader, uint64_t num_segment_rows,
                         ColumnReadRange rows, int indent_level,
                         std::optional<uint64_t> offset_items = std::nullopt) {
    std::string indent(indent_level * 2, ' ');
    std::string column_name;
    if (column_meta.has_column_path_info() && column_meta.column_path_info().has_path()) {
        column_name = column_meta.column_path_info().path();
    } else {
        column_name = "column_id_" + std::to_string(column_meta.column_id());
    }

    auto field_type = static_cast<doris::FieldType>(column_meta.type());
    std::cout << indent << "=== " << column_name << ": type=" << get_field_type_string(field_type)
              << ", nullable=" << (column_meta.is_nullable() ? "true" : "false")
              << ", encoding=" << get_encoding_string(column_meta.encoding());
    if (column_meta.encoding() == ADAPTIVE_DENSE_NULLS) {
        std::cout << "(" << get_encoding_string(column_meta.value_encoding()) << ")";
    }
    std::cout << " ===" << std::endl;

    // Print size info
    if (column_meta.has_compressed_data_bytes()) {
        std::cout << indent << "Data Size (Compressed): " << column_meta.compressed_data_bytes()
                  << " bytes" << std::endl;
    }
    if (column_meta.has_uncompressed_data_bytes()) {
        std::cout << indent << "Data Size (Uncompressed): " << column_meta.uncompressed_data_bytes()
                  << " bytes" << std::endl;
    }
    if (column_meta.has_raw_data_bytes()) {
        std::cout << indent << "Raw Data Size: " << column_meta.raw_data_bytes() << " bytes"
                  << std::endl;
    }

    // Print dict page info
    if (column_meta.has_dict_page()) {
        const auto& dict_page = column_meta.dict_page();
        std::cout << indent << "Dictionary Page: offset=" << dict_page.offset()
                  << ", size=" << dict_page.size() << " bytes" << std::endl;
    }

    // Print indexes info
    const OrdinalIndexPB* ordinal = nullptr;
    if (column_meta.indexes_size() > 0) {
        std::cout << indent << "Indexes: ";
        for (int i = 0; i < column_meta.indexes_size(); ++i) {
            if (i > 0) {
                std::cout << ", ";
            }
            const auto& index_meta = column_meta.indexes(i);
            if (index_meta.has_type()) {
                switch (index_meta.type()) {
                case doris::segment_v2::ORDINAL_INDEX:
                    ordinal = &index_meta.ordinal_index();
                    std::cout << "ORDINAL";
                    break;
                case doris::segment_v2::ZONE_MAP_INDEX:
                    std::cout << "ZONE_MAP";
                    break;
                case doris::segment_v2::BLOOM_FILTER_INDEX:
                    std::cout << "BLOOM_FILTER";
                    break;
                case doris::segment_v2::BITMAP_INDEX:
                    std::cout << "BITMAP";
                    break;
                default:
                    std::cout << "UNKNOWN";
                    break;
                }
            }
        }
        std::cout << std::endl;
    }

    // Function arguments describe types for a scalar state, but array_agg(INT NULL)
    // stores an ARRAY. A stray root index must not hide the item and offset streams.
    if (field_type == FieldType::OLAP_FIELD_TYPE_AGG_STATE) {
        // The factory expects a non-nullable state and infers a legacy result
        // from the first argument. A physical offset is not an argument.
        const bool has_argument =
                column_meta.children_columns_size() != 0 &&
                column_meta.children_columns(0).type() !=
                        static_cast<int>(FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT);
        if (column_meta.has_function_name() &&
            (column_meta.is_nullable() ||
             (!column_meta.has_agg_state_result_type() && !has_argument))) {
            return Status::Corruption("invalid aggregate state signature for column {}",
                                      column_meta.column_id());
        }
        RETURN_IF_ERROR_OR_CATCH_EXCEPTION(ColumnReader::resolve_agg_state_type(
                column_meta, column_meta.be_exec_version(), &field_type));
        if (field_type != FieldType::OLAP_FIELD_TYPE_AGG_STATE && ordinal != nullptr) {
            return Status::Corruption("unexpected root index for container aggregate state {}",
                                      column_meta.column_id());
        }
    }
    if (FLAGS_scan_segment_pages) {
        // A zero-row scan skips ColumnReader::init, not the physical stream contract.
        // Empty item streams can omit their ordinal index but still have a codec.
        if (ColumnReader::has_value_stream(field_type)) {
            ColumnReader::StreamIndexes indexes;
            RETURN_IF_ERROR(ColumnReader::resolve_indexes(column_meta, num_segment_rows,
                                                          file_reader, &indexes));
            ordinal = indexes.ordinal;
            const EncodingInfo* encoding = nullptr;
            RETURN_IF_ERROR(ColumnReader::resolve_value_encoding(column_meta, &encoding));
            // An empty item stream has no data pages to decompress. Otherwise
            // reject unknown codecs just as FileColumnIterator::init does.
            if (num_segment_rows != 0) {
                // Even if later pages fall back to plain values, the writer emits the
                // dictionary needed by the earlier codeword pages.
                if (column_meta.encoding() == ADAPTIVE_DENSE_NULLS &&
                    encoding->encoding() == DICT_ENCODING && !column_meta.has_dict_page()) {
                    return Status::Corruption("missing dictionary page for adaptive column {}",
                                              column_meta.column_id());
                }
                BlockCompressionCodec* codec = nullptr;
                RETURN_IF_ERROR(get_block_compression_codec(column_meta.compression(), &codec));
            }
        }
        if (ordinal != nullptr || column_meta.has_dict_page()) {
            RETURN_IF_ERROR(print_column_page_checksums(column_meta, ordinal, file_reader,
                                                        num_segment_rows, indent_level,
                                                        offset_items));
        }
    }
    if (FLAGS_check_only && !is_scalar_type(field_type)) {
        return Status::NotSupported(
                "check_only does not yet support complex column {} with {} children",
                column_meta.column_id(), column_meta.children_columns_size());
    }

    // A V3 VARIANT can have both root values and sparse children. Displaying
    // just its MAPs would silently omit scalar rows stored only in the root.
    if (field_type == FieldType::OLAP_FIELD_TYPE_VARIANT && rows.count != 0) {
        return Status::NotSupported("cannot display values for column {} with type VARIANT",
                                    column_meta.column_id());
    }
    // Scalar states have no stored children to visit after scanning the root.
    if (field_type == FieldType::OLAP_FIELD_TYPE_AGG_STATE) {
        if (rows.count != 0) {
            return Status::NotSupported("cannot display aggregate state values for column {}",
                                        column_meta.column_id());
        }
        return Status::OK();
    }

    // Check the layout before deciding a column is a leaf: otherwise a container
    // missing all children would pass a zero-row scan like a valid V2 VARIANT root.
    int element_columns = 0;
    if (field_type == FieldType::OLAP_FIELD_TYPE_ARRAY) {
        element_columns = 1;
    } else if (field_type == FieldType::OLAP_FIELD_TYPE_MAP) {
        element_columns = 2;
    }
    if (element_columns != 0 || field_type == FieldType::OLAP_FIELD_TYPE_STRUCT) {
        RETURN_IF_ERROR(validate_container_streams(column_meta, element_columns, num_segment_rows));
    }
    if (column_meta.children_columns_size() > 0) {
        ColumnReadRange elements;
        if (element_columns != 0) {
            RETURN_IF_ERROR(get_element_range(column_meta, element_columns, file_reader,
                                              num_segment_rows, rows, &elements));
        }
        std::cout << indent << "Sub-columns: " << column_meta.children_columns_size() << std::endl;
        for (int i = 0; i < column_meta.children_columns_size(); ++i) {
            const auto& child = column_meta.children_columns(i);
            // STRUCT fields and VARIANT sparse/DOC buckets have one entry per
            // parent row, even when a bucket contributes no keys. The MAP's key
            // and value streams below it have their own element count.
            const bool variant_map =
                    field_type == FieldType::OLAP_FIELD_TYPE_VARIANT &&
                    child.type() == static_cast<int>(FieldType::OLAP_FIELD_TYPE_MAP);
            if ((field_type == FieldType::OLAP_FIELD_TYPE_STRUCT || variant_map) &&
                child.num_rows() != num_segment_rows) {
                return Status::Corruption("{} {} of column {} has {} rows, expected {}",
                                          variant_map ? "VARIANT MAP" : "STRUCT field", i,
                                          column_meta.column_id(), child.num_rows(),
                                          num_segment_rows);
            }
            const uint64_t child_rows = child.has_num_rows() || i < element_columns
                                                ? child.num_rows()
                                                : num_segment_rows;
            const auto range = i < element_columns ? elements : rows;
            if (range.start > child_rows || range.count > child_rows - range.start) {
                return Status::Corruption(
                        "selected range exceeds row count of child {} of column {}", i,
                        column_meta.column_id());
            }
            // Only the offset stream indexes parent rows into the flattened items.
            const auto items =
                    element_columns != 0 && i == element_columns
                            ? std::optional<uint64_t>(column_meta.children_columns(0).num_rows())
                            : std::nullopt;
            RETURN_IF_ERROR(print_column_meta(child, file_reader, child_rows, range,
                                              indent_level + 1, items));
        }
        return Status::OK();
    }

    // A V2 VARIANT root is a physical leaf. Its sparse streams follow as separate
    // columns, so a metadata-only scan must not stop here trying to display values.
    if (FLAGS_scan_segment_pages && FLAGS_rows == 0 && !FLAGS_check_only) {
        return Status::OK();
    }

    // Print column data values for scalar types
    if (doris::is_scalar_type(field_type)) {
        return print_column_data_values(column_meta, file_reader, num_segment_rows, rows.start,
                                        rows.count, indent_level);
    } else {
        return Status::NotSupported("cannot display values for column {} with type {}",
                                    column_meta.column_id(), get_field_type_string(field_type));
    }
}

// Register hijacked accessors
ACCESS_PRIVATE_FIELD(ExecEnv_encoding_info_resolver, doris::ExecEnv,
                     doris::segment_v2::EncodingInfoResolver*, _encoding_info_resolver);

// Keep report sections in execution order so a failure never prints a misleading final summary.
// NOLINTNEXTLINE(readability-function-size)
Status show_segment_data(const std::string& file_name) {
    // Initialize ExecEnv components needed for ColumnReader
    // Use macro to access private members temporarily
    auto* exec_env = doris::ExecEnv::GetInstance();

    auto resolver = GET_PRIVATE_FIELD(ExecEnv_encoding_info_resolver);
    // Initialize encoding info resolver for ColumnReader
    if (exec_env->*resolver == nullptr) {
        exec_env->*resolver = new doris::segment_v2::EncodingInfoResolver();
    }
    // init_common_components() initializes the tracker pool. Charge PageIO and
    // decoder allocations to this operation instead of the orphan tracker.
    SCOPED_ATTACH_TASK(
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER, "show_segment_data"));

    doris::io::FileReaderSPtr file_reader;
    Status status = doris::io::global_local_filesystem()->open_file(file_name, &file_reader);
    if (!status.ok()) {
        status.prepend("failed to open segment file " + file_name + ": ");
        return status;
    }

    SegmentFooterPB footer;
    status = get_segment_footer(file_reader.get(), &footer);
    if (!status.ok()) {
        status.prepend("failed to read segment footer from " + file_name + ": ");
        return status;
    }

    uint64_t rows_to_read = 0;
    RETURN_IF_ERROR(validate_segment_data_options(footer.num_rows(), &rows_to_read));

    // Select by footer version as Segment does. An absent V3 directory is corruption,
    // not an empty scan or a reason to fall back to inline V2 metadata.
    ColumnMetaAccessor accessor;
    RETURN_IF_ERROR(accessor.init(footer, file_reader));
    std::vector<ColumnMetaPB> column_metas;
    // gen_empty_segment writes a V2 short-key page with no rows or columns.
    // Only this layout has nothing to traverse; V3 still needs its directory.
    const bool empty_v2 = footer.version() == SEGMENT_FOOTER_VERSION_V2_BASELINE &&
                          footer.num_rows() == 0 && footer.columns_size() == 0;
    if (!empty_v2) {
        RETURN_IF_ERROR(accessor.traverse_metas(
                footer, [&](const ColumnMetaPB& meta) { column_metas.push_back(meta); }));
    }

    // Print basic info
    std::cout << "\n=== Segment File Info ===" << std::endl;
    std::cout << "File: " << file_name << std::endl;
    std::cout << "Num Rows: " << footer.num_rows() << std::endl;
    std::cout << "Num Columns: " << column_metas.size() << std::endl;
    std::cout << "Compression: " << get_compression_string(footer.compress_type()) << std::endl;
    std::cout << "Selected Row Range: [" << FLAGS_row_start << ","
              << (FLAGS_row_start + rows_to_read) << ")" << std::endl;
    std::cout << "Check Only: " << (FLAGS_check_only ? "true" : "false") << std::endl;
    std::cout << "Verify Checksum: " << (FLAGS_verify_checksum ? "true" : "false") << std::endl;
    if (footer.has_version()) {
        std::cout << "Version: " << footer.version() << std::endl;
    }
    std::cout << std::endl;

    // Collect statistics
    uint64_t total_compressed_data_bytes = 0;
    uint64_t total_uncompressed_data_bytes = 0;
    uint64_t total_raw_data_bytes = 0;
    uint32_t total_ordinal_indexes = 0;
    uint32_t total_zone_map_indexes = 0;
    uint32_t total_bloom_filter_indexes = 0;
    uint32_t columns_with_dict = 0;

    // Print each column
    for (const auto& column_meta : column_metas) {
        RETURN_IF_ERROR(print_column_meta(column_meta, file_reader, footer.num_rows(),
                                          {.start = FLAGS_row_start, .count = rows_to_read}, 0));

        // Collect statistics
        if (column_meta.has_compressed_data_bytes()) {
            total_compressed_data_bytes += column_meta.compressed_data_bytes();
        }
        if (column_meta.has_uncompressed_data_bytes()) {
            total_uncompressed_data_bytes += column_meta.uncompressed_data_bytes();
        }
        if (column_meta.has_raw_data_bytes()) {
            total_raw_data_bytes += column_meta.raw_data_bytes();
        }

        // Count indexes
        for (int j = 0; j < column_meta.indexes_size(); ++j) {
            const auto& index_meta = column_meta.indexes(j);
            if (index_meta.has_type()) {
                switch (index_meta.type()) {
                case doris::segment_v2::ORDINAL_INDEX:
                    total_ordinal_indexes++;
                    break;
                case doris::segment_v2::ZONE_MAP_INDEX:
                    total_zone_map_indexes++;
                    break;
                case doris::segment_v2::BLOOM_FILTER_INDEX:
                    total_bloom_filter_indexes++;
                    break;
                default:
                    break;
                }
            }
        }

        if (column_meta.has_dict_page()) {
            columns_with_dict++;
        }

        std::cout << std::endl;
    }

    // Print statistics
    std::cout << "\n=== Statistics ===" << std::endl;
    uint32_t total_indexes =
            total_ordinal_indexes + total_zone_map_indexes + total_bloom_filter_indexes;

    std::cout << "Total Columns: " << column_metas.size() << std::endl;
    std::cout << "Columns with Dictionary: " << columns_with_dict << std::endl;
    std::cout << "Total Indexes: " << total_indexes << std::endl;
    std::cout << "  - Ordinal Indexes: " << total_ordinal_indexes << std::endl;
    std::cout << "  - Zone Map Indexes: " << total_zone_map_indexes << std::endl;
    std::cout << "  - Bloom Filter Indexes: " << total_bloom_filter_indexes << std::endl;
    std::cout << "Total Data Size (Compressed): " << total_compressed_data_bytes << " bytes ("
              << std::fixed << std::setprecision(2) << (total_compressed_data_bytes / 1024.0)
              << " KB)" << std::endl;
    std::cout << "Total Data Size (Uncompressed): " << total_uncompressed_data_bytes << " bytes ("
              << std::fixed << std::setprecision(2) << (total_uncompressed_data_bytes / 1024.0)
              << " KB)" << std::endl;
    std::cout << "Total Raw Data Size: " << total_raw_data_bytes << " bytes (" << std::fixed
              << std::setprecision(2) << (total_raw_data_bytes / 1024.0) << " KB)" << std::endl;
    if (footer.has_index_footprint()) {
        std::cout << "Index Footprint: " << footer.index_footprint() << " bytes (" << std::fixed
                  << std::setprecision(2) << (footer.index_footprint() / 1024.0) << " KB)"
                  << std::endl;
    }
    if (footer.has_data_footprint()) {
        std::cout << "Data Footprint: " << footer.data_footprint() << " bytes (" << std::fixed
                  << std::setprecision(2) << (footer.data_footprint() / 1024.0) << " KB)"
                  << std::endl;
    }

    std::cout << "\n=== Data Read Summary ===" << std::endl;
    std::cout << "Columns Checked: " << column_metas.size() << std::endl;
    std::cout << "Rows Per Column: " << rows_to_read << std::endl;
    std::cout << "Row Range: [" << FLAGS_row_start << "," << (FLAGS_row_start + rows_to_read) << ")"
              << std::endl;
    std::cout << "Check Only: " << (FLAGS_check_only ? "true" : "false") << std::endl;
    std::cout << "Verify Checksum: " << (FLAGS_verify_checksum ? "true" : "false") << std::endl;
    std::cout << "Status: OK" << std::endl;
    return Status::OK();
}

void init_common_components() {
    // init meta_tool.log to current dir
    if (doris::config::sys_log_dir == "") {
        doris::config::sys_log_dir = ".";
    }
    if (doris::config::sys_log_level == "") {
        doris::config::sys_log_level = "INFO";
    }
    if (doris::config::sys_log_roll_mode == "") {
        doris::config::sys_log_roll_mode = "SIZE-MB-1024";
    }
    FLAGS_log_dir = doris::config::sys_log_dir;
    if (!doris::init_glog("meta_tool")) {
        fprintf(stderr, "init glog failed.\n");
    }

    doris::ExecEnv::GetInstance()->init_mem_tracker();
    doris::ExecEnv::GetInstance()->set_cache_manager(doris::CacheManager::create_global_instance());
    doris::ExecEnv::GetInstance()->set_tablet_schema_cache(
            doris::TabletSchemaCache::create_global_schema_cache(
                    doris::config::tablet_schema_cache_capacity));
    doris::ExecEnv::GetInstance()->set_tablet_column_object_pool(
            doris::TabletColumnObjectPool::create_global_column_cache(
                    doris::config::tablet_schema_cache_capacity));
}

void gen_empty_segment() {
    std::string output_path = FLAGS_output_path.empty() ? "." : FLAGS_output_path;

    // Create output file path
    std::string file_path = output_path + "/empty.dat";

    // Open file for writing
    std::ofstream out_file(file_path, std::ios::binary);
    if (!out_file.is_open()) {
        std::cout << "failed to open output file: " << file_path << std::endl;
        return;
    }

    // 1. Build empty short key index page
    std::vector<Slice> index_body;
    segment_v2::PageFooterPB index_footer;
    index_footer.set_type(segment_v2::SHORT_KEY_PAGE);
    index_footer.set_uncompressed_size(0); // empty body

    segment_v2::ShortKeyFooterPB* sk_footer = index_footer.mutable_short_key_page_footer();
    sk_footer->set_num_items(0);    // 0 keys
    sk_footer->set_key_bytes(0);    // empty key buffer
    sk_footer->set_offset_bytes(0); // empty offset buffer
    sk_footer->set_segment_id(0);
    sk_footer->set_num_rows_per_block(FLAGS_num_rows_per_block);
    sk_footer->set_num_segment_rows(0);

    // Empty key and offset buffers
    std::string key_buf;
    std::string offset_buf;

    index_body.push_back(Slice(key_buf.data(), key_buf.size()));
    index_body.push_back(Slice(offset_buf.data(), offset_buf.size()));

    // Serialize index footer
    std::string index_footer_buf;
    index_footer.SerializeToString(&index_footer_buf);
    doris::put_fixed32_le(&index_footer_buf, static_cast<uint32_t>(index_footer_buf.size()));
    index_body.push_back(Slice(index_footer_buf.data(), index_footer_buf.size()));

    // Calculate checksum for index page
    uint32_t index_checksum = 0;
    for (const auto& slice : index_body) {
        index_checksum = crc32c::Extend(index_checksum, (const uint8_t*)slice.data, slice.size);
    }
    uint8_t index_checksum_buf[sizeof(uint32_t)];
    doris::encode_fixed32_le(index_checksum_buf, index_checksum);
    index_body.push_back(Slice(index_checksum_buf, sizeof(uint32_t)));

    // 2. Build segment footer
    SegmentFooterPB footer;
    footer.set_num_rows(0);

    // Calculate total index page size
    uint64_t index_page_size = 0;
    for (const auto& slice : index_body) {
        index_page_size += slice.size;
    }

    // Set short key index page pointer
    segment_v2::PagePointer index_pp;
    index_pp.offset = 0;
    index_pp.size = static_cast<uint32_t>(index_page_size);
    index_pp.to_proto(footer.mutable_short_key_index_page());

    // Serialize footer
    std::string footer_buf;
    if (!footer.SerializeToString(&footer_buf)) {
        std::cout << "failed to serialize footer" << std::endl;
        return;
    }

    // 3. Write footer data to file
    std::vector<Slice> footer_slices = {footer_buf};

    // Footer size (4 bytes, little-endian)
    uint32_t footer_size = static_cast<uint32_t>(footer_buf.size());
    uint8_t footer_size_buf[4];
    doris::encode_fixed32_le(footer_size_buf, footer_size);
    footer_slices.push_back(Slice(footer_size_buf, 4));

    // Footer checksum (4 bytes, crc32c)
    uint32_t footer_checksum = crc32c::Crc32c(footer_buf.data(), footer_buf.size());
    uint8_t footer_checksum_buf[4];
    doris::encode_fixed32_le(footer_checksum_buf, footer_checksum);
    footer_slices.push_back(Slice(footer_checksum_buf, 4));

    // Magic number (4 bytes): "D0R1"
    footer_slices.push_back(
            Slice(doris::segment_v2::k_segment_magic, doris::segment_v2::k_segment_magic_length));

    // Write index page first, then footer
    for (const auto& slice : index_body) {
        out_file.write(slice.data, slice.size);
    }

    // Write footer
    for (const auto& slice : footer_slices) {
        out_file.write(slice.data, slice.size);
    }

    out_file.close();

    // Print summary
    std::cout << "Generated empty segment file: " << file_path << std::endl;
    std::cout << "  - Index page size: " << index_page_size << " bytes" << std::endl;
    std::cout << "  - Footer size: " << footer_slices.size() << " slices, "
              << (footer_buf.size() + 12) << " bytes" << std::endl;
    std::cout << "  - Total file size: " << (index_page_size + footer_buf.size() + 12) << " bytes"
              << std::endl;
    std::cout << "  - num_rows: 0" << std::endl;
}

int main(int argc, char** argv) {
    SCOPED_INIT_THREAD_CONTEXT();
    std::string usage = get_usage(argv[0]);
    gflags::SetUsageMessage(usage);
    google::ParseCommandLineFlags(&argc, &argv, true);

    if (FLAGS_operation == "show_meta") {
        init_common_components();
        show_meta();
    } else if (FLAGS_operation == "batch_delete_meta") {
        std::string tablet_file;
        Status st =
                doris::io::global_local_filesystem()->canonicalize(FLAGS_tablet_file, &tablet_file);
        if (!st.ok()) {
            std::cout << "invalid tablet file: " << FLAGS_tablet_file
                      << ", error: " << st.to_string() << std::endl;
            return -1;
        }

        init_common_components();
        batch_delete_meta(tablet_file);
    } else if (FLAGS_operation == "show_segment_footer") {
        if (FLAGS_file == "") {
            std::cout << "no file flag for show dict" << std::endl;
            return -1;
        }
        init_common_components();
        show_segment_footer(FLAGS_file);
    } else if (FLAGS_operation == "show_segment_data") {
        if (FLAGS_file == "") {
            std::cerr << "no file flag for show_segment_data" << std::endl;
            return 2;
        }
        init_common_components();
        // PageIO allocations check the process limit even in this standalone tool.
        // Use the compiled defaults, without reading a running BE's configuration.
        if (setenv("DORIS_HOME", ".", 0) != 0 || !doris::config::init(nullptr)) {
            std::cerr << "cannot initialize Doris configuration defaults" << std::endl;
            return 1;
        }
        doris::MemInfo::init();
        Status status = show_segment_data(FLAGS_file);
        if (!status.ok()) {
            std::cerr << "show_segment_data failed: " << status.to_string() << std::endl;
            gflags::ShutDownCommandLineFlags();
            return status.is<ErrorCode::INVALID_ARGUMENT>() ? 2 : 1;
        }
    } else if (FLAGS_operation == "check_page_crc" || FLAGS_operation == "scan_page_crc") {
        if (FLAGS_file.empty()) {
            std::cerr << "no file flag for " << FLAGS_operation << std::endl;
            return 2;
        }
        init_common_components();
        Status status = FLAGS_operation == "check_page_crc" ? check_page_crc_ranges()
                                                            : scan_page_crc_range();
        if (!status.ok()) {
            std::cerr << FLAGS_operation << " failed: " << status.to_string() << std::endl;
            gflags::ShutDownCommandLineFlags();
            return status.is<ErrorCode::INVALID_ARGUMENT>() ? 2 : 1;
        }
    } else if (FLAGS_operation == "gen_empty_segment") {
        gen_empty_segment();
    } else {
        // operations that need root path should be written here
        std::set<std::string> valid_operations = {"get_meta", "load_meta", "delete_meta"};
        if (valid_operations.find(FLAGS_operation) == valid_operations.end()) {
            std::cout << "invalid operation:" << FLAGS_operation << std::endl;
            return -1;
        }

        if (getenv("DORIS_HOME") == nullptr) {
            fprintf(stderr, "you need set DORIS_HOME environment variable.\n");
            exit(-1);
        }

        std::string conffile = std::string(getenv("DORIS_HOME")) + "/conf/be.conf";
        if (!doris::config::init(conffile.c_str(), true, true, true)) {
            fprintf(stderr, "error read config file. \n");
            return -1;
        }

        std::string custom_conffile = doris::config::custom_config_dir + "/be_custom.conf";
        if (!doris::config::init(custom_conffile.c_str(), true, false, false)) {
            fprintf(stderr, "error read custom config file. \n");
            return -1;
        }

        init_common_components();

        StorageEngine engine(doris::EngineOptions {});
        std::unique_ptr<DataDir> data_dir;
        Status st = init_data_dir(engine, FLAGS_root_path, &data_dir);
        if (!st.ok()) {
            std::cout << "invalid root path:" << FLAGS_root_path << ", error: " << st.to_string()
                      << std::endl;
            return -1;
        }

        if (FLAGS_operation == "get_meta") {
            get_meta(data_dir.get());
        } else if (FLAGS_operation == "load_meta") {
            load_meta(data_dir.get());
        } else if (FLAGS_operation == "delete_meta") {
            delete_meta(data_dir.get());
        } else {
            std::cout << "invalid operation: " << FLAGS_operation << "\n" << usage << std::endl;
            return -1;
        }
    }
    gflags::ShutDownCommandLineFlags();
    return 0;
}
