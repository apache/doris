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

#include "exec/sink/writer/deltalake/vdeltalake_delete_writer.h"

#include <gen_cpp/DataSinks_types.h>
#include <openssl/sha.h>
#include <zlib.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <string_view>

#include "common/check.h"
#include "core/block/materialize_block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exec/common/endian.h"
#include "exec/sink/sink_common.h"
#include "exec/sink/writer/deltalake/vdeltalake_cow_writer.h"
#include "exec/sink/writer/deltalake/vdeltalake_partition_writer.h"
#include "exec/sink/writer/deltalake/vdeltalake_table_writer.h"
#include "format/parquet/parquet_thrift_util.h"
#include "format/table/deletion_vector_reader.h"
#include "format/table/iceberg_delete_file_reader_helper.h"
#include "format_v2/table/deltalake_reader.h"
#include "io/file_factory.h"
#include "io/fs/file_writer.h"
#include "runtime/runtime_state.h"
#include "util/uid_util.h"
#include "util/uuid_generator.h"

namespace doris {
namespace {

// Delta Kernel's Base85Codec encodes the UUID as four big-endian, zero-padded base-85 words.
std::string delta_encode_uuid(const boost::uuids::uuid& uuid) {
    constexpr std::string_view alphabet =
            "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    std::string encoded(20, '0');
    for (int word = 0; word < 4; ++word) {
        uint32_t value = BigEndian::Load32(uuid.data + 4 * word);
        for (int digit = 4; digit >= 0; --digit) {
            encoded[5 * word + digit] = alphabet[value % 85];
            value /= 85;
        }
    }
    return encoded;
}

// The first six bytes bind the remaining ten random UUID bytes to this query. Keep the
// version and variant bits intact. FE verifies this binding before assuming file ownership.
boost::uuids::uuid delta_vector_uuid(const std::string& query_id) {
    auto uuid = UUIDGenerator::instance()->next_uuid();
    std::string input(query_id);
    input.append(reinterpret_cast<const char*>(uuid.data + 6), 10);
    unsigned char digest[SHA256_DIGEST_LENGTH];
    SHA256(reinterpret_cast<const unsigned char*>(input.data()), input.size(), digest);
    std::copy_n(digest, 6, uuid.data);
    return uuid;
}

std::string delta_vector_prefix(size_t length) {
    std::string prefix;
    while (prefix.size() < length) {
        auto random = UUIDGenerator::instance()->next_uuid();
        prefix.append(boost::uuids::to_string(random), 0,
                      std::min<size_t>(8, length - prefix.size()));
    }
    return prefix;
}

Status delta_footer_rows(const TDeltaLakeDeleteTargetFile& source,
                         const TFileScanRangeParams& params, RuntimeProfile* profile,
                         io::IOContext* io_ctx, int64_t* count) {
    io::FileSystemProperties properties {params.file_type, params.properties, params.hdfs_params,
                                         params.broker_addresses};
    io::FileDescription desc;
    desc.path = source.physical_file_path;
    auto file = DORIS_TRY(FileFactory::create_file_reader(properties, desc,
                                                          io::FileReaderOptions::DEFAULT, profile));
    if (file->size() != source.file_size || file->size() < PARQUET_FOOTER_SIZE) {
        return Status::DataQualityError("Delta DELETE source size changed: {}",
                                        source.original_file_path);
    }
    std::unique_ptr<FileMetaData> metadata;
    size_t bytes = 0;
    RETURN_IF_ERROR(parse_thrift_footer(file, &metadata, &bytes, io_ctx, true, true));
    *count = metadata->to_thrift().num_rows;
    return Status::OK();
}

Status read_delta_vector(const TDeltaLakeDeletionVectorDesc& dv, const TFileScanRangeParams& params,
                         RuntimeState* state, RuntimeProfile* profile, io::IOContext* io_ctx,
                         DeletionVector* previous) {
    DeleteFileDesc desc;
    RETURN_IF_ERROR(format::deltalake::DeltaReader::describe_deletion_vector(dv, &desc));
    if (desc.inline_data.has_value()) {
        const auto& data = *desc.inline_data;
        RETURN_IF_ERROR(
                decode_portable_deletion_vector_payload(data.data(), data.size(), previous));
    } else {
        DeletionVectorReader reader(state, profile, params, desc, io_ctx);
        RETURN_IF_ERROR(reader.open());
        std::vector<char> buffer(desc.size);
        RETURN_IF_ERROR(reader.read_at(desc.start_offset, {buffer.data(), buffer.size()}));
        RETURN_IF_ERROR(
                decode_iceberg_deletion_vector_buffer(buffer.data(), buffer.size(), previous));
    }
    if (previous->cardinality() != *desc.expected_cardinality) {
        return Status::DataQualityError(
                "Delta DELETE existing vector cardinality mismatch: expected {}, found {}",
                dv.cardinality, previous->cardinality());
    }
    return Status::OK();
}

// Exactly one physical owner, even when several source files share this .bin. Delay the
// reports until all their file sizes are final and every file has closed successfully.
class DeltaVectorPack {
public:
    DeltaVectorPack(const TDeltaLakeTableSink& sink, RuntimeState* state,
                    DorisVector<TDeltaLakeCommitData>& reports,
                    DorisVector<std::function<void()>>& cleanups)
            : _sink(sink),
              _query_id(print_id(state->query_id())),
              _reports(reports),
              _cleanups(cleanups) {
        if (_sink.__isset.target_file_size_bytes) {
            _target_size = std::min(_target_size, _sink.target_file_size_bytes);
        }
    }

    Status append(const DeletionVector& rows, TDeltaLakeCommitData* report) {
        // Measure and serialize the same final bitmap synchronously, before the caller releases it.
        const size_t bitmap_size = rows.getSizeInBytes(true);
        size_t frame_size = 0;
        RETURN_IF_ERROR(calculate_delta_deletion_vector_frame_size(bitmap_size, &frame_size));
        // The target size is soft for a single frame. Neither offsets nor lengths may wrap i32.
        if (_output && _offset + static_cast<int64_t>(frame_size) > _target_size) {
            RETURN_IF_ERROR(finish());
        }
        if (!_output) {
            const auto prefix = delta_vector_prefix(_sink.dv_random_prefix_length);
            const auto uuid = delta_vector_uuid(_query_id);
            _encoded = prefix + delta_encode_uuid(uuid);
            const std::string path =
                    fmt::format("{}deletion_vector_{}.bin", prefix.empty() ? "" : prefix + "/",
                                boost::uuids::to_string(uuid));
            _output = std::make_unique<DeltaLakeOutputFile>();
            RETURN_IF_ERROR(_output->open(_sink, path));
            RETURN_IF_ERROR(_output->writer()->append(Slice("\x01", 1)));
            _offset = 1;
            _first = _reports.size();
        }
        std::vector<char> frame(frame_size);
        // The descriptor length covers the magic and portable bitmap, excluding length and CRC.
        const auto length = static_cast<uint32_t>(frame_size - 8);
        BigEndian::Store32(frame.data(), length);
        constexpr char magic[] = {'\xD1', '\xD3', '\x39', '\x64'};
        memcpy(frame.data() + 4, magic, sizeof(magic));
        const auto written = rows.write(frame.data() + 8, true);
        DORIS_CHECK_EQ(written, bitmap_size);
        const auto crc = ::crc32(0, reinterpret_cast<const Bytef*>(frame.data() + 4), length);
        BigEndian::Store32(frame.data() + 4 + length, static_cast<uint32_t>(crc));
        RETURN_IF_ERROR(_output->writer()->append(Slice(frame.data(), frame.size())));
        report->__set_entry_type(TDeltaLakeCommitEntryType::UPDATE_DELETION_VECTOR);
        report->__set_file_path(_output->commit_path());
        report->__set_dv_uuid_encoded(_encoded);
        report->__set_dv_offset(static_cast<int32_t>(_offset));
        report->__set_dv_size_in_bytes(static_cast<int32_t>(length));
        _offset += static_cast<int64_t>(frame.size());
        return Status::OK();
    }

    Status finish() {
        if (!_output) {
            return Status::OK();
        }
        RETURN_IF_ERROR(_output->writer()->close());
        _output->transfer_cleanup(_cleanups);
        for (size_t i = _first; i < _reports.size(); ++i) {
            if (_reports[i].entry_type == TDeltaLakeCommitEntryType::UPDATE_DELETION_VECTOR) {
                _reports[i].__set_file_size(_offset);
            }
        }
        ++files;
        bytes += _offset;
        _output.reset();
        return Status::OK();
    }

    int64_t bytes = 0;
    int64_t files = 0;

private:
    const TDeltaLakeTableSink& _sink;
    const std::string _query_id;
    DorisVector<TDeltaLakeCommitData>& _reports;
    DorisVector<std::function<void()>>& _cleanups;
    std::unique_ptr<DeltaLakeOutputFile> _output;
    std::string _encoded;
    size_t _first = 0;
    int64_t _offset = 0;
    int64_t _target_size = std::numeric_limits<int32_t>::max();
};

} // namespace

VDeltaLakeDeleteWriter::VDeltaLakeDeleteWriter(std::shared_ptr<const TDeltaLakeTableSink> sink,
                                               const VExprContextSPtrs& exprs)
        : VDeltaLakeWriter(exprs), _sink(std::move(sink)) {}

VDeltaLakeDeleteWriter::~VDeltaLakeDeleteWriter() = default;

void VDeltaLakeDeleteWriter::_reset() {
    _images.reset();
    _reports.clear();
    _positions.clear();
}

Status VDeltaLakeDeleteWriter::_open(RuntimeProfile* profile) {
    const auto mode = _sink->write_mode;
    const bool merge =
            mode == TDeltaLakeWriteMode::MERGE_DV || mode == TDeltaLakeWriteMode::MERGE_COW;
    const bool cow =
            mode == TDeltaLakeWriteMode::DELETE_COW || mode == TDeltaLakeWriteMode::MERGE_COW;
    if (!_sink->__isset.write_mode || (!merge && !cow && mode != TDeltaLakeWriteMode::DELETE_DV)) {
        return Status::NotSupported("Unsupported Delta Lake DELETE mode {}",
                                    static_cast<int>(_sink->write_mode));
    }
    if (!_sink->__isset.delete_target_files || _sink->__isset.write_schema ||
        !_sink->__isset.file_type || _sink->output_path.empty() ||
        _sink->original_output_path.empty() || (!merge && _exprs.size() != 2) ||
        (!cow && (!_sink->__isset.dv_random_prefix_length || _sink->dv_random_prefix_length < 0 ||
                  _sink->dv_random_prefix_length > 255)) ||
        (_sink->__isset.target_file_size_bytes && _sink->target_file_size_bytes <= 0)) {
        return Status::InvalidArgument("Invalid Delta Lake DELETE sink or target files");
    }
    if ((cow || merge) &&
        (!_sink->__isset.cow_write_schema || _sink->cow_write_schema.root_field.fields.empty() ||
         !_sink->__isset.cow_scan_params || !_sink->__isset.target_file_size_bytes ||
         !_sink->__isset.change_data_feed_enabled ||
         _sink->__isset.materialized_row_id_column_name !=
                 _sink->__isset.materialized_row_commit_version_column_name)) {
        return Status::InvalidArgument(
                "Missing or unsupported Delta copy-on-write schema or features");
    }
    _profile = profile;
    _rows = ADD_COUNTER(profile, "DeletedRows", TUnit::UNIT);
    _files = ADD_COUNTER(profile, "WriteFileCount", TUnit::UNIT);
    _bytes = ADD_COUNTER(profile, "WrittenBytes", TUnit::BYTES);
    _bitmap_bytes = ADD_COUNTER(profile, "DeletePositionBitmapBytes", TUnit::BYTES);
    _read_bytes = ADD_COUNTER(profile, "DeleteReadBytes", TUnit::BYTES);
    _close_time = ADD_TIMER(profile, "CloseTime");
    if (merge) {
        _updated = ADD_COUNTER(profile, "UpdatedRows", TUnit::UNIT);
        _inserted = ADD_COUNTER(profile, "InsertedRows", TUnit::UNIT);
        _images = std::make_unique<VDeltaLakeTableWriter>(
                _sink, _exprs, VDeltaLakeTableWriter::ImageOutput {_reports, _closed_files});
        RETURN_IF_ERROR(_images->open(_state, profile->create_child("DeltaNewRows")));
    }
    return Status::OK();
}

Status VDeltaLakeDeleteWriter::_write(Block block) {
    RETURN_IF_CANCELLED(_state);
    if (block.columns() != _exprs.size()) {
        return Status::InvalidArgument("Delta row change expects {} columns, got {}", _exprs.size(),
                                       block.columns());
    }
    materialize_block_inplace(block);
    return _images ? _write_changes(block) : _record_positions(block);
}

Status VDeltaLakeDeleteWriter::_write_changes(Block& block) {
    const auto& operation = block.get_by_position(0).column;
    const auto& locator = block.get_by_position(1).column;
    const auto* ops = check_and_get_column<ColumnInt8>(remove_nullable(operation).get());
    const auto* ids = check_and_get_column<ColumnStruct>(remove_nullable(locator).get());
    const auto* missing = check_and_get_column<ColumnNullable>(locator.get());
    const bool tracking = _sink->__isset.materialized_row_id_column_name;
    if (!ops || operation->has_null() || !ids || ids->tuple_size() != (tracking ? 3 : 2)) {
        return Status::InvalidArgument("Invalid Delta merge operation or locator column");
    }
    const auto* stable = tracking ? check_and_get_column<ColumnInt64>(
                                            remove_nullable(ids->get_column_ptr(2)).get())
                                  : nullptr;
    if (tracking && !stable) {
        return Status::InvalidArgument("Delta stable row ID must be BIGINT");
    }
    const auto* null_ids =
            tracking ? check_and_get_column<ColumnNullable>(&ids->get_column(2)) : nullptr;
    const size_t rows = block.rows();
    IColumn::Filter retire(rows, 0);
    IColumn::Filter write(rows, 0);
    auto updates = ColumnUInt8::create();
    auto values = ColumnInt64::create();
    auto nulls = ColumnUInt8::create();
    size_t old_rows = 0;
    int64_t inserts = 0;
    for (size_t i = 0; i < rows; ++i) {
        const int8_t op = ops->get_element(i);
        const bool insert = op == kInsertOperation;
        if ((!is_insert_op(op) && !routes_by_row_id(op)) ||
            insert != (missing && missing->is_null_at(i))) {
            return Status::InvalidArgument("Invalid Delta merge operation {} or row ID", op);
        }
        // An UPDATE is either one row or two halves produced by MergePartitioner.
        // Only the delete half owns the old position. Never count the insert half twice.
        if (routes_by_row_id(op)) {
            retire[i] = 1;
            ++old_rows;
        }
        if (is_insert_op(op)) {
            write[i] = 1;
            updates->insert_value(!insert);
            inserts += insert;
            if (tracking) {
                if (!insert &&
                    ((null_ids && null_ids->is_null_at(i)) || stable->get_element(i) < 0)) {
                    return Status::DataQualityError("Delta update requires a stable row ID");
                }
                values->insert_value(insert ? 0 : stable->get_element(i));
                nulls->insert_value(insert);
            }
        }
    }
    if (old_rows) {
        Block old = block;
        old.erase_tail(2);
        if (old_rows != rows) {
            Block::filter_block_internal(&old, retire);
        }
        RETURN_IF_ERROR(_record_positions(old));
    }
    if (updates->empty()) {
        return Status::OK();
    }
    block.erase(1);
    block.erase(0);
    if (updates->size() != rows) {
        Block::filter_block_internal(&block, write);
    }
    if (tracking) {
        block.insert({ColumnNullable::create(std::move(values), std::move(nulls)),
                      make_nullable(std::make_shared<DataTypeInt64>()),
                      _sink->materialized_row_id_column_name});
    }
    block.insert({std::move(updates), std::make_shared<DataTypeUInt8>(), "__delta_update"});
    COUNTER_UPDATE(_inserted, inserts);
    return _images->write_prepared_block(block);
}

Status VDeltaLakeDeleteWriter::_record_positions(const Block& block) {
    const auto& operation = block.get_by_position(0).column;
    const auto& locator = block.get_by_position(1).column;
    const auto* ops = check_and_get_column<ColumnInt8>(remove_nullable(operation).get());
    const auto* ids = check_and_get_column<ColumnStruct>(remove_nullable(locator).get());
    size_t width = _images && _sink->__isset.materialized_row_id_column_name ? 3 : 2;
    if (!ops || !ids || ids->tuple_size() != width || operation->has_null() ||
        locator->has_null()) {
        return Status::InvalidArgument("Invalid Delta DELETE operation or row ID column");
    }
    const auto& paths = ids->get_column_ptr(0);
    const auto& positions = ids->get_column_ptr(1);
    const auto* files = check_and_get_column<ColumnString>(remove_nullable(paths).get());
    const auto* rows = check_and_get_column<ColumnInt64>(remove_nullable(positions).get());
    if (!files || !rows || paths->has_null() || positions->has_null()) {
        return Status::InvalidArgument("Delta DELETE requires non-null file_path and row_position");
    }
    std::string_view last_path;
    Positions* bitmap = nullptr;
    for (size_t i = 0; i < block.rows(); ++i) {
        auto path = files->get_data_at(i).to_string_view();
        int64_t position = rows->get_element(i);
        const auto op = ops->get_element(i);
        if ((!_images && op != kDeleteOperation) || position < 0 || path.empty()) {
            return Status::InvalidArgument("Invalid Delta DELETE operation {} or position {} in {}",
                                           ops->get_element(i), position, path);
        }
        // Most input blocks name one file. Copy its log path only on the first hit.
        if (path != last_path) {
            auto it = _positions.find(path);
            if (it == _positions.end()) {
                auto candidate = _sink->delete_target_files.find(std::string(path));
                if (candidate == _sink->delete_target_files.end() ||
                    candidate->second.original_file_path != path ||
                    candidate->second.physical_file_path.empty() ||
                    candidate->second.file_size <= 0) {
                    return Status::InvalidArgument("Unknown Delta DELETE target: {}", path);
                }
                it = _positions.try_emplace(candidate->first).first;
            }
            bitmap = &it->second;
            last_path = path;
        }
        const auto row = static_cast<uint64_t>(position);
        // A match with no selected WHEN still competes with actions in other blocks.
        // Keep those positions out of the deletion vector and all affected row counts.
        bool duplicate;
        if (op == kMatchOnlyOperation) {
            if (!bitmap->matched_only) {
                bitmap->matched_only = std::make_unique<DeletionVector>();
            }
            duplicate = bitmap->hits.contains(row) || !bitmap->matched_only->addChecked(row);
        } else {
            duplicate = (bitmap->matched_only && bitmap->matched_only->contains(row)) ||
                        (!bitmap->hits.addChecked(row) && _images && op != kDeleteOnceOperation);
        }
        if (duplicate) {
            return Status::InvalidArgument(
                    "Multiple source rows matched the same Delta target row at {}:{}", path,
                    position);
        }
        if (op == kUpdateOperation || op == kUpdateDeleteOperation) {
            ++bitmap->updates;
            if (_sink->change_data_feed_enabled) {
                bitmap->preimages.add(row);
            }
        }
    }
    return Status::OK();
}

Status calculate_delta_deletion_vector_frame_size(size_t bitmap_size, size_t* bytes) {
    if (bitmap_size > std::numeric_limits<int32_t>::max() - 4) {
        return Status::NotSupported("Delta deletion vector size exceeds the signed 32-bit range");
    }
    return validate_delta_deletion_vector_read_range(1, static_cast<int32_t>(bitmap_size + 4),
                                                     *bytes);
}

Status VDeltaLakeDeleteWriter::_finish_writes() {
    SCOPED_TIMER(_close_time);
    if (_images) {
        RETURN_IF_ERROR(_images->close(Status::OK()));
    }
    auto params = build_iceberg_delete_scan_range_params(_sink->hadoop_config, _sink->file_type,
                                                         _sink->broker_addresses);
    IcebergDeleteFileIOContext context(_state);
    DeltaVectorPack pack(*_sink, _state, _reports, _closed_files);
    std::optional<VDeltaLakeCowWriter> cow;
    const bool rewrite = _sink->write_mode == TDeltaLakeWriteMode::DELETE_COW ||
                         _sink->write_mode == TDeltaLakeWriteMode::MERGE_COW;
    if (rewrite || _sink->change_data_feed_enabled) {
        // Copy the table schema and mapping, never the locator scan's filters, slots, or limits.
        const auto& scan = _sink->cow_scan_params;
        params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
        params.__set_enable_mapping_varbinary(true);
        params.__set_enable_mapping_timestamp_tz(true);
        params.__set_deltalake_column_mapping_mode(_sink->column_mapping_mode);
        if (scan.__isset.history_schema_info) {
            params.__set_current_schema_id(scan.current_schema_id);
            params.__set_history_schema_info(scan.history_schema_info);
        }
        cow.emplace(VDeltaLakeCowWriter {*_sink, _state, _profile->create_child("DeltaRewriteScan"),
                                         params, std::make_shared<io::IOContext>(context.io_ctx),
                                         _reports, _closed_files});
    }
    // A small hit set can merge into a much larger old vector. Release the merged
    // bitmap as soon as its frame has been written, before opening the next one.
    while (!_positions.empty()) {
        RETURN_IF_CANCELLED(_state);
        auto current = _positions.extract(_positions.begin());
        const auto& path = current.key();
        auto& positions = current.mapped();
        auto& hits = positions.hits;
        if (positions.matched_only) {
            COUNTER_UPDATE(_bitmap_bytes, positions.matched_only->getSizeInBytes());
            positions.matched_only.reset();
            if (hits.isEmpty()) {
                continue;
            }
        }
        const auto& source = _sink->delete_target_files.at(path);
        int64_t count = source.num_records;
        if (!source.__isset.num_records) {
            RETURN_IF_ERROR(delta_footer_rows(source, params, _profile, &context.io_ctx, &count));
        }
        if (count <= 0 || hits.maximum() >= static_cast<uint64_t>(count)) {
            return Status::DataQualityError("Delta DELETE position outside {} rows in {}", count,
                                            path);
        }
        COUNTER_UPDATE(_bitmap_bytes, hits.getSizeInBytes());
        if (!positions.preimages.isEmpty()) {
            COUNTER_UPDATE(_bitmap_bytes, positions.preimages.getSizeInBytes());
        }
        auto affected = static_cast<int64_t>(hits.cardinality());
        const auto updates = positions.updates;
        const auto deletes = affected - updates;
        const bool cdf = _sink->change_data_feed_enabled;
        DeletionVector previous;
        uint64_t old_count = 0;
        auto merge_previous = [&](DeletionVector& bitmap) {
            // A single new hit can retire a row in a file with millions of old deletes.
            // Reuse the larger set and release the other before reading or encoding.
            if (old_count > static_cast<uint64_t>(affected)) {
                bitmap.swap(previous);
            }
            bitmap |= previous;
            previous.clear();
        };
        if (source.__isset.existing_deletion_vector) {
            RETURN_IF_ERROR(read_delta_vector(source.existing_deletion_vector, params, _state,
                                              _profile, &context.io_ctx, &previous));
            if (!previous.isEmpty() && previous.maximum() >= static_cast<uint64_t>(count)) {
                return Status::DataQualityError(
                        "Delta DELETE existing vector outside {} rows in {}", count, path);
            }
            old_count = previous.cardinality();
            // With CDC we need both sets: exclude the old DV at the reader, then split off
            // the new hits as events. Removing any old position from hits proves an overlap.
            if (cdf) {
                hits -= previous;
            } else {
                merge_previous(hits);
            }
            if (hits.cardinality() != (cdf ? 0 : old_count) + affected) {
                return Status::DataQualityError("Delta DELETE overlaps the existing vector in {}",
                                                path);
            }
        }
        TDeltaLakeCommitData report;
        report.__set_referenced_data_file_path(path);
        report.__set_source_num_records(count);
        report.__set_affected_rows(affected);
        if (_images) {
            report.__set_updated_rows(updates);
            COUNTER_UPDATE(_updated, updates);
        }
        const auto merged_count = affected + static_cast<int64_t>(old_count);
        const int64_t survivors = count - merged_count;
        // A low numRecords can turn a partial match into a whole-file removal. Only
        // verify the footer when the log count would let us discard every remaining row.
        if (survivors == 0 && source.__isset.num_records) {
            int64_t physical_rows = 0;
            RETURN_IF_ERROR(
                    delta_footer_rows(source, params, _profile, &context.io_ctx, &physical_rows));
            if (physical_rows != count) {
                return Status::DataQualityError(
                        "Delta DELETE numRecords {} differs from Parquet row count {} in {}", count,
                        physical_rows, path);
            }
        }
        const bool read_survivors = rewrite && survivors > 0;
        std::shared_ptr<DeletionVector> changed;
        if (cdf) {
            changed = std::make_shared<DeletionVector>(std::move(hits));
        }
        if (read_survivors || cdf) {
            std::shared_ptr<DeletionVector> excluded;
            if (read_survivors && (!cdf || old_count > 0)) {
                excluded = std::make_shared<DeletionVector>(std::move(cdf ? previous : hits));
            }
            RETURN_IF_ERROR(cow->rewrite(source, {.survivors = rewrite ? survivors : 0,
                                                  .excluded = std::move(excluded),
                                                  .changes = changed,
                                                  .preimages = positions.preimages}));
        }
        if (rewrite || survivors == 0) {
            report.__set_entry_type(TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE);
        } else {
            auto& bitmap = changed ? *changed : hits;
            // The CDC reader has closed. Only now may its selection become the new DV.
            if (changed && old_count > 0) {
                merge_previous(bitmap);
            }
            bitmap.runOptimize();
            RETURN_IF_ERROR(pack.append(bitmap, &report));
            report.__set_dv_cardinality(merged_count);
        }
        _reports.emplace_back(std::move(report));
        COUNTER_UPDATE(_rows, deletes);
    }
    RETURN_IF_ERROR(pack.finish());
    COUNTER_UPDATE(_files, pack.files);
    COUNTER_UPDATE(_bytes, pack.bytes);
    COUNTER_UPDATE(_read_bytes, context.file_reader_stats.read_bytes);
    RETURN_IF_CANCELLED(_state);
    for (auto& entry : _reports) {
        if (entry.entry_type == TDeltaLakeCommitEntryType::ADD_DATA_FILE ||
            entry.entry_type == TDeltaLakeCommitEntryType::ADD_CDC_FILE) {
            COUNTER_UPDATE(_files, 1);
            COUNTER_UPDATE(_bytes, entry.file_size);
        }
        RETURN_IF_ERROR(_state->add_deltalake_commit_datas(std::move(entry)));
    }
    return Status::OK();
}

} // namespace doris
