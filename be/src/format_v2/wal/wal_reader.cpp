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

#include "format_v2/wal/wal_reader.h"

#include <absl/strings/numbers.h>
#include <absl/strings/str_split.h>

#include <ranges>
#include <utility>

#include "agent/be_exec_version_manager.h"
#include "common/cast_set.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "format_v2/column_mapper.h"
#include "format_v2/materialized_reader_util.h"
#include "load/group_commit/wal/wal_file_reader.h"
#include "load/group_commit/wal/wal_manager.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"

namespace doris::format::wal {
namespace {

class WalColumnMapper final : public TableColumnMapper {
public:
    using TableColumnMapper::TableColumnMapper;

    Status create_mapping(const std::vector<ColumnDefinition>& projected_columns,
                          const std::map<std::string, Field>& partition_values,
                          const std::vector<ColumnDefinition>& file_schema) override {
        for (const auto& projected : projected_columns) {
            if (!projected.has_identifier_field_id()) {
                return Status::InternalError("WAL projected column {} has no unique id",
                                             projected.name);
            }
            const auto found = std::ranges::find_if(file_schema, [&](const auto& file_column) {
                return file_column.has_identifier_field_id() &&
                       file_column.get_identifier_field_id() == projected.get_identifier_field_id();
            });
            if (found == file_schema.end()) {
                return Status::InternalError("WAL does not contain column unique id {} ({})",
                                             projected.get_identifier_field_id(), projected.name);
            }
        }
        return TableColumnMapper::create_mapping(projected_columns, partition_values, file_schema);
    }

protected:
    bool enable_lazy_materialization() const override { return false; }
    bool force_full_complex_scan_projection() const override { return true; }
};

ColumnDefinition build_wal_column_definition(const PColumnMeta& meta, int32_t local_id,
                                             const DataTypePtr& preferred_type = {}) {
    ColumnDefinition field;
    field.identifier = Field::create_field<TYPE_INT>(local_id);
    field.local_id = local_id;
    field.name = meta.name();
    field.type = make_nullable(DataTypeFactory::instance().create_data_type(meta, preferred_type));
    field.children.reserve(meta.children_size());
    for (int child_idx = 0; child_idx < meta.children_size(); ++child_idx) {
        field.children.push_back(build_wal_column_definition(meta.children(child_idx), child_idx));
    }
    return field;
}

std::vector<ColumnDefinition> build_wal_schema_children(const DataTypePtr& type) {
    std::vector<ColumnDefinition> children;
    if (type == nullptr) {
        return children;
    }
    const auto nested_type = remove_nullable(type);
    auto make_child = [](std::string name, DataTypePtr child_type, int32_t local_id) {
        ColumnDefinition child;
        child.identifier = Field::create_field<TYPE_INT>(local_id);
        child.local_id = local_id;
        child.name = std::move(name);
        child.type = std::move(child_type);
        child.children = build_wal_schema_children(child.type);
        return child;
    };
    switch (nested_type->get_primitive_type()) {
    case TYPE_ARRAY: {
        const auto* array_type = assert_cast<const DataTypeArray*>(nested_type.get());
        children.push_back(make_child("element", array_type->get_nested_type(), 0));
        break;
    }
    case TYPE_MAP: {
        const auto* map_type = assert_cast<const DataTypeMap*>(nested_type.get());
        children.push_back(make_child("key", map_type->get_key_type(), 0));
        children.push_back(make_child("value", map_type->get_value_type(), 1));
        break;
    }
    case TYPE_STRUCT: {
        const auto* struct_type = assert_cast<const DataTypeStruct*>(nested_type.get());
        children.reserve(struct_type->get_elements().size());
        for (size_t idx = 0; idx < struct_type->get_elements().size(); ++idx) {
            children.push_back(make_child(struct_type->get_element_name(idx),
                                          struct_type->get_element(idx), cast_set<int32_t>(idx)));
        }
        break;
    }
    default:
        break;
    }
    return children;
}

} // namespace

Status parse_wal_column_ids(const std::string& encoded, std::vector<int32_t>* column_ids) {
    DORIS_CHECK(column_ids != nullptr);
    column_ids->clear();
    if (encoded.empty()) {
        return Status::Corruption("WAL header contains no column ids");
    }

    // Schema change appends shadow columns with the original column ids. Preserve all physical
    // positions: the field-id mapper selects the first (base) column, like the legacy WAL reader.
    for (const absl::string_view token : absl::StrSplit(encoded, ',')) {
        int32_t column_id = 0;
        if (token.empty() || !absl::SimpleAtoi(token, &column_id)) {
            return Status::Corruption("invalid WAL column id '{}'", std::string(token));
        }
        column_ids->push_back(column_id);
    }
    return Status::OK();
}

WalReader::WalReader(std::shared_ptr<io::FileSystemProperties>& system_properties,
                     std::unique_ptr<io::FileDescription>& file_description,
                     std::shared_ptr<io::IOContext> io_ctx, RuntimeProfile* profile,
                     const std::vector<ColumnDefinition>& projected_columns)
        : FileReader(system_properties, file_description, std::move(io_ctx), profile),
          _projected_columns(projected_columns) {}

WalReader::~WalReader() {
    static_cast<void>(close());
}

Status WalReader::init(RuntimeState* state) {
    if (state == nullptr || state->exec_env() == nullptr ||
        state->exec_env()->wal_mgr() == nullptr) {
        return Status::InvalidArgument("WAL v2 reader requires a runtime WAL manager");
    }
    RETURN_IF_ERROR(state->exec_env()->wal_mgr()->get_wal_path(state->wal_id(), _wal_path));
    _wal_reader = std::make_shared<doris::WalFileReader>(_wal_path);
    RETURN_IF_ERROR(_wal_reader->init());

    std::string encoded_column_ids;
    RETURN_IF_ERROR(_wal_reader->read_header(_version, encoded_column_ids));
    RETURN_IF_ERROR(parse_wal_column_ids(encoded_column_ids, &_column_ids));
    _reader_eof = false;
    _eof = false;
    return Status::OK();
}

Status WalReader::get_schema(std::vector<ColumnDefinition>* file_schema) const {
    if (file_schema == nullptr) {
        return Status::InvalidArgument("WAL v2 file_schema is null");
    }
    RETURN_IF_ERROR(_ensure_schema_loaded());
    *file_schema = _file_schema;
    return Status::OK();
}

std::unique_ptr<TableColumnMapper> WalReader::create_column_mapper(
        TableColumnMapperOptions options) const {
    return std::make_unique<WalColumnMapper>(std::move(options));
}

Status WalReader::open(std::shared_ptr<FileScanRequest> request) {
    RETURN_IF_ERROR(FileReader::open(std::move(request)));
    _first_block_consumed = false;
    _eof = false;
    return Status::OK();
}

Status WalReader::get_block(Block* file_block, size_t* rows, bool* eof) {
    DORIS_CHECK(file_block != nullptr);
    DORIS_CHECK(rows != nullptr);
    DORIS_CHECK(eof != nullptr);
    if (_request == nullptr) {
        return Status::InternalError("WAL v2 reader is not open");
    }

    *rows = 0;
    *eof = false;
    if (_reader_eof) {
        *eof = true;
        _eof = true;
        return Status::OK();
    }

    PBlock pblock;
    if (_first_block_loaded && !_first_block_consumed) {
        // Schema discovery owns the first payload temporarily; transfer it into the read path so
        // the reader neither retains a second PBlock nor forces protobuf to clone its buffers.
        pblock.Swap(&_first_block);
        _first_block_consumed = true;
        _first_block_loaded = false;
    } else {
        auto status = _wal_reader->read_block(pblock);
        if (status.is<ErrorCode::END_OF_FILE>()) {
            _reader_eof = true;
            *eof = true;
            _eof = true;
            return Status::OK();
        }
        RETURN_IF_ERROR(status);
    }
    RETURN_IF_ERROR(_validate_block_version(pblock));

    if (cast_set<size_t>(pblock.column_metas_size()) != _column_ids.size()) {
        return Status::Corruption("WAL block has {} columns but header declares {}",
                                  pblock.column_metas_size(), _column_ids.size());
    }
    std::vector<DataTypePtr> preferred_types;
    if (!_request->local_positions.empty()) {
        preferred_types.resize(_column_ids.size());
        for (const auto& [local_id, position] : _request->local_positions) {
            if (local_id.value() < 0 || cast_set<size_t>(local_id.value()) >= _column_ids.size()) {
                return Status::Corruption("WAL request refers to invalid local column {}",
                                          local_id.value());
            }
            if (position.value() >= file_block->columns()) {
                return Status::InternalError("WAL request has invalid block position {}",
                                             position.value());
            }
            preferred_types[local_id.value()] = file_block->get_by_position(position.value()).type;
        }
    }
    Block source_block;
    size_t uncompressed_size = 0;
    int64_t decompress_time = 0;
    RETURN_IF_ERROR(source_block.deserialize(pblock, &uncompressed_size, &decompress_time,
                                             preferred_types));
    // Empty projections still contribute every WAL row. Capture the count before materialization
    // moves source columns into the output block and can leave the source with no owned columns.
    const size_t source_rows = source_block.rows();
    RETURN_IF_ERROR(_materialize_requested_columns(&source_block, file_block));
    *rows = source_rows;
    _record_scan_rows(cast_set<int64_t>(*rows));
    RETURN_IF_ERROR(
            apply_materialized_reader_filters(_request.get(), _io_ctx.get(), file_block, rows));
    return Status::OK();
}

Status WalReader::close() {
    _request.reset();
    _reader_eof = true;
    _eof = true;
    if (_wal_reader == nullptr) {
        return Status::OK();
    }
    auto status = _wal_reader->finalize();
    if (status.ok()) {
        _wal_reader.reset();
    }
    return status;
}

Status WalReader::_ensure_schema_loaded() const {
    if (_schema_inited) {
        return Status::OK();
    }

    auto status = _wal_reader->read_block(_first_block);
    if (status.is<ErrorCode::END_OF_FILE>()) {
        // An empty WAL still has a complete unique-id header. Use only matching projected types;
        // there is no data block from which unprojected physical types could be inferred.
        _reader_eof = true;
        return _init_schema_from_block(nullptr);
    }
    RETURN_IF_ERROR(status);
    RETURN_IF_ERROR(_validate_block_version(_first_block));
    _first_block_loaded = true;
    return _init_schema_from_block(&_first_block);
}

Status WalReader::_validate_block_version(const PBlock& pblock) const {
    const int version = pblock.has_be_exec_version() ? pblock.be_exec_version() : 0;
    if (!BeExecVersionManager::check_be_exec_version(version)) {
        return Status::DataQualityError("unsupported BE execution version {} in WAL", version);
    }
    return Status::OK();
}

Status WalReader::_init_schema_from_block(const PBlock* pblock) const {
    if (pblock != nullptr && cast_set<size_t>(pblock->column_metas_size()) != _column_ids.size()) {
        return Status::Corruption("WAL block schema has {} columns but header declares {}",
                                  pblock->column_metas_size(), _column_ids.size());
    }

    const auto find_projected = [this](int32_t column_id) {
        return std::ranges::find_if(_projected_columns, [column_id](const auto& candidate) {
            return candidate.has_identifier_field_id() &&
                   candidate.get_identifier_field_id() == column_id;
        });
    };
    _file_schema.clear();
    for (size_t idx = 0; idx < _column_ids.size(); ++idx) {
        ColumnDefinition field;
        field.identifier = Field::create_field<TYPE_INT>(_column_ids[idx]);
        field.local_id = cast_set<int32_t>(idx);
        const auto projected = find_projected(_column_ids[idx]);
        if (pblock != nullptr) {
            const auto& meta = pblock->column_metas(cast_set<int>(idx));
            // Use the file's nested shape and the same execution type selection as block decoding.
            field = build_wal_column_definition(
                    meta, cast_set<int32_t>(idx),
                    projected == _projected_columns.end() ? DataTypePtr {} : projected->type);
            field.identifier = Field::create_field<TYPE_INT>(_column_ids[idx]);
        } else {
            if (projected == _projected_columns.end()) {
                continue;
            }
            field.name = projected->name;
            field.type = projected->type;
            // Reconstruct the full nested schema shape from the projected type (not its possibly
            // pruned children) so complex-column validation and child-id mapping succeed before EOF.
            field.children = build_wal_schema_children(projected->type);
        }
        _file_schema.push_back(std::move(field));
    }
    _schema_inited = true;
    return Status::OK();
}

Status WalReader::_materialize_requested_columns(Block* source_block, Block* file_block) const {
    DORIS_CHECK(source_block != nullptr);
    for (const auto& [file_column_id, block_position] : _request->local_positions) {
        const auto source_idx = file_column_id.value();
        const auto& target = file_block->get_by_position(block_position.value());
        // Deserialized WAL columns have a single owner. Move that ownership into the output block
        // before mutate() so wide payloads do not trigger copy-on-write deep clones.
        auto& source = source_block->get_by_position(source_idx);
        auto column = std::move(source.column);
        column = make_column_nullable_if_needed(std::move(column), target.type);
        file_block->replace_by_position(block_position.value(), IColumn::mutate(std::move(column)));
    }
    return Status::OK();
}

} // namespace doris::format::wal
