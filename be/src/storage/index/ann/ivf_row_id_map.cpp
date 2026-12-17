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

#include "storage/index/ann/ivf_row_id_map.h"

#include <crc32c/crc32c.h>
#include <faiss/IndexIVF.h>
#include <gen_cpp/snii.pb.h>

#include <string>

#include "common/cast_set.h"
#include "storage/index/ann/ann_index_files.h"
#include "util/coding.h"

namespace doris::segment_v2 {
namespace {

constexpr uint32_t kIvfMapMagic = 0x4d465649;
constexpr uint32_t kIvfMapVersion = 1;

size_t ivf_map_width(size_t nlist) {
    return nlist <= UINT8_MAX ? 1 : (nlist <= UINT16_MAX ? 2 : 4);
}

} // namespace

Status IvfRowIdMap::write(AnnIndexSink* sink, const faiss::IndexIVF& ivf, size_t rows) {
    const size_t width = ivf_map_width(ivf.nlist);
    std::vector<uint8_t> data(rows * width);
    for (size_t list = 0; list < ivf.nlist; ++list) {
        const size_t size = ivf.invlists->list_size(list);
        faiss::InvertedLists::ScopedIds ids(ivf.invlists, list);
        for (size_t i = 0; i < size; ++i) {
            const size_t row = cast_set<size_t>(ids[i]);
            if (row >= rows) {
                return Status::Corruption("IVF label {} exceeds segment size {}", row, rows);
            }
            uint8_t* dst = data.data() + row * width;
            if (width == 1) {
                *dst = cast_set<uint8_t>(list + 1);
            } else if (width == 2) {
                encode_fixed16_le(dst, cast_set<uint16_t>(list + 1));
            } else {
                encode_fixed32_le(dst, cast_set<uint32_t>(list + 1));
            }
        }
    }
    snii::IvfRowIdMapHeaderPB header;
    header.set_magic(kIvfMapMagic);
    header.set_version(kIvfMapVersion);
    header.set_num_rows(cast_set<uint32_t>(rows));
    header.set_nlist(cast_set<uint32_t>(ivf.nlist));
    header.set_bytes_per_entry(cast_set<uint32_t>(width));
    header.set_payload_crc32c(::crc32c::Crc32c(data.data(), data.size()));
    std::string serialized_header;
    put_fixed32_le(&serialized_header, cast_set<uint32_t>(header.ByteSizeLong()));
    if (!header.AppendToString(&serialized_header)) {
        return Status::InternalError("Failed to serialize ann.ivfmap header");
    }
    auto output = DORIS_TRY(sink->create_output(ivf_map_file_name));
    RETURN_IF_ERROR(output->append(serialized_header.data(), serialized_header.size()));
    RETURN_IF_ERROR(output->append(data.data(), data.size()));
    return output->close();
}

Status IvfRowIdMap::load(size_t rows, size_t nlist, const io::IOContext* io_ctx) {
    return _load_once.call([&]() -> Status {
        uint8_t length[sizeof(uint32_t)];
        RETURN_IF_ERROR(_input->read_at(0, length, sizeof(length), io_ctx));
        const size_t header_size = decode_fixed32_le(length);
        const size_t payload_offset = sizeof(length) + header_size;
        _width = ivf_map_width(nlist);
        if (_input->length() != payload_offset + rows * _width) {
            return Status::Corruption("Inconsistent ann.ivfmap length for {} rows, {} lists", rows,
                                      nlist);
        }
        std::string serialized_header(header_size, '\0');
        RETURN_IF_ERROR(
                _input->read_at(sizeof(length), serialized_header.data(), header_size, io_ctx));
        snii::IvfRowIdMapHeaderPB header;
        if (!header.ParseFromString(serialized_header)) {
            return Status::Corruption("Invalid ann.ivfmap protobuf header");
        }
        if (header.magic() != kIvfMapMagic) {
            return Status::Corruption("Invalid ann.ivfmap magic");
        }
        if (header.version() != kIvfMapVersion) {
            return Status::NotSupported("Unsupported ann.ivfmap version {}", header.version());
        }
        if (!header.has_num_rows() || header.num_rows() != rows || header.nlist() != nlist ||
            header.bytes_per_entry() != _width) {
            return Status::Corruption("Inconsistent ann.ivfmap for {} rows, {} lists", rows, nlist);
        }
        _data.resize(rows * _width);
        RETURN_IF_ERROR(_input->read_at(payload_offset, _data.data(), _data.size(), io_ctx));
        if (!header.has_payload_crc32c() ||
            ::crc32c::Crc32c(_data.data(), _data.size()) != header.payload_crc32c()) {
            return Status::Corruption("Invalid ann.ivfmap checksum");
        }
        _input.reset();
        return Status::OK();
    });
}

uint32_t IvfRowIdMap::entry(uint32_t row) const {
    DCHECK_LT(row * _width, _data.size());
    const uint8_t* src = _data.data() + row * _width;
    if (_width == 1) {
        return *src;
    }
    return _width == 2 ? decode_fixed16_le(src) : decode_fixed32_le(src);
}

} // namespace doris::segment_v2
