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

// clang-format off
#include "common/compile_check_avoid_begin.h"
#include <faiss/IndexIVF.h>
#include "common/compile_check_avoid_end.h"
// clang-format on
#include <crc32c/crc32c.h>
#include <faiss/invlists/PreadInvertedLists.h>
#include <gen_cpp/snii.pb.h>

#include <cstring>
#include <roaring/roaring.hh>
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

template <typename Visitor>
Status for_each_ivf_row_id(const faiss::IndexIVF& ivf, size_t rows, Visitor visit) {
    const auto* lists = ivf.invlists;
    const auto* pread = dynamic_cast<const faiss::PreadInvertedLists*>(lists);
    for (size_t list = 0; list < ivf.nlist; ++list) {
        const size_t size = lists->list_size(list);
        if (size == 0) {
            continue;
        }
        auto visit_id = [&](faiss::idx_t id) -> Status {
            if (id < 0 || cast_set<size_t>(id) >= rows) {
                return Status::Corruption("IVF label {} exceeds segment size {}", id, rows);
            }
            visit(cast_set<size_t>(id), list);
            return Status::OK();
        };
        if (pread) {
            // Borrow only the IDs. The bytes may be unaligned.
            const auto& meta = pread->lists[list];
            auto ref = pread->reader().borrow(meta.offset + meta.capacity * lists->code_size,
                                              size * sizeof(faiss::idx_t));
            for (size_t i = 0; i < size; ++i) {
                faiss::idx_t id;
                std::memcpy(&id, ref->data() + i * sizeof(id), sizeof(id));
                RETURN_IF_ERROR(visit_id(id));
            }
        } else {
            faiss::InvertedLists::ScopedIds ids(lists, list);
            for (size_t i = 0; i < size; ++i) {
                RETURN_IF_ERROR(visit_id(ids[i]));
            }
        }
    }
    return Status::OK();
}

} // namespace

Status collect_ivf_row_ids(const faiss::IndexIVF& ivf, size_t rows,
                           roaring::Roaring& indexed_rows) {
    return for_each_ivf_row_id(
            ivf, rows, [&](size_t id, size_t) { indexed_rows.add(cast_set<uint32_t>(id)); });
}

Status IvfRowIdMap::build(const faiss::IndexIVF& ivf, size_t rows) {
    _width = ivf_map_width(ivf.nlist);
    _data.assign(rows * _width, 0);
    return for_each_ivf_row_id(ivf, rows, [&](size_t id, size_t list) {
        uint8_t* dst = _data.data() + id * _width;
        if (_width == 1) {
            *dst = cast_set<uint8_t>(list + 1);
        } else if (_width == 2) {
            encode_fixed16_le(dst, cast_set<uint16_t>(list + 1));
        } else {
            encode_fixed32_le(dst, cast_set<uint32_t>(list + 1));
        }
    });
}

Status IvfRowIdMap::write(AnnIndexSink* sink, const faiss::IndexIVF& ivf, size_t rows) {
    IvfRowIdMap map;
    RETURN_IF_ERROR(map.build(ivf, rows));
    const auto& data = map._data;
    snii::IvfRowIdMapHeaderPB header;
    header.set_magic(kIvfMapMagic);
    header.set_version(kIvfMapVersion);
    header.set_num_rows(cast_set<uint32_t>(rows));
    header.set_nlist(cast_set<uint32_t>(ivf.nlist));
    header.set_bytes_per_entry(cast_set<uint32_t>(map._width));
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

Status IvfRowIdMap::load(AnnIndexInput& input, size_t rows, size_t nlist,
                         const io::IOContext* io_ctx) {
    uint8_t length[sizeof(uint32_t)];
    RETURN_IF_ERROR(input.read_at(0, length, sizeof(length), io_ctx));
    const size_t header_size = decode_fixed32_le(length);
    const size_t payload_offset = sizeof(length) + header_size;
    _width = ivf_map_width(nlist);
    if (input.length() != payload_offset + rows * _width) {
        return Status::Corruption("Inconsistent ann.ivfmap length for {} rows, {} lists", rows,
                                  nlist);
    }
    std::string serialized_header(header_size, '\0');
    RETURN_IF_ERROR(input.read_at(sizeof(length), serialized_header.data(), header_size, io_ctx));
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
    RETURN_IF_ERROR(input.read_at(payload_offset, _data.data(), _data.size(), io_ctx));
    if (!header.has_payload_crc32c() ||
        ::crc32c::Crc32c(_data.data(), _data.size()) != header.payload_crc32c()) {
        return Status::Corruption("Invalid ann.ivfmap checksum");
    }
    return Status::OK();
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
