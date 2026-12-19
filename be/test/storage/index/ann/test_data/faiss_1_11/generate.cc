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

// Build against the Doris Faiss 1.11 pin. See README.md for the command.
#include <faiss/IndexFlat.h>
#include <faiss/IndexHNSW.h>
#include <faiss/IndexIDMap.h>
#include <faiss/IndexIVFFlat.h>
#include <faiss/IndexIVFPQ.h>
#include <faiss/IndexScalarQuantizer.h>
#include <faiss/impl/io.h>
#include <faiss/index_io.h>
#include <faiss/invlists/OnDiskInvertedLists.h>

#include <array>
#include <fstream>
#include <memory>
#include <random>
#include <string_view>

namespace {
constexpr int kDim = 4;
constexpr int kRows = 32;
constexpr int kLists = 2;
constexpr int kHnswDegree = 8;

std::unique_ptr<faiss::Index> make_index(std::string_view type, std::string_view codec,
                                         faiss::MetricType metric) {
    const auto sq =
            codec == "sq4" ? faiss::ScalarQuantizer::QT_4bit : faiss::ScalarQuantizer::QT_8bit;
    if (type == "hnsw" || type == "hnsw_idmap") {
        std::unique_ptr<faiss::Index> index;
        if (codec == "flat") {
            index = std::make_unique<faiss::IndexHNSWFlat>(kDim, kHnswDegree, metric);
        } else if (codec == "pq") {
            index = std::make_unique<faiss::IndexHNSWPQ>(kDim, 2, kHnswDegree, 2, metric);
        } else {
            index = std::make_unique<faiss::IndexHNSWSQ>(kDim, sq, kHnswDegree, metric);
        }
        if (type == "hnsw_idmap") {
            auto mapped = std::make_unique<faiss::IndexIDMap>(index.get());
            mapped->own_fields = true;
            index.release();
            return mapped;
        }
        return index;
    }
    auto coarse = std::make_unique<faiss::IndexFlat>(kDim, metric);
    std::unique_ptr<faiss::IndexIVF> index;
    if (codec == "flat") {
        index = std::make_unique<faiss::IndexIVFFlat>(coarse.get(), kDim, kLists, metric);
    } else if (codec == "pq") {
        index = std::make_unique<faiss::IndexIVFPQ>(coarse.get(), kDim, kLists, 2, 2, metric);
    } else {
        index = std::make_unique<faiss::IndexIVFScalarQuantizer>(coarse.get(), kDim, kLists, sq,
                                                                 metric);
    }
    index->own_fields = true;
    coarse.release();
    return index;
}

size_t write_ivfdata(faiss::IndexIVF& ivf, std::ofstream& payload) {
    auto disk = std::make_unique<faiss::OnDiskInvertedLists>();
    disk->nlist = ivf.nlist;
    disk->code_size = ivf.code_size;
    disk->filename = "ann.ivfdata";
    disk->read_only = true;
    disk->lists.resize(ivf.nlist);
    size_t offset = 0;
    for (size_t list = 0; list < ivf.nlist; ++list) {
        const size_t count = ivf.invlists->list_size(list);
        auto& entry = disk->lists[list];
        entry.size = entry.capacity = count;
        entry.offset = offset;
        if (count > 0) {
            faiss::InvertedLists::ScopedCodes codes(ivf.invlists, list);
            faiss::InvertedLists::ScopedIds ids(ivf.invlists, list);
            const size_t code_bytes = count * ivf.code_size;
            const size_t id_bytes = count * sizeof(faiss::idx_t);
            payload.write(reinterpret_cast<const char*>(codes.get()), code_bytes);
            payload.write(reinterpret_cast<const char*>(ids.get()), id_bytes);
            offset += code_bytes + id_bytes;
        }
    }
    disk->totsize = offset;
    ivf.replace_invlists(disk.release(), true);
    return offset;
}
} // namespace

int main() {
    std::ofstream manifest("indexes.txt");
    std::ofstream metadata("indexes.faiss", std::ios::binary);
    std::ofstream payload("indexes.ivfdata", std::ios::binary);
    for (auto* stream : {&manifest, &metadata, &payload}) {
        stream->exceptions(std::ios::failbit | std::ios::badbit);
    }

    std::mt19937 random(17);
    std::array<float, kRows * kDim> vectors;
    for (float& value : vectors) {
        value = static_cast<float>(random() % 64) / 32.0F - 1.0F;
    }
    std::array<faiss::idx_t, kRows> ids;
    for (int i = 0; i < kRows; ++i) {
        ids[i] = 2 * i + 1;
    }

    for (std::string_view type : {"hnsw", "hnsw_idmap", "ivf", "ivf_on_disk"}) {
        for (std::string_view codec : {"flat", "sq4", "sq8", "pq"}) {
            for (auto metric : {faiss::METRIC_L2, faiss::METRIC_INNER_PRODUCT}) {
                for (bool empty : {false, true}) {
                    auto index = make_index(type, codec, metric);
                    if (!empty) {
                        index->train(kRows, vectors.data());
                        if (type == "hnsw") {
                            index->add(kRows, vectors.data());
                        } else {
                            index->add_with_ids(kRows, vectors.data(), ids.data());
                        }
                    }
                    size_t sidecar_bytes = 0;
                    if (type == "ivf_on_disk") {
                        sidecar_bytes =
                                write_ivfdata(dynamic_cast<faiss::IndexIVF&>(*index), payload);
                    }
                    faiss::VectorIOWriter writer;
                    faiss::write_index(index.get(), &writer);
                    metadata.write(reinterpret_cast<const char*>(writer.data.data()),
                                   writer.data.size());
                    manifest << type << ' ' << codec << ' '
                             << (metric == faiss::METRIC_L2 ? "l2" : "ip") << ' ' << empty << ' '
                             << writer.data.size() << ' ' << sidecar_bytes << '\n';
                }
            }
        }
    }
    manifest.close();
    metadata.close();
    payload.close();
}
