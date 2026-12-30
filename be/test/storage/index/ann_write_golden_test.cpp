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

// Freeze the ANN payload bytes written through V2 and SNII. Each index is written twice on one
// thread to check repeatability. ReadsFaiss111Indexes checks the old payloads independently.

#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "io/fs/local_file_system.h"
#include "storage/index/ann/ann_index_storage.h"
#include "storage/index/ann/ann_index_writer.h"
#include "storage/index/index_compound_reader.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/golden_file.h"
#include "testutil/test_config.h"
#include "testutil/tmp_file_dirs_util.h"
#include "util/hash_util.hpp"

namespace doris::segment_v2 {

namespace {

constexpr const char* kGoldenFile = "./be/test/storage/index/ann_write_golden.txt";
constexpr const char* kTestDir = "./ut_dir/ann_write_golden_test";
constexpr int64_t kIndexId = 88;
constexpr uint32_t kDim = 8;
constexpr uint32_t kRows = 512;

struct AnnCase {
    const char* name;
    std::map<std::string, std::string> properties;
};

const std::vector<AnnCase>& ann_cases() {
    static const std::vector<AnnCase> cases = {
            {.name = "hnsw",
             .properties = {{"index_type", "hnsw"},
                            {"metric_type", "l2_distance"},
                            {"dim", std::to_string(kDim)},
                            {"max_degree", "16"}}},
            {.name = "ivf",
             .properties = {{"index_type", "ivf"},
                            {"metric_type", "inner_product"},
                            {"dim", std::to_string(kDim)},
                            {"nlist", "4"}}},
            {.name = "ivf_on_disk",
             .properties = {{"index_type", "ivf_on_disk"},
                            {"metric_type", "l2_distance"},
                            {"dim", std::to_string(kDim)},
                            {"nlist", "4"}}},
    };
    return cases;
}

struct Format {
    const char* name;
    InvertedIndexStorageFormatPB format;
};

constexpr Format kFormats[] = {
        {.name = "v2", .format = InvertedIndexStorageFormatPB::V2},
        {.name = "snii", .format = InvertedIndexStorageFormatPB::SNII},
};

TabletIndex ann_meta(const AnnCase& ann_case) {
    TabletIndexPB pb;
    pb.set_index_type(IndexType::ANN);
    pb.set_index_id(kIndexId);
    pb.set_index_name(std::string("ann_golden_") + ann_case.name);
    pb.add_col_unique_id(0);
    for (const auto& [key, value] : ann_case.properties) {
        pb.mutable_properties()->insert({key, value});
    }
    TabletIndex meta;
    meta.init_from_pb(pb);
    return meta;
}

// Fixed vectors with small integer coordinates, -32 to 31. Every distance and inner product between
// them is then exact in float (an L2 distance is at most 8 * 63^2 = 31752 < 2^24), whatever order
// the compiled faiss adds the terms in. With fractional coordinates the ASAN and RELEASE builds
// wrote different HNSW graphs, each build the same one every time: -O0 and -O3 round the sums
// differently, and the graph follows the comparisons.
std::vector<float> vectors() {
    std::vector<float> values(static_cast<size_t>(kRows) * kDim);
    for (uint32_t row = 0; row < kRows; ++row) {
        for (uint32_t d = 0; d < kDim; ++d) {
            const uint32_t mixed = row * 2654435761U + d * 40503U + (row >> 3) * 977U;
            values[static_cast<size_t>(row) * kDim + d] =
                    static_cast<float>(static_cast<int32_t>(mixed % 64U) - 32);
        }
    }
    return values;
}

// HNSW's priority queues compare only distances. Distinct distances from every indexed vector
// keep the graph independent of how libc++ and libstdc++ order tied candidates. Coordinates in
// [-700, 699] keep the L2 sum below 2^24, so SIMD and scalar paths compare the same integers.
std::vector<float> hnsw_vectors() {
    std::vector<float> values;
    values.reserve(kRows * kDim);
    std::vector<std::unordered_set<int>> distances(kRows);
    std::mt19937 random(17);
    for (uint32_t row = 0; row < kRows; ++row) {
        for (;;) {
            std::array<float, kDim> point;
            for (float& coordinate : point) {
                coordinate = static_cast<float>(static_cast<int>(random() % 1400) - 700);
            }
            std::array<int, kRows> to_existing;
            std::unordered_set<int> from_new_point {0};
            for (uint32_t i = 0; i < row; ++i) {
                int distance = 0;
                for (uint32_t d = 0; d < kDim; ++d) {
                    const float delta = point[d] - values[i * kDim + d];
                    distance += static_cast<int>(delta * delta);
                }
                if (distances[i].contains(distance) || !from_new_point.insert(distance).second) {
                    break;
                }
                to_existing[i] = distance;
            }
            if (from_new_point.size() == row + 1) {
                for (uint32_t i = 0; i < row; ++i) {
                    distances[i].insert(to_existing[i]);
                }
                distances[row] = std::move(from_new_point);
                values.insert(values.end(), point.begin(), point.end());
                break;
            }
        }
    }
    return values;
}

// Writes the vectors into an ANN index; returns the index path prefix.
std::string write_ann_index(const std::string& name, InvertedIndexStorageFormatPB format,
                            const TabletIndex& meta, const std::vector<float>& values) {
    const std::string prefix = std::string(kTestDir) + "/" + name;
    const auto fs = io::global_local_filesystem();
    io::FileWriterPtr file_writer;
    EXPECT_TRUE(
            fs->create_file(InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer)
                    .ok());
    IndexFileWriter index_file_writer(fs, prefix, "ann_golden_rowset", /*seg_id=*/0, format,
                                      std::move(file_writer), /*can_use_ram_dir=*/false,
                                      /*tablet_id=*/8800);
    AnnIndexColumnWriter writer(&index_file_writer, &meta);
    EXPECT_TRUE(writer.init().ok());
    std::vector<uint64_t> offsets(kRows + 1);
    for (uint32_t row = 0; row <= kRows; ++row) {
        offsets[row] = static_cast<uint64_t>(row) * kDim;
    }
    EXPECT_TRUE(writer.add_array_values(sizeof(float),
                                        reinterpret_cast<const uint8_t*>(values.data()),
                                        /*null_map=*/nullptr, offsets.data(), kRows)
                        .ok());
    EXPECT_TRUE(writer.finish().ok());
    EXPECT_TRUE(index_file_writer.begin_close().ok());
    EXPECT_TRUE(index_file_writer.finish_close().ok());
    return prefix;
}

struct SubFile {
    uint64_t length = 0;
    uint64_t digest = 0;

    bool operator==(const SubFile&) const = default;
};

// The names of the ANN index's sub-files, from the format's own table of them: the entries of the
// compound reader in V2, the container's directory entry in SNII.
std::vector<std::string> sub_file_names(const IndexFileReader& reader,
                                        InvertedIndexStorageFormatPB format,
                                        const TabletIndex& meta) {
    std::vector<std::string> names;
    if (format == InvertedIndexStorageFormatPB::SNII) {
        auto entries = reader.snii_logical_indexes();
        EXPECT_TRUE(entries.has_value()) << entries.error();
        if (entries.has_value()) {
            for (const auto& entry : entries.value()) {
                if (std::cmp_equal(entry.index_id, meta.index_id())) {
                    for (const auto& file : entry.files) {
                        names.push_back(file.name);
                    }
                }
            }
        }
        return names;
    }
    auto directory = reader.open(&meta);
    EXPECT_TRUE(directory.has_value()) << directory.error();
    if (directory.has_value()) {
        EXPECT_TRUE(directory.value()->list(&names));
    }
    return names;
}

// Every sub-file of the ANN index, by name, read through the production ANN reader.
std::map<std::string, SubFile> sub_files(const std::string& prefix,
                                         InvertedIndexStorageFormatPB format,
                                         const TabletIndex& meta) {
    std::map<std::string, SubFile> files;
    IndexFileReader reader(io::global_local_filesystem(), prefix, format);
    const Status status = reader.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    auto source = reader.open_ann_source(&meta, nullptr);
    EXPECT_TRUE(source.has_value()) << source.error();
    if (!source.has_value()) {
        return files;
    }
    for (const std::string& name : sub_file_names(reader, format, meta)) {
        auto input = source.value()->open_input(name);
        EXPECT_TRUE(input.has_value()) << input.error();
        if (!input.has_value()) {
            continue;
        }
        std::vector<uint8_t> bytes(input.value()->length());
        const Status read = input.value()->read_at(0, bytes.data(), bytes.size(), nullptr);
        EXPECT_TRUE(read.ok()) << read.to_string();
        files[name] = {.length = bytes.size(),
                       .digest = HashUtil::xxHash64WithSeed(
                               reinterpret_cast<const char*>(bytes.data()), bytes.size(), 0)};
    }
    return files;
}

std::string golden_name(const Format& format, const AnnCase& ann_case) {
    std::string name = std::string(format.name) + "/" + ann_case.name;
    if (std::string_view(ann_case.name) == "hnsw") {
        name += "@faiss-1.16.1";
    } else {
        name += "@sq8-coarse";
    }
    return name;
}

// Keep the frozen digests for earlier Faiss and coarse quantizer layouts.
bool owned_by_this_build(const std::string& name) {
    return name.ends_with("@faiss-1.16.1") || name.ends_with("@sq8-coarse");
}

} // namespace

class AnnWriteGolden : public testing::Test {
protected:
    void SetUp() override {
        test::ensure_tmp_file_dirs();
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(kTestDir).ok());
    }

    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

private:
};

DORIS_TEST_SUITE_CONFIG(AnnWriteGolden) {
    config::omp_threads_limit = 1;
    config::ann_index_ivf_hierarchical_quantizer_threshold = 256;
}

TEST_F(AnnWriteGolden, MatchesTheFrozenDigests) {
    test::GoldenFile file(kGoldenFile);
    const auto graph_vectors = hnsw_vectors();
    const auto ivf_vectors = vectors();
    for (const Format& format : kFormats) {
        for (const AnnCase& ann_case : ann_cases()) {
            const std::string name = golden_name(format, ann_case);
            const TabletIndex meta = ann_meta(ann_case);
            const auto& input_vectors =
                    std::string_view(ann_case.name) == "hnsw" ? graph_vectors : ivf_vectors;
            std::map<std::string, SubFile> first;
            for (int round = 0; round < 2; ++round) {
                const std::string prefix =
                        write_ann_index(std::string(format.name) + "_" + ann_case.name + "_" +
                                                std::to_string(round),
                                        format.format, meta, input_vectors);
                const std::map<std::string, SubFile> files = sub_files(prefix, format.format, meta);
                ASSERT_FALSE(files.empty()) << name;
                if (round == 0) {
                    first = files;
                } else {
                    EXPECT_EQ(files, first) << name << " is not written the same way twice";
                }
            }
            for (const auto& [sub_file, digest] : first) {
                file.check(name, sub_file, digest.length, digest.digest, name);
            }
        }
    }
    file.finish(owned_by_this_build, true);
}

} // namespace doris::segment_v2
