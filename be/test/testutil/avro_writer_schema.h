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

#pragma once
#include <cstdint>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
namespace doris::test {
// The C++ writer drops custom type properties. Retain the independently specified Iceberg
// writer schema in OCF metadata, while leaving SDK-produced sync markers and data blocks intact.
inline void replace_avro_writer_schema(const std::string& path, const std::string& schema) {
    std::ifstream input(path, std::ios::binary);
    const std::string bytes((std::istreambuf_iterator<char>(input)),
                            std::istreambuf_iterator<char>());
    size_t position = 4;
    const auto read_long = [&]() -> int64_t {
        uint64_t value = 0;
        for (unsigned shift = 0; shift < 64; shift += 7) {
            const auto byte = static_cast<uint8_t>(bytes.at(position++));
            value |= static_cast<uint64_t>(byte & 127) << shift;
            if ((byte & 128) == 0) {
                return static_cast<int64_t>((value >> 1) ^ -(value & 1));
            }
        }
        throw std::runtime_error("Invalid fixture metadata integer");
    };
    const auto read_bytes = [&]() {
        const auto length = read_long();
        if (length < 0 || static_cast<uint64_t>(length) > bytes.size() - position) {
            throw std::runtime_error("Invalid fixture metadata length");
        }
        auto result = bytes.substr(position, length);
        position += length;
        return result;
    };
    std::vector<std::pair<std::string, std::string>> metadata;
    for (auto count = read_long(); count != 0; count = read_long()) {
        if (count < 0) {
            count = -count;
            static_cast<void>(read_long());
        }
        for (int64_t i = 0; i < count; ++i) {
            auto key = read_bytes();
            auto value = read_bytes();
            if (key == "avro.schema") {
                value = schema;
            }
            metadata.emplace_back(std::move(key), std::move(value));
        }
    }
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(bytes.data(), 4);
    const auto write_long = [&](uint64_t value) {
        value *= 2;
        while (value >= 128) {
            output.put(static_cast<char>((value & 127) | 128));
            value >>= 7;
        }
        output.put(static_cast<char>(value));
    };
    write_long(metadata.size());
    for (const auto& [key, value] : metadata) {
        write_long(key.size());
        output.write(key.data(), key.size());
        write_long(value.size());
        output.write(value.data(), value.size());
    }
    write_long(0);
    output.write(bytes.data() + position, bytes.size() - position);
}
} // namespace doris::test
