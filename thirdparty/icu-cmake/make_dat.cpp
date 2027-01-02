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

// Builds the little-endian ICU4C common data archive (icudt69l.dat) from the
// pre-compiled big-endian ICU resources shipped inside the GitHub release tag's
// icu4j/main/shared/data/{icudata,icutzdata}.jar, using ICU's own udata_swap().

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <string>
#include <sys/stat.h>
#include <utility>
#include <vector>

#include "swapimpl.h"
#include "udataswp.h"
#include "unicode/udata.h"
#include "unicode/utypes.h"

namespace {

bool is_compiled_into_icuuc(const std::string& rel) {
    // ICU4C embeds these five core property tables directly in libicuuc as C
    // arrays (*_props_data.h / nfc_data.h), unlike ICU4J which loads them from
    // icudata.jar.
    return rel == "nfc.nrm" || rel == "pnames.icu" || rel == "ubidi.icu" ||
           rel == "ucase.icu" || rel == "uprops.icu";
}

void collect_files(const std::string& root, const std::string& rel_dir,
                   std::vector<std::string>* out) {
    std::string dir_path = rel_dir.empty() ? root : (root + "/" + rel_dir);
    DIR* d = ::opendir(dir_path.c_str());
    if (!d) {
        std::perror(dir_path.c_str());
        std::exit(1);
    }
    while (struct dirent* ent = ::readdir(d)) {
        if (std::strcmp(ent->d_name, ".") == 0 || std::strcmp(ent->d_name, "..") == 0) {
            continue;
        }
        std::string child_rel = rel_dir.empty() ? ent->d_name : (rel_dir + "/" + ent->d_name);
        std::string child_full = root + "/" + child_rel;
        struct stat st {};
        if (::stat(child_full.c_str(), &st) != 0) {
            std::perror(child_full.c_str());
            ::closedir(d);
            std::exit(1);
        }
        if (S_ISDIR(st.st_mode)) {
            collect_files(root, child_rel, out);
        } else if (S_ISREG(st.st_mode) && !is_compiled_into_icuuc(child_rel)) {
            out->push_back(std::move(child_rel));
        }
    }
    ::closedir(d);
}

} // namespace

int main(int argc, char** argv) {
    if (argc != 4) {
        std::fprintf(stderr, "Usage: %s <in_dir> <pkg_prefix> <out_dat>\n", argv[0]);
        return 1;
    }
    const std::string in_dir = argv[1];
    const std::string pkg_prefix = std::string(argv[2]) + "/";
    const char* out_dat = argv[3];

    std::vector<std::string> rels;
    collect_files(in_dir, "", &rels);
    std::sort(rels.begin(), rels.end());

    UErrorCode status = U_ZERO_ERROR;
    UDataSwapper* ds =
            udata_openSwapper(TRUE, U_ASCII_FAMILY, U_IS_BIG_ENDIAN, U_CHARSET_FAMILY, &status);
    if (U_FAILURE(status) || !ds) {
        std::fprintf(stderr, "udata_openSwapper failed: %d\n", static_cast<int>(status));
        return 1;
    }

    struct Item {
        std::string toc_name;
        std::vector<uint8_t> bytes;
    };
    std::vector<Item> items;
    items.reserve(rels.size());

    for (const auto& rel : rels) {
        std::string full = in_dir + "/" + rel;
        FILE* f = std::fopen(full.c_str(), "rb");
        if (!f) {
            std::perror(full.c_str());
            return 1;
        }
        if (std::fseek(f, 0, SEEK_END) != 0) {
            std::fclose(f);
            return 1;
        }
        long sz = std::ftell(f);
        if (sz < 0 || std::fseek(f, 0, SEEK_SET) != 0) {
            std::fclose(f);
            return 1;
        }
        std::vector<uint8_t> in_buf(static_cast<size_t>(sz));
        if (sz > 0 && std::fread(in_buf.data(), 1, in_buf.size(), f) != in_buf.size()) {
            std::fclose(f);
            return 1;
        }
        std::fclose(f);

        std::vector<uint8_t> out_buf = in_buf;
        status = U_ZERO_ERROR;
        int32_t swapped_len =
                udata_swap(ds, in_buf.data(), static_cast<int32_t>(sz), out_buf.data(), &status);
        if (U_FAILURE(status) || swapped_len < 0 || swapped_len > sz) {
            std::fprintf(stderr, "udata_swap failed on %s: status=%d len=%d/%ld\n", rel.c_str(),
                         static_cast<int>(status), static_cast<int>(swapped_len), sz);
            return 1;
        }
        items.push_back({pkg_prefix + rel, std::move(out_buf)});
    }
    udata_closeSwapper(ds);

    std::string tmp_out = std::string(out_dat) + ".tmp";
    FILE* out = std::fopen(tmp_out.c_str(), "wb");
    if (!out) {
        std::perror(tmp_out.c_str());
        return 1;
    }

    // 144-byte 16-byte-aligned ICU CmnD v1.0 header (MappedData + UDataInfo + copyright).
    uint8_t header[144];
    std::memset(header, 0, sizeof(header));
    uint16_t hdr_size = sizeof(header);
    std::memcpy(header + 0, &hdr_size, 2);
    header[2] = 0xda;
    header[3] = 0x27;
    uint16_t info_size = 20;
    std::memcpy(header + 4, &info_size, 2);
    header[8] = U_IS_BIG_ENDIAN;
    header[9] = U_CHARSET_FAMILY;
    header[10] = U_SIZEOF_UCHAR;
    header[12] = 0x43; // 'C'
    header[13] = 0x6d; // 'm'
    header[14] = 0x6e; // 'n'
    header[15] = 0x44; // 'D'
    header[16] = 1;    // formatVersion 1.0.0.0
    header[20] = 3;    // dataVersion   3.0.0.0
    std::strncpy(reinterpret_cast<char*>(header + 24), U_COPYRIGHT_STRING, sizeof(header) - 25);

    if (std::fwrite(header, 1, sizeof(header), out) != sizeof(header)) {
        std::fclose(out);
        return 1;
    }

    uint32_t count = static_cast<uint32_t>(items.size());
    uint32_t strings_start = 4 + count * 8;
    std::vector<uint32_t> name_offs(count);
    std::string string_pool;
    for (uint32_t i = 0; i < count; ++i) {
        name_offs[i] = strings_start + static_cast<uint32_t>(string_pool.size());
        string_pool.append(items[i].toc_name);
        string_pool.push_back('\0');
    }
    uint32_t after_strings = strings_start + static_cast<uint32_t>(string_pool.size());
    uint32_t data_start = (after_strings + 15u) & ~15u;

    std::vector<uint32_t> data_offs(count);
    std::vector<uint32_t> item_pads(count, 0);
    uint32_t cur = data_start;
    for (uint32_t i = 0; i < count; ++i) {
        data_offs[i] = cur;
        uint32_t sz = static_cast<uint32_t>(items[i].bytes.size());
        uint32_t next = (cur + sz + 15u) & ~15u;
        item_pads[i] = next - (cur + sz);
        cur = next;
    }

    std::fwrite(&count, 4, 1, out);
    for (uint32_t i = 0; i < count; ++i) {
        std::fwrite(&name_offs[i], 4, 1, out);
        std::fwrite(&data_offs[i], 4, 1, out);
    }
    std::fwrite(string_pool.data(), 1, string_pool.size(), out);
    const uint8_t zeros[16] = {0};
    if (data_start > after_strings) {
        std::fwrite(zeros, 1, data_start - after_strings, out);
    }
    for (uint32_t i = 0; i < count; ++i) {
        if (!items[i].bytes.empty()) {
            std::fwrite(items[i].bytes.data(), 1, items[i].bytes.size(), out);
        }
        if (item_pads[i] > 0) {
            std::fwrite(zeros, 1, item_pads[i], out);
        }
    }
    if (std::fflush(out) != 0 || std::ferror(out)) {
        std::fclose(out);
        return 1;
    }
    std::fclose(out);

    if (std::rename(tmp_out.c_str(), out_dat) != 0) {
        std::perror("rename");
        return 1;
    }
    return 0;
}
