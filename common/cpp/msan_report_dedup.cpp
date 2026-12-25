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

// Compiled with -fno-sanitize=all -fno-builtin and linked via -Wl,--wrap into
// Linux 64-bit MSan executables (doris_be, doris_be_test, doris_cloud, tools,
// and Cloud UTs).
//
// IMPORTANT: __msan_default_options() runs inside __msan_init() BEFORE
// InitializeInterceptors() populates REAL(strchr)/REAL(strlen)/REAL(snprintf)/
// REAL(memcpy). Calling any MSan-intercepted libc routine before interceptors
// are initialized dereferences a null function pointer. Every helper in this
// file therefore avoids libc string/format/filesystem calls completely.
//
// LLVM MemorySanitizer with -fsanitize-recover=memory + halt_on_error=0 does
// not deduplicate reports in-process: a single vectorized loop over uninitialized
// memory can unwind, symbolize, and write tens of thousands of identical stack
// traces, inflating CI logs to gigabytes. Intercepting MSan's two report entry
// points deduplicates by (caller PC, origin) and caps per-PC origin fan-out
// before stack unwinding or external symbolization runs.

#include <unistd.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

static_assert(sizeof(unsigned long) == sizeof(void*),
              "Itanium mangling _ZN6__msan22PrintWarningWithOriginEmmj expects 64-bit uptr");

namespace {

constexpr uint32_t kPairSlots = 1U << 16; // 65,536 (pc, origin) slots
constexpr uint32_t kPcSlots = 1U << 15;   // 32,768 unique-PC slots
constexpr uint32_t kProbeLen = 8;
constexpr uint32_t kMaxOriginsPerPc = 2;
constexpr uint32_t kDefaultMaxReports = 1500;

std::atomic<uint64_t> g_seen_pairs[kPairSlots];
std::atomic<uint64_t> g_pc_keys[kPcSlots];
std::atomic<uint32_t> g_pc_counts[kPcSlots];
std::atomic<uint32_t> g_total_reports {0};

bool raw_file_is_executable(const char* path) {
#if defined(__linux__) && defined(__x86_64__)
    long ret;
    // SYS_access = 21, X_OK = 1
    asm volatile("syscall" : "=a"(ret) : "0"(21L), "D"(path), "S"(1L) : "rcx", "r11", "memory");
    return ret == 0;
#elif defined(__linux__) && defined(__aarch64__)
    register long x8 asm("x8") = 48;   // SYS_faccessat
    register long x0 asm("x0") = -100; // AT_FDCWD
    register const char* x1 asm("x1") = path;
    register long x2 asm("x2") = 1; // X_OK
    register long x3 asm("x3") = 0;
    asm volatile("svc #0" : "+r"(x0) : "r"(x1), "r"(x2), "r"(x3), "r"(x8) : "memory");
    return x0 == 0;
#else
    (void)path;
    return false;
#endif
}

const char* raw_getenv(const char* name) {
    char** envp = environ;
    if (envp == nullptr) {
        return nullptr;
    }
    for (; *envp != nullptr; ++envp) {
        const char* entry = *envp;
        size_t i = 0;
        while (name[i] != '\0' && entry[i] == name[i]) {
            ++i;
        }
        if (name[i] == '\0' && entry[i] == '=') {
            return entry + i + 1;
        }
    }
    return nullptr;
}

bool raw_contains(const char* haystack, const char* needle) {
    if (haystack == nullptr || needle == nullptr) {
        return false;
    }
    for (size_t i = 0; haystack[i] != '\0'; ++i) {
        size_t j = 0;
        while (needle[j] != '\0' && haystack[i + j] == needle[j]) {
            ++j;
        }
        if (needle[j] == '\0') {
            return true;
        }
    }
    return false;
}

size_t raw_append(char* dst, size_t cap, size_t pos, const char* src) {
    if (cap == 0) {
        return 0;
    }
    for (size_t i = 0; src[i] != '\0' && pos + 1 < cap; ++i) {
        dst[pos++] = src[i];
    }
    dst[pos] = '\0';
    return pos;
}

bool has_halt_on_error_enabled() {
    const char* opts = raw_getenv("MSAN_OPTIONS");
    if (opts == nullptr) {
        return false;
    }
    return raw_contains(opts, "halt_on_error=1") || raw_contains(opts, "halt_on_error=true");
}

uint32_t max_reports_limit() {
    static std::atomic<uint32_t> cached {0};
    uint32_t lim = cached.load(std::memory_order_relaxed);
    if (lim != 0) {
        return lim;
    }
    lim = kDefaultMaxReports;
    if (const char* s = raw_getenv("DORIS_MSAN_MAX_REPORTS")) {
        uint64_t val = 0;
        size_t digits = 0;
        while (s[digits] >= '0' && s[digits] <= '9') {
            val = val * 10 + static_cast<uint64_t>(s[digits] - '0');
            if (val > 1000000ULL) {
                break;
            }
            ++digits;
        }
        if (digits > 0 && s[digits] == '\0' && val > 0 && val <= 1000000ULL) {
            lim = static_cast<uint32_t>(val);
        }
    }
    cached.store(lim, std::memory_order_relaxed);
    return lim;
}

bool insert_pair_if_new(uint64_t pair_key) {
    uint32_t base = static_cast<uint32_t>(pair_key ^ (pair_key >> 32)) & (kPairSlots - 1);
    for (uint32_t i = 0; i < kProbeLen; ++i) {
        uint32_t slot = (base + i) & (kPairSlots - 1);
        uint64_t cur = g_seen_pairs[slot].load(std::memory_order_relaxed);
        if (cur == pair_key) {
            return false;
        }
        if (cur == 0) {
            uint64_t expected = 0;
            if (g_seen_pairs[slot].compare_exchange_strong(expected, pair_key,
                                                           std::memory_order_relaxed)) {
                return true;
            }
            if (expected == pair_key) {
                return false;
            }
        }
    }
    return false;
}

bool allow_pc_budget(uint64_t pc_key) {
    uint32_t base = static_cast<uint32_t>(pc_key ^ (pc_key >> 32)) & (kPcSlots - 1);
    for (uint32_t i = 0; i < kProbeLen; ++i) {
        uint32_t slot = (base + i) & (kPcSlots - 1);
        uint64_t cur = g_pc_keys[slot].load(std::memory_order_relaxed);
        if (cur == 0) {
            uint64_t expected = 0;
            if (g_pc_keys[slot].compare_exchange_strong(expected, pc_key,
                                                        std::memory_order_relaxed)) {
                cur = pc_key;
            } else {
                cur = expected;
            }
        }
        if (cur == pc_key) {
            uint32_t prev = g_pc_counts[slot].fetch_add(1, std::memory_order_relaxed);
            return prev < kMaxOriginsPerPc;
        }
    }
    return false;
}

bool should_emit_msan_report(uintptr_t pc, uint32_t origin) {
    if (has_halt_on_error_enabled()) {
        return true;
    }
    const uint32_t limit = max_reports_limit();
    if (g_total_reports.load(std::memory_order_relaxed) >= limit) {
        return false;
    }
    uint64_t pc_key = static_cast<uint64_t>(pc) * 0x9e3779b97f4a7c15ULL;
    if (pc_key == 0) {
        pc_key = 1;
    }
    uint64_t pair_key = pc_key ^ (static_cast<uint64_t>(origin) * 0xbf58476d1ce4e5b9ULL + 1ULL);
    if (pair_key == 0) {
        pair_key = 1;
    }
    if (!insert_pair_if_new(pair_key)) {
        return false;
    }
    if (!allow_pc_budget(pc_key)) {
        return false;
    }
    uint32_t idx = g_total_reports.fetch_add(1, std::memory_order_relaxed);
    return idx < limit;
}

bool path_has_llvm_symbolizer() {
    const char* path_env = raw_getenv("PATH");
    if (path_env == nullptr) {
        return false;
    }
    static constexpr const char kSuffix[] = "/llvm-symbolizer";
    char candidate[512];
    size_t start = 0;
    for (size_t i = 0;; ++i) {
        char c = path_env[i];
        if (c == ':' || c == '\0') {
            size_t len = i - start;
            if (len > 0 && len + sizeof(kSuffix) <= sizeof(candidate)) {
                for (size_t k = 0; k < len; ++k) {
                    candidate[k] = path_env[start + k];
                }
                raw_append(candidate, sizeof(candidate), len, kSuffix);
                if (raw_file_is_executable(candidate)) {
                    return true;
                }
            }
            if (c == '\0') {
                break;
            }
            start = i + 1;
        }
    }
    return false;
}

} // namespace

extern "C" {

// Default non-halting MSan options when binaries (e.g. doris_be_test shards in
// CI containers) execute directly without MSAN_OPTIONS. Auto-selects an external
// symbolizer (preferring llvm-symbolizer, falling back to /usr/bin/addr2line on
// DWARF4 line tables) when llvm-symbolizer is not already on PATH.
const char* __msan_default_options() {
    static char opts_buf[512];
    static constexpr const char kBaseOpts[] = "halt_on_error=0:exitcode=0:poison_in_dtor=1";
    static constexpr const char kSymKey[] = ":external_symbolizer_path=";
    if (path_has_llvm_symbolizer()) {
        return kBaseOpts;
    }
    static constexpr const char* kCandidates[] = {
            "/var/local/ldb-toolchain/bin/llvm-symbolizer",
            "/var/local/ldb-toolchain/tmp/gentoo/llvm/bin/llvm-symbolizer",
            "/usr/bin/llvm-symbolizer",
            "/usr/local/bin/llvm-symbolizer",
            "/usr/bin/addr2line",
    };
    for (const char* cand : kCandidates) {
        if (raw_file_is_executable(cand)) {
            size_t pos = raw_append(opts_buf, sizeof(opts_buf), 0, kBaseOpts);
            pos = raw_append(opts_buf, sizeof(opts_buf), pos, kSymKey);
            raw_append(opts_buf, sizeof(opts_buf), pos, cand);
            return opts_buf;
        }
    }
    return kBaseOpts;
}

void __real__ZN6__msan22PrintWarningWithOriginEmmj(unsigned long pc, unsigned long bp,
                                                   uint32_t origin);

void __wrap__ZN6__msan22PrintWarningWithOriginEmmj(unsigned long pc, unsigned long bp,
                                                   uint32_t origin) {
    if (!should_emit_msan_report(static_cast<uintptr_t>(pc), origin)) {
        return;
    }
    __real__ZN6__msan22PrintWarningWithOriginEmmj(pc, bp, origin);
}

void __real__ZN6__msan27ReportUMRInsideAddressRangeEPKcPKvmm(const char* what, const void* start,
                                                             unsigned long size,
                                                             unsigned long offset);

void __wrap__ZN6__msan27ReportUMRInsideAddressRangeEPKcPKvmm(const char* what, const void* start,
                                                             unsigned long size,
                                                             unsigned long offset) {
    auto caller_pc = reinterpret_cast<uintptr_t>(__builtin_return_address(0));
    uint32_t tag =
            (what != nullptr) ? static_cast<uint32_t>(reinterpret_cast<uintptr_t>(what)) : 0U;
    if (!should_emit_msan_report(caller_pc, tag)) {
        return;
    }
    __real__ZN6__msan27ReportUMRInsideAddressRangeEPKcPKvmm(what, start, size, offset);
}

} // extern "C"
