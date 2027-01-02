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

#if defined(__linux__)
#include <pthread.h>

#include <cstdlib>

namespace {

using DorisTlsDestructor = void (*)(void*);

struct DorisTlsDestructorEntry {
    DorisTlsDestructor destructor;
    void* object;
    DorisTlsDestructorEntry* next;
};

pthread_key_t g_doris_tls_key;
pthread_once_t g_doris_tls_once = PTHREAD_ONCE_INIT;

void run_doris_tls_destructors(void* head_ptr) {
    auto* entry = static_cast<DorisTlsDestructorEntry*>(head_ptr);
    while (entry != nullptr) {
        DorisTlsDestructorEntry* next = entry->next;
        entry->destructor(entry->object);
        std::free(entry);
        entry = next;
    }
}

void init_doris_tls_key() {
    if (pthread_key_create(&g_doris_tls_key, run_doris_tls_destructors) != 0) {
        std::abort();
    }
}

} // namespace

// In-tree libc++abi references __cxa_thread_atexit_impl, which attaches a
// non-weak GLIBC_2.18 version requirement under lld. Binaries without BE's
// glibc-compatibility objects (Cloud in every mode, BE under TSan and MSan) get
// this hidden process-local pthread-key implementation instead, so that they run
// on CentOS 7 (glibc 2.17) as well as newer distros.
extern "C" __attribute__((visibility("hidden"))) int __cxa_thread_atexit_impl(
        DorisTlsDestructor destructor, void* object, void* dso_symbol) {
    (void)dso_symbol;
    if (pthread_once(&g_doris_tls_once, init_doris_tls_key) != 0) {
        std::abort();
    }
    auto* entry =
            static_cast<DorisTlsDestructorEntry*>(std::malloc(sizeof(DorisTlsDestructorEntry)));
    if (entry == nullptr) {
        std::abort();
    }
    entry->destructor = destructor;
    entry->object = object;
    entry->next = static_cast<DorisTlsDestructorEntry*>(pthread_getspecific(g_doris_tls_key));
    if (pthread_setspecific(g_doris_tls_key, entry) != 0) {
        std::free(entry);
        std::abort();
    }
    return 0;
}
#endif
