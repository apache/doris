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

#if defined(MEMORY_SANITIZER) || (defined(__has_feature) && __has_feature(memory_sanitizer))
// Weak fallback for standalone Cloud UT targets that do not link CloudCommonCPP
// (which provides the strong __msan_default_options + in-process report dedup).
extern "C" __attribute__((weak, no_sanitize("memory"))) const char* __msan_default_options() {
    return "halt_on_error=0:exitcode=0:poison_in_dtor=1";
}
#endif

#if defined(THREAD_SANITIZER) || (defined(__has_feature) && __has_feature(thread_sanitizer))
// Default TSan options and upstream C/system suppressions when Cloud UT binaries
// are executed directly without TSAN_OPTIONS.
extern "C" __attribute__((no_sanitize("thread"))) const char* __tsan_default_options() {
    return "halt_on_error=0:exitcode=0:ignore_noninstrumented_modules=1:flush_memory_ms=10000";
}

extern "C" __attribute__((no_sanitize("thread"))) const char* __tsan_default_suppressions() {
    return "race:tzset_internal\n"
           "race:doris-thirdparty-libevent\n"
           "race:event_debug_\n"
           "race:LogFileNumberSize\n"
           "race:apache::thrift::server::TThreadedServer::drainDeadClients\n"
           "race:bthread::return_keytable\n";
}
#endif
