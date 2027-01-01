/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/* Short-lived build-time code generators (thrift, ragel, protoc,
 * grpc_cpp_plugin, icu_make_dat) intentionally exit without freeing
 * compiler AST/FSM allocations. Disable LeakSanitizer in these tools so
 * ASAN/LSAN builds can run them without exit-time leak failures while
 * keeping AddressSanitizer memory-error checks active. */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((used, visibility("default")))
#endif
int __lsan_is_turned_off(void) {
    return 1;
}
