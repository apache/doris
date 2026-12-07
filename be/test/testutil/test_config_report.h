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

#include <cstdio>
#include <string>
#include <vector>

// What doris_be_test's main() does with the config report of testutil/test_config.h at the end
// of the run. Apart from that header so that the tests, which include that one, do not depend on
// this.

namespace doris::test {

// For main() after RUN_ALL_TESTS(): 0 when the config listener reported no write (a field a
// suite or test left different from its declarations and test::set_config()). Otherwise it
// prints the reported writes to stderr and returns 1, which fails the run as a failed test does;
// with DORIS_UT_CONFIG_STRICT=0 it prints them and returns 0.
int config_report_exit_code();

namespace detail {

// config_report_exit_code() for the report lines `writes` and the value of
// DORIS_UT_CONFIG_STRICT (`strict`, nullptr when unset), printing to `out`.
int config_report_exit_code(const std::vector<std::string>& writes, const char* strict,
                            std::FILE* out);

} // namespace detail
} // namespace doris::test
