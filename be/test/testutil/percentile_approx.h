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

#include <cstddef>
#include <memory>
#include <string>

namespace doris {
class IAggregateFunction;
struct StringRef;

namespace testutil {
std::shared_ptr<IAggregateFunction> make_percentile_approx_union();

// Serialize the median aggregate state for consecutive values starting at start_value.
std::string serialize_percentile_approx_partial(double start_value, size_t count);
double read_serialized_percentile_approx(StringRef serialized);
} // namespace testutil
} // namespace doris
