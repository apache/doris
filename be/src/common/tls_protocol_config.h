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

#include <string_view>

namespace doris {

// Whether a comma-separated protocol list config, such as tls_excluded_protocols, names
// `protocol`. Entries match ignoring ASCII case and surrounding whitespace.
bool tls_protocol_list_contains(std::string_view protocols, std::string_view protocol);

// Whether unified TLS covers HTTP between Doris nodes: enable_tls is on and tls_excluded_protocols
// does not name http.
bool is_internal_http_tls_enabled();

// Returns the effective scheme, including "://", for HTTP requests between Doris nodes.
const char* get_internal_http_scheme();

} // namespace doris
