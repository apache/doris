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

#include <memory>

#include "common/status.h"
#include "format_v2/lance/lance_scan_types.h"

struct LanceScanner;
struct LanceFtsQueryContext;

namespace doris {
class TFileScanRangeParams;
class TExternalSearchRequest;
} // namespace doris

namespace doris::format::lance {

// Borrows immutable Thrift parameters for one reader. Only scanners executing a vector
// search need the decoded vector. Row-ID fetches use the same request without decoding it.
class LanceSearchRequest {
public:
    LanceSearchRequest();
    ~LanceSearchRequest();

    Status init(const TFileScanRangeParams& params);
    SearchKind kind() const { return _search_kind; }
    const char* sql_filter() const;

    Status configure_vector_search(LanceScanner* scanner, const LanceSplit& split);
    Status configure_full_text_search(LanceScanner* scanner, const LanceSplit& split,
                                      LanceFtsQueryContext* context) const;

private:
    struct VectorQuery;

    SearchKind _search_kind = SearchKind::NORMAL;
    const TExternalSearchRequest* _external_search_request = nullptr;
    std::unique_ptr<VectorQuery> _vector_query;
};

} // namespace doris::format::lance
