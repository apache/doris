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

#include <cstring>
#include <string>

#include "core/data_type/define_primitive_type.h"
#include "core/string_ref.h"

namespace doris {

// Borrow the input bytes. CHAR is zero-padded in storage and ends at the first NUL,
// as in BinaryPlainPageCharStripPreDecoder. VARCHAR and STRING keep embedded NULs.
// Keep str.data() even for an empty value. ColumnNullable treats nullptr as SQL NULL.
inline StringRef normalize_olap_string(PrimitiveType type, const std::string& str) {
    return {str.data(), type == TYPE_CHAR ? strnlen(str.data(), str.size()) : str.size()};
}

} // namespace doris
