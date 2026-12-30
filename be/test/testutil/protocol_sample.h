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
#include <string>
#include <vector>

namespace doris {

class IDataType;

namespace test {

// A protocol sample is a text file that a unit test of the frontend reads as well. The frontend and
// the backend each check their own part of a protocol against the same lines, so that neither side
// can change what the other one relies on without a test of that side failing.

// The lines of a sample, without comments (lines starting with '#') and blank lines. The path is
// relative to the source root, where unit tests run.
std::vector<std::string> read_protocol_sample(const std::string& path);

// The same for a sample that is a table: the cells of each line, which " | " separates.
std::vector<std::vector<std::string>> read_protocol_sample_table(const std::string& path);

// The type of a column that SQL declares as `sql_type`, such as "MAP<STRING, DECIMALV3(9, 2)>", made
// from the description the frontend sends for that type. The column can be NULL. An AGG_STATE can
// only if NULL follows the type: queries make such columns, but tables have none.
std::shared_ptr<const IDataType> create_column_type(const std::string& sql_type);

} // namespace test
} // namespace doris
