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

#include "information_schema/schema_partitions_scanner.h"

#include <gtest/gtest.h>

namespace doris {

TEST(SchemaPartitionsScannerTest, forwards_visible_version_option_and_connection_id) {
    SchemaScannerParam scan;
    SchemaPartitionsScanner scanner;
    scanner._param = &scan;

    TSchemaTableRequestParams defaults;
    scanner.add_extra_request_params(&defaults);
    EXPECT_TRUE(defaults.__isset.partitions_use_cached_visible_version);
    EXPECT_FALSE(defaults.partitions_use_cached_visible_version);
    EXPECT_FALSE(defaults.__isset.thread_id);

    scan.common_param->partitions_use_cached_visible_version = true;
    for (int connection_id : {0, 42}) {
        scan.common_param->thread_id = connection_id;
        TSchemaTableRequestParams cached;
        scanner.add_extra_request_params(&cached);
        EXPECT_TRUE(cached.__isset.partitions_use_cached_visible_version);
        EXPECT_TRUE(cached.partitions_use_cached_visible_version);
        EXPECT_TRUE(cached.__isset.thread_id);
        EXPECT_EQ(connection_id, cached.thread_id);
    }
}

} // namespace doris
