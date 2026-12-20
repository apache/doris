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

suite("test_explode_array_offsets", "unnest") {
    sql "DROP TABLE IF EXISTS tf_array_offsets"
    sql """
        CREATE TABLE tf_array_offsets (id INT, a ARRAY<INT>)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    // Two positions, one non-NULL value. The empty array and the NULL array
    // contribute no rows. A predicate on id does not require any array items.
    sql "INSERT INTO tf_array_offsets VALUES (1, [7, NULL]), (2, []), (3, NULL)"
    def rows = "SELECT count(*) FROM tf_array_offsets t, unnest(t.a) u(x) WHERE id > 0"
    explain {
        sql "verbose ${rows}"
        contains("all access paths: [a.OFFSET]")
    }
    qt_rows rows

    // The element predicate must see 7, and COUNT(x) must skip the NULL item.
    qt_values """
        SELECT count(x), sum(x) FROM tf_array_offsets t, unnest(t.a) u(x)
    """
    qt_filter """
        SELECT count(*) FROM tf_array_offsets t, unnest(t.a) u(x) WHERE x = 7
    """
    // The scan predicate reads the same array that EXPLODE only needs for its
    // length. Discarding the element data here would remove the first row.
    qt_shared """
        SELECT count(*) FROM tf_array_offsets t LATERAL VIEW explode(t.a) u AS x
        WHERE array_contains(t.a, 7)
    """
}
