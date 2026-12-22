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

import org.apache.doris.regression.action.ProfileAction

import com.google.common.net.HostAndPort

suite("test_explode_array_offsets", "unnest") {
    sql "DROP TABLE IF EXISTS tf_array_offsets"
    sql """
        CREATE TABLE tf_array_offsets (id INT, a ARRAY<INT>, b ARRAY<INT>)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    // Two positions, one non-NULL value. The empty array and the NULL array
    // contribute no rows. A predicate on id does not require any array items.
    sql "INSERT INTO tf_array_offsets VALUES (1, [7, NULL], [1]), (2, [], [1]), (3, NULL, [1])"
    def rows = "SELECT count(*) FROM tf_array_offsets t, unnest(t.a) u(x) WHERE id > 0"
    explain {
        sql "verbose ${rows}"
        contains("all access paths: [a.OFFSET]")
    }

    // EXPLAIN only verifies the FE path. Run the same count on the same tablet
    // twice. The BE must read fewer bytes when it skips the two array items.
    // Disable result caches so each query reaches the scanner.
    sql "set enable_sql_cache = false"
    sql "set enable_query_cache = false"
    // The counts finish quickly. Retain both profiles regardless of the inherited threshold.
    sql "set auto_profile_threshold_ms = -1"
    sql "set enable_profile = true"
    sql "set profile_level = 2"
    // Profiles are local to the FE serving this JDBC connection. The configured
    // HTTP endpoint can belong to another FE in a multi-FE cluster.
    def queryFrontend = sql_return_maparray("SHOW FRONTENDS").find {
        it.CurrentConnected?.toString()?.equalsIgnoreCase("Yes")
    }
    assertNotNull(queryFrontend, "Cannot locate the FE running the count queries")
    // ProfileAction uses hostString in both URLs. Keep IPv6 brackets during address construction.
    def host = HostAndPort.fromString(queryFrontend.Host.toString()).toString()
    def profiles = new ProfileAction(context,
            InetSocketAddress.createUnresolved(host, queryFrontend.HttpPort.toString().toInteger()))
    def scanBytes = { String token ->
        def profile = profiles.getProfileBySql(token, ["UncompressedBytesRead"])
        // A merged profile can repeat per-instance counters. This table has one tablet.
        // The FE formats the decimal separator using its JVM locale (e.g. 64,00 B).
        def bytes = (profile =~ /UncompressedBytesRead:\s*(\d+(?:[.,]\d+)?)\s*(B|KB)\b/).collect {
            (it[1].replace(',', '.') as BigDecimal) * (it[2] == "KB" ? 1024 : 1)
        }
        assertFalse(bytes.isEmpty(), "Missing scan byte count for ${token}")
        return bytes.max()
    }
    def full = UUID.randomUUID().toString()
    def offsets = UUID.randomUUID().toString()
    qt_rows "/* ${offsets} */ ${rows}"
    def offsetBytes = scanBytes(offsets)
    sql "set enable_prune_nested_column = false"
    qt_rows_full "/* ${full} */ ${rows}"
    def fullBytes = scanBytes(full)
    sql "set enable_prune_nested_column = true"
    sql "set enable_profile = false"
    assertTrue(offsetBytes > 0 && offsetBytes < fullBytes,
            "Expected fewer bytes with offsets. Read ${offsetBytes} bytes with pruning and ${fullBytes} without it.")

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

    // The first UNNEST tests the elements that the second UNNEST only counts.
    qt_unnest_on """
        SELECT count(*) FROM tf_array_offsets t
        JOIN UNNEST(t.b) u(y) ON array_contains(t.a, 7)
        CROSS JOIN UNNEST(t.a) v(x)
    """

    // Both references must read one producer, even when the session permits inlining.
    sql "set enable_cte_materialize = true"
    sql "set inline_cte_referenced_threshold = 0"
    def sharedCte = """
        WITH c AS (SELECT a FROM tf_array_offsets)
        SELECT CAST([0] AS ARRAY<INT>) AS a FROM c CROSS JOIN UNNEST(c.a) u(x)
        UNION ALL
        SELECT a FROM c
    """
    explain {
        sql "verbose ${sharedCte}"
        contains("MultiCastDataSinks")
    }
    order_qt_shared_cte sharedCte

    // One row and one element suffice. The lower ON must reject id = 2 even
    // though the WHERE condition accepts k = 7. The upper UNNEST needs only
    // offsets, so pruning the unused field v changes the lower element type.
    sql "DROP TABLE IF EXISTS tf_array_offsets_struct"
    sql """
        CREATE TABLE tf_array_offsets_struct (id INT, a ARRAY<STRUCT<k:INT,v:INT>>)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO tf_array_offsets_struct VALUES (2, ARRAY(NAMED_STRUCT('k', 7, 'v', 9)))"
    def earlierOn = """
        SELECT count(*) FROM tf_array_offsets_struct t
        JOIN UNNEST(t.a) u(s) ON t.id = 1
        CROSS JOIN UNNEST(t.a) v(x)
        WHERE element_at(u.s, 'k') = 7
    """
    explain {
        sql "verbose ${earlierOn}"
        contains("expand conjuncts: (id[")
        contains("a.*.k")
    }
    qt_earlier_on earlierOn
}
