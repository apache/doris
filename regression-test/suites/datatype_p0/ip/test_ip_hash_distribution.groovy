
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

suite("test_ip_hash_distribution", "p0") {
    sql "SET enable_sql_cache = false"

    def addresses = [
        "IPV4": ["0.0.0.0", "128.0.0.1", "198.51.100.169", "255.255.255.255"],
        "IPV6": ["::", "::1", "2001:db8::1", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
                 "::ffff:192.0.2.1"]
    ]
    for (int buckets : [1, 2, 3, 8]) {
        addresses.each { type, values ->
            def table = "ip_hash_${type.toLowerCase()}_${buckets}"
            sql "DROP TABLE IF EXISTS ${table}"
            sql """CREATE TABLE ${table} (k ${type} NOT NULL, v INT)
                   UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS ${buckets}
                   PROPERTIES("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                              "store_row_column"="true")"""
            def rows = values.withIndex().collect { address, index -> "('${address}', ${index})" }.join(",")
            sql "INSERT INTO ${table} VALUES ${rows}"
            "order_qt_${type}_${buckets}_all"("SELECT v FROM ${table}")

            for (boolean pointQuery : [false, true]) {
                sql "SET enable_short_circuit_query = ${pointQuery}"
                values.eachWithIndex { address, index ->
                    def query = "SELECT v FROM ${table} WHERE k = CAST('${address}' AS ${type})"
                    explain {
                        sql query
                        if (pointQuery) {
                            contains "SHORT-CIRCUIT"
                        } else {
                            contains "tablets=1/${buckets}"
                        }
                    }
                    "order_qt_${type}_${buckets}_${pointQuery}_${index}"(query)
                }
                if (type == "IPV6") {
                    "order_qt_alias_${buckets}_${pointQuery}"("""SELECT v FROM ${table}
                        WHERE k = CAST('2001:0DB8:0:0:0:0:0:1' AS IPV6)""")
                    "order_qt_mapped_${buckets}_${pointQuery}"("""SELECT v FROM ${table}
                        WHERE k = CAST('::ffff:c000:201' AS IPV6)""")
                }
                def absent = type == "IPV4" ? "198.51.100.170" : "2001:db8::2"
                "order_qt_absent_${type}_${buckets}_${pointQuery}"("""SELECT v FROM ${table}
                    WHERE k = CAST('${absent}' AS ${type})""")
            }

            sql "SET enable_short_circuit_query = false"
            "order_qt_in_${type}_${buckets}"("""SELECT v FROM ${table}
                WHERE k IN (CAST('${values[0]}' AS ${type}), CAST('${values[2]}' AS ${type}))""")
        }
    }

    sql "DROP TABLE IF EXISTS ip_hash_composite"
    sql """CREATE TABLE ip_hash_composite (id INT, ip4 IPV4, ip6 IPV6)
           DUPLICATE KEY(id) DISTRIBUTED BY HASH(ip4, ip6) BUCKETS 3
           PROPERTIES("replication_num"="1")"""
    sql """INSERT INTO ip_hash_composite VALUES
           (1, '198.51.100.169', '2001:db8::1'),
           (2, '198.51.100.169', NULL), (3, NULL, '::'), (4, NULL, NULL)"""
    order_qt_composite """SELECT id FROM ip_hash_composite
        WHERE ip4 = CAST('198.51.100.169' AS IPV4) AND ip6 = CAST('2001:db8::1' AS IPV6)"""
    order_qt_null_ipv6 """SELECT id FROM ip_hash_composite
        WHERE ip4 = CAST('198.51.100.169' AS IPV4) AND ip6 IS NULL"""
    order_qt_null_ipv4 """SELECT id FROM ip_hash_composite
        WHERE ip4 IS NULL AND ip6 = CAST('::' AS IPV6)"""
    order_qt_null_both "SELECT id FROM ip_hash_composite WHERE ip4 IS NULL AND ip6 IS NULL"
}
