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

suite("test_spm_session_value_functions", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_session_value_t"
    sql """CREATE TABLE spm_session_value_t (k INT) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_session_value_t VALUES (1)"

    String oldZone = sql("SELECT @@time_zone")[0][0].toString()
    String oldLocale = sql("SELECT @@lc_time_names")[0][0].toString()
    def verify = { String tag, String query, String variable, List settings, List functions ->
        sql "SET ${variable} = '${settings[0]}'"
        long id = sql('CREATE GLOBAL BASELINE PLAN "'+query+'"')[0][0] as Long
        try {
            def stored = sql("SELECT plan_frozen,plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
            assertTrue(stored[0].toString() in ["1", "true"], stored.toString())
            functions.each { name -> assertTrue(stored[1].toString().toLowerCase().contains(name + "(")) }
            settings.eachWithIndex { setting, index ->
                sql "SET ${variable} = '${setting}'"
                assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"))
                def rewritten = sql(query)
                quickTest(tag + "_" + index, query, true)
                sql "SET enable_spm_rewrite=false"
                assertEquals(sql(query), rewritten)
                sql "SET enable_spm_rewrite=true"
            }
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }
    try {
        verify("zone", "SELECT * FROM (VALUES (from_unixtime(0))) d", "time_zone",
                ["+00:00", "+08:00"], ["from_unixtime"])
        verify("locale", "SELECT * REPLACE(upper(dayname(DATE '2024-01-01')) AS k) FROM spm_session_value_t",
                "lc_time_names", ["en_US", "fr_FR"], ["dayname"])
        verify("month", "SELECT * REPLACE(monthname(DATE '2024-01-01') AS k) FROM spm_session_value_t",
                "lc_time_names", ["en_US", "fr_FR"], ["monthname"])
        verify("complex_zone", "SELECT * FROM (VALUES (from_unixtime(1 + 2), " +
                "unix_timestamp(DATE '2024-01-01'), " +
                "uuid_v7_to_datetime(to_uuid_or_zero('00000000-0000-7000-8000-000000000000')))) d",
                "time_zone", ["+00:00", "+08:00"], ["from_unixtime", "unix_timestamp", "uuid_v7_to_datetime"])
        verify("zone_cast", "SELECT * FROM (VALUES (CAST(CAST('1970-01-01 00:00:00+00:00' " +
                "AS TIMESTAMPTZ) AS DATETIME(6)))) d", "time_zone", ["+00:00", "+08:00"], ["cast"])
        verify("epoch", "SELECT * FROM (VALUES (from_second(0), from_millisecond(1), from_microsecond(1)," +
                " hour_from_unixtime(0))) d", "time_zone", ["+00:00", "+08:00"],
                ["from_second", "from_millisecond", "from_microsecond", "hour_from_unixtime"])
    } finally {
        sql "SET time_zone = '${oldZone}'"
        sql "SET lc_time_names = '${oldLocale}'"
    }
}
