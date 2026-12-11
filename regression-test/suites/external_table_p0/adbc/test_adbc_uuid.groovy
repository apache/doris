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

suite("test_adbc_uuid", "p0,external") {
    String thirdparty = System.getenv("DORIS_THIRDPARTY") ?: new File(context.config.suitePath)
            .getParentFile().getParentFile().toPath().resolve("thirdparty").toString()
    String driver = context.config.otherConfigs.get("adbcDriverPath") ?:
            "${thirdparty}/installed/lib64/libadbc_driver_flightsql.so"
    if (!new File(driver).canRead()) {
        logger.info("SKIPPED test_adbc_uuid: install the Flight SQL ADBC driver")
        return
    }
    sql "CREATE DATABASE IF NOT EXISTS internal.uuid_adbc_db"
    sql "DROP TABLE IF EXISTS internal.uuid_adbc_db.uuid_source"
    sql """CREATE TABLE internal.uuid_adbc_db.uuid_source
        (id INT, u UUID, a ARRAY<UUID>, s STRUCT<u:UUID>, m MAP<STRING,UUID>)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO internal.uuid_adbc_db.uuid_source VALUES
        (1, '00112233-4455-6677-8899-aabbccddeeff',
            ['00112233-4455-6677-8899-aabbccddeeff',NULL],
            named_struct('u','00112233-4455-6677-8899-aabbccddeeff'),
            map('first','00112233-4455-6677-8899-aabbccddeeff')),
        (2, 'fedcba98-7654-3210-8123-456789abcdef', [], named_struct('u',NULL), map()),
        (3, '00000000-0000-0000-0000-000000000000', [NULL],
            named_struct('u','ffffffff-ffff-ffff-ffff-ffffffffffff'), map('missing',NULL)),
        (4, NULL, NULL, NULL, NULL)"""
    String arrowPort = (sql "SHOW FRONTENDS")[0][6]
    for (String mode : ["required", "disabled"]) {
        sql "DROP CATALOG IF EXISTS uuid_adbc_${mode}"
        sql """CREATE CATALOG uuid_adbc_${mode} PROPERTIES(
            'type'='adbc', 'driver_url'='${driver}', 'sql_dialect'='doris',
            'uri'='grpc://127.0.0.1:${arrowPort}', 'user'='${context.config.jdbcUser}',
            'password'='${context.config.jdbcPassword}', 'partitioned_read'='${mode}')"""
        String source = "uuid_adbc_${mode}.uuid_adbc_db.uuid_source"
        "qt_desc_${mode}" "DESC ${source}"
        "qt_values_${mode}" "SELECT id,u,a,s,m FROM ${source} ORDER BY id"
        "qt_filter_${mode}" """SELECT id,u FROM ${source}
            WHERE u >= CAST('80000000-0000-0000-0000-000000000000' AS UUID) ORDER BY id LIMIT 1"""
        // UUID-to-text comparison must run before a source UUID comparator can coerce compact text.
        "qt_text_ne_${mode}" """SELECT id,u FROM ${source}
            WHERE CAST(u AS STRING) <> '00112233445566778899aabbccddeeff' ORDER BY id"""
        "qt_text_ne_limit_${mode}" """SELECT id FROM ${source}
            WHERE CAST(u AS STRING) <> '00112233445566778899aabbccddeeff' ORDER BY id LIMIT 1"""
        "qt_text_not_in_${mode}" """SELECT id FROM ${source}
            WHERE CAST(u AS STRING) NOT IN ('00112233445566778899aabbccddeeff') ORDER BY id"""
        "qt_text_or_${mode}" """SELECT id FROM ${source}
            WHERE CAST(u AS STRING) <> '00112233445566778899aabbccddeeff' OR id = 4 ORDER BY id"""
        // Compare two independent transports so a generated baseline cannot bless a byte-order bug.
        assertEquals((sql "SELECT id,u,a,s,m FROM internal.uuid_adbc_db.uuid_source ORDER BY id").toString(),
                (sql "SELECT id,u,a,s,m FROM ${source} ORDER BY id").toString())
    }
    sql "DROP TABLE IF EXISTS internal.uuid_adbc_db.uuid_pair"
    sql """CREATE TABLE internal.uuid_adbc_db.uuid_pair (id INT, u UUID, v UUID)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO internal.uuid_adbc_db.uuid_pair VALUES
        (1, 'ffffffff-0000-1000-8000-000000000000', '00000000-ffff-1fff-8000-ffffffffffff')"""
    sql "DROP CATALOG IF EXISTS uuid_adbc_ansi"
    sql """CREATE CATALOG uuid_adbc_ansi PROPERTIES(
        'type'='adbc', 'driver_url'='${driver}', 'sql_dialect'='ansi',
        'uri'='grpc://127.0.0.1:${arrowPort}', 'user'='${context.config.jdbcUser}',
        'password'='${context.config.jdbcPassword}', 'partitioned_read'='disabled')"""
    String range = "SELECT id FROM uuid_adbc_ansi.uuid_adbc_db.uuid_pair WHERE id > 0 AND u > v LIMIT 1"
    explain {
        sql(range)
        check { String plan ->
            String query = plan.readLines().find { it.trim().startsWith("QUERY: ") }
            assertNotNull(query)
            assertTrue(query.contains('"id" > 0'), query)
            assertFalse(query.contains('"u" > "v"'), query)
            assertFalse(query.contains("LIMIT"), query)
            return true
        }
    }
    qt_doris_uuid_range """SELECT id FROM uuid_adbc_disabled.uuid_adbc_db.uuid_pair
        WHERE id > 0 AND u > v ORDER BY id LIMIT 1"""
}
