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

suite("test_paimon_timestamp_ns", "p0,external,paimon,nonConcurrent") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        return
    }
    String host = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String catalog = "test_paimon_timestamp_ns"
    def zone = sql("SELECT @@time_zone")[0][0]
    // Read the deprecated option by its stable name; SHOW VARIABLES prefixes its display name.
    def scanner = sql("SELECT @@enable_file_scanner_v2")[0][0]
    def jni = sql("SHOW VARIABLES LIKE 'force_jni_scanner'")[0][1]
    def saved = ["enable_paimon_rust_reader", "enable_paimon_rust_writer", "enable_profile"].collectEntries {
        [(it): sql("SELECT @@${it}")[0][0]]
    }
    try {
        sql "SET enable_profile=true"
        sql "SET enable_paimon_rust_reader=false"
        def profiles = new ProfileAction(context)
        def checkReader = { String reader ->
            def queryId = sql("SELECT last_query_id()")[0][0].toString()
            def required = ["FileScannerV2", "Profile Completion State: COMPLETE"]
            if (reader == "parquet" || reader == "orc") {
                required.add(reader == "parquet" ? "ParquetReader" : "OrcReader")
            }
            if (reader == "rust") {
                required.add("PaimonRustReader")
            }
            if (reader == "jni") {
                required.add("PaimonJniReadBatchCalls")
            }
            String profile = profiles.getProfile(queryId, required)
            assertEquals(reader == "rust", profile.contains("PaimonRustReader"), profile)
            assertEquals(reader == "jni", profile.contains("PaimonJniReadBatchCalls"), profile)
            return profile
        }
        sql "DROP CATALOG IF EXISTS ${catalog}"
        sql """CREATE CATALOG ${catalog} PROPERTIES (
            'paimon.allow-unsafe-writes' = 'true',
            "type"="paimon", "paimon.catalog.type"="filesystem", "warehouse"="s3://warehouse/wh",
            "s3.endpoint"="http://${host}:${minioPort}", "s3.access_key"="admin",
            "s3.secret_key"="password", "s3.region"="us-east-1", "s3.path.style.access"="true")"""
        sql "SWITCH ${catalog}"
        sql "CREATE DATABASE IF NOT EXISTS timestamp_ns_roundtrip"
        sql "USE timestamp_ns_roundtrip"
        for (String format : ["parquet", "orc"]) {
            for (boolean primaryKey : [false, true]) {
                String table = "ns_${format}_${primaryKey}"
                String key = primaryKey ? ', "primary-key"="id", "bucket"="1"' : ', "bucket"="-1"'
                sql "DROP TABLE IF EXISTS ${table}"
                sql """CREATE TABLE ${table} (id INT NOT NULL, ts TIMESTAMP_NS,
                    items ARRAY<TIMESTAMP_NS>, detail STRUCT<t:TIMESTAMP_NS>, entries MAP<STRING,TIMESTAMP_NS>)
                    ENGINE=paimon PROPERTIES ("file.format"="${format}" ${key})"""
                sql "SET time_zone='Asia/Shanghai'"
                sql """INSERT INTO ${table} VALUES
                    (1, '2024-01-02 03:04:05.123456789', ['2024-01-02 03:04:05.123456789', NULL],
                        named_struct('t', CAST('1969-12-31 23:59:58.999999999' AS TIMESTAMP_NS)),
                        map('x', CAST('1970-01-01 00:00:00.000000001' AS TIMESTAMP_NS))),
                    (2, '2024-01-02 03:04:05.123456788', [], NULL, map()),
                    (3, '1969-12-31 23:59:58.999999999', NULL, NULL, NULL),
                    (4, '1970-01-01 00:00:00.000000001', NULL, NULL, NULL),
                    (5, NULL, NULL, NULL, NULL),
                    (6, '1677-09-21 00:12:43.145224192', NULL, NULL, NULL),
                    (7, '2262-04-11 23:47:16.854775807', NULL, NULL, NULL)"""
                "qt_${table}_schema" "DESC ${table}"
                for (boolean v2 : [false, true]) {
                    sql "SET enable_file_scanner_v2=${v2}"
                    for (boolean forceJni : [false, true]) {
                        sql "SET force_jni_scanner=${forceJni}"
                        for (String sessionZone : ["UTC", "Asia/Shanghai"]) {
                            sql "SET time_zone='${sessionZone}'"
                            String tag = "${table}_${v2}_${forceJni}_${sessionZone.replace('/', '_')}"
                            "qt_${tag}_values" "SELECT * FROM ${table} ORDER BY id"
                            // Filter-only high-precision columns also require lossless materialization.
                            "qt_${tag}_eq" """SELECT id FROM ${table}
                                WHERE ts=CAST('2024-01-02 03:04:05.123456789' AS TIMESTAMP_NS) ORDER BY id"""
                            "qt_${tag}_nested" """SELECT id FROM ${table} WHERE
                                items[1]=CAST('2024-01-02 03:04:05.123456789' AS TIMESTAMP_NS) ORDER BY id"""
                            "qt_${tag}_aggregate" "SELECT min(ts), max(ts), count(DISTINCT ts) FROM ${table}"
                        }
                    }
                }
                if (!primaryKey) {
                    sql "SET enable_file_scanner_v2=true"
                    sql "SET force_jni_scanner=false"
                    def nativeRows = sql("SELECT * FROM ${table} ORDER BY id")
                    checkReader(format)
                    sql "SET force_jni_scanner=true"
                    def jniRows = sql("SELECT * FROM ${table} ORDER BY id")
                    checkReader("jni")
                    assertEquals(jniRows, nativeRows)
                    sql "SET force_jni_scanner=false"
                    // A safe partition conjunct can prune files. A mixed OR must retain both branches.
                    sql "DROP TABLE IF EXISTS ${table}_part"
                    sql """CREATE TABLE ${table}_part (id INT, ts TIMESTAMP_NS, part INT)
                        ENGINE=paimon PARTITION BY (part) ()
                        PROPERTIES ("file.format"="${format}", "bucket"="-1")"""
                    sql "INSERT INTO ${table}_part SELECT id, ts, id % 2 FROM ${table}"
                    String first = "CAST('2024-01-02 03:04:05.123456789' AS TIMESTAMP_NS)"
                    String below = "CAST('2024-01-02 03:04:05.123456788' AS TIMESTAMP_NS)"
                    def checkFilter = { String predicate ->
                        // Evaluate the reference as a projection so pruning cannot hide a matching row.
                        def expected = sql("""SELECT IF(${predicate}, id, NULL)
                            FROM (SELECT id, ts, id % 2 AS part FROM ${table}) src ORDER BY id""").findAll { it[0] != null }
                        def actual = sql("SELECT id FROM ${table}_part WHERE ${predicate} ORDER BY id")
                        assertEquals(expected, actual)
                    }
                    checkFilter("part = 1 AND ts IN (${first}, ${below})")
                    checkFilter("part = 0 OR ts = ${first}")
                    checkFilter("part = 0 AND ts >= ${below} AND ts < ${first}")
                    checkFilter("ts NOT IN (${first}, ${below})")
                    checkFilter("part = 1 AND ts IS NULL")
                    // Native reads must retain physical metadata, including after filtering.
                    def metadata = sql("""SELECT id, CAST(ts AS STRING), __paimon_file_path, __paimon_row_index
                        FROM ${table} ORDER BY id""")
                    "qt_${table}_metadata" """SELECT id, CAST(ts AS STRING),
                        __paimon_file_path IS NOT NULL, __paimon_row_index >= 0 FROM ${table} ORDER BY id"""
                    "qt_${table}_metadata_unique" """SELECT COUNT(*) FROM
                        (SELECT DISTINCT __paimon_file_path, __paimon_row_index FROM ${table}) positions"""
                    assertEquals([metadata[0]], sql("""SELECT id, CAST(ts AS STRING),
                        __paimon_file_path, __paimon_row_index FROM ${table}
                        WHERE ts=CAST('2024-01-02 03:04:05.123456789' AS TIMESTAMP_NS)"""))
                }
                sql "DROP TABLE IF EXISTS ${table}_copy"
                sql """CREATE TABLE ${table}_copy PROPERTIES ("file.format"="${format}")
                    AS SELECT * FROM ${table}"""
                "qt_${table}_copy" "SELECT * FROM ${table}_copy ORDER BY id"
                if (primaryKey) {
                    sql """INSERT INTO ${table} VALUES (1, '2024-01-02 03:04:05.123456790', NULL, NULL, NULL)"""
                    "qt_${table}_upsert" "SELECT id, ts FROM ${table} ORDER BY id"
                    // An early filter must not resurrect a superseded primary-key value.
                    sql "SET force_jni_scanner=false"
                    assertTrue(sql("""SELECT id FROM ${table}
                        WHERE ts=CAST('2024-01-02 03:04:05.123456789' AS TIMESTAMP_NS)""").isEmpty())
                }
            }
        }
        sql "SET enable_paimon_rust_writer=false"
        String negative = "CAST('1969-12-31 23:59:59.999999999' AS TIMESTAMP_NS)"
        String positive = "CAST('1970-01-01 00:00:00.000000001' AS TIMESTAMP_NS)"
        sql "SET enable_paimon_rust_reader=true"
        for (String format : ["row", "orc"]) {
            // Stay outside ORC-645. Row also exercises a signed sub-millisecond remainder.
            String before = format == "row" ? negative : "CAST('1969-12-31 23:59:58.999999999' AS TIMESTAMP_NS)"
            String table = "ns_rust_${format}"
            sql "DROP TABLE IF EXISTS ${table}"
            sql """CREATE TABLE ${table} (id INT, ts TIMESTAMP_NS) ENGINE=paimon
                PROPERTIES ("file.format"="${format}", "metadata.stats-mode"="full", "bucket"="-1")"""
            sql """INSERT INTO ${table} VALUES (1,${before}),
                (2,'1970-01-01 00:00:00.000000000'), (3,${positive}),
                (4,'1970-01-01 00:00:00.000000002'), (5,NULL)"""
            // Enabling Rust alone preserves native ORC priority. Exercise the Rust decoder separately.
            assertEquals([[3]], sql("SELECT id FROM ${table} WHERE ts=${positive}"))
            checkReader(format == "orc" ? "orc" : "rust")
            try (def point = paimonRustReaderPoint(catalog)) {
                for (String predicate : ["TRUE", "ts = ${before}", "ts >= ${before} AND ts < ${positive}",
                        "ts IN (${before}, ${positive})", "ts NOT IN (${before}, ${positive})", "ts IS NULL"]) {
                    // A projection keeps the reference independent of WHERE pushdown.
                    sql "SET force_jni_scanner=true"
                    def expected = sql("""SELECT IF(${predicate},id,NULL), CAST(ts AS STRING)
                            FROM ${table} ORDER BY id""").findAll { it[0] != null }
                    sql "SET force_jni_scanner=false"
                    def actual = sql("SELECT id, CAST(ts AS STRING) FROM ${table} WHERE ${predicate} ORDER BY id")
                    String profile = checkReader("rust")
                    if (predicate == "ts = ${before}") {
                        // Correct residual results alone cannot prove the Rust reader got the predicate.
                        assertTrue((profile =~ /RustPredicatesApplied:\s*[1-9]/).find(), profile)
                    }
                    assertEquals(expected, actual)
                }
                // The timestamp is needed only by the predicate, never by the output projection.
                assertEquals([[3]], sql("SELECT id FROM ${table} WHERE ts=${positive}"))
                assertTrue((checkReader("rust") =~ /RustPredicatesApplied:\s*[1-9]/).find())
            }
        }
        // Round-trip a signed sub-millisecond value through Java INT96 and the native reader.
        sql "SET enable_paimon_rust_reader=false"
        sql "DROP TABLE IF EXISTS ns_int96"
        sql """CREATE TABLE ns_int96 (id INT, ts TIMESTAMP_NS) ENGINE=paimon
            PROPERTIES ("file.format"="parquet", "bucket"="-1")"""
        sql "INSERT INTO ns_int96 SELECT id, ts FROM ns_rust_row"
        def fromRow = sql("SELECT id, CAST(ts AS STRING) FROM ns_rust_row ORDER BY id")
        def fromParquet = sql("SELECT id, CAST(ts AS STRING) FROM ns_int96 ORDER BY id")
        checkReader("parquet")
        assertEquals(fromRow, fromParquet)
        assertEquals([fromRow[0]], sql("""SELECT id, CAST(ts AS STRING) FROM ns_int96
            WHERE ts=${negative} ORDER BY id"""))
        // Neither Java INT96 nor ORC with statistics disabled proves the signed nanosecond
        // bounds needed by the Rust decoder. Keep both filter-only scans on the native reader.
        sql "SET enable_paimon_rust_reader=true"
        sql "DROP TABLE IF EXISTS ns_no_stats"
        sql """CREATE TABLE ns_no_stats (id INT, ts TIMESTAMP_NS) ENGINE=paimon
            PROPERTIES ("file.format"="orc", "metadata.stats-mode"="none", "bucket"="-1")"""
        sql "INSERT INTO ns_no_stats SELECT id, ts FROM ns_rust_orc"
        try (def point = paimonRustReaderPoint(catalog)) {
            assertEquals([[1]], sql("SELECT id FROM ns_int96 WHERE ts=${negative}"))
            checkReader("parquet")
            assertEquals([[3]], sql("SELECT id FROM ns_no_stats WHERE ts=${positive}"))
            checkReader("orc")
        }
        sql "DROP TABLE ns_no_stats"
        sql "DROP TABLE ns_int96"
        sql "DROP TABLE ns_rust_row"
        sql "DROP TABLE ns_rust_orc"

        // The last write wins for id 2, but id 1 keeps its earlier, higher sequence.
        // Reading only the payload still needs all nine digits of the hidden sort key.
        sql "SET time_zone='UTC'"
        sql "DROP TABLE IF EXISTS ns_sequence"
        sql """CREATE TABLE ns_sequence (id INT NOT NULL, seq TIMESTAMP_NS, payload INT)
            ENGINE=paimon PROPERTIES ("primary-key"="id", "bucket"="1", "sequence.field"="seq",
                "file.format"="row", "write-only"="true")"""
        String higher = "CAST('2024-01-02 03:04:05.123456789' AS TIMESTAMP_NS)"
        String lower = "CAST('2024-01-02 03:04:05.123456788' AS TIMESTAMP_NS)"
        sql "INSERT INTO ns_sequence VALUES (1,${higher},11), (2,${lower},21)"
        def snapshot = sql("SELECT MAX(snapshot_id) FROM ns_sequence\$snapshots")[0][0]
        sql "INSERT INTO ns_sequence VALUES (1,${lower},12), (2,${higher},22)"
        for (boolean force : [false, true]) {
            sql "SET force_jni_scanner=${force}"
            assertEquals([[1, 11], [2, 22]], sql("SELECT id, payload FROM ns_sequence ORDER BY id"))
            checkReader(force ? "jni" : "rust")
            assertTrue(sql("SELECT id FROM ns_sequence WHERE seq=${lower}").isEmpty())
            assertEquals([[2, 21]], sql("""SELECT id, payload FROM ns_sequence FOR VERSION AS OF ${snapshot}
                WHERE seq=${lower}"""))
        }
        sql "DROP TABLE ns_sequence"

        // Adjacent keys must stay distinct across commits, even when the query omits the key.
        sql "SET force_jni_scanner=false"
        sql "DROP TABLE IF EXISTS ns_keys"
        sql """CREATE TABLE ns_keys (ts TIMESTAMP_NS NOT NULL, payload INT)
            ENGINE=paimon PROPERTIES ("primary-key"="ts", "bucket"="1", "file.format"="row", "write-only"="true")"""
        sql "INSERT INTO ns_keys VALUES (${higher},11), (${lower},21)"
        sql "INSERT INTO ns_keys VALUES (${higher},12), ('2024-01-02 03:04:05.123456787',22)"
        assertEquals([[12], [21], [22]], sql("SELECT payload FROM ns_keys ORDER BY payload"))
        checkReader("rust")
        assertEquals([[21]], sql("SELECT payload FROM ns_keys WHERE ts=${lower}"))
        assertEquals([[22], [21], [12]], sql("SELECT payload FROM ns_keys ORDER BY ts"))
        sql "DROP TABLE ns_keys"

        // The two instants display the same local hour at the DST fall-back. Neither the
        // neighboring wall clocks nor the map keys may absorb the instant's offset or scale.
        sql "SET enable_paimon_rust_reader=false"
        String second = "CAST('1970-01-01 00:00:00.000000002' AS TIMESTAMP_NS)"
        for (String format : ["parquet", "orc"]) {
            sql "SET time_zone='UTC'"
            String table = "ns_clocks_${format}"
            sql "DROP TABLE IF EXISTS ${table}"
            sql """CREATE TABLE ${table} (id INT, ts TIMESTAMP_NS, dt DATETIME(6), tz TIMESTAMPTZ(6),
                    m MAP<TIMESTAMP_NS,INT>) ENGINE=paimon PROPERTIES ("file.format"="${format}", "bucket"="-1")"""
            sql """INSERT INTO ${table} VALUES (1, ${higher}, '2024-11-03 01:30:00.123456',
                '2024-11-03 05:30:00.123456+00:00', map(${positive},1,${second},2))"""
            sql "ALTER TABLE ${table} ADD COLUMN extra TIMESTAMP_NS"
            sql """INSERT INTO ${table} VALUES (2, ${lower}, '2024-11-03 01:30:00.123456',
                '2024-11-03 06:30:00.123456+00:00', map(${positive},2,${second},1), ${higher})"""
            sql "SET time_zone='America/New_York'"
            String query = """SELECT id, CAST(ts AS STRING), CAST(dt AS STRING), CAST(tz AS STRING),
                CAST(extra AS STRING), element_at(m,${second}) FROM ${table} ORDER BY id"""
            def expected = [[1, "2024-01-02 03:04:05.123456789", "2024-11-03 01:30:00.123456",
                             "2024-11-03 01:30:00.123456-04:00", null, 2],
                            [2, "2024-01-02 03:04:05.123456788", "2024-11-03 01:30:00.123456",
                             "2024-11-03 01:30:00.123456-05:00", "2024-01-02 03:04:05.123456789", 1]]
            assertEquals(expected, sql(query))
            checkReader(format)
            sql "SET force_jni_scanner=true"
            assertEquals(expected, sql(query))
            sql "SET force_jni_scanner=false"
            assertEquals([[1]], sql("SELECT id FROM ${table} WHERE extra IS NULL AND element_at(m,${second})=2"))
            assertEquals([[2]], sql("SELECT id FROM ${table} WHERE ts=${lower} AND extra=${higher}"))
            sql "DROP TABLE ${table}"
        }
    } finally {
        saved.each { name, value -> sql "SET ${name}='${value}'" }
        sql "SET time_zone='${zone}'"
        sql "SET enable_file_scanner_v2=${scanner}"
        sql "SET force_jni_scanner=${jni}"
        sql "SWITCH internal"
    }
}
