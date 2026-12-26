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

suite("test_iceberg_write_timestamp_partitions", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!context.config.otherConfigs.get("enableIcebergTest")?.toString()?.equalsIgnoreCase("true")) {
        return
    }
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String endpoint = context.config.otherConfigs.get("iceberg_minio_endpoint")
            ?: "http://${externalEnvIp}:${minioPort}"
    String catalogName = "test_iceberg_write_timestamp_partitions"
    String dbName = "timestamp_partition_roundtrip"
    def previousZone = sql("SELECT @@time_zone")[0][0]
    try {
        sql "DROP CATALOG IF EXISTS ${catalogName}"
        sql """CREATE CATALOG ${catalogName} PROPERTIES (
            "type"="iceberg", "enable.mapping.timestamp_tz"="true", "iceberg.catalog.type"="rest",
            "uri"="http://${externalEnvIp}:${restPort}",
            "s3.endpoint"="${endpoint}", "s3.access_key"="admin", "s3.secret_key"="password",
            "s3.region"="us-east-1", "use_path_style"="true")"""
        sql "SWITCH ${catalogName}"
        sql "CREATE DATABASE IF NOT EXISTS ${dbName}"
        sql "USE ${dbName}"
        for (String format : ["parquet", "orc"]) {
            // Equal wall-clock times on opposite sides of a DST fold are distinct instants.
            String edge = "read_boundaries_${format}"
            sql "DROP TABLE IF EXISTS ${edge}"
            sql """CREATE TABLE ${edge} (id INT, amount DECIMAL(38, 9), instant TIMESTAMPTZ(6))
                    PROPERTIES ("format-version"="2", "write.format.default"="${format}")"""
            String high = "99999999999999999999999999999.999999999"
            String early = "2021-11-07 01:30:00-04:00"
            String late = "2021-11-07 01:30:00-05:00"
            sql "INSERT INTO ${edge} VALUES (1, '${high}', '${early}')"
            sql "INSERT INTO ${edge} VALUES (2, '99999999999999999999999999999.999999998', '${late}')"
            sql "INSERT INTO ${edge} VALUES (3, '-${high}', '1969-12-31 23:59:58.999999+00:00')"
            for (String zone : ["UTC", "America/New_York"]) {
                sql "SET time_zone='${zone}'"
                [
                    ["amount = cast('${high}' as decimal(38,9))", [1]],
                    ["cast('${high}' as decimal(38,9)) > amount", [2, 3]],
                    ["instant = cast('${early}' as timestamptz(6))", [1]],
                    ["not (instant < cast('${late}' as timestamptz(6)))", [2]],
                    ["instant < cast('1970-01-01 00:00:00+00:00' as timestamptz(6))", [3]]
                ].each { predicate, expected ->
                    String scan = "FROM ${edge} WHERE ${predicate}"
                    assertEquals(expected, sql("SELECT id ${scan} ORDER BY id").collect { it[0] as int })
                    assertEquals(expected.size(), sql("SELECT COUNT(*) ${scan}")[0][0] as int)
                }
                assertEquals([3, 1], sql("SELECT id FROM ${edge} ORDER BY instant LIMIT 2").collect { it[0] as int })
            }
            for (String transform : ["identity", "year", "month", "day", "hour", "bucket"]) {
                String table = "timestamp_${format}_${transform}"
                String expression = transform == "identity" ? "event_time"
                        : transform == "bucket" ? "bucket(16, event_time)" : "${transform}(event_time)"
                sql "DROP TABLE IF EXISTS ${table}"
                sql """CREATE TABLE ${table} (id INT, event_time TIMESTAMPTZ(6))
                    PARTITION BY LIST (${expression}) ()
                    PROPERTIES ("format-version"="2", "write.format.default"="${format}")"""
                if (format == "orc" && transform == "identity") {
                    // Reject the ORC-645 interval instead of silently aliasing a positive instant.
                    test {
                        sql "INSERT INTO ${table} VALUES (5, '1969-12-31 23:59:59.999999+00:00')"
                        exception "ORC cannot represent pre-epoch timestamp fractions"
                    }
                }
                for (String zone : ["Asia/Shanghai", "America/New_York"]) {
                    sql "SET time_zone = '${zone}'"
                    // Explicit offsets distinguish the two occurrences of 01:30 during the DST fold.
                    sql """INSERT OVERWRITE TABLE ${table} VALUES
                        (1, '2021-11-07 01:30:00.123456-04:00'),
                        (2, '2021-11-07 01:30:00.123456-05:00'),
                        (3, '1969-12-31 23:59:58.999999+00:00'), (4, NULL)"""
                    sql "SET time_zone = 'UTC'"
                    String tag = "${table}_${zone.replace('/', '_')}"
                    "order_qt_${tag}_values" "SELECT id, CAST(event_time AS STRING) FROM ${table} ORDER BY id"
                    // UNIX_TIMESTAMP clamps pre-epoch dates; compute signed microseconds in UTC instead.
                    def actualEpochs = sql("SELECT id, microseconds_diff(CAST(event_time AS DATETIMEV2(6)), "
                            + "CAST('1970-01-01 00:00:00' AS DATETIMEV2(6))) FROM ${table} ORDER BY id")
                    spark_iceberg "REFRESH TABLE demo.${dbName}.${table}"
                    assertSparkDorisResultEquals(spark_iceberg("""
                        SELECT id, unix_micros(event_time) FROM demo.${dbName}.${table} ORDER BY id
                    """), actualEpochs)
                    // Equality pruning must agree with the committed partition values, not merely a full scan.
                    "order_qt_${tag}_fold" """SELECT id FROM ${table}
                        WHERE event_time = CAST('2021-11-07 06:30:00.123456+00:00' AS TIMESTAMPTZ(6)) ORDER BY id"""
                    "order_qt_${tag}_epoch" """SELECT id FROM ${table}
                        WHERE event_time = CAST('1969-12-31 23:59:58.999999+00:00' AS TIMESTAMPTZ(6)) ORDER BY id"""
                    "order_qt_${tag}_null" "SELECT id FROM ${table} WHERE event_time IS NULL ORDER BY id"
                    if (transform == "identity") {
                        sql "SET time_zone = '${zone}'"
                        sql """INSERT OVERWRITE TABLE ${table}
                            PARTITION (event_time='2021-11-07 01:30:00.123456-05:00') SELECT 20"""
                        sql "SET time_zone = 'UTC'"
                        "order_qt_${tag}_overwrite" "SELECT id FROM ${table} ORDER BY id"
                        // Delete commits also carry partition metadata through the scan path.
                        sql "SET time_zone = 'America/New_York'"
                        sql "DELETE FROM ${table} WHERE id = 20"
                        "order_qt_${tag}_delete" "SELECT id FROM ${table} ORDER BY id"
                    }
                }
            }
        }

        // An hour transform and an identity partition must agree on instant comparisons.
        // The local clock repeats 01:30 while two rows differ by only one microsecond.
        String clock = "demo.${dbName}.clock_evolution"
        spark_iceberg_multi """
            drop table if exists ${clock};
            create table ${clock} (rid int, event_time timestamp_ltz) using iceberg
                partitioned by (hours(event_time))
                tblproperties ('format-version'='2', 'write.format.default'='parquet');
            insert into ${clock} values
                (1, timestamp '2021-11-07 01:30:00.123456-04:00'),
                (2, timestamp '2021-11-07 01:30:00.123455-05:00'),
                (3, timestamp '1969-12-31 23:59:59.999999+00:00'), (4, null);
            alter table ${clock} replace partition field hours(event_time) with event_time;
            alter table ${clock} set tblproperties ('write.format.default'='orc');
            insert into ${clock} values
                (5, timestamp '2021-11-07 01:30:00.123456-05:00'),
                (6, timestamp '2021-11-07 01:30:00.123457-05:00'), (7, null);
        """
        sql "refresh catalog ${catalogName}"
        def instants = spark_iceberg("select rid, unix_micros(event_time) from ${clock} order by rid")
        String boundary = "cast('2021-11-07 06:30:00.123456+00:00' as timestamptz(6))"
        long micros = 1636266600123456L
        ["UTC", "America/New_York", "Asia/Shanghai"].each { zone ->
            sql "set time_zone = '${zone}'"
            def expect = { String predicate, Closure keep ->
                def ids = instants.findAll { keep(it[1]) }.collect { [it[0]] }
                assertSparkDorisResultEquals(ids,
                        sql("select rid from clock_evolution where ${predicate} order by rid"))
            }
            expect("event_time = ${boundary}") { it == micros }
            expect("event_time < ${boundary}") { it != null && it < micros }
            expect("not (event_time <= ${boundary})") { it != null && it > micros }
            expect("event_time is null") { it == null }
            assertSparkDorisResultEquals(instants.findAll { it[1] != null }.sort { it[1] }.take(3)
                    .collect { [it[0]] }, sql("""
                select rid from clock_evolution where event_time is not null order by event_time limit 3
            """))
        }
    } finally {
        sql "SET time_zone = '${previousZone}'"
        sql "SWITCH internal"
    }
}
