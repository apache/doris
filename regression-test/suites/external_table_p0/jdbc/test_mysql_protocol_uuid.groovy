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

suite("test_mysql_protocol_uuid", "p0,external") {
    String endpoint = getS3Endpoint()
    String bucket = getS3BucketName()
    String driver = context.config.otherConfigs.get("mysqlUuidDriverUrl") ?:
            "https://${bucket}.${endpoint}/regression/jdbc_driver/mysql-connector-j-8.4.0.jar"
    sql "CREATE DATABASE IF NOT EXISTS internal.uuid_jdbc_db"
    sql "DROP TABLE IF EXISTS internal.uuid_jdbc_db.uuid_source"
    sql """CREATE TABLE internal.uuid_jdbc_db.uuid_source
        (id INT, u UUID, a ARRAY<UUID>, nested ARRAY<ARRAY<UUID>>, deep ARRAY<ARRAY<ARRAY<UUID>>>)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO internal.uuid_jdbc_db.uuid_source VALUES
        (1,'00112233-4455-6677-8899-aabbccddeeff',
            ['00112233-4455-6677-8899-aabbccddeeff',NULL],
            [['fedcba98-7654-3210-8123-456789abcdef',NULL],NULL,[]],
            [[['fedcba98-7654-3210-8123-456789abcdef',NULL],NULL,[]],NULL,[]]),
        (2,'fedcba98-7654-3210-8123-456789abcdef',[],[],[]),
        (3,'00000000-0000-0000-0000-000000000000',[NULL],[[NULL]],[[[NULL]]]),
        (4,NULL,NULL,NULL,NULL)"""
    sql "DROP CATALOG IF EXISTS uuid_mysql_protocol"
    sql """CREATE CATALOG uuid_mysql_protocol PROPERTIES(
        'type'='jdbc', 'jdbc_url'='${context.config.catalogJdbcUrl}',
        'user'='${context.config.jdbcUser}', 'password'='${context.config.jdbcPassword}',
        'driver_url'='${driver}', 'driver_class'='com.mysql.cj.jdbc.Driver')"""
    qt_desc "DESC uuid_mysql_protocol.uuid_jdbc_db.uuid_source"
    qt_values "SELECT id,u,a,nested,deep FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_source ORDER BY id"
    sql "DROP TABLE IF EXISTS internal.uuid_jdbc_db.uuid_sink"
    sql """CREATE TABLE internal.uuid_jdbc_db.uuid_sink(id INT,u UUID)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO uuid_mysql_protocol.uuid_jdbc_db.uuid_sink
        SELECT id,u FROM internal.uuid_jdbc_db.uuid_source"""
    qt_written "SELECT id,u FROM internal.uuid_jdbc_db.uuid_sink ORDER BY id"
    qt_range """SELECT id,u FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_source
        WHERE u >= CAST('80000000-0000-0000-0000-000000000000' AS UUID) ORDER BY id LIMIT 1"""
    // Dropping this cast changes compact-text comparison and can discard row 1 remotely.
    qt_text_ne """SELECT id,u FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_source
        WHERE CAST(u AS STRING) <> '00112233445566778899aabbccddeeff' ORDER BY id"""
    qt_text_ne_limit """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_source
        WHERE CAST(u AS STRING) <> '00112233445566778899aabbccddeeff' ORDER BY id LIMIT 1"""
    qt_text_not_in """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_source
        WHERE CAST(u AS STRING) NOT IN ('00112233445566778899aabbccddeeff') ORDER BY id"""
    qt_text_or """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_source
        WHERE CAST(u AS STRING) <> '00112233445566778899aabbccddeeff' OR id = 4 ORDER BY id"""
    sql "DROP TABLE IF EXISTS internal.uuid_jdbc_db.uuid_array_casts"
    sql """CREATE TABLE internal.uuid_jdbc_db.uuid_array_casts
        (id INT, a ARRAY<UUID>, s ARRAY<STRING>, nested ARRAY<ARRAY<UUID>>, text_nested ARRAY<ARRAY<STRING>>)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO internal.uuid_jdbc_db.uuid_array_casts VALUES
        (1, ['00112233-4455-6677-8899-aabbccddeeff'], ['00112233445566778899aabbccddeeff'],
            [['00112233-4455-6677-8899-aabbccddeeff']], [['00112233445566778899aabbccddeeff']]),
        (2, ['fedcba98-7654-3210-8123-456789abcdef'], ['fedcba98-7654-3210-8123-456789abcdef'],
            [['fedcba98-7654-3210-8123-456789abcdef']], [['fedcba98-7654-3210-8123-456789abcdef']]),
        (3, ['00000000-0000-0000-0000-000000000000'], ['00000000000000000000000000000000'],
            [['00000000-0000-0000-0000-000000000000']], [['00000000000000000000000000000000']]),
        (4, NULL, NULL, NULL, NULL), (5, [], [], [], []), (6, [NULL], [NULL], [[NULL]], [[NULL]])"""
    // Erasing container casts also changes UUID comparison: canonical text differs from compact text.
    qt_array_cast_oracle """SELECT id FROM internal.uuid_jdbc_db.uuid_array_casts
        WHERE CAST(a AS ARRAY<STRING>) <> s ORDER BY id"""
    qt_array_cast_ne """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_array_casts
        WHERE CAST(a AS ARRAY<STRING>) <> s ORDER BY id"""
    qt_array_cast_ne_limit """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_array_casts
        WHERE CAST(a AS ARRAY<STRING>) <> s ORDER BY id LIMIT 1"""
    qt_array_cast_ne_reversed """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_array_casts
        WHERE s <> CAST(a AS ARRAY<STRING>) ORDER BY id"""
    qt_array_cast_and """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_array_casts
        WHERE CAST(a AS ARRAY<STRING>) <> s AND id = 1 ORDER BY id"""
    qt_array_cast_or """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_array_casts
        WHERE CAST(a AS ARRAY<STRING>) <> s OR id = 4 ORDER BY id"""
    qt_nested_array_cast_ne """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_array_casts
        WHERE CAST(nested AS ARRAY<ARRAY<STRING>>) <> text_nested ORDER BY id"""
    qt_array_cast_to_uuid """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_array_casts
        WHERE CAST(s AS ARRAY<UUID>) = a ORDER BY id"""
    qt_array_cast_identity """SELECT id FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_array_casts
        WHERE CAST(a AS ARRAY<UUID>) = a ORDER BY id"""
    assertEquals((sql "SELECT id,u,a,nested,deep FROM internal.uuid_jdbc_db.uuid_source ORDER BY id").toString(),
            (sql "SELECT id,u,a,nested,deep FROM uuid_mysql_protocol.uuid_jdbc_db.uuid_source ORDER BY id").toString())
}
