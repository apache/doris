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

suite("test_deltalake_insert", "p0,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    String warehouse = context.config.otherConfigs.get("deltalakeWarehouse") ?: "s3a://delta/warehouse"
    String storage = ""
    if (warehouse.startsWith("s3:") || warehouse.startsWith("s3a:")) {
        String host = context.config.otherConfigs.get("externalEnvIp")
        String port = context.config.otherConfigs.get("deltalakeMinioPort")
        storage = """, 's3.endpoint'='http://${host}:${port}', 's3.region'='us-east-1',
                      's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true'"""
    }
    sql "drop catalog if exists delta_insert"
    sql """create catalog delta_insert properties ('type'='deltalake', 'warehouse'='${warehouse}',
           'enable.mapping.varbinary'='true', 'enable.mapping.timestamp_tz'='true' ${storage})"""
    sql "create database if not exists delta_insert.m32_insert"
    sql "use delta_insert.m32_insert"

    sql "set time_zone='UTC'"
    sql "drop table if exists ordinary"
    sql """create table ordinary (
        id int not null, payload varbinary, price decimal(12,2), wall datetimev2(6), instant timestamptz(6),
        nested struct<leaf:int, arr:array<int>>, tags map<string,int>, v variant
    )"""
    sql """insert into ordinary values
        (1, cast('ABC' as varbinary), -12.34, '1969-12-31 23:59:59.123456', '1969-12-31 23:59:59.123456+00:00',
         named_struct('leaf', 7, 'arr', array(1, 2)), map('x', 9), cast(cast('{"ok":true}' as json) as variant)),
        (2, null, 8.00, '2024-01-01 00:00:00.000001', '2024-01-01 00:00:00.000001+00:00', null, null, null)"""
    order_qt_rows """select id, hex(payload), price, wall, instant, struct_element(nested, 'leaf'),
                      element_at(tags, 'x'), cast(v['ok'] as boolean) from ordinary"""
    order_qt_submillis """select id from ordinary where wall='1969-12-31 23:59:59.123456'
                         or instant='2024-01-01 00:00:00.000001+00:00'"""
    test {
        sql "insert into ordinary(id) values (null)"
        exception "NULL"
    }
    order_qt_not_null "select id from ordinary"

    sql "drop table if exists paths"
    sql """create table paths (id int, p string, t datetimev2(6)) partition by list(p, t) ()"""
    sql """insert into paths values (1, 'a/b%', '2024-01-01 12:13:14.123456'),
          (2, '', '2024-01-01 12:13:14.123456'), (3, null, null)"""
    sql """insert into paths partition(p='x : y', t='2024-01-01 00:00:00.000001') values (4)"""
    sql """insert into paths partition(p='', t='1969-12-31 23:59:59.123456') values (5)"""
    order_qt_paths "select id, p, t from paths"

    for (String mode : ["name", "id"]) {
        sql "drop table if exists mapped_${mode}"
        sql """create table mapped_${mode} (id int, items array<struct<x:int>>, attrs map<string,struct<x:int>>, p string)
               partition by list(p) () properties ('delta.columnMapping.mode'='${mode}')"""
        sql """insert into mapped_${mode} values (1, array(named_struct('x', 7)), map('key', named_struct('x', 11)), 'a/b%'),
               (2, null, null, '')"""
        "order_qt_mapping_${mode}"("""select id, struct_element(element_at(items, 1), 'x'),
                    struct_element(element_at(attrs, 'key'), 'x'), p from mapped_${mode}""")
    }
}
