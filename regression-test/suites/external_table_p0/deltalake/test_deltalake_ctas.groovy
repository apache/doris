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

import java.util.concurrent.TimeUnit

suite("test_deltalake_ctas", "p0,external") {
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
    sql "drop catalog if exists delta_ctas"
    sql """create catalog delta_ctas properties ('type'='deltalake', 'warehouse'='${warehouse}',
           'enable.mapping.varbinary'='true', 'enable.mapping.timestamp_tz'='true' ${storage})"""
    sql "create database if not exists delta_ctas.m32_ctas"
    sql "use delta_ctas.m32_ctas"

    sql "set time_zone='UTC'"
    sql "drop table if exists src"
    sql "drop table if exists copied"
    sql "drop table if exists empty_copy"
    sql "drop table if exists failed_copy"
    sql "drop table if exists shared_copy"
    sql "create table src (id int, p string)"
    sql "insert into src values (1, 'a/b%'), (2, 'two')"
    sql """create table copied partition by list(p) () properties ('delta.columnMapping.mode'='name')
           as select id, p, cast(p as varbinary) as payload, named_struct('leaf', id) as nested,
                     cast('2024-01-01 00:00:00.000001' as datetimev2(6)) as wall,
                     cast('1969-12-31 23:59:59.123456+00:00' as timestamptz(6)) as instant
              from src"""
    order_qt_copied """select id, p, hex(payload), struct_element(nested, 'leaf'), wall, instant from copied"""
    sql "create table empty_copy as select id from src where id < 0"
    qt_empty_copy "select count(*) from empty_copy"

    test {
        sql """create table failed_copy as select id, assert_true(id < 0, 'Delta CTAS failure') as checked
               from src"""
        exception "Delta CTAS failure"
    }
    if (warehouse.startsWith("hdfs:") || warehouse.startsWith("s3:") || warehouse.startsWith("s3a:")) {
        // These filesystems retain a readable empty v0 when conditional cleanup is unavailable.
        order_qt_failed_copy "select id from failed_copy"
    } else {
        order_qt_failed_copy "show tables like 'failed_copy'"
    }
    sql """create table if not exists src as select id, assert_true(id < 0, 'existing target') as checked from src"""
    order_qt_existing_target "select id, p from src"

    // A second connection commits after this CTAS has created its table but before the SELECT fails.
    def failingCtas = thread("failing-delta-ctas") {
        test {
            sql """create table delta_ctas.m32_ctas.shared_copy as
                   select id, assert_true(sleep(cast(id + 5 as int)) = 1, 'late Delta CTAS failure') as checked
                   from delta_ctas.m32_ctas.src where id = 1"""
            exception "late Delta CTAS failure"
        }
    }
    awaitUntil(30, 0.1) { !sql("show tables like 'shared_copy'").isEmpty() }
    sql "insert into shared_copy (id, checked) values (8842, true)"
    failingCtas.get(90, TimeUnit.SECONDS)
    order_qt_other_writer "select id, checked from shared_copy"
}
