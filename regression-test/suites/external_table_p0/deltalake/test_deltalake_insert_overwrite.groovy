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

suite("test_deltalake_insert_overwrite", "p0,external") {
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
    sql "drop catalog if exists delta_overwrite"
    sql """create catalog delta_overwrite properties ('type'='deltalake', 'warehouse'='${warehouse}',
           'enable.mapping.varbinary'='true', 'enable.mapping.timestamp_tz'='true' ${storage})"""
    sql "create database if not exists delta_overwrite.m33_overwrite"
    sql "use delta_overwrite.m33_overwrite"

    sql "drop table if exists ordinary"
    sql "create table ordinary (id int)"
    sql "insert into ordinary values (1), (2)"
    sql "insert overwrite table ordinary values (3)"
    order_qt_whole "select id from ordinary"
    sql "set deltalake_partition_overwrite_mode = 'dynamic'"
    sql "insert overwrite table ordinary select 4 where false"
    qt_whole_empty "select count(*) from ordinary"

    sql "drop table if exists by_part"
    sql "create table by_part (id int, p1 string, p2 int) partition by list(p1, p2) ()"
    sql """insert into by_part values (1, 'a/b%', 1), (2, 'a/b%', 2), (3, 'other', 2), (4, null, 1)"""
    explain {
        sql "insert overwrite table by_part partition(p1='a/b%') values (5, 1)"
        contains "DELTA LAKE OVERWRITE STATIC_PARTITION"
    }
    sql "insert overwrite table by_part partition(p1='a/b%', p2=1) values (5)"
    order_qt_static_full "select * from by_part"
    sql "insert overwrite table by_part partition(p1='a/b%') values (6, 3)"
    order_qt_static_partial "select * from by_part"
    sql "insert overwrite table by_part partition(p1='', p2=1) values (7)"
    order_qt_empty_string "select * from by_part"
    sql "insert overwrite table by_part partition(p1=null) select 8, 2 where false"
    order_qt_static_null_empty "select * from by_part"

    sql "insert overwrite table by_part values (9, 'a/b%', 3), (10, 'new', 4)"
    order_qt_dynamic "select * from by_part"
    qt_dynamic_version_before 'select max(version) from `by_part$history`'
    sql "insert overwrite table by_part select 11, 'other', 2 where false"
    qt_dynamic_version_after 'select max(version) from `by_part$history`'
    order_qt_dynamic_empty "select * from by_part"
    sql "set deltalake_partition_overwrite_mode = 'static'"
    sql "insert overwrite table by_part values (12, 'whole', 1)"
    order_qt_partitioned_whole "select * from by_part"
    sql "insert overwrite table by_part select 13, 'whole', 1 where false"
    qt_partitioned_whole_empty "select count(*) from by_part"

    for (String mode in ["name", "id"]) {
        String table = "mapped_" + mode
        sql "drop table if exists ${table}"
        sql """create table ${table} (id int, p decimal(8,2)) partition by list(p) ()
               properties ('delta.columnMapping.mode'='${mode}')"""
        sql "insert into ${table} values (1, 1.50), (2, 2.00)"
        sql "insert overwrite table ${table} partition(p=1.5) values (3)"
        "order_qt_mapping_${mode}"("select * from ${table}")
    }

    sql "drop table if exists append_only"
    sql "create table append_only (id int) properties ('delta.appendOnly'='true')"
    test {
        sql "insert overwrite table append_only select 1 where false"
        exception "delta.appendOnly=true"
    }
    sql "insert into append_only values (1)"
    test {
        sql "insert overwrite table append_only values (2)"
        exception "delta.appendOnly=true"
    }
    order_qt_append_only "select id from append_only"
}
