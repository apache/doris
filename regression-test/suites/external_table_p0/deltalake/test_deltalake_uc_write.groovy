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

suite("test_deltalake_uc_write", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeUcTest"))) {
        return
    }
    String uri = context.config.otherConfigs.get("deltalakeUcUri")
    String warehouse = context.config.otherConfigs.get("deltalakeUcWriteExternalLocation")
            ?: context.config.otherConfigs.get("deltalakeWarehouse")
    sql "drop catalog if exists delta_uc_write"
    sql """create catalog delta_uc_write properties (
        'type'='deltalake', 'deltalake.catalog.type'='uc',
        'deltalake.uc.uri'='${uri}', 'deltalake.uc.catalog'='doris_delta'
    )"""
    sql "create database if not exists delta_uc_write.write_p0"
    sql "use delta_uc_write.write_p0"

    sql "drop table if exists managed_rows"
    sql "drop table if exists copied_rows"
    sql "drop table if exists failed_copy"
    sql "drop table if exists external_rows"
    sql "create table managed_rows (id int, label string, p int) partition by list(p) ()"
    sql "insert into managed_rows values (1, 'a', 1), (2, 'b', 2)"
    sql "insert overwrite table managed_rows partition (p=1) values (3, 'c')"
    sql "alter table managed_rows add column extra int null"
    order_qt_managed_rows "select id,label,p,extra from managed_rows"
    sql "create table copied_rows as select id,label from managed_rows"
    order_qt_copied_rows "select id,label from copied_rows"
    test {
        sql """create table failed_copy as select id, assert_true(id < 0, 'UC CTAS failure') as checked
               from managed_rows"""
        check { result, ex, startTime, endTime ->
            assert ex != null
            assert ex.toString().contains("UC CTAS failure")
            assert ex.toString().contains(". CTAS cleanup:")
            assert ex.toString().contains("was skipped because Unity Catalog")
        }
    }
    order_qt_failed_copy "show tables like 'failed_copy'"
    qt_failed_copy_rows "select count(*) from failed_copy"

    String externalPath = warehouse + "/" + UUID.randomUUID()
    sql """create table external_rows (id int) properties ('location'='${externalPath}')"""
    sql "insert into external_rows values (7), (8)"
    order_qt_external_rows "select id from external_rows"
    sql "drop table external_rows"
    order_qt_external_unregistered "show tables like 'external_rows'"
    sql "drop table copied_rows"
    sql "drop table managed_rows"
    sql "drop table failed_copy"
    sql "drop database delta_uc_write.write_p0"
    order_qt_schema_removed "show databases from delta_uc_write like 'write_p0'"
}
