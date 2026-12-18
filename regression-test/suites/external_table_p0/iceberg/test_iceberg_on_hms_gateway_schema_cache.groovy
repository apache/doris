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

// An iceberg table stored in HMS is reachable through a dedicated iceberg catalog ('type'='iceberg',
// 'iceberg.catalog.type'='hms') and through a Hive catalog ('type'='hms'), which serves it with its embedded iceberg
// connector. In both, meta.cache.iceberg.table.* also decides how long the table's schema stays cached: a ttl of 0,
// enable=false or capacity=0 makes DESC read the latest schema, even when schema.cache.ttl-second is set, and a
// positive ttl is the schema's expiry when schema.cache.ttl-second is not set. The Hive catalog used to ignore these
// settings for the schema of its iceberg tables and kept it for the catalog's schema TTL, 24 hours by default.
//
// The table is changed through the dedicated catalog. The Hive catalogs below never receive an invalidation for that
// ALTER, so for them it is an external schema change, as one made by Spark would be.
suite("test_iceberg_on_hms_gateway_schema_cache", "p0,external") {
    String enabled = context.config.otherConfigs.get("enableHiveTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable hive test.")
        return
    }

    String hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    String hdfsPort = context.config.otherConfigs.get("hive3HdfsPort")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String common = """
        'hive.metastore.uris' = 'thrift://${externalEnvIp}:${hmsPort}',
        'fs.defaultFS' = 'hdfs://${externalEnvIp}:${hdfsPort}'
    """

    sql """drop catalog if exists test_iceberg_on_hms_schema_cache_iceberg"""
    sql """create catalog test_iceberg_on_hms_schema_cache_iceberg properties (
        'type'='iceberg', 'iceberg.catalog.type'='hms', ${common})"""

    Map<String, String> gateways = [
            "test_iceberg_on_hms_schema_cache_ttl0"         : "'meta.cache.iceberg.table.ttl-second' = '0'",
            "test_iceberg_on_hms_schema_cache_disabled"     : "'meta.cache.iceberg.table.enable' = 'false'",
            "test_iceberg_on_hms_schema_cache_capacity0"    : "'meta.cache.iceberg.table.capacity' = '0'",
            "test_iceberg_on_hms_schema_cache_ttl0_explicit":
                    "'meta.cache.iceberg.table.ttl-second' = '0', 'schema.cache.ttl-second' = '86400'",
            "test_iceberg_on_hms_schema_cache_ttl5"         : "'meta.cache.iceberg.table.ttl-second' = '5'"]
    gateways.each { catalogName, cacheProperties ->
        sql """drop catalog if exists ${catalogName}"""
        sql """create catalog ${catalogName} properties ('type'='hms', ${common}, ${cacheProperties})"""
    }

    sql """switch test_iceberg_on_hms_schema_cache_iceberg"""
    sql """create database if not exists test_iceberg_on_hms_schema_cache_db"""
    sql """use test_iceberg_on_hms_schema_cache_db"""
    sql """drop table if exists iceberg_schema_cache"""
    sql """create table iceberg_schema_cache (id INT, name STRING)"""

    // DESC of the table through one of the Hive catalogs above.
    def descThrough = { String catalogName ->
        return "desc ${catalogName}.test_iceberg_on_hms_schema_cache_db.iceberg_schema_cache".toString()
    }

    // Load the schema in every Hive catalog, then change it outside them.
    gateways.keySet().each { catalogName -> sql(descThrough(catalogName)) }
    sql """alter table iceberg_schema_cache add column score BIGINT"""

    // The schema is not kept: DESC shows the new column at once.
    qt_ttl0 descThrough("test_iceberg_on_hms_schema_cache_ttl0")
    qt_disabled descThrough("test_iceberg_on_hms_schema_cache_disabled")
    qt_capacity0 descThrough("test_iceberg_on_hms_schema_cache_capacity0")
    qt_ttl0_explicit descThrough("test_iceberg_on_hms_schema_cache_ttl0_explicit")

    // A positive ttl is the schema's expiry: 5 seconds after its last use, DESC loads the new column.
    sleep(7000)
    qt_ttl5 descThrough("test_iceberg_on_hms_schema_cache_ttl5")

    // The table is still shown as a table of the Hive catalog.
    sql """switch test_iceberg_on_hms_schema_cache_ttl0"""
    sql """use test_iceberg_on_hms_schema_cache_db"""
    qt_show_create """show create table iceberg_schema_cache"""
}
