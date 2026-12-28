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

suite("test_iceberg_write_transform_partitions", "p0,external") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test.")
        return
    }

    String catalog_name = "test_iceberg_write_transform_partitions"
    String db_name = "transform_partition_db"
    String rest_port = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minio_port = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    sql """drop catalog if exists ${catalog_name}"""
    sql """
    CREATE CATALOG ${catalog_name} PROPERTIES (
        'type'='iceberg',
        'iceberg.catalog.type'='rest',
        'uri' = 'http://${externalEnvIp}:${rest_port}',
        "s3.access_key" = "admin",
        "s3.secret_key" = "password",
        "s3.endpoint" = "http://${externalEnvIp}:${minio_port}",
        "s3.region" = "us-east-1"
    );"""

    sql """switch ${catalog_name}"""
    sql """use ${db_name}"""

    // The catalog must not publish a table after discarding partition bounds.
    def rejected = "explicit_part_" + UUID.randomUUID().toString().replace("-", "")
    ["LIST(dt) (PARTITION p1 VALUES IN ('2026-01-01'))",
     "RANGE(dt) (PARTITION p1 VALUES LESS THAN ('2026-01-02'))"].each { definition ->
        test {
            sql """CREATE TABLE ${rejected} (id INT, dt DATE NOT NULL)
                   PARTITION BY ${definition}"""
            exception "Iceberg does not support explicit partition definitions"
        }
        // A failed CREATE skips normal cache invalidation. Check a fresh remote table list.
        sql "REFRESH DATABASE ${catalog_name}.${db_name}"
        assertEquals([], sql("SHOW TABLES LIKE '${rejected}'"))
    }

    // While we currently cannot reset the table data, we can only test whether the INSERT statements execute successfully
    def test_write_transform_partitions = { String table ->
        sql """ insert into ${table}_copy select * from ${table}; """
        sql """ insert into ${table}_copy select * from ${table}_copy limit 50; """
        sql """ insert into ${table}_copy select * from ${table}_copy limit 50; """
    }

    try {
        sql """ set time_zone = 'Asia/Shanghai'; """
        test_write_transform_partitions("bucket_int_4");
        test_write_transform_partitions("bucket_bigint_4");
        test_write_transform_partitions("bucket_string_4");
        test_write_transform_partitions("bucket_date_4");
        test_write_transform_partitions("bucket_timestamp_4");
        test_write_transform_partitions("bucket_timestamp_ntz_4");
        test_write_transform_partitions("bucket_decimal_4");
        test_write_transform_partitions("bucket_binary_4");
        test_write_transform_partitions("truncate_string_3");
        test_write_transform_partitions("truncate_binary_4");
        test_write_transform_partitions("truncate_int_10");
        test_write_transform_partitions("truncate_bigint_100");
        test_write_transform_partitions("truncate_decimal_10");
        
        // Time transform partitions (day/year/month/hour)
        test_write_transform_partitions("day_partitioned");
        test_write_transform_partitions("year_partitioned");
        test_write_transform_partitions("month_partitioned");
        test_write_transform_partitions("hour_partitioned");
    } finally {
        sql """ unset variable time_zone; """
    }
}
