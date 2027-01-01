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

suite("test_iceberg_write_partition_routing_wide",
        "p0,external,iceberg,external_docker,external_docker_iceberg") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test")
        return
    }

    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    sql """drop catalog if exists iceberg_partition_routing_wide_catalog"""
    sql """
        create catalog iceberg_partition_routing_wide_catalog properties (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${externalEnvIp}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
            "s3.region" = "us-east-1"
        )
    """
    sql """switch iceberg_partition_routing_wide_catalog"""
    sql """create database if not exists iceberg_partition_routing_wide_db"""
    sql """use iceberg_partition_routing_wide_db"""

    // A wide partition key must never route on a prefix. Only field 17 differs, beyond the 16 inline fields.
    sql """drop table if exists routing_wide_key"""
    sql """
        create table routing_wide_key (
            id int, a int, b int, c int, d int, e int, f int, g int, h int,
            i int, j int, k int, l int, m int, n int, o int, r int, p int, tail int
        ) partition by list (a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, r, p, tail) ()
        properties ("write.format.default" = "parquet")
    """
    sql """
        insert into routing_wide_key values
        (1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 7, 18),
        (2, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, null, 18),
        (3, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 0, 18),
        (4, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 7, 18),
        (5, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, null, 18)
    """
    qt_wide_rows """
        select p, array_sort(collect_list(id)) from routing_wide_key group by p order by p
    """
    qt_wide_partitions """
        select substring_index(substring_index(file_path, '/', -3), '/', 2) as partition_suffix,
               sum(record_count)
        from routing_wide_key\$files group by 1 order by 1
    """
}
