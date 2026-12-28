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

suite("test_iceberg_write_partition_rollover",
        "p0,external,iceberg,external_docker,external_docker_iceberg") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test")
        return
    }

    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    sql """drop catalog if exists iceberg_partition_rollover_catalog"""
    sql """
        create catalog iceberg_partition_rollover_catalog properties (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${externalEnvIp}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
            "s3.region" = "us-east-1"
        )
    """
    sql """switch iceberg_partition_rollover_catalog"""
    sql """create database if not exists iceberg_partition_rollover_db"""
    sql """use iceberg_partition_rollover_db"""

    // The Parquet and ORC headers already exceed one byte. Each block contains
    // repeated keys for two interleaved string partitions, including a short last block.
    sql """set parallel_pipeline_task_num = 1"""
    sql """set batch_size = 32"""
    sql """set iceberg_write_target_file_size_bytes = 1"""
    for (String fileFormat : ["parquet", "orc"]) {
        sql """drop table if exists rollover_${fileFormat}"""
        sql """
            create table rollover_${fileFormat} (id bigint, p string)
            partition by list (p) ()
            properties ("format-version" = "2", "write.format.default" = "${fileFormat}")
        """
        sql """
            insert into rollover_${fileFormat}
            select number, if(number % 2 = 0, 'even', 'odd') from numbers("number" = "68")
        """
        "order_qt_${fileFormat}_rows" """
            select p, array_sort(collect_list(id)) from rollover_${fileFormat} group by p
        """
        "qt_${fileFormat}_files" """
            select sum(record_count), sum(if(record_count = 0, 1, 0))
            from rollover_${fileFormat}\$files
        """
    }
}
