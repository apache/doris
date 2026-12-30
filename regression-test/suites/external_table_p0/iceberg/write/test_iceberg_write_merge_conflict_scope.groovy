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

suite("test_iceberg_write_merge_conflict_scope",
        "p0,external,iceberg,external_docker,external_docker_iceberg,nonConcurrent") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }

    String catalogName = "test_iceberg_write_merge_conflict_scope"
    String dbName = "iceberg_merge_conflict_scope_db"
    String source = "internal.${dbName}.merge_source"
    String target = "${catalogName}.${dbName}.merge_target"
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")

    sql """create database if not exists internal.${dbName}"""
    sql """drop table if exists ${source}"""
    sql """
        create table ${source} (id int, part int, v int)
        duplicate key(id) distributed by hash(id) buckets 1
        properties ("replication_num" = "1")
    """
    sql """insert into ${source} values (1, 10, 100)"""
    sql """drop catalog if exists ${catalogName}"""
    sql """
        create catalog ${catalogName} properties (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${externalEnvIp}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
            "s3.region" = "us-east-1",
            "meta.cache.iceberg.table.ttl-second" = "0",
            "meta.cache.iceberg.schema.ttl-second" = "0"
        )
    """
    sql """create database if not exists ${catalogName}.${dbName}"""

    def resetTarget = { String isolation ->
        sql """drop table if exists ${target}"""
        sql """
            create table ${target} (id int not null, part int, v int)
            partition by list (part) ()
            properties (
                "format-version" = "2",
                "write.merge.mode" = "merge-on-read",
                "write.merge.isolation-level" = "${isolation}"
            )
        """
        sql """insert into ${target} values (0, 0, 0)"""
    }
    def merge = { String input, String restriction ->
        """merge into ${target} t using ${input} s
           on t.id = s.id ${restriction}
           when matched then update set v = s.v
           when not matched then insert (id, part, v) values (s.id, s.part, s.v)"""
    }
    String mergeA = merge(source, "")
    String mergeB = merge("(select 1 as id, 20 as part, 200 as v)", "")
    String rows = "select id, part, v from ${target} order by id, part"

    // Both serial orders preserve the first writer's partition and the last writer's value.
    resetTarget("serializable")
    sql mergeA
    sql mergeB
    qt_serial_ab rows
    resetTarget("serializable")
    sql mergeB
    sql mergeA
    qt_serial_ba rows

    // Only A reads an internal table. Its coordinator is registered after snapshot binding.
    // Hold its source scan until the constant-source B has committed against the same snapshot.
    def interleave = { String statement, boolean expectConflict ->
        String point = "NewOlapScanner::_init_tablet_reader_params.block"
        def worker
        try {
            GetDebugPoint().enableDebugPointForAllBEs(point, [timeout: "90"])
            worker = thread("iceberg-merge-a") {
                if (expectConflict) {
                    test {
                        sql statement
                        exception "Found conflicting files"
                    }
                } else {
                    sql statement
                }
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
            while (!(sql_return_maparray("show proc '/current_queries'")).any {
                it.Statement.contains(source)
            }) {
                if (worker.isDone()) {
                    worker.get()
                    throw new AssertionError("MERGE A finished before its source scan was released")
                }
                if (System.nanoTime() >= deadline) {
                    throw new AssertionError("MERGE A did not reach execution")
                }
                sleep(100)
            }
            sql mergeB
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs(point)
        }
        worker.get(60, TimeUnit.SECONDS)
    }

    resetTarget("serializable")
    interleave(mergeA, true)
    qt_conflict rows
    sql mergeA
    qt_retry rows

    // Keep the same writers and vary only whether the target condition includes partition 20.
    resetTarget("serializable")
    interleave(merge(source, "and t.part < 25"), true)
    qt_overlapping rows

    resetTarget("serializable")
    interleave(merge(source, "and t.part < 15"), false)
    qt_disjoint rows

    resetTarget("snapshot")
    interleave(mergeA, false)
    qt_snapshot rows
}
