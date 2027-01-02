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
    String aliasCatalog = catalogName + "_alias"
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
    [catalogName, aliasCatalog].each { name ->
        sql """drop catalog if exists ${name}"""
        sql """
            create catalog ${name} properties (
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
    }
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
    // Hold its source scan until the second writer has committed against the same snapshot.
    def interleave = { String statement, String concurrent, String conflict ->
        String point = "NewOlapScanner::_init_tablet_reader_params.block"
        def worker
        try {
            GetDebugPoint().enableDebugPointForAllBEs(point, [timeout: "90"])
            worker = thread("iceberg-writer-a") {
                if (conflict) {
                    test {
                        sql statement
                        exception conflict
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
                    throw new AssertionError("Writer A finished before its source scan was released")
                }
                if (System.nanoTime() >= deadline) {
                    throw new AssertionError("Writer A did not reach execution")
                }
                sleep(100)
            }
            sql concurrent
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs(point)
        }
        worker.get(60, TimeUnit.SECONDS)
    }

    resetTarget("serializable")
    interleave(mergeA, mergeB, "Found conflicting files")
    qt_conflict rows
    sql mergeA
    qt_retry rows

    // Keep the same writers and vary only whether the target condition includes partition 20.
    resetTarget("serializable")
    interleave(merge(source, "and t.part < 25"), mergeB, "Found conflicting files")
    qt_overlapping rows

    resetTarget("serializable")
    interleave(merge(source, "and t.part < 15"), mergeB, null)
    qt_disjoint rows

    resetTarget("snapshot")
    interleave(mergeA, mergeB, null)
    qt_snapshot rows

    // The two catalog names share a warehouse. A reads part 20 to update 10, B does the reverse.
    String aliasTarget = "${aliasCatalog}.${dbName}.merge_target"
    def updateFrom = { String input, int part ->
        """merge into ${target} t using (${input}) s
           on t.id = s.id and t.part = ${part}
           when matched then update set v = s.v + 1"""
    }
    def guardedRead = { String table ->
        """select i.id, i.v from ${table} i join ${source} g on i.id = g.id where i.part = 20"""
    }
    String updateA = updateFrom(guardedRead(aliasTarget), 10)
    String updateB = updateFrom("select id, v from ${aliasTarget} where part = 10", 20)
    resetTarget("serializable")
    sql """insert into ${target} values (1, 10, 0), (1, 20, 0)"""
    interleave(updateA, updateB, "Found conflicting files")
    qt_alias_conflict rows
    sql updateA
    qt_alias_retry rows

    // A different physical source still permits disjoint target writes across catalogs.
    String independent = "${aliasCatalog}.${dbName}.independent_source"
    sql """drop table if exists ${independent}"""
    sql """create table ${independent} (id int, part int, v int) partition by list (part) ()"""
    sql """insert into ${independent} values (1, 20, 7)"""
    interleave(updateFrom(guardedRead(independent), 10), updateB, null)
    qt_independent_source rows

    // A source that does not read the target leaves the DELETE WHERE partition restriction intact.
    String usingDelete = """delete from ${target} t using ${source} g where t.id = g.id and t.part = 10"""
    resetTarget("serializable")
    sql """insert into ${target} values (1, 10, 0)"""
    interleave(usingDelete, "insert into ${target} values (1, 20, 7)", null)
    qt_using_disjoint rows
    sql """insert into ${target} values (1, 10, 0)"""
    interleave(usingDelete, "insert into ${target} values (1, 10, 1)", "Found conflicting files")
    qt_using_overlap """select id, part, v from ${target} order by id, part, v"""

    String decimals = "${catalogName}.${dbName}.decimal_target"
    sql """drop table if exists ${decimals}"""
    sql """create table ${decimals} (id int, part decimal(9, 2))
           partition by list (part) () properties ("format-version" = "2", "write.delete.mode" = "merge-on-read")"""
    sql """insert into ${decimals} values (1, 10.25)"""
    String decimalDelete = """delete from ${decimals} t using ${source} g where t.id = g.id and t.part = 10.25"""
    interleave(decimalDelete, "insert into ${decimals} values (1, 20.25)", null)
    qt_decimal_disjoint """select id, part from ${decimals} order by id, part"""

    // Reading partitions through the alias also depends on rows outside the target condition.
    resetTarget("serializable")
    sql """insert into ${target} values (1, 10, 0)"""
    def partitions = { String table ->
        """select g.id, p.v from ${source} g cross join (
        select cast(count(*) as int) v from partition_values(
            "catalog" = "${aliasCatalog}", "database" = "${dbName}", "table" = "${table}")
        where part = 20) p"""
    }
    interleave(updateFrom(partitions("merge_target"), 10), "insert into ${target} values (1, 20, 1)",
            "Found conflicting files")
    qt_partition_source rows
    interleave(updateFrom(partitions("independent_source"), 10), "insert into ${target} values (1, 30, 1)", null)
    qt_independent_partitions rows

    // A and B choose the first live row. A must re-evaluate the LIMIT after B removes it.
    String deletes = "${catalogName}.${dbName}.delete_target"
    def resetDeletes = { String isolation ->
        sql """drop table if exists ${deletes}"""
        sql """
            create table ${deletes} (id int not null, v int) properties (
                "format-version" = "2", "write.delete.mode" = "merge-on-read",
                "write.delete.isolation-level" = "${isolation}", "write.update.mode" = "merge-on-read"
            )
        """
        sql """insert into ${deletes} values (1, 0), (2, 0), (3, 0)"""
    }
    resetDeletes("serializable")
    String limited = """delete from ${deletes} a using ${source} g
                        where a.id >= g.id order by a.id limit 1"""
    interleave(limited, "delete from ${deletes} order by id limit 1", "Found new conflicting delete files")
    qt_delete_conflict """select id from ${deletes} order by id"""
    sql limited
    qt_delete_retry """select id from ${deletes} order by id"""

    // Count distinct coordinators. Two identical statements must both bind the old snapshot.
    def pauseDeletes = { String table, List statements, List expected, Closure whilePaused ->
        String point = "RowLevelDmlCommand.delete_before_commit"
        def writers = []
        try {
            GetDebugPoint().enableDebugPointForAllFEs(point, [value: table, timeout: "90"])
            statements.eachWithIndex { statement, index ->
                writers << thread("iceberg-delete-${index}") {
                    if (expected.size() == 1) {
                        test {
                            sql statement
                            if (expected[0] == "1") {
                                result([[1]])
                            } else {
                                exception expected[0]
                            }
                        }
                        return
                    }
                    // Either writer can win. Match the exact error and check both JDBC update counts.
                    def outcome
                    test {
                        sql statement
                        check { result, ex, start, end ->
                            if (ex != null && !ex.message.contains("Found new conflicting delete files")) {
                                throw ex
                            }
                            outcome = ex == null ? result[0][0].toString() : "conflict"
                        }
                    }
                    return outcome
                }
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
            while (true) {
                def active = sql_return_maparray("show proc '/current_queries'")
                if (statements.countBy { it }.every { statement, count ->
                    active.findAll { it.Statement.contains(statement) }*.QueryId.toSet().size() == count
                }) {
                    break
                }
                writers.findAll { it.isDone() }.each {
                    it.get()
                    throw new AssertionError("DELETE completed before the commit barrier")
                }
                if (System.nanoTime() >= deadline) {
                    throw new AssertionError("DELETE did not reach execution")
                }
                sleep(100)
            }
            whilePaused()
        } finally {
            GetDebugPoint().disableDebugPointForAllFEs(point)
        }
        def outcomes = writers.collect { it.get(60, TimeUnit.SECONDS) }
        if (writers.size() > 1 && outcomes.sort() != expected) {
            throw new AssertionError("Concurrent DELETE results: ${outcomes}, expected ${expected}")
        }
    }

    String first = "delete from ${deletes} where id = 1"
    String second = "delete from ${deletes} where id = 2"
    resetDeletes("serializable")
    pauseDeletes("delete_target", [first, second], ["1", "1"]) {}
    qt_independent_deletes """select id from ${deletes} order by id"""

    resetDeletes("snapshot")
    pauseDeletes("delete_target", [first], ["Found new conflicting delete files"]) {
        sql """update ${deletes} set v = 9 where id = 1"""
    }
    qt_update_before_delete """select id, v from ${deletes} order by id"""

    // The same position cannot count as a successful delete twice.
    resetDeletes("serializable")
    pauseDeletes("delete_target", [first, first], ["1", "conflict"]) {}
    order_qt_retry_deleted_position first
    qt_same_position """select id from ${deletes} order by id"""

    // Keep a second row in each file so DELETE must select individual positions.
    def scopedDeletes = [
        """delete from ${target} t using ${source} g, ${source} h
           where t.id = g.id and g.id = h.id and t.part = 10""",
        "delete from ${target} where part = 10 order by id limit 1",
        "delete from ${target} where part <=> 10 and id = 1"
    ]
    scopedDeletes.each { statement ->
        resetTarget("serializable")
        sql """insert into ${target} values (1, 10, 1), (2, 10, 2)"""
        pauseDeletes("merge_target", [statement.toString()], ["1"]) {
            sql """insert into ${target} values (1, 20, 7)"""
        }
        qt_disjoint_delete rows
        sql """insert into ${target} values (1, 10, 1), (3, 10, 3)"""
        pauseDeletes("merge_target", [statement.toString()], ["Found conflicting files"]) {
            sql """insert into ${target} values (1, 10, 9)"""
        }
        qt_overlapping_delete """select id, part, v from ${target} order by id, part, v"""
    }
}
