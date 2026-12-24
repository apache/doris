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

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

suite("test_deltalake_row_change_concurrent", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    String warehouse = support.warehouse
    String db = "m5_concurrent"
    def modes = [up_same:true, up_disjoint:false, up_dv_disjoint:true, up_self:false,
                 mr_absent:true, mr_mixed:false, mr_sync:true, mr_schema:false,
                 up_cancel:true, mr_cancel:false, up_replaced:false]
    support.filesystem("delta_change_seed", db)
    for (def scenario in modes) {
        String name = scenario.key
        sql "drop table if exists ${name}"
        sql """create table ${name} (id int,n int,p string) partition by list(p) ()
                properties ('delta.enableDeletionVectors'='${scenario.value}','delta.enableChangeDataFeed'='true',
                            'delta.enableRowTracking'='true','delta.enableTypeWidening'='${name == "mr_schema"}')"""
        sql "insert into ${name} values (1,10,'a'),(2,20,'a'),(3,30,'a'),(4,40,'b')"
    }
    support.withInventory { inventory ->
        support.withSpark(db) { reference, actions ->
            support.withGlue("delta_change_race", db, warehouse, modes.keySet().toList()) { callback ->
                for (String name in modes.keySet()) {
                    String location = "${warehouse}/${db}/${name}"
                    String path = "delta.`${location}`"
                    String target = "delta_change_race.${db}.${name}"
                    String history = "delta_change_race.${db}.`${name}\$history`"
                    boolean disjoint = name.endsWith("_disjoint")
                    boolean cancel = name.endsWith("_cancel")
                    boolean replaced = name == "up_replaced"
                    boolean update = name.startsWith("up_")
                    long base = sql("select max(version) from ${history}")[0][0] as long
                    def sparkVersion = { reference("describe history ${path} limit 1")[0][0] as long }
                    assertEquals(base, sparkVersion())
                    def identity = {
                        reference("select id,_metadata.row_id,_metadata.row_commit_version from ${path} order by id")
                    }
                    def initialRows = identity()
                    def original = inventory(location)
                    String statement = "update ${target} set n=n+1,p='moved' where p='a' and id=1"
                    if (name == "up_self") {
                        statement = """update ${target} t set n=s.n from ${target} s
                                where t.p='a' and t.id=1 and s.id=4"""
                    }
                    if (!update) {
                        String merge = """merge into ${target} t using
                                (select 1 id,100 n union all select 5,50) s on t.id=s.id"""
                        statement = """${merge} when matched then update set n=s.n
                                when not matched then insert values(s.id,s.n,'c')"""
                        if (name == "mr_absent") {
                            statement = "${merge} when not matched then insert values(s.id,s.n,'c')"
                        } else if (name == "mr_sync") {
                            statement = """${merge} when not matched by source and id=2 then update set n=-n
                                    when not matched by source and id=3 then delete"""
                        } else if (name == "mr_schema") {
                            statement = """merge with schema evolution into ${target} t using
                                    (select 1 id, 'lost' own_col,cast(9000000000 as bigint) n) s
                                    on s.id=t.id when matched then update set *"""
                        }
                    }
                    String error = update ? "UPDATE conflicts with version" : "MERGE conflicts with target version"
                    if (cancel) {
                        error = "cancelled before publication"
                    } else if (replaced) {
                        error = "registration changed during UPDATE"
                    } else if (name == "up_self") {
                        error = "additional self-read"
                    }

                    // The registration check occurs after BE files close and before publication.
                    // Observe a new file and the old log head together before the second writer runs.
                    def closed = new CountDownLatch(1)
                    def release = new CountDownLatch(1)
                    def connection = new AtomicLong()
                    // mr_sync has one DV, a data file, a postimage and one combined old-image file.
                    int minimum = [mr_absent:2, mr_mixed:6, mr_cancel:6].get(name, 4)
                    callback.set({ entry ->
                        if (entry.Name == name && closed.count
                                && (inventory(location, true) - original).size() >= minimum) {
                            closed.countDown()
                            if (!release.await(60, TimeUnit.SECONDS) || replaced) {
                                entry.VersionId = "replacement"
                            }
                        }
                    })
                    def writer = thread("delta-change-${name}") {
                        connection.set(sql("select connection_id()")[0][0] as long)
                        if (disjoint) {
                            return sql(statement)[0][0]
                        }
                        test {
                            sql statement
                            exception error
                        }
                    }
                    def pending
                    try {
                        if (!closed.await(40, TimeUnit.SECONDS)) {
                            if (writer.isDone()) {
                                writer.get()
                            }
                            throw new IllegalStateException("Did not observe closed outputs for ${name}")
                        }
                        pending = inventory(location) - original
                        assertEquals(pending, inventory(location, true) - original)
                        assertTrue(pending.any { it.endsWith(".parquet") })
                        assertTrue(pending.any { it.startsWith("_change_data/") })
                        if (name == "mr_sync") {
                            def events = pending.findAll { it.startsWith("_change_data/") }.collect { file ->
                                reference("""select _change_type from parquet.`${location}/${file}`
                                        order by _change_type""").collect { it[0] }
                            }
                            assertEquals(2, events.size())
                            assertTrue(events.contains(["delete", "update_preimage"]))
                            assertTrue(events.contains(["update_postimage"]))
                            assertEquals(1, pending.count { it.endsWith(".bin") })
                        }
                        assertEquals(base, sparkVersion())
                        if (cancel) {
                            sql "kill query ${connection.get()}"
                        } else if (name == "mr_schema") {
                            reference("alter table ${path} add columns (winner string)")
                        } else if (name == "up_same") {
                            reference("update ${path} set n=101 where id=1")
                        } else if (name == "up_self") {
                            reference("update ${path} set n=404 where id=4")
                        } else if (!replaced) {
                            reference("insert into ${path} values (5,505,'b')")
                        }
                        assertEquals(cancel || replaced ? base : base+1, sparkVersion())
                        assertFalse(writer.isDone())
                        logger.info("M5_RACE ${name} base=${base} other=${sparkVersion()} pending=${pending.size()}")
                    } finally {
                        callback.set(null)
                        release.countDown()
                    }
                    def affected = writer.get(60, TimeUnit.SECONDS)
                    def current = inventory(location)
                    assertTrue(current.containsAll(original))
                    if (disjoint) {
                        assertTrue(current.containsAll(pending))
                        def info = actions(name, base+2).find { it.commitInfo }.commitInfo
                        assertEquals(affected.toString(), info.operationMetrics.numUpdatedRows)
                        assertEquals(base, info.readVersion as long)
                        def updated = identity()
                        assertEquals(initialRows.first().take(2), updated.first().take(2))
                        assertEquals(base+2, updated.first()[2] as long)
                        assertEquals(initialRows.drop(1), updated.take(4).drop(1))
                    } else if (warehouse.startsWith("file:")) {
                        assertTrue(current.intersect(pending).isEmpty())
                    } else {
                        // Glue preserves remote output files when aborting. None may be referenced by the log.
                        assertTrue(current.containsAll(pending))
                    }
                    if (!disjoint) {
                        long head = sparkVersion()
                        assertEquals(cancel || replaced ? base : base+1, head)
                        if (head > base) {
                            def log = actions(name, head)
                            assertFalse(log.any { pending.contains(it.add?.path) || pending.contains(it.cdc?.path) })
                        }
                    }
                    sql "refresh table ${target}"
                    if (name == "mr_schema") {
                        quickTest("winner_schema", """select column_name,data_type
                                from delta_change_race.information_schema.columns
                                where table_schema='${db}' and table_name='${name}' order by ordinal_position""")
                    }
                    if (cancel || replaced) {
                        quickTest("before_retry_${name}", "select max(version) from ${history}")
                        quickTest("retry_${name}", statement)
                    }
                    String rows = "select id,n,p from ${target} order by id"
                    assertSparkDorisResultEquals(reference("select id,n,p from ${path} order by id"), sql(rows))
                    quickTest("rows_${name}", rows)
                    quickTest("old_${name}", "select id,n,p from ${target} for version as of ${base} order by id")
                    quickTest("history_${name}", """select version,operation,readVersion from ${history}
                            where version>${base} order by version""")
                    if (name != "mr_schema") {
                        String columns = "id,n,p,_change_type,_commit_version"
                        String order = "order by _commit_version,id,_change_type"
                        String changes = """select ${columns} from table_changes('table'='${target}',
                                'start_version'='${base+1}') ${order}"""
                        assertSparkDorisResultEquals(reference("""select ${columns}
                                from table_changes_by_path('${location}',${base+1}) ${order}"""), sql(changes))
                        quickTest("cdf_${name}", changes)
                    }
                }
            }
        }
    }
}
