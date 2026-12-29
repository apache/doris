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

suite("test_deltalake_vacuum", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_vacuum", "m6_vacuum")

    sql "drop table if exists vac_events"
    sql """create table vac_events (id int, v string)
           properties ('delta.enableDeletionVectors'='true', 'delta.enableChangeDataFeed'='true')"""
    sql "insert into vac_events values (1, 'a'), (2, 'b'), (3, 'c')"
    sql "insert overwrite table vac_events values (10, 'x'), (20, 'y')"

    test {
        sql 'alter table vac_events execute vacuum("retain_hours"="24")'
        exception "168-hour safety threshold"
    }

    // Default 168h retention protects recently overwritten v1 files: dry_run returns 0 rows with 2 columns.
    def protectedDry = sql('alter table vac_events execute vacuum("dry_run"="true")')
    assertEquals(0, protectedDry.size())

    // Sleep briefly so v1 overwritten file mtimes strictly precede the 0-hour cutoff.
    sleep(1500)

    def zeroDry = sql('alter table vac_events execute vacuum("retain_hours"="0", "retention_check_enabled"="false", "dry_run"="true")')
    assertTrue(zeroDry.size() >= 1)
    assertEquals(2, zeroDry[0].size())

    // Before actual VACUUM, historical v1 is still readable.
    assertEquals([[1, 'a'], [2, 'b'], [3, 'c']],
            sql("select id, v from vac_events for version as of 1 order by id"))

    def fullRes = sql('alter table vac_events execute vacuum("retain_hours"="0", "retention_check_enabled"="false", "mode"="FULL")')
    assertEquals(1, fullRes.size())
    assertEquals(4, fullRes[0].size())
    assertEquals(zeroDry.size() as long, fullRes[0][1] as long)
    assertTrue((fullRes[0][2] as long) > 0L)

    // Current snapshot remains intact while vacuumed v1 fails RESTORE pre-check cleanly without advancing log version.
    assertEquals([[10, 'x'], [20, 'y']], sql("select id, v from vac_events order by id"))
    long versionBefore = sql('select max(version) from `vac_events$history`')[0][0] as long
    test {
        sql 'alter table vac_events execute restore("version"="1")'
        exception "missing files, possibly deleted by VACUUM"
    }
    assertEquals(versionBefore, sql('select max(version) from `vac_events$history`')[0][0] as long)

    // Subsequent removal cleaned via LITE mode using _last_vacuum_info written by FULL.
    sql "insert overwrite table vac_events values (100, 'z')"
    sleep(1500)
    def liteRes = sql('alter table vac_events execute vacuum("retain_hours"="0", "retention_check_enabled"="false", "mode"="LITE")')
    assertEquals(1, liteRes.size())
    assertTrue((liteRes[0][1] as long) >= 1L)
    assertEquals([[100, 'z']], sql("select id, v from vac_events order by id"))

    support.withSpark("m6_vacuum") { reference, actions ->
        assertSparkDorisResultEquals(
                reference("select id, v from delta.`${support.warehouse}/m6_vacuum/vac_events` order by id"),
                sql("select id, v from vac_events order by id"))
    }
}
