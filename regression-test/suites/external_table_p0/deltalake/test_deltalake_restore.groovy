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

suite("test_deltalake_restore", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_restore", "m6_restore")
    sql "drop table if exists events"
    sql "create table events (id int) properties ('delta.enableChangeDataFeed'='true')"
    qt_empty 'alter table events execute ReStOrE ("VeRsIoN"="0")'
    sql "insert into events values (1),(2)"
    def timestamp = sql('''select millisecond_timestamp(cast(timestamp as datetimev2(6)))
                           from `events$history` where version=1''')[0][0]
    sql "insert overwrite table events values (3)"
    def result = sql('alter table events execute restore ("version"="1")')
    assertEquals(1, result.size())
    assertEquals(6, result[0].size())
    assertTrue(result[0][2] > 0 && result[0][3] > 0)
    assertEquals(result[0][0], result[0][5])
    order_qt_restored "select * from events"
    order_qt_old "select * from events for version as of 2"
    qt_changes """select id, _change_type from table_changes('table'='delta_restore.m6_restore.events',
                  'start_version'='3','end_version'='3') order by id"""
    def noop = sql('alter table events execute restore ("version"="3")')
    assertEquals(result[0].take(2), noop[0].take(2))
    assertTrue(noop[0].drop(2).every { it == 0 })
    qt_history 'select version,operation,readVersion from `events$history` order by version'
    sql "alter table events add column x int"
    sql """alter table events execute restore ("timestamp"="${timestamp}")"""
    order_qt_schema "select * from events"
    test {
        sql 'alter table events execute restore ("version"="99")'
        exception "exceeds latest version"
    }
    qt_after 'select max(version) from `events$history`'
    support.withSpark("m6_restore") { reference, actions ->
        def commit = actions("events", 3L)
        assertTrue(commit.every { !it.cdc })
        def info = commit.find { it.commitInfo }.commitInfo
        assertEquals("RESTORE", info.operation)
        assertEquals(6, info.operationMetrics.size())
        assertTrue(info.txnId != null)
        assertSparkDorisResultEquals(reference("select * from delta.`${support.warehouse}/m6_restore/events` order by id"),
                sql("select * from events order by id"))
    }
}
