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

package org.apache.doris.regression.stateful

import org.junit.jupiter.api.Assertions

/** HMS Hive, HMS Iceberg and Lance filesystem fixtures use the same scalar row oracle. */
class LakeTarget implements HistoryTarget<LakeHistory> {
    private final String connector
    private final String table
    private final Closure sql
    private final Closure externalWrite
    private final String setting
    private final HistoryJournal journal
    private Long version
    private List previous

    LakeTarget(String connector, String table, String format, HistoryJournal journal, Closure sql, Closure externalWrite) {
        this.connector = connector
        this.table = table
        this.sql = sql
        this.journal = journal
        this.externalWrite = externalWrite
        setting = "enable_${format}_lazy_materialization"
        String layout = connector == 'lance' ? '' : ' PARTITION BY LIST(pt) ()'
        if (connector == 'iceberg') {
            layout += " PROPERTIES ('format-version'='2','write.format.default'='$format')"
        } else if (connector == 'hive') {
            layout += " PROPERTIES ('file_format'='$format')"
        }
        sql("CREATE TABLE $table (id INT, v INT, n INT, pt INT) ENGINE=$connector$layout")
    }

    void execute(LakeHistory state, Map action, HistoryStep step) {
        if (version != null) {
            // Freeze the base values before UPDATE mutates them or DROP removes the optional column.
            previous = state.sorted().collect { it.take(4) }
        }
        if (connector == 'lance' && action.op in ['insert', 'overwrite', 'delete', 'update']) {
            journal.event([engine: 'pylance', table: table, op: action.op])
            externalWrite(table.tokenize('.').last(), action, journal)
            step.cover('pylance')
            return
        }
        switch (action.op) {
            case 'insert':
            case 'overwrite':
            case 'overwritePartition':
                def verb = action.op == 'insert' ? 'INSERT INTO' : 'INSERT OVERWRITE TABLE'
                boolean scoped = action.op == 'overwritePartition'
                String partition = scoped ? " PARTITION(pt=${action.rows[0][3]})" : ''
                String values = action.rows.collect { row ->
                    def cells = new ArrayList(row)
                    if (scoped) { cells.remove(3) }
                    '(' + cells.collect { it == null ? 'NULL' : it }.join(',') + ')'
                }.join(',')
                sql("$verb $table$partition VALUES $values")
                break
            case 'delete':
            case 'update':
                String dml = action.op == 'delete' ? "DELETE FROM $table" :
                        "UPDATE $table SET v=${action.set == null ? 'NULL' : action.set}"
                sql("$dml WHERE id=${action.id} AND pt=${action.pt}")
                break
            case 'refresh': break // verify always refreshes, including a standalone refresh step.
            case 'widen': sql("ALTER TABLE $table MODIFY COLUMN v BIGINT NULL"); break
            case 'add': sql("ALTER TABLE $table ADD COLUMN x INT NULL"); break
            case 'rename': sql("ALTER TABLE $table RENAME COLUMN x TO y"); break
            case 'drop': sql("ALTER TABLE $table DROP COLUMN ${state.columns.last()}"); break
            default: throw new IllegalArgumentException("Unknown operation $action.op")
        }
    }

    private Long currentVersion() {
        if (connector == 'iceberg') {
            def refs = sql("SELECT snapshot_id FROM $table\$refs WHERE name='main'")
            return refs ? refs[0][0] as long : null
        }
        if (connector == 'lance') {
            def match = sql("EXPLAIN SELECT id FROM $table").flatten().join('\n') =~ /lanceVersion=(\d+)/
            Assertions.assertTrue(match.find(), 'Missing Lance version')
            return match.group(1) as long
        }
        null
    }

    private void check(List pair) {
        def normalize = { rows -> rows.collect { row -> row.collect { it?.toString() } } }
        List expected = normalize(pair[1])
        List actual = normalize(sql(pair[0]))
        if (expected != actual) {
            journal.event([expected: expected, actual: actual])
            Assertions.fail("Result mismatch: ${pair[0]}")
        }
    }

    void verify(LakeHistory state, Map action, HistoryStep step) {
        step.stage = 'refresh'
        sql("REFRESH TABLE $table")
        step.stage = 'schema'
        List schema = sql("DESC $table")
        Assertions.assertEquals(state.columns, schema.collect { it[0] })
        Assertions.assertEquals(state.wide ? 'bigint' : 'int', schema[1][1].toString().toLowerCase(Locale.ROOT))
        step.stage = 'version'
        Long latest = currentVersion()
        journal.event([previousVersion: version, currentVersion: latest])
        if (connector != 'hive' && action.op in LakeHistory.WRITES) {
            Assertions.assertTrue(latest != null && latest != version, 'Write did not advance version')
        }
        def full = state.query('full', table)
        def extra = state.query(action.query ?: 'filter', table)
        [false, true].each { enabled ->
            step.stage = "session-$enabled"
            sql("SET $setting=$enabled")
            step.stage = "current-$enabled"
            check(full)
            step.stage = "query-$enabled"
            check(extra)
            if (version != null) {
                step.stage = "history-$enabled"
                check(["SELECT id,v,n,pt FROM $table FOR VERSION AS OF $version " +
                        "ORDER BY id,v NULLS FIRST,n NULLS FIRST,pt", previous])
            }
            step.cover("$setting=$enabled")
        }
        version = latest
        step.cover("$connector/${action.op}")
        step.cover(action.query ?: 'filter')
    }

    void close() { sql("DROP TABLE IF EXISTS $table") }
}
