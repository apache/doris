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
    private final HistoryJournal journal
    private final String remote
    private final String format
    private final Set<Long> legacySnapshots = [] as Set
    private Long version
    private Long branchVersion
    private Long savedVersion
    private List previous

    LakeTarget(LakeHistory initial, String table, String format, HistoryJournal journal, Closure sql, Closure externalWrite) {
        this.connector = initial.connector
        this.table = table
        this.format = format
        this.sql = sql
        this.journal = journal
        this.externalWrite = externalWrite
        remote = table.substring(table.indexOf('.') + 1)
        String ddl = initial.layout?.ddl() ?: ''
        if (connector == 'hive') {
            ddl = (initial.hivePartitioned ? ' PARTITION BY LIST(pt) ()' : '') + " PROPERTIES ('file_format'='$format')"
        }
        sql("CREATE TABLE $table (id INT, v INT, n INT, pt INT) ENGINE=$connector$ddl")
    }

    private void icebergChange(IcebergLayout layout, Map action) {
        String prefix = "ALTER TABLE $table"
        switch (action.op) {
            case 'upgrade': sql("$prefix SET ('format-version'='${action.version}')"); break
            case 'setFormat': sql("$prefix SET ('write.format.default'='${action.format}')"); break
            case 'setDistribution': sql("$prefix SET ('write.distribution-mode'='${action.distribution}')"); break
            case 'setMode': sql("$prefix SET (${IcebergLayout.modes(action.mode)})"); break
            case 'setSort':
            case 'setPartition':
                String name = "history_hms.$remote"
                externalWrite("REFRESH TABLE $name")
                String change
                if (action.op == 'setSort') {
                    String order = IcebergLayout.render(action.sort)
                    change = order ? "WRITE ORDERED BY $order" : 'WRITE UNORDERED'
                } else {
                    change = action.partition == 'none' ?
                            "DROP PARTITION FIELD ${IcebergLayout.partitionField(layout.partition)}" :
                            "ADD PARTITION FIELD ${IcebergLayout.partitionField(action.partition)}"
                }
                externalWrite("ALTER TABLE $name $change")
                break
        }
    }

    private void write(LakeHistory state, Map action) {
        def columns = state.columns
        if (state.hivePartitioned) { columns = (columns - 'pt') + 'pt' }
        boolean scoped = action.op in ['insertPartition','overwritePartition'] ||
                (action.op == 'hiveInsert' && state.hivePartitioned)
        if (scoped) { columns = columns - 'pt' }
        String values = action.rows.collect { row ->
            '(' + columns.collect { key ->
                def cell = row[state.columns.indexOf(key)]
                cell == null ? 'NULL' : cell
            }.join(',') + ')'
        }.join(',')
        if (action.op == 'merge') {
            String updates = (columns - ['id','pt']).collect { "$it=s.$it" }.join(',')
            String names = columns.join(',')
            sql("MERGE INTO $table t USING (WITH src($names) AS (SELECT * FROM (VALUES $values) batch_rows) " +
                    "SELECT * FROM src) s ON t.id=s.id AND t.pt=s.pt " +
                    "WHEN MATCHED THEN UPDATE SET $updates WHEN NOT MATCHED THEN INSERT ($names) " +
                    "VALUES (${columns.collect { 's.' + it }.join(',')})")
            return
        }
        def verb = action.op in ['insert','insertPartition'] ? 'INSERT INTO' : 'INSERT OVERWRITE TABLE'
        String partition = scoped ? " PARTITION(pt=${action.rows[0][3]})" : ''
        if (action.op == 'hiveInsert') {
            externalWrite("INSERT INTO TABLE $remote$partition VALUES $values")
        } else if (action.op == 'sparkInsert') {
            externalWrite("INSERT INTO history_hms.$remote VALUES $values")
        } else {
            sql("$verb $table$partition VALUES $values")
        }
    }

    void execute(LakeHistory state, Map action, HistoryStep step) {
        if (version != null) { previous = state.sorted().collect { it.take(4) } }
        if (connector == 'lance' && action.requireRewrite) {
            // Read the same fragments separately and together before compaction removes that layout.
            step.stage = 'fragment-grouping'
            def saved = sql('SELECT @@lance_fragments_per_split')[0][0]
            try {
                def full = state.query('full', table)
                [1, 3].each { size ->
                    sql("SET lance_fragments_per_split=$size")
                    check(full)
                }
            } finally {
                sql("SET lance_fragments_per_split=$saved")
            }
            step.stage = 'execute'
        }
        if (action.op in ['createTag','checkpoint']) { savedVersion = version }
        if (connector == 'lance' && action.op in ['insert','overwrite','delete','update','deleteAll',
                                                  'merge','compact','createIndex','dropIndex','restore']) {
            def request = action
            if (action.op in ['update','delete']) { request = action + [where: RowPredicate.sql(action, 'v')] }
            if (action.op == 'restore') { request = action + [version: savedVersion] }
            externalWrite(table.tokenize('.').last(), request, journal)
            step.cover('pylance')
            return
        }
        if (action.op in LakeHistory.MUTATIONS) {
            step.cover("${action.op}/${action.predicate ?: 'key'}/${action.column ?: 'v'}")
        }
        if (IcebergLayout.FIELDS.containsKey(action.op)) {
            icebergChange(state.layout, action)
            return
        }
        if (action.op in ['sparkInsert','sparkUpdate','sparkDelete']) {
            externalWrite("REFRESH TABLE history_hms.$remote")
        }
        if (action.op in LakeHistory.WRITES) {
            write(state, action)
            return
        }
        switch (action.op) {
            case 'createBranch': sql("ALTER TABLE $table CREATE BRANCH history_branch"); break
            case 'copyToBranch':
                sql("INSERT INTO ${table}@branch(history_branch) SELECT * FROM $table WHERE pt=$action.pt")
                break
            case 'dropBranch': sql("ALTER TABLE $table DROP BRANCH history_branch"); break
            case 'copyPartition': sql("INSERT INTO $table SELECT * FROM $table WHERE pt=$action.pt"); break
            case 'dropPartition': externalWrite("ALTER TABLE $remote DROP PARTITION (pt=$action.pt)"); break
            case 'truncate': externalWrite("TRUNCATE TABLE $remote"); break
            case 'deleteAll': sql("DELETE FROM $table"); break
            case 'delete':
            case 'update':
            case 'sparkDelete':
            case 'sparkUpdate':
                boolean spark = action.op.startsWith('spark')
                String name = spark ? "history_hms.$remote" : table
                String dml = !(action.op in LakeHistory.UPDATES) ? "DELETE FROM $name" :
                        "UPDATE $name SET ${action.column ?: 'v'}=${action.set == null ? 'NULL' : action.set}"
                def executeDml = spark ? externalWrite : sql
                executeDml("$dml WHERE ${RowPredicate.sql(action, 'v')}")
                break
            case 'rejectUpdate':
                try {
                    sql("UPDATE $table SET v=1 WHERE id=${state.rows.first()[0]}")
                    Assertions.fail('Unexpected success for copy-on-write UPDATE')
                } catch (java.sql.SQLException e) {
                    if (!e.message.contains('does not support UPDATE on Iceberg copy-on-write')) { throw e }
                }
                break
            case 'read':
            case 'checkpoint':
            case 'readTag':
            case 'refresh': break
            case 'createTag': sql("ALTER TABLE $table CREATE TAG saved_state"); break
            case 'dropTag': sql("ALTER TABLE $table DROP TAG saved_state"); break
            case 'rollback': sql("ALTER TABLE $table EXECUTE rollback_to_snapshot('snapshot_id'='$savedVersion')"); break
            case 'rewriteManifests': sql("ALTER TABLE $table EXECUTE rewrite_manifests()"); break
            case 'compact': sql("ALTER TABLE $table EXECUTE rewrite_data_files('min-input-files'='2')"); break
            case 'widen': sql("ALTER TABLE $table MODIFY COLUMN v BIGINT NULL"); break
            case 'add':
                if (connector == 'hive') { externalWrite("ALTER TABLE $remote ADD COLUMNS (x INT)") }
                else { sql("ALTER TABLE $table ADD COLUMN x INT NULL") }
                break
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

    private void verifyIceberg(LakeHistory state, Map action, HistoryStep step, Long latest) {
        def layout = state.layout
        step.stage = 'iceberg-layout'
        step.cover("v$layout.version/$layout.format/$layout.partition/$layout.distribution/$layout.mode")
        if (step.index == 0 || IcebergLayout.FIELDS.containsKey(action.op)) {
            String ddl = sql("SHOW CREATE TABLE $table")[0][1].toString().toUpperCase(Locale.ROOT)
            String order = IcebergLayout.render(layout.sort, true)
            Assertions.assertTrue(order ? ddl.contains("ORDER BY ($order)") : !ddl.contains('ORDER BY ('), ddl)
            def props = ['write.format.default':layout.format, 'write.distribution-mode':layout.distribution,
                         'write.delete.mode':layout.mode, 'write.update.mode':layout.mode, 'write.merge.mode':layout.mode]
            props.each { key, value ->
                String expected = ('"' + key + '" = "' + value + '"').toUpperCase(Locale.ROOT)
                Assertions.assertTrue(ddl.contains(expected), expected)
            }
            String field = IcebergLayout.partitionField(layout.partition)
            String normalized = ddl.replace('`','').replace(' ','')
            Assertions.assertTrue(field ? normalized.contains('PARTITIONBYLIST(' + field.toUpperCase(Locale.ROOT) + ')')
                    : !normalized.contains('PARTITIONBYLIST('), ddl)
        }
        if (state.branchRows != null || action.op == 'dropBranch') {
            step.stage = 'branch-ref'
            def ref = sql("SELECT snapshot_id FROM $table\$refs WHERE name='history_branch' AND type='BRANCH'")
            if (action.op in ['createBranch','copyToBranch','dropBranch']) {
                Assertions.assertEquals(version, latest, 'Branch operation moved main')
            }
            if (action.op == 'createBranch') { branchVersion = version }
            if (action.op == 'copyToBranch') {
                Assertions.assertEquals(1, ref.size())
                Assertions.assertNotEquals(branchVersion, ref[0][0] as long)
                branchVersion = ref[0][0] as long
            }
            if (action.op == 'dropBranch') { branchVersion = null }
            Assertions.assertEquals(branchVersion == null ? [] : [[branchVersion]], ref)
        }
        if (action.requireRewrite) {
            step.stage = 'rewrite-files'
            // A successful procedure can skip small groups. Require both sides of a data rewrite.
            Assertions.assertNotEquals(version, latest)
            check(["SELECT DISTINCT status FROM $table\$entries WHERE snapshot_id=$latest " +
                   "AND struct_element(data_file,'content')=0 AND status IN (1,2) ORDER BY status", [[1],[2]]])
        }
        if (action.op == 'rejectUpdate' || action.op == 'rollback') {
            Assertions.assertEquals(action.op == 'rollback' ? savedVersion : version, latest)
        }
        if (action.op in ['createTag','dropTag','readTag']) {
            def refs = sql("SELECT snapshot_id FROM $table\$refs WHERE name='saved_state'")
            Assertions.assertEquals(action.op == 'dropTag' ? [] : [[savedVersion]], refs)
        }
        // A metadata-only upgrade leaves the old snapshot untouched. The first v3
        // manifest list assigns row IDs, and rollback can revisit a pre-upgrade snapshot.
        if (layout.version < 3 && latest != null) { legacySnapshots.add(latest) }
        if (layout.version == 3 && state.rows) {
            step.stage = 'row-lineage'
            int count = legacySnapshots.contains(latest) ? 0 : state.rows.size()
            check(["SELECT count(DISTINCT _row_id),count(_last_updated_sequence_number) FROM $table",
                   [[count, count]]])
        }
        if (action.requireVector) {
            step.stage = 'deletion-vector'
            def vectors = sql("SELECT count(*) FROM $table\$entries WHERE snapshot_id=$latest AND status=1 " +
                    "AND struct_element(data_file,'content')=1 AND struct_element(data_file,'file_format')='PUFFIN'")
            Assertions.assertTrue(vectors[0][0] > 0, 'No new deletion vector in this snapshot')
        }
        if (!(action.op in LakeHistory.WRITES + 'copyPartition')) { return }
        step.stage = 'write-order'
        String order = IcebergLayout.render(layout.sort, true)
        // Old files retain their former order and format after evolution. Inspect only this commit.
        def added = sql("SELECT struct_element(data_file,'sort_order_id'),struct_element(data_file,'file_format')," +
                "sequence_number,struct_element(data_file,'file_path') FROM $table\$entries WHERE snapshot_id=$latest AND status=1 " +
                "AND struct_element(data_file,'content')=0")
        Assertions.assertFalse(added.isEmpty(), 'No new data files')
        // Iceberg row-level sinks do not run the write sort. MERGE must label its replacements unsorted.
        boolean ordered = layout.sort && action.op != 'merge'
        added.each { entry ->
            Assertions.assertEquals(layout.format, entry[1].toString().toLowerCase(Locale.ROOT))
            Assertions.assertEquals(ordered, (entry[0] ?: 0) > 0, entry.toString())
            Assertions.assertEquals(layout.version == 1, entry[2] == 0, entry.toString())
        }
        if (ordered) {
            step.stage = 'physical-order'
            Set paths = added.collect { it[3] } as Set
            def columns = layout.sort*.column.join(',')
            def files = sql("SELECT _file,_pos,$columns FROM $table ORDER BY _file,_pos")
                    .findAll { it[0] in paths }.groupBy { it[0] }
            Assertions.assertEquals(paths, files.keySet())
            files.each { path, rows ->
                IcebergLayout.checkOrder(layout.sort, rows.collect { it.drop(2) })
            }
        }
        step.cover(ordered ? order : 'unordered')
    }

    void verify(LakeHistory state, Map action, HistoryStep step) {
        step.stage = 'refresh'
        sql("REFRESH TABLE $table")
        step.stage = 'schema'
        List schema = sql("DESC $table")
        def names = state.hivePartitioned ? (state.columns - 'pt') + 'pt' : state.columns
        Assertions.assertEquals(names, schema.collect { it[0] })
        Assertions.assertEquals(state.wide ? 'bigint' : 'int', schema[1][1].toString().toLowerCase(Locale.ROOT))
        step.stage = 'version'
        Long latest = currentVersion()
        journal.event([previousVersion: version, currentVersion: latest])
        if (version != null && action.op in ['read','refresh','readTag','checkpoint']) {
            Assertions.assertEquals(version, latest, 'Read-only step changed the version')
        }
        if (connector != 'hive' && (action.op in LakeHistory.WRITES || action.op == 'copyPartition')) {
            Assertions.assertTrue(latest != null && latest != version, 'Write did not advance version')
        }
        if (state.layout) { verifyIceberg(state, action, step, latest) }
        if (connector == 'lance' && action.op in ['createIndex','dropIndex','restore']) {
            step.stage = 'index-metadata'
            def indexes = sql("SHOW INDEX FROM $table").collect { [it[4], it[10].toString().toUpperCase(Locale.ROOT)] }
            Assertions.assertEquals(state.indexed ? [['id','BTREE']] : [], indexes)
        }
        def settings = (state.layout ? ['orc','parquet'] : [format]).collect { "enable_${it}_lazy_materialization" }
        def full = state.query('full', table)
        def extra = state.query(action.query ?: 'filter', table)
        [false, true].each { enabled ->
            step.stage = "session-$enabled"
            settings.each { sql("SET $it=$enabled") }
            step.stage = "current-$enabled"
            check(full)
            step.stage = "query-$enabled"
            check(extra)
            if (version != null) {
                step.stage = "history-$enabled"
                check(["SELECT id,v,n,pt FROM $table FOR VERSION AS OF $version " +
                        "ORDER BY id,v NULLS FIRST,n NULLS FIRST,pt", previous])
            }
            if (state.branchRows != null) {
                step.stage = "branch-$enabled"
                check([state.query('full', "${table}@branch(history_branch)")[0], state.sorted(state.branchRows)])
            }
            if (action.op in ['createTag','readTag']) {
                step.stage = "tag-$enabled"
                check(["SELECT id,v,n,pt FROM $table@tag(saved_state) ORDER BY id,v NULLS FIRST,n NULLS FIRST,pt",
                       state.saved.collect { it.take(4) }.sort { a, b ->
                           a[0] <=> b[0] ?: a[1] <=> b[1] ?: a[2] <=> b[2] ?: a[3] <=> b[3]
                       }])
            }
            settings.each { step.cover("$it=$enabled") }
        }
        version = latest
        step.cover("$connector/${action.op}")
        step.cover(action.query ?: 'filter')
    }

    void close() { sql("DROP TABLE IF EXISTS $table") }
}
