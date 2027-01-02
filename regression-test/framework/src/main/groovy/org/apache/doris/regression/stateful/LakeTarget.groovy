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
    private final Closure equalityWriter
    private final HistoryJournal journal
    private final String remote
    private final String format
    private final Set<Long> legacySnapshots = [] as Set
    private Long version
    private Long orphanVersion
    private Long branchVersion
    private Long savedVersion
    private List previous

    LakeTarget(LakeHistory initial, String table, String format, HistoryJournal journal, Closure sql,
               Closure externalWrite, Closure equalityWriter = null) {
        this.equalityWriter = equalityWriter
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
        if (initial.search) {
            // PyArrow preserves fixed-size lists, which SQL ARRAY does not express.
            externalWrite(table.tokenize('.').last(), [op:'initSearch'], journal)
            sql("REFRESH DATABASE ${table.substring(0,table.lastIndexOf('.'))}")
        } else {
            sql("CREATE TABLE $table (id INT, v INT, n INT, pt INT) ENGINE=$connector$ddl")
        }
    }

    private void icebergChange(IcebergLayout layout, Map action) {
        String prefix = "ALTER TABLE $table"
        switch (action.op) {
            case 'upgrade': sql("$prefix SET ('format-version'='${action.version}')"); break
            case 'setFormat': sql("$prefix SET ('write.format.default'='${action.format}')"); break
            case 'setDistribution': sql("$prefix SET ('write.distribution-mode'='${action.distribution}')"); break
            case 'setMode': sql("$prefix SET (${IcebergLayout.modes(action.mode)})"); break
            case 'alterPartition':
                String edit = action.partition == 'none' ? "DROP PARTITION KEY ${IcebergLayout.partitionField(layout.partition)}" :
                        "ADD PARTITION KEY ${IcebergLayout.partitionField(action.partition)}"
                sql("$prefix $edit")
                break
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
                (action.op in ['hiveInsert','hiveOverwrite'] && state.hivePartitioned)
        if (scoped) { columns = columns - 'pt' }
        if (action.op == 'insertDefault') { columns = columns.take(4) }
        String values = action.rows.collect { row ->
            '(' + columns.collect { key ->
                def cell = row[state.columns.indexOf(key)]
                cell == null ? 'NULL' : cell
            }.join(',') + ')'
        }.join(',')
        if (action.op in ['merge','mergeDelete','sparkMerge']) {
            String updates = (columns - ['id','pt']).collect { "$it=s.$it" }.join(',')
            String names = columns.join(',')
            boolean spark = action.op == 'sparkMerge'
            String target = spark ? "history_hms.$remote" : table
            String clauses = action.op == 'mergeDelete' ? 'WHEN MATCHED THEN DELETE' :
                    "WHEN MATCHED THEN UPDATE SET $updates WHEN NOT MATCHED THEN INSERT ($names) " +
                    "VALUES (${columns.collect { 's.' + it }.join(',')})"
            def run = spark ? externalWrite : sql
            run("MERGE INTO $target t USING (WITH src($names) AS (SELECT * FROM (VALUES $values) batch_rows) " +
                    "SELECT * FROM src) s ON t.id=s.id AND t.pt=s.pt $clauses")
            return
        }
        def verb = action.op in ['insert','insertPartition','insertNullPartition'] ? 'INSERT INTO' : 'INSERT OVERWRITE TABLE'
        String partition = scoped ? " PARTITION(pt=${action.rows[0][3]})" : ''
        if (action.op in ['hiveInsert','hiveOverwrite']) {
            String mode = action.op == 'hiveInsert' ? 'INTO' : 'OVERWRITE'
            externalWrite("INSERT $mode TABLE $remote$partition VALUES $values")
        } else if (action.op == 'insertDefault') {
            sql("INSERT INTO $table (id,v,n,pt) VALUES $values")
        } else if (action.op == 'dynamicOverwrite') {
            def old = sql('SELECT @@iceberg_partition_overwrite_mode')[0][0]
            try {
                sql("SET iceberg_partition_overwrite_mode='dynamic'")
                sql("INSERT OVERWRITE TABLE $table VALUES $values")
            } finally {
                sql("SET iceberg_partition_overwrite_mode='$old'")
            }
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
        if (action.op in ['createTag','replaceTag','checkpoint']) { savedVersion = version }
        if (connector == 'lance' && action.op in ['insert','overwrite','delete','update','deleteAll',
                                                  'merge','compact','createIndex','dropIndex','restore','optimizeIndex',
                                                  'createVectorIndex','createTextIndex',
                                                  'createTag','replaceTag','dropTag','createBranch','copyToBranch','dropBranch']) {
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
        if (action.op in ['sparkInsert','sparkUpdate','sparkDelete','sparkMerge']) {
            externalWrite("REFRESH TABLE history_hms.$remote")
        }
        if (action.op in LakeHistory.WRITES) {
            write(state, action)
            return
        }
        switch (action.op) {
            case 'equalityDelete': equalityWriter(remote, action.id, journal); break
            case 'overwriteEmpty': sql("INSERT OVERWRITE TABLE $table SELECT * FROM $table WHERE FALSE"); break
            case 'fastForward':
                sql("ALTER TABLE $table EXECUTE fast_forward('branch'='main','to'='history_branch')")
                break
            case 'setCurrentSnapshot':
                sql("ALTER TABLE $table EXECUTE set_current_snapshot('ref'='history_branch')")
                break
            case 'expireSnapshot':
                sql("ALTER TABLE $table EXECUTE expire_snapshots('snapshot_ids'='$orphanVersion')")
                break
            case 'overwriteBranch':
                sql("INSERT OVERWRITE TABLE ${table}@branch(history_branch) SELECT * FROM $table WHERE pt=$action.pt")
                break
            case 'createBranch': sql("ALTER TABLE $table CREATE BRANCH history_branch"); break
            case 'copyToBranch':
                sql("INSERT INTO ${table}@branch(history_branch) SELECT * FROM $table WHERE pt=$action.pt")
                break
            case 'dropBranch': sql("ALTER TABLE $table DROP BRANCH history_branch"); break
            case 'copyPartition': sql("INSERT INTO $table SELECT * FROM $table WHERE pt=$action.pt"); break
            case 'addPartition': externalWrite("ALTER TABLE $remote ADD PARTITION (pt=$action.pt)"); break
            case 'renamePartition':
                externalWrite("ALTER TABLE $remote PARTITION (pt=$action.pt) RENAME TO PARTITION (pt=$action.to)")
                break
            case 'truncatePartition': externalWrite("TRUNCATE TABLE $remote PARTITION (pt=$action.pt)"); break
            case 'repairPartitions': externalWrite("MSCK REPAIR TABLE $remote"); break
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
            case 'rejectTransactionalCreate':
                try {
                    sql("CREATE TABLE ${table}_txn (id INT) ENGINE=hive PROPERTIES ('file_format'='orc','transactional'='true')")
                    Assertions.fail('Unexpected support for Hive transactional DDL')
                } catch (java.sql.SQLException e) {
                    if (!e.message.contains('Not support create hive transactional table')) { throw e }
                }
                break
            case 'rejectUpdate':
                try {
                    sql("UPDATE $table SET v=1 WHERE id=${state.rows.first()[0]}")
                    Assertions.fail('Unexpected success for copy-on-write UPDATE')
                } catch (java.sql.SQLException e) {
                    if (!e.message.contains('does not support UPDATE on Iceberg copy-on-write')) { throw e }
                }
                break
            case 'readPartitions':
            case 'textSearch':
            case 'vectorSearch':
            case 'indexLookup':
            case 'read':
            case 'checkpoint':
            case 'readTag':
            case 'refresh': break
            case 'createTag': sql("ALTER TABLE $table CREATE TAG saved_state"); break
            case 'dropTag': sql("ALTER TABLE $table DROP TAG saved_state"); break
            case 'rollback':
                orphanVersion = version
                sql("ALTER TABLE $table EXECUTE rollback_to_snapshot('snapshot_id'='$savedVersion')")
                break
            case 'rewriteManifests': sql("ALTER TABLE $table EXECUTE rewrite_manifests()"); break
            case 'compact': sql("ALTER TABLE $table EXECUTE rewrite_data_files('min-input-files'='2')"); break
            case 'widen': sql("ALTER TABLE $table MODIFY COLUMN v BIGINT NULL"); break
            case 'add':
                if (connector == 'hive') { externalWrite("ALTER TABLE $remote ADD COLUMNS (x INT)") }
                else if (action.containsKey('defaultValue')) {
                    sql("ALTER TABLE $table ADD COLUMN x INT DEFAULT $action.defaultValue")
                } else { sql("ALTER TABLE $table ADD COLUMN x INT NULL") }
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
            if (action.op in ['createBranch','copyToBranch','overwriteBranch','dropBranch']) {
                Assertions.assertEquals(version, latest, 'Branch operation moved main')
            }
            if (action.op == 'createBranch') { branchVersion = version }
            if (action.op in ['copyToBranch','overwriteBranch']) {
                Assertions.assertEquals(1, ref.size())
                Assertions.assertNotEquals(branchVersion, ref[0][0] as long)
                branchVersion = ref[0][0] as long
            }
            if (action.op == 'dropBranch') { branchVersion = null }
            Assertions.assertEquals(branchVersion == null ? [] : [[branchVersion]], ref)
        }
        if (action.op in ['fastForward','setCurrentSnapshot']) {
            Assertions.assertEquals(branchVersion, latest, 'Published the wrong branch snapshot')
        }
        if (action.op == 'expireSnapshot') {
            Assertions.assertEquals(version, latest)
            check(["SELECT count(*) FROM $table\$snapshots WHERE snapshot_id=$orphanVersion", [[0]]])
        }
        if (action.op == 'equalityDelete') {
            step.stage = 'equality-delete'
            Assertions.assertNotEquals(version, latest)
            check(["SELECT count(*) FROM $table\$entries WHERE snapshot_id=$latest AND status=1 " +
                   "AND struct_element(data_file,'content')=2", [[1]]])
        }
        if (action.requirePositionDelete) {
            step.stage = 'position-delete'
            Assertions.assertNotEquals(version, latest)
            def count = sql("SELECT count(*) FROM $table\$entries WHERE snapshot_id=$latest AND status=1 " +
                    "AND struct_element(data_file,'content')=1 AND struct_element(data_file,'file_format') IN ('ORC','PARQUET')")
            Assertions.assertTrue(count[0][0] > 0, 'Missing position delete file')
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
        if (layout.version < 3) {
            if (latest != null) { legacySnapshots.add(latest) }
            // A branch written before the upgrade can be published on main afterwards.
            if (branchVersion != null) { legacySnapshots.add(branchVersion) }
        }
        if (layout.version == 3 && state.rows) {
            step.stage = 'row-lineage'
            int count = legacySnapshots.contains(latest) ? 0 : state.rows.size()
            check(["SELECT count(DISTINCT _row_id),count(_last_updated_sequence_number) FROM $table",
                   [[count, count]]])
        }
        if (action.requireVector) {
            step.stage = 'deletion-vector'
            Assertions.assertNotEquals(version, latest)
            def vectors = sql("SELECT count(*) FROM $table\$entries WHERE snapshot_id=$latest AND status=1 " +
                    "AND struct_element(data_file,'content')=1 AND struct_element(data_file,'file_format')='PUFFIN'")
            Assertions.assertTrue(vectors[0][0] > 0, 'No new deletion vector in this snapshot')
        }
        if (action.op == 'mergeDelete' || !(action.op in LakeHistory.WRITES + 'copyPartition')) { return }
        step.stage = 'write-order'
        String order = IcebergLayout.render(layout.sort, true)
        // Old files retain their former order and format after evolution. Inspect only this commit.
        def added = sql("SELECT struct_element(data_file,'sort_order_id'),struct_element(data_file,'file_format')," +
                "sequence_number,struct_element(data_file,'file_path') FROM $table\$entries WHERE snapshot_id=$latest AND status=1 " +
                "AND struct_element(data_file,'content')=0")
        Assertions.assertFalse(added.isEmpty(), 'No new data files')
        // Only the Doris MERGE sink skips the write sort. Spark can produce sorted replacement files.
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

    private void verifySearch(LakeHistory state, Map action) {
        // Preserve quoting of the default namespace when the TVF parses the table name.
        String name = table
        def ref = action.getOrDefault('ref','main')
        def view = state.searchView(ref)
        String selector = [main:'', branch:', "branch"="history_branch"', tag:', "tag"="saved_state"',
                           checkpoint:", \"version\"=\"$savedVersion\""][ref]
        if (action.op == 'textSearch') {
            def statement = { mode ->
                """SELECT id FROM full_text_search("table"="$name","column"="body",
                    "query"="$action.term","top_k"="${view.rows.size()}","coverage_mode"="$mode"$selector) ORDER BY id"""
            }
            def matches = view.rows.take(view.textPrefix).findAll { (it[0] % 2 == 0) == (action.term == 'even') }
            def expected = matches.collect { [it[0]] }.sort { it[0] }
            if (view.textPrefix == view.rows.size()) {
                check([statement('strict'), expected])
            } else {
                try {
                    sql(statement('strict'))
                    Assertions.fail('Strict text search accepted an unindexed fragment')
                } catch (java.sql.SQLException e) {
                    if (!e.message.contains('unindexed fragments')) { throw e }
                }
            }
            check([statement('index_only'), expected])
            return
        }
        def result = sql("""SELECT id,_distance FROM vector_search("table"="$name","column"="embedding",
                "query_vector"="[$action.key,0,0,0]","metric"="l2","top_k"="$action.k",
                "use_index"="${action.useIndex ?: false}"$selector) ORDER BY _distance,id""")
        // Tied vectors can be returned in any order at the top-k boundary.
        def distance = { id ->
            int d = Math.floorMod(id as int, 256) - (action.key as int)
            d * d
        }
        def available = view.rows.countBy { it[0] as int }
        def expected = view.rows.collect { distance(it[0]) }.sort().take(action.k as int)
        Assertions.assertEquals(expected.size(), result.size())
        result.eachWithIndex { row, i ->
            int id = row[0]
            Assertions.assertTrue((available[id] ?: 0) > 0, "Unexpected search result $id")
            available[id]--
            Assertions.assertEquals(expected[i], distance(id))
            Assertions.assertEquals(expected[i] as double, row[1] as double, 0.0d)
        }
    }

    void verify(LakeHistory state, Map action, HistoryStep step) {
        step.stage = 'refresh'
        if (action.scope == 'catalog') {
            sql("REFRESH CATALOG ${table.tokenize('.').first()}")
        } else if (action.scope == 'database') {
            sql("REFRESH DATABASE ${table.substring(0,table.lastIndexOf('.'))}")
        } else {
            sql("REFRESH TABLE $table")
        }
        if (state.hivePartitioned && (state.hiveDdl || action.op == 'readPartitions')) {
            step.stage = 'partition-metadata'
            def actual = sql("SHOW PARTITIONS FROM $table").collect { it[0].toString() }.sort()
            def expected = state.hivePartitions.collect { it == null ? 'pt=__HIVE_DEFAULT_PARTITION__' : "pt=$it".toString() }
            Assertions.assertEquals(expected.sort(), actual)
            if (action.op == 'readPartitions') {
                check(["SELECT pt FROM $table\$partitions ORDER BY pt NULLS FIRST",
                        state.hivePartitions.toList().sort().collect { [it] }])
                check(["SELECT id FROM $table WHERE pt IS NULL ORDER BY id",
                        state.rows.findAll { it[3] == null }.collect { it[0] }.sort().collect { [it] }])
            }
        }
        if (action.op == 'rejectTransactionalCreate') {
            String db = table.substring(0,table.lastIndexOf('.'))
            String probe = table.tokenize('.').last() + '_txn'
            sql("REFRESH DATABASE $db")
            Assertions.assertFalse(sql("SHOW TABLES FROM $db").any { it[0] == probe })
        }
        step.stage = 'schema'
        List schema = sql("DESC $table")
        def names = state.hivePartitioned ? (state.columns - 'pt') + 'pt' : state.columns
        if (state.search) { names = names + ['embedding','body'] }
        Assertions.assertEquals(names, schema.collect { it[0] })
        Assertions.assertEquals(state.wide ? 'bigint' : 'int', schema[1][1].toString().toLowerCase(Locale.ROOT))
        step.stage = 'version'
        Long latest = currentVersion()
        journal.event([previousVersion: version, currentVersion: latest])
        if (version != null && action.op in ['read','refresh','readTag','checkpoint','indexLookup','vectorSearch','textSearch']) {
            Assertions.assertEquals(version, latest, 'Read-only step changed the version')
        }
        if (connector != 'hive' && (action.op in LakeHistory.WRITES || action.op == 'copyPartition')) {
            Assertions.assertTrue(latest != null && latest != version, 'Write did not advance version')
        }
        if (state.layout) { verifyIceberg(state, action, step, latest) }
        if (connector == 'lance' && action.op in ['createIndex','dropIndex','restore','optimizeIndex','indexLookup']) {
            step.stage = 'index-metadata'
            def indexes = sql("SHOW INDEX FROM $table").findAll { it[4] == 'id' }.collect {
                [it[4], it[10].toString().toUpperCase(Locale.ROOT)]
            }
            Assertions.assertEquals(state.indexed ? [['id',state.indexKind]] : [], indexes)
        }
        def settings = (state.layout ? ['orc','parquet'] : ([format] - 'text')).collect { "enable_${it}_lazy_materialization" }
        def full = state.query('full', table)
        def extra = state.query(action.query ?: 'filter', table)
        def modes = settings ? [false,true] : ['text']
        modes.each { enabled ->
            step.stage = "session-$enabled"
            settings.each { sql("SET $it=$enabled") }
            step.stage = "current-$enabled"
            check(full)
            step.stage = "query-$enabled"
            check(extra)
            if (action.op in ['textSearch','vectorSearch']) {
                step.stage = "search-$enabled"
                verifySearch(state, action)
                step.cover("search/${action.ref ?: 'main'}")
            }
            if (action.op == 'indexLookup' || (action.op == 'restore' && state.indexed)) {
                int lookup = action.op == 'restore' ? state.rows.first()[0] : action.id
                step.stage = "index-lookup-$enabled"
                def fields = state.projection(false)
                def order = (1..state.width()).collect { "$it NULLS FIRST" }.join(',')
                check(["SELECT $fields FROM $table WHERE id=$lookup ORDER BY $order",
                       state.sorted().findAll { it[0] == lookup }])
            }
            if (version != null) {
                step.stage = "history-$enabled"
                check(["SELECT id,v,n,pt FROM $table FOR VERSION AS OF $version " +
                        "ORDER BY id,v NULLS FIRST,n NULLS FIRST,pt", previous])
            }
            if (state.branchRows != null) {
                step.stage = "branch-$enabled"
                check([state.query('full', "${table}@branch(history_branch)")[0], state.sorted(state.branchRows)])
            }
            if (action.op in ['createTag','readTag','replaceTag']) {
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
