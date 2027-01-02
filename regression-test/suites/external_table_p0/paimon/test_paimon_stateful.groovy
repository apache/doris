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

import groovy.json.JsonSlurper
import org.apache.doris.regression.paimon.PaimonCompaction
import org.apache.doris.regression.paimon.PaimonModel
import org.apache.doris.regression.stateful.HistoryJournal
import org.apache.doris.regression.stateful.HistoryRunner
import org.apache.doris.regression.stateful.HistoryTarget
import org.apache.doris.regression.stateful.RowPredicate
import org.apache.doris.regression.stateful.TypedHistory
import org.apache.doris.regression.stateful.TypedTarget

suite("test_paimon_stateful", "p0,external,paimon,nonConcurrent") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enablePaimonTest"))) {
        return
    }
    def source = config.get("paimonHistoryFile")
    File file = source ? new File(source) : new File(context.file.parentFile, "stateful/smoke.json")
    int budget = (config.get("paimonReduceAttempts") ?: "4") as int
    assertTrue(budget in 0..50)

    def log = { logger.info(it.toString()) }
    HistoryJournal.capture("paimon", config, file, log) { journal ->
        def doris = journal.statements("doris") { sql(it) }
        def spark = journal.statements("spark") { spark_paimon(it) }
        String suffix = UUID.randomUUID().toString().replace("-", "")
        String catalog = "test_paimon_stateful_${suffix}"
        String db = "test_paimon_stateful_db_${suffix}"
        def settings = ["enable_paimon_rust_writer", "enable_paimon_rust_reader", "force_jni_scanner",
                        "enable_file_scanner_v2"]
        def saved = settings.collectEntries { [(it): doris("select @@${it}")[0][0]] }

        def createTable = { plan, table ->
            def codecs = [parquet: "'file.compression'='snappy'", orc: "'orc.compress'='NONE'",
                          avro: "'avro.codec'='deflate'", row: "'file.compression'='zstd'"]
            String options = plan.model == "append" ? "'bucket'='-1', 'compaction.min.file-num'='2'" :
                    "'primary-key'='pt,id', 'bucket'='${plan.bucket ?: 2}', 'merge-engine'='${plan.model}'"
            if (plan.model == "append" && plan.bucket) {
                options = "'bucket'='${plan.bucket}', 'bucket-key'='id', 'compaction.min.file-num'='2'"
            }
            if (plan.bucket == -1) {
                options += ", 'dynamic-bucket.target-row-num'='2', 'dynamic-bucket.initial-buckets'='1'," +
                        " 'dynamic-bucket.max-buckets'='4'"
            }
            if (plan.sequence) { options += ", 'sequence.field'='n'" }
            if (plan.tracking) { options += ", 'row-tracking.enabled'='true'" }
            if (plan.model == "aggregation") {
                options += ", 'fields.v.aggregate-function'='sum', 'fields.n.aggregate-function'='max'"
            }
            if (plan.dv) {
                options += ", 'deletion-vectors.enabled'='true'"
            }
            spark """CREATE TABLE ${table} (id INT, v INT, n INT, pt INT)
                USING paimon PARTITIONED BY (pt) TBLPROPERTIES (${options}, ${codecs[plan.format]},
                    'write-only'='${plan.model != 'first-row'}', 'file.format'='${plan.format}',
                    'dynamic-partition-overwrite'='false', 'orc.create.index'='false', 'metadata.stats-mode'='none')"""
            doris "REFRESH DATABASE ${catalog}.${db}"
        }

        def partitionId = { value -> value.toString().replace("{", "").replace("}", "") as int }
        def files = { name ->
            doris("SELECT `partition`,file_path,level,schema_id FROM ${name}\$files")
                    .groupBy { partitionId(it[0]) }.collectEntries { pt, rows -> [(pt): rows.collect { it.drop(1) } as Set] }
        }
        def vectors = { name ->
            doris("SELECT DISTINCT `partition` FROM ${name}\$table_indexes WHERE index_type='DELETION_VECTORS' AND row_count>0")
                    .collect { partitionId(it[0]) } as Set
        }

        def execute = { step, state, name, table, progress ->
            boolean nativeDml = step.executor == "doris"
            def mutateRows = nativeDml ? doris : spark
            String target = nativeDml ? name : table
            switch (step.op) {
                case "insert":
                case "overwrite":
                case "insertPartition":
                case "overwritePartition":
                    String verb = step.op in ["insert","insertPartition"] ? "INSERT INTO" : "INSERT OVERWRITE TABLE"
                    // Keep a single INSERT SELECT without building one UNION branch per row.
                    boolean partition = step.op in ["insertPartition","overwritePartition"]
                    String spec = partition ? " PARTITION(pt=${step.rows[0][3]})" : ""
                    List names = state.schema.writeColumns(partition)
                    String values = step.rows.collect { state.schema.values(it, names) }.join(",")
                    String selects = "SELECT * FROM (VALUES ${values}) AS batch_rows"
                    String columns = names.join(",")
                    if (step.writer == "spark") {
                        spark "${verb} ${table}${spec} (${columns}) ${selects}"
                    } else {
                        doris "SET enable_paimon_rust_writer=${step.writer == 'rust'}"
                        doris "${verb} ${name}${spec} (${columns}) ${selects}"
                    }
                    progress.cover("writer/${step.writer}")
                    break
                case "createBranch":
                    spark "CALL paimon.sys.create_branch('${db}.${name}', 'history_branch', 'saved_state')"
                    break
                case "insertBranch":
                    String values = step.rows.collect { state.schema.values(it, state.schema.writeColumns(false)) }.join(",")
                    spark "INSERT INTO paimon.${db}.`${name}\$branch_history_branch` VALUES ${values}"
                    break
                case "fastForward":
                    spark "CALL paimon.sys.fast_forward('${db}.${name}', 'history_branch')"
                    spark "REFRESH TABLE ${table}"
                    break
                case "dropPartition":
                    spark "ALTER TABLE ${table} DROP PARTITION(pt=${step.pt})"
                    break
                case "dropBranch":
                    spark "CALL paimon.sys.delete_branch(table => '${db}.${name}', branch => 'history_branch')"
                    break
                case "rejectUpdate":
                    String expected = state.engine == "append" ? "Paimon UPDATE requires a primary-key table" :
                            "Paimon UPDATE only supports merge-engine=deduplicate"
                    test {
                        sql "UPDATE ${name} SET ${state.valueColumn()}=17 WHERE id=${state.rows.first()[0]}"
                        exception expected
                    }
                    break
                case "startIncremental":
                case "readIncremental":
                case "readBranch":
                case "readOptimized":
                case "readAudit":
                case "read": break
                case "refresh": spark "REFRESH TABLE ${table}"; break
                case "merge":
                    def fields = state.schema.writeColumns(false)
                    def mergeRows = step.rows.collect { state.schema.values(it, fields) }.join(",")
                    def v = state.valueColumn()
                    String names = fields.join(',')
                    String mergeSource = "WITH src(${names}) AS (SELECT * FROM (VALUES ${mergeRows}) batch_rows) SELECT * FROM src"
                    mutateRows """MERGE INTO ${target} t USING (${mergeSource}) s
                            ON t.id=s.id AND t.pt=s.pt WHEN MATCHED THEN UPDATE SET ${v}=s.${v}, n=s.n
                            WHEN NOT MATCHED THEN INSERT (${fields.join(',')}) VALUES (s.id,s.${v},s.n,s.pt)"""
                    break
                case "delete":
                case "update":
                    String value = state.valueColumn()
                    String predicate = RowPredicate.sql(step, value)
                    String column = step.column == "n" ? "n" : value
                    String stmt = step.op == "delete" ? "DELETE FROM ${target}" :
                            "UPDATE ${target} SET ${column}=${step.set == null ? 'NULL' : step.set}"
                    mutateRows "${stmt} WHERE ${predicate}"
                    progress.cover("${step.op}/${step.predicate ?: 'key'}")
                    break
                case "truncate":
                    spark "TRUNCATE TABLE ${table}"
                    break
                case "readTag": break
                case "createTag":
                case "dropTag":
                case "rollback":
                    String proc = [createTag: "create_tag", dropTag: "delete_tag", rollback: "rollback"][step.op]
                    spark "CALL paimon.sys.${proc}(table => '${db}.${name}', tag => 'saved_state')"
                    break
                default:
                    Map change = state.schema.change(step)
                    String ddl = state.schema.ddl(change)
                    if (change.nullable == false) {
                        // Rejecting NOT NULL must leave even the schema history unchanged.
                        def versions = "SELECT max(schema_id) FROM ${name}\$schemas"
                        def previous = doris(versions)
                        // FE checks for a missing default before Paimon rejects NOT NULL. Zero is a valid default.
                        String expectedError = change.containsKey("defaultValue") ?
                                "cannot specify NOT NULL" : "Field '${change.column}' doesn't have a default value"
                        journal.event([engine: "doris", sql: "ALTER TABLE ${name} ${ddl}"])
                        test {
                            sql "ALTER TABLE ${name} ${ddl}"
                            exception expectedError
                        }
                        assertEquals(previous, doris(versions))
                        progress.cover("rejected-not-null")
                    } else if (change.executor == "spark") {
                        spark "ALTER TABLE ${table} ${ddl}"
                    } else {
                        doris "ALTER TABLE ${name} ${ddl}"
                        // Spark caches the schema across DDL issued through the other catalog.
                        spark "REFRESH TABLE ${table}"
                    }
                    progress.cover("${change.executor}/${change.change}")
            }
        }

        // Enabling Rust still allows native splits. Exercise eligible Rust splits separately
        // when FE debug points are available, and compare results in every mode.
        String rustCatalog = getFeConfig("enable_debug_points") == "true" ? catalog : null
        int attempt = 0
        def open = { plan ->
            String name = "events_${++attempt}"
            String table = "paimon.${db}.${name}"
            if (plan.containsKey("types")) {
                def matrix = { progress, statement, rows, unique, sizes ->
                    int mode = 0
                    checkPaimonReaders(rustCatalog) { check ->
                        progress.stage = "typed-paimon-${++mode}"
                        journal.event([engine: "doris", mode: mode, sql: statement])
                        check(statement, rows)
                        journal.event([engine: "doris", mode: mode, sql: unique])
                        check(unique, sizes)
                    }
                }
                return new TypedTarget(new TypedHistory("paimon", plan), name, table, doris, spark, journal,
                        matrix)
            }
            createTable(plan, table)
            def snapshot = null
            List prior
            List tagQuery
            def tagSnapshot
            def incrementalStart
            List incrementalRows
            Map observedIds = [:]
            Map before
            def mutate = { state, step, progress ->
                // Freeze the prior values before partial-update or aggregation mutates them in place.
                prior = state.rows.collect { [it[0], it[2], it[3]] }.sort { a, b ->
                    a[0] <=> b[0] ?: a[1] <=> b[1] ?: a[2] <=> b[2]
                }
                if (step.op == "compact") {
                    progress.stage = "compact-input"
                    before = files(name)
                    def dv = step.selector == "withDeletionVectors" ? vectors(name) : [] as Set
                    Map resolved = PaimonCompaction.resolve(step, before, dv, state.partitions())
                    progress.resolved[progress.index] = resolved
                    journal.event([resolved: resolved])
                    def targets = resolved.partitions ?: before.keySet()
                    assertTrue(!targets.isEmpty() && targets.every {
                        before[it] && before[it].size() >= (step.minInputFiles ?: 0)
                    }, step.toString())
                    String spec = resolved.partitions ?
                            ", partitions => '${targets.collect { 'pt=' + it }.join(';')}'" : ""
                    String strategy = step.strategy ?: "full"
                    progress.stage = "compact"
                    spark "CALL paimon.sys.compact(table => '${db}.${name}', compact_strategy => '${strategy}'${spec})"
                    progress.cover("${strategy}/${spec ? targets.size() + ' partitions' : 'table'}")
                    return
                }
                if (step.op == "startIncremental") { incrementalStart = snapshot }
                if (step.op == "readIncremental") { incrementalRows = state.sorted(state.delta) }
                if (step.op == "createTag") {
                    tagSnapshot = snapshot
                    tagQuery = state.query("full", "${name}@tag(saved_state)")
                    tagQuery[1] = tagQuery[1].collect { new ArrayList(it) }
                }
                execute(step, state, name, table, progress)
            }
            def verify = { state, step, progress ->
                String kind = step.query ?: "filter"
                progress.stage = "snapshot"
                if (step.scope == "catalog") {
                    doris "REFRESH CATALOG ${catalog}"
                } else if (step.scope == "database") {
                    doris "REFRESH DATABASE ${catalog}.${db}"
                } else {
                    doris "REFRESH TABLE ${name}"
                }
                def latest = doris("SELECT max(snapshot_id) FROM ${name}\$snapshots")[0][0]
                journal.event([previousVersion: snapshot, currentVersion: latest])
                if (step.op in ["rejectUpdate","createBranch","insertBranch","readBranch","dropBranch",
                                "readAudit","readOptimized","startIncremental","readIncremental"]) {
                    assertEquals(snapshot, latest)
                }
                if (step.writer || (!step.expectNoMatch && step.op in ["delete", "update", "truncate", "merge", "dropPartition"])) {
                    assertTrue(latest != null && (snapshot == null || latest > snapshot), step.toString())
                }
                if (step.op == "compact") {
                    progress.stage = "compact-files"
                    PaimonCompaction.verify(progress.resolved[progress.index], before, files(name), snapshot, latest)
                }
                if (plan.tracking) {
                    progress.stage = "row-tracking"
                    assertEquals([[state.rows.size() as long, state.rows.size() as long]],
                            doris("SELECT COUNT(DISTINCT _ROW_ID),COUNT(_SEQUENCE_NUMBER) FROM `${name}\$row_tracking`"))
                }
                if (step.requireVector) {
                    assertTrue(vectors(name).contains(step.pt))
                }
                if (step.op == "rollback") {
                    assertEquals(tagSnapshot, latest)
                }
                if (step.op in ["createBranch", "dropBranch"]) {
                    progress.stage = "branch-metadata"
                    assertEquals(step.op == "createBranch" ? [["history_branch"]] : [],
                            doris("SELECT branch_name FROM ${name}\$branches WHERE branch_name='history_branch'"))
                }
                if (step.op in ["createTag", "dropTag"]) {
                    assertEquals(step.op == "createTag" ? [[snapshot]] : [],
                            doris("SELECT snapshot_id FROM ${name}\$tags WHERE tag_name='saved_state'"))
                }
                if (progress.index == 0 || step.op in ["schemaEvolution", "add", "drop", "rename", "widen"]) {
                    progress.stage = "schema"
                    assertEquals(state.schema.order, doris("DESC ${name}").collect { it[0] })
                    def json = doris("SELECT fields FROM ${name}\$schemas ORDER BY schema_id DESC LIMIT 1")[0][0]
                    state.schema.checkFields(new JsonSlurper().parseText(json.toString()), observedIds)
                }

                progress.stage = "spark"
                // Spark's raw ROW projection can decode PK values as zeros. Use its key/value decoder.
                // Audit rows include tombstones. Only after-images belong to the live primary-key view.
                String reference = plan.format == "row" && plan.model != "append" ?
                        "(SELECT * FROM paimon.${db}.`${name}\$audit_log` WHERE rowkind IN ('+I','+U')) live_rows" : table
                def (sparkQuery, expected) = state.query("full", reference, true)
                def normalize = { values -> values.collect { row -> row.collect { it?.toString() } } }
                assertEquals(normalize(expected), normalize(spark(sparkQuery)), sparkQuery)
                def (full, rows) = state.query("full", name)
                def (query, result) = state.query(kind, name)
                int mode = 0
                checkPaimonReaders(rustCatalog) { check ->
                    mode++
                    def checkQuery = { String statement, List expectedRows ->
                        journal.event([engine: "doris", mode: mode, sql: statement])
                        check(statement, expectedRows)
                    }
                    progress.stage = "current-${mode}"
                    checkQuery(full, rows)
                    progress.stage = "${kind}-${mode}"
                    checkQuery(query, result)
                    if (step.op in ["createTag", "readTag"]) {
                        progress.stage = "tag-${mode}"
                        checkQuery(tagQuery[0], tagQuery[1])
                    }
                    if (state.branch != null) {
                        progress.stage = "branch-${mode}"
                        def branch = state.branch.query("full", "${name}@branch(history_branch)")
                        checkQuery(branch[0], branch[1])
                    }
                    if (step.op == "readIncremental") {
                        progress.stage = "incremental-${mode}"
                        String window = "${name}@incr('startSnapshotId'=${incrementalStart}, 'endSnapshotId'=${latest}," +
                                "'incrementalBetweenScanMode'='delta')"
                        checkQuery(state.query("full", window)[0], incrementalRows)
                    }
                    if (step.op == "readAudit") {
                        progress.stage = "audit-${mode}"
                        checkQuery(state.query("full", "`${name}\$audit_log`")[0], rows)
                        checkQuery("SELECT count(*) FROM `${name}\$audit_log` WHERE rowkind <> '+I'", [[0L]])
                    }
                    if (step.op == "readOptimized") {
                        progress.stage = "optimized-${mode}"
                        checkQuery(state.query("full", "`${name}\$ro`")[0], rows)
                    }
                    // Rollback and fast-forward may remove or replace main snapshots newer than the tag.
                    if (snapshot != null && !(step.op in ["rollback", "fastForward"])) {
                        progress.stage = "history-${mode}"
                        checkQuery("SELECT id,n,pt FROM ${name} FOR VERSION AS OF ${snapshot} ORDER BY id,n NULLS FIRST,pt", prior)
                    }
                }
                progress.cover("${plan.model}/${plan.format}/${step.op}")
                progress.cover(kind)
                snapshot = latest
            }
            [execute: mutate, verify: verify, close: { spark "DROP TABLE IF EXISTS ${table}" }] as HistoryTarget
        }

        def runner = new HistoryRunner({
            it.containsKey("types") ? new TypedHistory("paimon", it) : new PaimonModel(it)
        }, open, log, journal)
        def plans = runner.load(new File(journal.directory, "source.json"))
        journal.event([session: sql("SELECT @@version_comment, @@time_zone")[0]])
        sql """CREATE CATALOG ${catalog} PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'fs.s3.support'='true',
            'warehouse'='s3://warehouse/wh', 's3.endpoint'='http://${config.externalEnvIp}:${config.iceberg_minio_port}',
            's3.access_key'='admin', 's3.secret_key'='password', 's3.region'='us-east-1', 'use_path_style'='true')"""
        def cleanup = {
            try {
                saved.each { key, value -> sql "SET ${key}=${value}" }
                sql "SWITCH internal"
                sql "DROP DATABASE IF EXISTS ${catalog}.${db} FORCE"
            } finally {
                sql "DROP CATALOG IF EXISTS ${catalog}"
            }
        }
        HistoryJournal.withCleanup(cleanup) {
            sql "SWITCH ${catalog}"
            sql "CREATE DATABASE ${db}"
            sql "USE ${db}"
            sql "SET enable_file_scanner_v2=true"
            sql "SET force_jni_scanner=false"
            sql "SET enable_paimon_rust_reader=false"
            runner.run(plans, budget)
        }
    }
}
