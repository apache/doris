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
import org.apache.doris.regression.action.ProfileAction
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
        def profiles = new ProfileAction(context)
        String suffix = UUID.randomUUID().toString().replace("-", "")
        String catalog = "test_paimon_stateful_${suffix}"
        String db = "test_paimon_stateful_db_${suffix}"
        def settings = ["enable_paimon_rust_writer", "enable_paimon_rust_reader", "force_jni_scanner",
                        "enable_file_scanner_v2", "enable_profile"]
        def saved = settings.collectEntries { [(it): doris("select @@${it}")[0][0]] }

        def createTable = { plan, table ->
            def codecs = [parquet: "'file.compression'='snappy'", orc: "'orc.compress'='NONE'",
                          avro: "'avro.codec'='deflate'", row: "'file.compression'='zstd'"]
            String options = plan.model == "append" ? "'bucket'='-1', 'compaction.min.file-num'='2'" :
                    "'primary-key'='pt,id', 'bucket'='${plan.bucket ?: 2}', 'merge-engine'='${plan.model}'"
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
            switch (step.op) {
                case "insert":
                case "overwrite":
                case "insertPartition":
                case "overwritePartition":
                    String verb = step.op in ["insert","insertPartition"] ? "INSERT INTO" : "INSERT OVERWRITE TABLE"
                    // Keep a single profiled INSERT SELECT without building one UNION branch per row.
                    boolean partition = step.op in ["insertPartition","overwritePartition"]
                    String spec = partition ? " PARTITION(pt=${step.rows[0][3]})" : ""
                    List names = state.schema.writeColumns(partition)
                    String values = step.rows.collect { state.schema.values(it, names) }.join(",")
                    String selects = "SELECT * FROM (VALUES ${values}) AS batch_rows"
                    String columns = names.join(",")
                    if (step.writer == "spark") {
                        spark "${verb} ${table}${spec} (${columns}) ${selects}"
                        return "spark"
                    }
                    boolean rust = step.writer == "rust"
                    doris "SET enable_paimon_rust_writer=${rust}"
                    doris "${verb} ${name}${spec} (${columns}) ${selects}"
                    progress.stage = "writer"
                    String id = doris("SELECT last_query_id()")[0][0].toString()
                    // The planner distinguishes overwrite from append even when both use Rust FFI.
                    String reason = !rust ? "rust_writer_disabled" :
                            state.engine == "first-row" ? "first_row_requires_compaction" :
                            state.dv ? "table_option:deletion-vectors.enabled" :
                            step.op in ["overwrite","overwritePartition"] ? "supported_overwrite" : "supported_append"
                    String backend = reason.startsWith("supported_") ? "Rust FFI" : "Java JNI"
                    profiles.getProfile(id, ["PaimonWriteBackend: " + backend, "PaimonWriterSelectionReason: " + reason,
                            "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"])
                    return backend
                case "read": break
                case "refresh": spark "REFRESH TABLE ${table}"; break
                case "merge":
                    def fields = state.schema.writeColumns(false)
                    def mergeRows = step.rows.collect { state.schema.values(it, fields) }.join(",")
                    def v = state.valueColumn()
                    spark """MERGE INTO ${table} t USING (SELECT * FROM VALUES ${mergeRows} AS batch_rows(${fields.join(',')})) s
                            ON t.id=s.id AND t.pt=s.pt WHEN MATCHED THEN UPDATE SET ${v}=s.${v}, n=s.n
                            WHEN NOT MATCHED THEN INSERT (${fields.join(',')}) VALUES (s.id,s.${v},s.n,s.pt)"""
                    break
                case "delete":
                case "update":
                    String value = state.valueColumn()
                    String predicate = RowPredicate.sql(step, value)
                    String column = step.column == "n" ? "n" : value
                    String stmt = step.op == "delete" ? "DELETE FROM ${table}" :
                            "UPDATE ${table} SET ${column}=${step.set == null ? 'NULL' : step.set}"
                    spark "${stmt} WHERE ${predicate}"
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
                        journal.event([engine: "doris", sql: "ALTER TABLE ${name} ${ddl}"])
                        test {
                            sql "ALTER TABLE ${name} ${ddl}"
                            exception "cannot specify NOT NULL"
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
            return null
        }

        // The default path can change from native to mixed or JNI after a merge or schema change.
        // Check its planned split mix against the profile. Forced JNI and Rust have fixed expectations.
        def normalReaders = { query, fmt ->
            def counts = doris("EXPLAIN " + query).flatten().join("\n") =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
            assertTrue(counts.find(), query)
            int raw = counts.group(1) as int
            int total = counts.group(2) as int
            return (raw ? [fmt] : []) + (raw < total ? ["jni"] : [])
        }

        int attempt = 0
        def open = { plan ->
            String name = "events_${++attempt}"
            String table = "paimon.${db}.${name}"
            if (plan.containsKey("types")) {
                def profile = { writer ->
                    String id = doris("SELECT last_query_id()")[0][0].toString()
                    String backend = writer == "rust" ? "Rust FFI" : "Java JNI"
                    profiles.getProfile(id, ["PaimonWriteBackend: " + backend, "PaimonTransactionState: COMMITTED",
                                             "Profile Completion State: COMPLETE"])
                }
                def matrix = { progress, statement, rows, unique, sizes ->
                    int mode = 0
                    checkPaimonReaders { check ->
                        progress.stage = "typed-paimon-${++mode}"
                        journal.event([engine: "doris", mode: mode, sql: statement])
                        check(statement, rows)
                        if (rows) {
                            String id = doris("SELECT last_query_id()")[0][0].toString()
                            String text = profiles.getProfile(id, ["Profile Completion State: COMPLETE", "FileScannerV2"])
                            def readers = ["PaimonRustReader", "PaimonJniReadBatchCalls", "ParquetReader",
                                           "OrcReader", "AvroReader"].findAll { text.contains(it) }
                            journal.event([queryId: id, readers: readers])
                            assertTrue(!readers.isEmpty(), id)
                            progress.cover("readers:" + readers.join("+"))
                        }
                        journal.event([engine: "doris", mode: mode, sql: unique])
                        check(unique, sizes)
                    }
                }
                return new TypedTarget(new TypedHistory("paimon", plan), name, table, doris, spark, journal,
                        matrix, profile)
            }
            createTable(plan, table)
            def snapshot = null
            List prior
            List tagQuery
            def tagSnapshot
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
                if (step.op == "createTag") {
                    tagSnapshot = snapshot
                    tagQuery = state.query("full", "${name}@tag(saved_state)")
                    tagQuery[1] = tagQuery[1].collect { new ArrayList(it) }
                }
                def backend = execute(step, state, name, table, progress)
                if (backend) {
                    progress.cover("${step.writer}->${backend}")
                }
            }
            def verify = { state, step, progress ->
                String kind = step.query ?: "filter"
                progress.stage = "snapshot"
                doris "REFRESH TABLE ${name}"
                def latest = doris("SELECT max(snapshot_id) FROM ${name}\$snapshots")[0][0]
                journal.event([previousVersion: snapshot, currentVersion: latest])
                if (step.writer || step.op in ["delete", "update", "truncate", "merge"]) {
                    assertTrue(latest != null && (snapshot == null || latest > snapshot), step.toString())
                }
                if (step.op == "compact") {
                    progress.stage = "compact-files"
                    PaimonCompaction.verify(progress.resolved[progress.index], before, files(name), snapshot, latest)
                }
                if (step.requireVector) {
                    assertTrue(vectors(name).contains(step.pt))
                }
                if (step.op == "rollback") {
                    assertEquals(tagSnapshot, latest)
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
                String reference = plan.format == "row" && plan.model != "append" ?
                        "paimon.${db}.`${name}\$audit_log`" : table
                def (sparkQuery, expected) = state.query("full", reference, true)
                def normalize = { values -> values.collect { row -> row.collect { it?.toString() } } }
                assertEquals(normalize(expected), normalize(spark(sparkQuery)), sparkQuery)
                def (full, rows) = state.query("full", name)
                def (query, result) = state.query(kind, name)
                progress.stage = "plan"
                List normal = rows ? normalReaders(full, plan.format) : null
                int mode = 0
                checkPaimonReaders { check ->
                    mode++
                    def checkQuery = { String statement, List expectedRows, List normalPaths = null, List rustPaths = null ->
                        journal.event([engine: "doris", mode: mode, sql: statement])
                        check(statement, expectedRows, normalPaths, rustPaths)
                    }
                    progress.stage = "current-${mode}"
                    checkQuery(full, rows, normal, rows ? ["rust"] : null)
                    progress.stage = "${kind}-${mode}"
                    checkQuery(query, result)
                    if (step.op in ["createTag", "readTag"]) {
                        progress.stage = "tag-${mode}"
                        checkQuery(tagQuery[0], tagQuery[1])
                    }
                    // Rollback removes snapshots newer than the tag.
                    if (snapshot != null && step.op != "rollback") {
                        progress.stage = "history-${mode}"
                        checkQuery("SELECT id,n,pt FROM ${name} FOR VERSION AS OF ${snapshot} ORDER BY id,n NULLS FIRST,pt", prior)
                    }
                }
                progress.cover("${plan.model}/${plan.format}/${step.op}")
                progress.cover(kind)
                if (rows) {
                    progress.cover("readers:${normal.join('+')}/jni/rust")
                }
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
            sql "SET enable_profile=true"
            sql "SET enable_file_scanner_v2=true"
            sql "SET force_jni_scanner=false"
            sql "SET enable_paimon_rust_reader=false"
            runner.run(plans, budget)
        }
    }
}
