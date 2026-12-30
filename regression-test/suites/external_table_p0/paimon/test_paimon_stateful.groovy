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

import org.apache.doris.regression.action.ProfileAction
import org.apache.doris.regression.paimon.PaimonModel
import org.apache.doris.regression.stateful.HistoryRunner
import org.apache.doris.regression.stateful.HistoryTarget

suite("test_paimon_stateful", "p0,external,paimon,nonConcurrent") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enablePaimonTest"))) {
        return
    }
    def source = config.get("paimonHistoryFile")
    File file = source ? new File(source) : new File(context.file.parentFile, "stateful/smoke.json")
    int budget = (config.get("paimonReduceAttempts") ?: "4") as int
    assertTrue(budget in 0..50)

    def profiles = new ProfileAction(context)
    String suffix = UUID.randomUUID().toString().replace("-", "")
    String catalog = "test_paimon_stateful_${suffix}"
    String db = "test_paimon_stateful_db_${suffix}"
    def settings = ["enable_paimon_rust_writer", "enable_paimon_rust_reader", "force_jni_scanner",
                    "enable_file_scanner_v2", "enable_profile"]
    def saved = settings.collectEntries { [(it): sql("select @@${it}")[0][0]] }

    def createTable = { plan, table ->
        def codecs = [parquet: "'file.compression'='snappy'", orc: "'orc.compress'='NONE'",
                      avro: "'avro.codec'='deflate'", row: "'file.compression'='zstd'"]
        String options = plan.model == "append" ? "'bucket'='-1'" :
                "'primary-key'='pt,id', 'bucket'='2', 'merge-engine'='${plan.model}'"
        if (plan.model == "aggregation") {
            options += ", 'fields.v.aggregate-function'='sum', 'fields.n.aggregate-function'='max'"
        }
        if (plan.dv) {
            options += ", 'deletion-vectors.enabled'='true'"
        }
        spark_paimon """CREATE TABLE ${table} (id INT, v INT, n INT, pt INT)
            USING paimon PARTITIONED BY (pt) TBLPROPERTIES (${options}, ${codecs[plan.format]},
                'write-only'='${plan.model != 'first-row'}', 'file.format'='${plan.format}',
                'dynamic-partition-overwrite'='false', 'orc.create.index'='false', 'metadata.stats-mode'='none')"""
        sql "REFRESH DATABASE ${catalog}.${db}"
    }

    def execute = { step, state, name, table, progress ->
        switch (step.op) {
            case "insert":
            case "overwrite":
                String verb = step.op == "insert" ? "INSERT INTO" : "INSERT OVERWRITE TABLE"
                // Keep a single profiled INSERT SELECT without building one UNION branch per row.
                String values = step.rows.collect { row ->
                    "(" + row.collect { it == null ? "NULL" : it }.join(",") + ")"
                }.join(",")
                String selects = "SELECT * FROM (VALUES ${values}) AS batch_rows"
                String columns = state.projection()
                if (step.writer == "spark") {
                    spark_paimon "${verb} ${table} (${columns}) ${selects}"
                    return "spark"
                }
                boolean rust = step.writer == "rust"
                sql "SET enable_paimon_rust_writer=${rust}"
                sql "${verb} ${name} (${columns}) ${selects}"
                progress.stage = "writer"
                String id = sql("SELECT last_query_id()")[0][0].toString()
                // The planner distinguishes overwrite from append even when both use Rust FFI.
                String reason = !rust ? "rust_writer_disabled" :
                        state.engine == "first-row" ? "first_row_requires_compaction" :
                        state.dv ? "table_option:deletion-vectors.enabled" :
                        step.op == "overwrite" ? "supported_overwrite" : "supported_append"
                String backend = reason.startsWith("supported_") ? "Rust FFI" : "Java JNI"
                profiles.getProfile(id, ["PaimonWriteBackend: " + backend, "PaimonWriterSelectionReason: " + reason,
                        "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"])
                return backend
            case "delete":
                spark_paimon "DELETE FROM ${table} WHERE id=${step.id} AND pt=${step.pt}"
                break
            case "compact":
                spark_paimon "CALL paimon.sys.compact(table => '${db}.${name}', compact_strategy => 'full')"
                break
            case "widen":
                spark_paimon "ALTER TABLE ${table} ALTER COLUMN ${state.valueColumn()} TYPE BIGINT"
                break
            case "add":
                spark_paimon "ALTER TABLE ${table} ADD COLUMN extra INT"
                break
            case "drop":
                spark_paimon "ALTER TABLE ${table} DROP COLUMN extra"
                break
            case "rename":
                spark_paimon "ALTER TABLE ${table} RENAME COLUMN v TO amount"
                break
        }
        return null
    }

    // The default path can change from native to mixed or JNI after a merge or schema change.
    // Check its planned split mix against the profile. Forced JNI and Rust have fixed expectations.
    def normalReaders = { query, fmt ->
        def counts = sql("EXPLAIN " + query).flatten().join("\n") =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
        assertTrue(counts.find(), query)
        int raw = counts.group(1) as int
        int total = counts.group(2) as int
        return (raw ? [fmt] : []) + (raw < total ? ["jni"] : [])
    }

    int attempt = 0
    def open = { plan ->
        String name = "events_${++attempt}"
        String table = "paimon.${db}.${name}"
        createTable(plan, table)
        def snapshot = null
        List prior
        def mutate = { state, step, progress ->
            // Freeze the prior values before partial-update or aggregation mutates them in place.
            prior = state.rows.collect { [it[0], it[2], it[3]] }.sort { a, b ->
                a[0] <=> b[0] ?: a[1] <=> b[1] ?: a[2] <=> b[2]
            }
            def backend = execute(step, state, name, table, progress)
            if (backend) {
                progress.cover("${step.writer}->${backend}")
            }
        }
        def verify = { state, step, progress ->
            String kind = step.query ?: "filter"
            progress.stage = "snapshot"
            sql "REFRESH TABLE ${name}"
            def latest = sql("SELECT max(snapshot_id) FROM ${name}\$snapshots")[0][0]
            if (step.writer || step.op == "delete") {
                assertTrue(latest != null && (snapshot == null || latest > snapshot), step.toString())
            }
            if (step.requireVector) {
                assertTrue((sql("""SELECT count(*) FROM ${name}\$table_indexes
                        WHERE index_type='DELETION_VECTORS' AND row_count>0""")[0][0] as long) > 0)
            }

            progress.stage = "spark"
            // Spark's raw ROW projection can decode PK values as zeros. Use its key/value decoder.
            String reference = plan.format == "row" && plan.model != "append" ?
                    "paimon.${db}.`${name}\$audit_log`" : table
            def (sparkQuery, expected) = state.query("full", reference)
            def normalize = { values -> values.collect { row -> row.collect { it?.toString() } } }
            assertEquals(normalize(expected), normalize(spark_paimon(sparkQuery)), sparkQuery)
            def (full, rows) = state.query("full", name)
            def (query, result) = state.query(kind, name)
            progress.stage = "plan"
            List normal = rows ? normalReaders(full, plan.format) : null
            int mode = 0
            checkPaimonReaders { check ->
                mode++
                progress.stage = "current-${mode}"
                check(full, rows, normal, rows ? ["rust"] : null)
                progress.stage = "${kind}-${mode}"
                check(query, result)
                if (snapshot != null) {
                    progress.stage = "history-${mode}"
                    check("SELECT id,n,pt FROM ${name} FOR VERSION AS OF ${snapshot} ORDER BY id,n NULLS FIRST,pt", prior)
                }
            }
            progress.cover("${plan.model}/${plan.format}/${step.op}")
            progress.cover(kind)
            if (rows) {
                progress.cover("readers:${normal.join('+')}/jni/rust")
            }
            snapshot = latest
        }
        [execute: mutate, verify: verify, close: { spark_paimon "DROP TABLE IF EXISTS ${table}" }] as HistoryTarget
    }

    def runner = new HistoryRunner({ new PaimonModel(it) }, open, { logger.info(it.toString()) })
    def plans = runner.load(file)
    sql """CREATE CATALOG ${catalog} PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='filesystem', 'fs.s3.support'='true',
        'warehouse'='s3://warehouse/wh', 's3.endpoint'='http://${config.externalEnvIp}:${config.iceberg_minio_port}',
        's3.access_key'='admin', 's3.secret_key'='password', 's3.region'='us-east-1', 'use_path_style'='true')"""
    try {
        sql "SWITCH ${catalog}"
        sql "CREATE DATABASE ${db}"
        sql "USE ${db}"
        sql "SET enable_profile=true"
        sql "SET enable_file_scanner_v2=true"
        sql "SET force_jni_scanner=false"
        sql "SET enable_paimon_rust_reader=false"
        runner.run(plans, budget)
    } finally {
        try {
            saved.each { key, value -> sql "SET ${key}=${value}" }
            sql "SWITCH internal"
            sql "DROP DATABASE IF EXISTS ${catalog}.${db} FORCE"
        } finally {
            sql "DROP CATALOG IF EXISTS ${catalog}"
        }
    }
}
