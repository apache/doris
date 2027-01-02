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

/** Set-based typed writes and bounded readback for the volume histories. */
class TypedTarget implements HistoryTarget<TypedHistory> {
    final String name
    final String remote
    final Closure sql
    final Closure other
    final Closure matrix
    final HistoryJournal journal
    final List expressions = []
    final List samples
    final List expected

    TypedTarget(TypedHistory state, String name, String remote, Closure sql, Closure other,
                HistoryJournal journal, Closure matrix = null) {
        this.name = name
        this.remote = remote
        this.sql = sql
        this.other = other
        this.journal = journal
        this.matrix = matrix
        boolean paimon = state.connector == 'paimon'
        def types = state.table.types
        samples = (0..<8).collect { slot ->
            types.collectEntries { type -> [("c_$type".toString()):TypedValues.sample(type, slot)] }
        }
        expected = samples.withIndex().collect { row, slot ->
            types.collectMany { type ->
                TypedValues.project(type, "c_$type", row["c_$type"], slot == 0 ? expressions : [])
            }
        }
        String columns = types.collect { "c_$it ${TypedValues.ddl(it, paimon)}" }.join(',')
        String schema = "(id INT,v INT,n INT,row_token STRING,$columns,pt INT)"
        if (paimon) {
            String options = state.table.model == 'append' ? "'bucket'='-1'" : "'primary-key'='pt,v,id','bucket'='2'"
            def codecs = [parquet:"'file.compression'='snappy'", orc:"'orc.compress'='NONE'",
                          avro:"'avro.codec'='deflate'", row:"'file.compression'='zstd'"]
            other("CREATE TABLE $remote $schema USING paimon PARTITIONED BY (pt) TBLPROPERTIES ($options," +
                    "'file.format'='${state.table.format}',${codecs[state.table.format]}," +
                    "'metadata.stats-mode'='none','orc.create.index'='false','dynamic-partition-overwrite'='false','write-only'='true')")
            sql("REFRESH DATABASE ${remote.split('\\.')[1]}")
        } else {
            String suffix = state.layout?.ddl() ?: ''
            if (state.connector == 'hive') {
                suffix = " PARTITION BY LIST(pt) () PROPERTIES ('file_format'='${state.table.format}')"
            }
            sql("CREATE TABLE $name $schema ENGINE=${state.connector}$suffix")
        }
    }

    private void write(TypedHistory state, Map action) {
        if (state.connector == 'lance') {
            other(name.tokenize('.').last(), action + [samples:samples, partitions:state.partitions], journal)
            return
        }
        boolean spark = action.writer == 'spark'
        def source = spark ? "range(${action.count})" : "numbers('number'='${action.count}')"
        String id = spark ? 'id' : 'number'
        def fields = state.table.types.collect { type ->
            String cases = samples.withIndex().collect { row, i ->
                "WHEN $i THEN " + TypedValues.literal(type, row["c_$type"], spark)
            }.join(' ')
            "CASE ($id + ${action.offset}) % 8 $cases END"
        }
        def verb = action.op == 'insert' ? 'INSERT INTO' : 'INSERT OVERWRITE TABLE'
        String extra = state.extra ? ",${action.batch}" : ''
        String insert = "$verb ${spark ? remote : name} SELECT CAST($id AS INT),${action.batch},${action.offset}," +
                "concat('r-',cast($id as string),'-${action.batch}')," + fields.join(',') + ",CAST($id % ${state.partitions} AS INT)$extra FROM $source"
        if (spark) {
            other(insert)
        } else {
            if (matrix) { sql("SET enable_paimon_rust_writer=${action.writer == 'rust'}") }
            sql(insert)
        }
    }

    void execute(TypedHistory state, Map action, HistoryStep step) {
        if (action.op in TypedHistory.WRITES) {
            write(state, action)
            step.cover("writer/${action.writer}")
            return
        }
        boolean paimon = state.connector == 'paimon'
        def run = paimon ? other : sql
        String table = paimon ? remote : name
        if (state.connector == 'lance' && action.op in ['update','delete','compact']) {
            def request = action.op == 'compact' ? action : action + [where:"v=${action.batch}", column:'n', set:null]
            other(name.tokenize('.').last(), request, journal)
            return
        }
        String extraColumn = state.renamed ? 'renamed_extra' : 'extra'
        switch (action.op) {
            case 'truncate': run("TRUNCATE TABLE $table"); break
            case 'rename': run("ALTER TABLE $table RENAME COLUMN extra TO renamed_extra"); break
            case 'upgrade': sql("ALTER TABLE $name SET ('format-version'='$action.version')"); break
            case 'setFormat': sql("ALTER TABLE $name SET ('write.format.default'='$action.format')"); break
            case 'setDistribution': sql("ALTER TABLE $name SET ('write.distribution-mode'='$action.distribution')"); break
            case 'read': break
            case 'refresh': if (paimon) { other("REFRESH TABLE $remote") }; break
            case 'update': run("UPDATE $table SET n=NULL WHERE v=${action.batch}"); break
            case 'delete': run("DELETE FROM $table WHERE v=${action.batch}"); break
            case 'add': run("ALTER TABLE $table " + (paimon ? 'ADD COLUMNS (extra BIGINT)' : 'ADD COLUMN extra BIGINT NULL')); break
            case 'drop': run("ALTER TABLE $table DROP COLUMN $extraColumn"); break
            case 'compact':
                if (paimon) {
                    other("CALL paimon.sys.compact(table => '${table.substring(table.indexOf('.') + 1)}')")
                } else {
                    sql("ALTER TABLE $name EXECUTE rewrite_data_files('min-input-files'='2')")
                }
                break
            default: throw new IllegalArgumentException("Unknown action $action")
        }
    }

    // Every ID in one residue class has the same expected values. Distinct count and both
    // endpoints prove there are no gaps. Total count additionally rules out duplicates.
    List checkQuery(TypedHistory state) {
        int period = 8 * state.partitions
        def keys = ['v',"id % $period",'pt','n'] + (state.extra ? [state.renamed ? 'renamed_extra' : 'extra'] : []) + expressions
        String token = "concat('r-',cast(id as string),'-',cast(v as string))"
        String statement = "SELECT ${keys.join(',')},count(*),min(id),max(id)," +
                "sum(if(row_token <=> $token,0,1)) FROM $name " +
                "GROUP BY ${(1..keys.size()).join(',')} ORDER BY 1,2"
        def rows = []
        state.batches.toSorted { it.batch }.each { batch ->
            Math.min(period, batch.count as int).times { i ->
                long last = (batch.count - 1L - i).intdiv(period)
                rows << [batch.batch, i, i % state.partitions, batch.n] + (state.extra ? [batch.extra] : []) +
                        expected[(i + batch.offset) % 8] + [last + 1, i, i + last * period, 0]
            }
        }
        // A malformed high-cardinality column must not exhaust the JDBC client.
        [statement + " LIMIT ${rows.size() + 1}", rows]
    }

    void verify(TypedHistory state, Map action, HistoryStep step) {
        step.stage = 'typed-refresh'
        sql("REFRESH TABLE $name")
        def (statement, rows) = checkQuery(state)
        // Keep the high-cardinality distinct aggregate independent of the wide group keys.
        String unique = "SELECT v,count(distinct id) FROM $name GROUP BY v ORDER BY v LIMIT ${state.batches.size()+1}"
        def sizes = state.batches.toSorted { it.batch }.collect { [it.batch,it.count] }
        if (matrix) {
            matrix(step, statement, rows, unique, sizes)
        } else {
            def normalize = { result -> result.collect { row -> row.collect { it?.toString() } } }
            if (state.layout?.version == 3 && action.op in TypedHistory.WRITES) {
                // An upgrade keeps the old snapshot. Row lineage becomes observable on the next write.
                def count = state.batches.sum(0L) { it.count as long }
                def lineage = sql("SELECT count(DISTINCT _row_id),count(_last_updated_sequence_number) FROM $name")
                Assertions.assertEquals([[count,count]], lineage)
            }
            if (action.op in ['setFormat','setDistribution']) {
                def key = [setFormat:'write.format.default',setDistribution:'write.distribution-mode'][action.op]
                String value = action[IcebergLayout.FIELDS[action.op]]
                String ddl = sql("SHOW CREATE TABLE $name")[0][1]
                Assertions.assertTrue(ddl.contains('"' + key + '" = "' + value + '"'), ddl)
            }
            [false,true].each { lazy ->
                step.stage = "typed-lazy-$lazy"
                def formats = state.layout ? LakeHistory.FORMATS.iceberg : [state.table.format]
                formats.each { sql("SET enable_${it}_lazy_materialization=$lazy") }
                Assertions.assertEquals(normalize(sizes), normalize(sql(unique)), unique)
                Assertions.assertEquals(normalize(rows), normalize(sql(statement)), statement)
            }
        }
        step.cover("typed/${state.connector}/${state.table.format}")
        state.table.types.each { step.cover("type/$it") }
    }

    void close() {
        if (matrix) { other("DROP TABLE IF EXISTS $remote") }
        else { sql("DROP TABLE IF EXISTS $name") }
    }
}
