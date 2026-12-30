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

package org.apache.doris.regression.paimon

import org.apache.doris.regression.stateful.HistoryModel

import static org.apache.doris.regression.stateful.HistoryRunner.choose
import static org.apache.doris.regression.stateful.HistoryRunner.fields
import static org.apache.doris.regression.stateful.HistoryRunner.integer
import static org.apache.doris.regression.stateful.HistoryRunner.require
import static org.apache.doris.regression.stateful.HistoryRunner.validateWeights

/** Logical rows only. File layout, query results and physical snapshot IDs never determine expected values. */
class PaimonModel implements HistoryModel {
    static final List WRITERS = ['spark', 'jni', 'rust']
    static final List QUERIES = ['filter', 'aggregate', 'project']
    static final List OPS = ['insert', 'overwrite', 'delete', 'compact', 'widen', 'add', 'drop', 'rename']
    static final List MODELS = ['append', 'deduplicate', 'partial-update', 'aggregation', 'first-row']
    static final List FORMATS = ['parquet', 'orc', 'avro', 'row']

    private boolean started
    final String engine
    final boolean dv
    boolean wide
    boolean extra
    boolean renamed
    // Columns are id, value, n, partition and optionally extra. Never collapse duplicate append rows.
    List<List> rows = []
    // Only append tables allow row deletion. PK row positions survive schema changes.
    private final Map<List, Integer> positions = [:]

    PaimonModel(Map spec) {
        fields(spec, ['model', 'format', 'dv'])
        require(spec.model in MODELS && spec.format in FORMATS, 'Invalid model or format')
        require(!spec.containsKey('dv') || (spec.dv instanceof Boolean &&
                (!spec.dv || (spec.model == 'append' && spec.format in ['parquet', 'orc']))), 'Invalid DV table')
        engine = spec.model
        dv = spec.dv == true
    }

    String valueColumn() { renamed ? 'amount' : 'v' }

    String projection() { "id,${valueColumn()},n,pt" + (extra ? ',extra' : '') }

    List<String> operations() { OPS }

    void validateOptions(String op, Map options) {
        boolean write = op == null || op in ['insert', 'overwrite']
        fields(options, write ? ['writers', 'queries'] + PaimonBatch.OPTIONS : ['queries'])
        PaimonBatch.validate(options)
        [writers: WRITERS, queries: QUERIES].each { key, names ->
            def choices = options.getOrDefault(key, names)
            if (choices instanceof Map) {
                validateWeights(choices, names)
            } else {
                require(choices instanceof List && choices && names.containsAll(choices), "Invalid $key")
            }
        }
    }

    Map generate(String op, Random rng, Map options) {
        def pick = { names, choices ->
            choices instanceof Map ? choose(rng, names, choices) : choices[rng.nextInt(choices.size())]
        }
        Map step = [op: op, query: pick(QUERIES, options.getOrDefault('queries', QUERIES))]
        if (op in ['insert', 'overwrite']) {
            step.rows = new PaimonBatch(this, rng, options).generate(op)
            step.writer = pick(WRITERS, options.getOrDefault('writers', WRITERS))
        } else if (op == 'delete') {
            List target = rows[rng.nextInt(rows.size())]
            step.id = target[0]
            step.pt = target[3]
        }
        return step
    }

    private void validate(Map step) {
        require(!step.containsKey('query') || step.query in QUERIES, "Invalid query: $step.query")
        List keys = ['op', 'query']
        if (step.op in ['insert', 'overwrite']) {
            fields(step, keys + ['writer', 'rows'])
            require(step.writer in WRITERS, "Invalid writer: $step.writer")
            require(step.rows instanceof List && step.rows.size() in 1..PaimonBatch.MAX_ROWS,
                    "Expected 1..${PaimonBatch.MAX_ROWS} rows")
            Set seen = [] as Set
            step.rows.each { row ->
                require(row instanceof List && row.size() == (extra ? 5 : 4), "Invalid row width: $row")
                row.eachWithIndex { value, i ->
                    boolean nullable = i in [1, 2, 4]
                    require((nullable && value == null) || (integer(value) && ((i == 1 && wide) ||
                            (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE))), "Invalid integer: $row")
                }
                // Within one distributed statement the order of two versions is unspecified.
                require(engine == 'append' || seen.add([row[0] as int, row[3] as int]), "Duplicate key in one write: $row")
            }
        } else if (step.op == 'delete') {
            fields(step, keys + ['id', 'pt', 'requireVector'])
            require(integer(step.id) && integer(step.pt), 'Expected delete key and partition')
            require(!step.containsKey('requireVector') || step.requireVector instanceof Boolean, 'Invalid requireVector')
        } else {
            fields(step, keys)
        }
    }

    boolean accepts(String op) {
        if (!started) {
            return op in ['insert', 'overwrite']
        }
        switch (op) {
            case 'insert':
            case 'overwrite': return true
            case 'delete': return dv && !rows.isEmpty()
            case 'add': return !extra && engine in ['append', 'deduplicate']
            case 'drop': return extra
            case 'rename': return !renamed && engine in ['append', 'deduplicate']
            case 'widen': return !wide && engine in ['append', 'deduplicate']
            case 'compact': return !rows.isEmpty() && engine != 'first-row'
            default: return false
        }
    }

    void apply(Map action) {
        if (!accepts(action.op)) {
            throw new IllegalArgumentException("Cannot apply ${action.op} to $engine (${projection()})")
        }
        validate(action)
        started = true
        switch (action.op) {
            case 'add':
                extra = true
                rows = rows.collect { it + [null] }
                break
            case 'drop':
                extra = false
                rows = rows.collect { it.take(4) }
                break
            case 'rename':
                renamed = true
                break
            case 'widen':
                wide = true
                break
            case 'delete':
                if (!rows.removeAll { it[0] == action.id && it[3] == action.pt }) {
                    throw new IllegalArgumentException("Missing delete target $action")
                }
                break
            case 'overwrite':
                rows.clear()
                positions.clear()
                action.rows.each { write(it) }
                break
            case 'insert':
                action.rows.each { write(it) }
                break
            case 'compact':
                // Compaction can change files and snapshots but never the visible multiset.
                break
        }
    }

    private void write(List row) {
        if (engine == 'append') {
            rows << new ArrayList(row)
            return
        }
        def key = [row[3] as int, row[0] as int]
        Integer index = positions[key]
        if (index == null) {
            positions[key] = rows.size()
            rows << new ArrayList(row)
            return
        }
        def old = rows[index]
        if (engine == 'deduplicate') {
            rows[index] = new ArrayList(row)
        } else if (engine == 'partial-update') {
            [1, 2].each { i -> if (row[i] != null) { old[i] = row[i] } }
        } else if (engine == 'aggregation') {
            if (row[1] != null) {
                long sum = ((old[1] ?: 0) as long) + row[1]
                require(sum >= Integer.MIN_VALUE && sum <= Integer.MAX_VALUE, 'Aggregation exceeds INT range')
                old[1] = sum as int
            }
            if (row[2] != null && (old[2] == null || old[2] < row[2])) {
                old[2] = row[2]
            }
        }
        // first-row retains the original value even when a later write supplies a non-null field.
    }

    List<List> sorted() {
        rows.toSorted { a, b ->
            for (int i = 0; i < a.size(); i++) {
                int order = a[i] <=> b[i]
                if (order) {
                    return order
                }
            }
            0
        }
    }

    // SQL and the corresponding projection of the in-memory multiset. The caller supplies the table.
    List query(String kind, String table) {
        String v = valueColumn()
        switch (kind) {
            case 'aggregate':
                // Two BIGINT boundary values may overflow a BIGINT sum.
                String operand = wide ? "CAST($v AS LARGEINT)" : v
                return ["SELECT pt,count(*),count($v),sum($operand) FROM $table GROUP BY pt ORDER BY pt",
                        rows.groupBy { it[3] }.sort { a, b -> a.key <=> b.key }.collect { pt, values ->
                            def nonNull = values.collect { it[1] }.findAll { it != null }
                            [pt, values.size(), nonNull.size(), nonNull ? nonNull.sum(0G) : null]
                        }]
            case 'filter':
                return ["SELECT id,pt FROM $table WHERE $v IS NULL OR $v < 0 ORDER BY id,pt",
                        sorted().findAll { it[1] == null || it[1] < 0 }.collect { [it[0],it[3]] }.sort {
                            a, b -> a[0] <=> b[0] ?: a[1] <=> b[1]
                        }]
            case 'project':
                return ["SELECT n,$v FROM $table WHERE pt=1 ORDER BY id,$v NULLS FIRST,n NULLS FIRST",
                        sorted().findAll { it[3] == 1 }.collect { [it[2],it[1]] }]
            case 'full':
                String order = projection().split(',').collect { "$it NULLS FIRST" }.join(',')
                return ["SELECT ${projection()} FROM $table ORDER BY $order", sorted()]
            default:
                throw new IllegalArgumentException("Unknown query: $kind")
        }
    }
}
