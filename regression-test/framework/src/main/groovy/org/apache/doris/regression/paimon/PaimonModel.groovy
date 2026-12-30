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
    static final List QUERIES = ['filter', 'aggregate', 'project', 'range', 'distinct', 'topN', 'point']
    static final List WRITES = ['insert', 'overwrite', 'overwritePartition']
    static final List OPS = WRITES + ['delete', 'update', 'truncate', 'compact', 'schemaEvolution',
                                     'createTag', 'readTag', 'dropTag', 'rollback'] + PaimonSchema.ALIASES.keySet()
    static final Map PREDICATES = [key: ['id', 'pt'], partition: ['pt'], id: ['id'], value: ['value']]
    static final List MODELS = ['append', 'deduplicate', 'partial-update', 'aggregation', 'first-row']
    static final List FORMATS = ['parquet', 'orc', 'avro', 'row']

    private boolean started
    final String engine
    final boolean dv
    final PaimonSchema schema = new PaimonSchema()
    private final Set<Integer> recent = [] as Set
    private int revision
    private int tagRevision
    private List taggedPartitions
    private boolean changed
    private boolean pendingSchema
    List<List> tagged
    List<List> rows = []
    private final Map<List, Integer> positions = [:]

    PaimonModel(Map spec) {
        fields(spec, ['model', 'format', 'dv'])
        require(spec.model in MODELS && spec.format in FORMATS, 'Invalid model or format')
        require(!spec.containsKey('dv') || (spec.dv instanceof Boolean &&
                (!spec.dv || (spec.model == 'append' && spec.format in ['parquet', 'orc']))), 'Invalid DV table')
        engine = spec.model
        dv = spec.dv == true
    }

    String valueColumn() { schema.slots[1] }

    boolean isWide() { schema.types[valueColumn()] == 'BIGINT' }

    List partitions() { recent.toList() }

    String projection() { schema.projection(false) }

    List<String> operations() { OPS }

    void validateOptions(String op, Map options) {
        List keys = ['queries']
        if (op == null || op in WRITES) { keys += ['writers'] + PaimonBatch.OPTIONS }
        if (op == 'schemaEvolution') {
            keys += PaimonSchema.OPTIONS
            PaimonSchema.validateOptions(options)
        }
        if (op == 'compact') {
            keys += PaimonCompaction.OPTIONS
            PaimonCompaction.validateOptions(options, dv)
        }
        if (op in ['delete', 'update']) {
            keys += 'predicates'
            if (options.containsKey('predicates')) {
                require(options.predicates instanceof Map, 'Expected predicate weights')
                validateWeights(options.predicates, PREDICATES.keySet().toList())
            }
        }
        fields(options, keys)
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
        if (op in WRITES) {
            step.rows = new PaimonBatch(this, rng, options).generate(op)
            step.writer = pick(WRITERS, options.getOrDefault('writers', WRITERS))
        } else if (op in ['delete', 'update']) {
            List target = rows[rng.nextInt(rows.size())]
            step.predicate = choose(rng, PREDICATES.keySet().toList(), options.predicates ?: [key: 1])
            step += [id: target[0], pt: target[3], value: target[1]].subMap(PREDICATES[step.predicate])
            if (op == 'update') { step.set = target[1] == null ? 17 : null }
        } else if (op == 'schemaEvolution') {
            step += schema.generate(rng, options)
        } else if (op == 'compact') {
            step += PaimonCompaction.generate(rng, options, partitions())
        }
        return step
    }

    private void validateWrite(Map step) {
        fields(step, ['op', 'query', 'writer', 'rows'])
        require(step.writer in WRITERS, "Invalid writer: $step.writer")
        require(step.rows instanceof List && step.rows.size() in 1..PaimonBatch.MAX_ROWS,
                "Expected 1..${PaimonBatch.MAX_ROWS} rows")
        Set seen = [] as Set
        step.rows.each { row ->
            require(row instanceof List && row.size() == schema.slots.size(), "Invalid row width: $row")
            row.eachWithIndex { value, i ->
                require((!(i in [0,3]) && value == null) || PaimonSchema.fits(value, schema.types[schema.slots[i]]),
                        "Invalid integer: $row")
            }
            // Within one distributed statement the order of two versions is unspecified.
            require(engine == 'append' || seen.add([row[0] as int, row[3] as int]), "Duplicate key in one write: $row")
            require(step.op != 'overwritePartition' || row[3] == step.rows[0][3], 'Expected a single partition')
        }
    }

    boolean accepts(String op, Map options = [:]) {
        if (!started) { return op in ['insert', 'overwrite'] }
        boolean simple = engine in ['append', 'deduplicate']
        switch (op) {
            case 'insert':
            case 'overwrite':
            case 'overwritePartition': return true
            case 'update':
            case 'delete': return simple && !rows.isEmpty()
            case 'truncate': return !rows.isEmpty()
            case 'schemaEvolution': return simple && schema.choices(options)
            case 'add': return simple && !('extra' in schema.slots) && schema.order.size() < 32
            case 'drop': return 'extra' in schema.slots
            case 'rename': return simple && valueColumn() == 'v'
            case 'widen': return simple && !wide
            case 'compact': return !rows.isEmpty() && engine != 'first-row' &&
                    PaimonCompaction.scopes(options, recent.size())
            case 'createTag': return tagged == null && !pendingSchema
            case 'readTag':
            case 'dropTag': return tagged != null
            case 'rollback': return tagged != null && changed && revision == tagRevision
            default: return false
        }
    }

    private void touch(def pt) {
        recent.remove(pt as int)
        recent.add(pt as int)
    }

    private void reindex() {
        positions.clear()
        def live = [] as Set
        rows.eachWithIndex { row, i ->
            live.add(row[3] as int)
            if (engine != 'append') { positions[[row[3] as int, row[0] as int]] = i }
        }
        recent.retainAll(live)
    }

    private void applyDefaults(List row) {
        schema.defaults.each { name, value ->
            int index = schema.slots.indexOf(name)
            if (row[index] == null) { row[index] = value }
        }
    }

    private void mutate(Map action) {
        def predicate = action.getOrDefault('predicate', 'key')
        def keys = PREDICATES[predicate]
        require(keys != null, 'Unknown predicate')
        fields(action, ['op', 'query', 'predicate'] + keys + (action.op == 'update' ? ['set'] : ['requireVector']))
        keys.each { k ->
            require(action.containsKey(k) && (k == 'value' ? action.value == null ||
                    PaimonSchema.fits(action.value, schema.types[valueColumn()]) : PaimonSchema.fits(action[k], 'INT')),
                    "Invalid $k")
        }
        def vector = action.getOrDefault('requireVector', false)
        require(vector instanceof Boolean && (!vector || (dv && predicate == 'key')), 'Invalid requireVector')
        def matches = { row ->
            switch (predicate) {
                case 'partition': return row[3] == action.pt
                case 'id': return row[0] == action.id
                case 'value': return row[1] == action.value
                default: return row[0] == action.id && row[3] == action.pt
            }
        }
        if (action.op == 'delete') {
            require(rows.removeAll(matches), 'Missing delete target')
            reindex()
        } else {
            require(action.containsKey('set') && (action.set == null ||
                    PaimonSchema.fits(action.set, schema.types[valueColumn()])), 'Invalid update value')
            List targets = rows.findAll(matches)
            require(targets.any { it[1] != action.set }, 'Update must change at least one value')
            targets.each { row ->
                row[1] = action.set
                // Spark rewrites the matched row, filling defaults even for untouched historical fields.
                applyDefaults(row)
                touch(row[3])
            }
        }
    }

    void apply(Map action) {
        require(accepts(action.op), "Cannot apply ${action.op} to $engine (${projection()})")
        require(!action.containsKey('query') || action.query in QUERIES, "Invalid query: $action.query")
        started = true
        if (action.op in WRITES) {
            validateWrite(action)
            if (action.op == 'overwrite') {
                rows.clear()
                reindex()
            } else if (action.op == 'overwritePartition') {
                rows.removeAll { it[3] == action.rows[0][3] }
                reindex()
            }
            action.rows.each { input ->
                List row = new ArrayList(input)
                applyDefaults(row)
                touch(row[3])
                write(row)
            }
        } else if (action.op in ['update', 'delete']) {
            mutate(action)
        } else if (action.op == 'compact') {
            PaimonCompaction.validate(action, partitions(), dv)
            return
        } else {
            if (action.op != 'schemaEvolution') { fields(action, ['op', 'query']) }
            switch (action.op) {
                case 'createTag':
                    tagged = rows.collect { new ArrayList(it) }
                    taggedPartitions = partitions()
                    tagRevision = revision
                    changed = false
                    return
                case 'dropTag': tagged = null; return
                case 'readTag': return
                case 'rollback':
                    rows = tagged.collect { new ArrayList(it) }
                    recent.clear()
                    recent.addAll(taggedPartitions)
                    reindex()
                    changed = false
                    return
                case 'truncate':
                    rows.clear()
                    reindex()
                    break
                default:
                    schema.apply(action, rows)
                    if (action.nullable == false) { return }
                    pendingSchema = true
                    revision++
                    return
            }
        }
        changed = true
        pendingSchema = false
    }

    private void write(List row) {
        if (engine == 'append') {
            rows << row
            return
        }
        def key = [row[3] as int, row[0] as int]
        Integer index = positions[key]
        if (index == null) {
            positions[key] = rows.size()
            rows << row
            return
        }
        def old = rows[index]
        if (engine == 'deduplicate') {
            rows[index] = row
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
    List query(String kind, String table, boolean spark = false) {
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
            case 'range':
                return ["SELECT id,$v,n,pt FROM $table WHERE $v BETWEEN -7 AND 11 AND pt IN (0,1) " +
                        "ORDER BY id,$v,n NULLS FIRST,pt",
                        sorted().findAll { it[1] != null && it[1] >= -7 && it[1] <= 11 && it[3] in [0,1] }
                                .collect { it.take(4) }]
            case 'distinct':
                return ["SELECT DISTINCT pt,id FROM $table ORDER BY pt,id",
                        rows.collect { [it[3],it[0]] }.toSet().sort { a, b -> a[0] <=> b[0] ?: a[1] <=> b[1] }]
            case 'topN':
                return ["SELECT id,$v,n,pt FROM $table ORDER BY id DESC,$v DESC NULLS LAST," +
                        "n DESC NULLS LAST,pt DESC LIMIT 3", sorted().reverse().take(3).collect { it.take(4) }]
            case 'point':
                def key = rows ? rows.last() : [0,null,null,0]
                return ["SELECT $v,n FROM $table WHERE pt=${key[3]} AND id=${key[0]} ORDER BY $v NULLS FIRST,n NULLS FIRST",
                        sorted().findAll { it[3] == key[3] && it[0] == key[0] }.collect { [it[1],it[2]] }]
            case 'full':
                String order = (1..schema.slots.size()).collect { "$it NULLS FIRST" }.join(',')
                return ["SELECT ${schema.projection(spark)} FROM $table ORDER BY $order", sorted()]
            default:
                throw new IllegalArgumentException("Unknown query: $kind")
        }
    }
}
