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

import org.apache.doris.regression.stateful.RowBatch
import org.apache.doris.regression.stateful.RowHistory
import org.apache.doris.regression.stateful.RowPredicate

import static org.apache.doris.regression.stateful.HistoryRunner.choose
import static org.apache.doris.regression.stateful.HistoryRunner.fields
import static org.apache.doris.regression.stateful.HistoryRunner.integer
import static org.apache.doris.regression.stateful.HistoryRunner.require
import static org.apache.doris.regression.stateful.HistoryRunner.validateWeights

/** Logical rows only. File layout, query results and physical snapshot IDs never determine expected values. */
class PaimonModel extends RowHistory {
    static final List WRITERS = ['spark', 'jni', 'rust']
    static final List WRITES = ['insert', 'overwrite', 'overwritePartition', 'insertPartition']
    static final List OPS = WRITES + ['merge', 'read', 'refresh', 'delete', 'update', 'truncate', 'compact', 'schemaEvolution',
                                     'createTag', 'readTag', 'dropTag', 'rollback'] + PaimonSchema.ALIASES.keySet() +
            ['createBranch','insertBranch','readBranch','dropBranch','startIncremental','readIncremental',
             'readAudit','readOptimized','rejectUpdate','fastForward','dropPartition']
    static final Map PREDICATES = RowPredicate.KEYS
    static final List MODELS = ['append', 'deduplicate', 'partial-update', 'aggregation', 'first-row']
    static final List FORMATS = ['parquet', 'orc', 'avro', 'row']

    private boolean started
    private final Map table
    final String engine
    final boolean dv
    final boolean sequence
    final boolean tracking
    PaimonModel branch
    List delta
    final PaimonSchema schema = new PaimonSchema()
    private final Set<Integer> recent = [] as Set
    private int revision
    private int tagRevision
    private List taggedPartitions
    private boolean changed
    private boolean pendingSchema
    List<List> tagged
    private final Map<List, Integer> positions = [:]

    PaimonModel(Map spec) {
        fields(spec, ['model', 'format', 'dv', 'bucket', 'sequence', 'tracking'])
        require(spec.getOrDefault('sequence',false) instanceof Boolean &&
                (!spec.sequence || spec.model == 'deduplicate'), 'Sequence requires deduplicate')
        require(spec.getOrDefault('tracking',false) instanceof Boolean &&
                (!spec.tracking || (spec.model == 'append' && !spec.bucket)), 'Tracking requires bucket-unaware append')
        sequence = spec.sequence == true
        tracking = spec.tracking == true
        require(!spec.containsKey('bucket') || (integer(spec.bucket) &&
                (spec.bucket in 1..1024 || (spec.bucket == -1 && spec.model == 'deduplicate'))),
                'Expected 1..1024 buckets or -1 for dynamic deduplication')
        require(spec.model in MODELS && spec.format in FORMATS, 'Invalid model or format')
        require(!spec.containsKey('dv') || (spec.dv instanceof Boolean &&
                (!spec.dv || (spec.model == 'append' && spec.format in ['parquet', 'orc']))), 'Invalid DV table')
        table = new LinkedHashMap(spec)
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
        if (op == null || op in WRITES) { keys += ['writers'] + RowBatch.OPTIONS }
        if (op in ['merge','insertBranch']) { keys += RowBatch.OPTIONS }
        if (op in ['merge','update','delete']) {
            keys += 'executors'
            if (options.containsKey('executors')) {
                def names = engine == 'deduplicate' ? ['spark','doris'] : ['spark']
                require(options.executors instanceof Map, 'Expected executor weights')
                validateWeights(options.executors, names)
            }
        }
        if (op == 'update') {
            keys += 'columns'
            def names = options.getOrDefault('columns', ['v'])
            require(names instanceof List && names && ['v','n'].containsAll(names), 'Invalid columns')
        }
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
        RowBatch.validate(options)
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
        if (op == 'dropPartition') { step.pt = partitions()[rng.nextInt(recent.size())] }
        if (op == 'refresh') { step.scope = ['table','database','catalog'][rng.nextInt(3)] }
        if (op in ['merge','update','delete'] && options.executors) {
            step.executor = choose(rng, ['spark','doris'], options.executors)
        }
        if (op in WRITES || op in ['merge','insertBranch']) {
            step.rows = new RowBatch(rng, options).generate(op, rows, wide,
                    schema.slots.drop(4).collect { schema.types[it] }, engine != 'append', engine == 'aggregation')
            if (sequence) { step.rows.each { it[2] = rng.nextInt() } }
            if (op in WRITES) { step.writer = pick(WRITERS, options.getOrDefault('writers', WRITERS)) }
        } else if (op in ['delete', 'update']) {
            List target = rows[rng.nextInt(rows.size())]
            step += RowPredicate.generate(target, rng, options.predicates)
            if (op == 'update') {
                if (options.columns) { step.column = pick(['v','n'], options.columns) }
                step.set = target[step.column == 'n' ? 2 : 1] == null ? 17 : null
            }
        } else if (op == 'schemaEvolution') {
            step += schema.generate(rng, options)
        } else if (op == 'compact') {
            step += PaimonCompaction.generate(rng, options, partitions())
        }
        return step
    }

    private void validateWrite(Map step) {
        fields(step, ['op','query','rows'] + (step.op == 'merge' ? ['executor'] : ['writer']))
        if (step.op == 'merge') { checkExecutor(step) }
        require(step.op == 'merge' || step.writer in WRITERS, "Invalid writer: $step.writer")
        require(step.rows instanceof List && step.rows.size() in 1..RowBatch.MAX_ROWS,
                "Expected 1..${RowBatch.MAX_ROWS} rows")
        Set seen = [] as Set
        step.rows.each { row ->
            require(row instanceof List && row.size() == schema.slots.size(), "Invalid row width: $row")
            row.eachWithIndex { value, i ->
                require((!(i in [0,3]) && value == null) || RowBatch.fits(value, schema.types[schema.slots[i]]),
                        "Invalid integer: $row")
            }
            if (sequence) { require(row[2] != null, 'Expected non-null sequence n') }
            // Within one distributed statement the order of two versions is unspecified.
            require(engine == 'append' || seen.add([row[0] as int, row[3] as int]), "Duplicate key in one write: $row")
            require(!(step.op in ['overwritePartition','insertPartition']) || row[3] == step.rows[0][3], 'Expected a single partition')
        }
    }

    boolean accepts(String op, Map options = [:]) {
        if (!started) { return op in ['insert', 'overwrite', 'insertPartition'] }
        boolean simple = engine in ['append', 'deduplicate']
        if (delta != null && !(op in ['insert','insertPartition','read','refresh','readIncremental'])) { return false }
        if (branch != null && op in ['schemaEvolution','add','drop','rename','widen','rollback','dropTag']) { return false }
        if (sequence && op in ['merge','delete','update']) { return false }
        switch (op) {
            case 'insert':
            case 'overwrite':
            case 'read':
            case 'refresh':
            case 'insertPartition':
            case 'overwritePartition': return true
            case 'createBranch': return branch == null && tagged != null && revision == 0 && simple
            case 'dropPartition': return !recent.isEmpty()
            case 'fastForward': return branch != null && branch.changed && !changed
            case 'insertBranch':
            case 'readBranch':
            case 'dropBranch': return branch != null
            case 'startIncremental': return engine == 'append' && rows && !pendingSchema && branch == null
            case 'readIncremental': return delta != null && !delta.isEmpty()
            case 'readAudit':
            case 'readOptimized': return engine == 'append' && !pendingSchema
            case 'rejectUpdate': return engine != 'deduplicate' && rows
            case 'merge': return engine == 'deduplicate' && width() == 4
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

    private void checkExecutor(Map step) {
        def executor = step.getOrDefault('executor','spark')
        require(executor == 'spark' || (executor == 'doris' && engine == 'deduplicate'),
                'Doris mutations require deduplicate')
    }

    private void mutate(Map action) {
        checkExecutor(action)
        require(action.getOrDefault('expectNoMatch',false) instanceof Boolean, 'Invalid expectNoMatch')
        def predicate = action.getOrDefault('predicate', 'key')
        RowPredicate.validate(action, ['executor','expectNoMatch'] +
                (action.op == 'update' ? ['set','column'] : ['requireVector']), wide)
        def vector = action.getOrDefault('requireVector', false)
        require(vector instanceof Boolean && (!vector || (dv && predicate == 'key')), 'Invalid requireVector')
        def matches = { row -> RowPredicate.matches(action, row) }
        if (action.expectNoMatch) {
            require(!vector && !rows.any(matches), 'Expected an unmatched predicate')
            if (action.op == 'delete') { return }
        }
        if (action.op == 'delete') {
            require(rows.removeAll(matches), 'Missing delete target')
            reindex()
        } else {
            def column = action.getOrDefault('column','v')
            int index = column == 'n' ? 2 : 1
            require(column in ['v','n'] && action.containsKey('set') && (action.set == null ||
                    RowBatch.fits(action.set, schema.types[schema.slots[index]])), 'Invalid update value')
            List targets = rows.findAll(matches)
            require(action.expectNoMatch || targets.any { it[index] != action.set }, 'Update must change at least one value')
            targets.each { row ->
                row[index] = action.set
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
        if (action.op == 'refresh') {
            fields(action, ['op','query','scope'])
            require(action.getOrDefault('scope','table') in ['table','database','catalog'], 'Invalid refresh scope')
            return
        }
        if (action.op == 'insertBranch') {
            fields(action, ['op','rows','query'])
            branch.apply([op:'insert',rows:action.rows,writer:'spark'])
            return
        }
        if (action.op in WRITES || action.op == 'merge') {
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
                if (delta != null) { delta << new ArrayList(row) }
            }
        } else if (action.op in ['update', 'delete']) {
            mutate(action)
            if (action.expectNoMatch) { return }
        } else if (action.op == 'dropPartition') {
            fields(action, ['op','pt','query'])
            require(RowBatch.fits(action.pt, 'INT') && rows.removeAll { it[3] == action.pt }, 'Missing partition')
            reindex()
        } else if (action.op == 'compact') {
            PaimonCompaction.validate(action, partitions(), dv)
            return
        } else {
            if (action.op != 'schemaEvolution') { fields(action, ['op', 'query']) }
            switch (action.op) {
                case 'startIncremental': delta = []; return
                case 'readIncremental': delta = null; return
                case 'createBranch':
                    branch = new PaimonModel(table)
                    branch.recent.addAll(taggedPartitions)
                    branch.rows = tagged.collect { new ArrayList(it) }
                    branch.reindex()
                    return
                case 'fastForward':
                    // Publish the fork without sharing mutable rows or the partition recency set.
                    rows = branch.rows.collect { new ArrayList(it) }
                    recent.clear()
                    recent.addAll(branch.partitions())
                    reindex()
                    changed = true
                    return
                case 'dropBranch': branch = null; return
                case 'readBranch':
                case 'readAudit':
                case 'readOptimized':
                case 'rejectUpdate': return
                case 'createTag':
                    tagged = rows.collect { new ArrayList(it) }
                    taggedPartitions = partitions()
                    tagRevision = revision
                    changed = false
                    return
                case 'dropTag': tagged = null; return
                case 'read':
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
            // Sequence ordering is per primary key and independent of commit order.
            if (!sequence || row[2] >= old[2]) { rows[index] = row }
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

    int width() { schema.slots.size() }

    String projection(boolean spark) { schema.projection(spark) }
}
