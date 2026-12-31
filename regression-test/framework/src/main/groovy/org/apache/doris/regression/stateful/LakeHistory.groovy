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

import static org.apache.doris.regression.stateful.HistoryRunner.*

/** Duplicate-preserving tables. Each connector advertises only operations implemented by its fixture. */
class LakeHistory extends RowHistory {
    static final List WRITES = ['insert', 'overwrite', 'overwritePartition', 'insertPartition', 'merge', 'hiveInsert', 'sparkInsert']
    static final List UPDATES = ['update','sparkUpdate']
    static final List MUTATIONS = UPDATES + ['delete','sparkDelete']
    static final Map FORMATS = [hive: ['parquet', 'orc'], iceberg: ['parquet', 'orc'], lance: ['lance']]
    final String connector
    final List columns = ['id', 'v', 'n', 'pt']
    final IcebergLayout layout
    final boolean hiveDdl
    final boolean hivePartitioned
    boolean wide
    List saved
    List branchRows
    boolean indexed
    private boolean savedIndex
    private boolean changed

    LakeHistory(String connector, Map table) {
        require(FORMATS.containsKey(connector) && table.format in FORMATS[connector], "Invalid format for $connector")
        this.connector = connector
        if (connector == 'iceberg') {
            layout = new IcebergLayout(table)
        } else if (connector == 'hive') {
            fields(table, ['format','partition','hiveDdl'])
            require(table.getOrDefault('partition','identity') in ['identity','none'] &&
                    table.getOrDefault('hiveDdl',false) instanceof Boolean, 'Invalid Hive layout')
            hivePartitioned = table.partition != 'none'
            hiveDdl = table.hiveDdl == true
        } else {
            fields(table, ['format'])
        }
    }

    String valueColumn() { 'v' }
    boolean isWide() { this.@wide }
    int width() { columns.size() }
    String projection(boolean spark) { columns.join(',') }
    boolean partitioned() { hivePartitioned || layout?.partition == 'identity' }

    List<String> operations() {
        def ops = ['insert', 'overwrite', 'refresh', 'read']
        if (connector != 'lance') { ops += ['overwritePartition','insertPartition','copyPartition'] }
        if (connector != 'hive') {
            ops += ['delete','update','add','rename','drop','widen','merge','compact','deleteAll']
        }
        if (hiveDdl) { ops += ['truncate','dropPartition','add','hiveInsert'] }
        if (connector == 'iceberg') {
            ops += ['createBranch','copyToBranch','dropBranch','createTag','readTag','dropTag','rollback',
                    'rewriteManifests','rejectUpdate',
                    'upgrade','setDistribution','setFormat','setMode']
            if (layout.spark) { ops += ['setSort','setPartition','sparkInsert','sparkDelete','sparkUpdate'] }
        }
        if (connector == 'lance') { ops += ['checkpoint','restore','createIndex','dropIndex'] }
        ops
    }

    boolean accepts(String op, Map options) {
        // Branch reads share the current projection. Keep it fixed until the branch is dropped.
        if (branchRows != null && op in ['add','rename','drop','widen']) { return false }
        switch (op) {
            case 'insertPartition':
            case 'overwritePartition': return partitioned()
            case 'createBranch': return rows && branchRows == null
            case 'copyToBranch': return branchRows != null && rows && rows.size() <= RowBatch.MAX_ROWS
            case 'dropBranch': return branchRows != null
            case 'dropIndex': return indexed
            case 'copyPartition': return rows && rows.size() <= RowBatch.MAX_ROWS
            case 'dropPartition': return hivePartitioned && rows
            case 'sparkDelete':
            case 'sparkUpdate': return rows && layout.version >= 2
            case 'delete':
            case 'update':
            case 'deleteAll':
            case 'merge': return rows && (!layout || (layout.version > 1 && layout.mode == 'merge-on-read'))
            case 'rejectUpdate': return rows && layout.version > 1 && layout.mode == 'copy-on-write'
            case 'add': return saved == null && width() == 4
            case 'rename': return saved == null && columns.last() == 'x'
            case 'drop': return saved == null && width() == 5
            case 'widen': return saved == null && !wide
            case 'createTag':
            case 'checkpoint': return rows && saved == null
            case 'dropTag':
            case 'readTag': return saved != null
            case 'restore':
            case 'rollback': return saved != null && changed
            case 'rewriteManifests':
            case 'createIndex':
            case 'truncate': return !rows.isEmpty()
            case 'compact': return rows.size() >= 2
            case 'setSort': return layout.spark
            default: return !IcebergLayout.FIELDS.containsKey(op) || layout.choices(op)
        }
    }

    void validateOptions(String op, Map options) {
        List keys = ['queries']
        if (op == null || op in WRITES) { keys += RowBatch.OPTIONS }
        if (op in MUTATIONS) {
            keys += 'predicates'
            if (options.containsKey('predicates')) {
                require(options.predicates instanceof Map, 'Expected predicate weights')
                validateWeights(options.predicates, RowPredicate.KEYS.keySet().toList())
            }
        }
        if (op in UPDATES) {
            keys += 'columns'
            def names = options.getOrDefault('columns', ['v'])
            require(names instanceof List && names && ['v','n'].containsAll(names), 'Invalid columns')
        }
        if (op == 'setSort') {
            keys += 'sorts'
            if (options.containsKey('sorts')) {
                require(options.sorts instanceof List && options.sorts, 'Expected sort choices')
                options.sorts.each { IcebergLayout.validateSort(it) }
            }
        }
        fields(options, keys)
        RowBatch.validate(options)
        def queries = options.getOrDefault('queries', QUERIES)
        require(queries instanceof List && queries && QUERIES.containsAll(queries), 'Invalid queries')
    }

    Map generate(String op, Random rng, Map options) {
        def pick = { list -> list[rng.nextInt(list.size())] }
        Map action = [op: op, query: pick(options.getOrDefault('queries', QUERIES))]
        if (op in WRITES) {
            def input = op == 'merge' ? rows.groupBy { [it[0],it[3]] }.values().collect { it.first() } : rows
            String kind = op == 'hiveInsert' && hivePartitioned ? 'insertPartition' : op
            action.rows = new RowBatch(rng, options).generate(kind, input, wide,
                    width() == 5 ? ['INT'] : [], op == 'merge')
        } else if (op in MUTATIONS) {
            action += RowPredicate.generate(pick(rows), rng, options.predicates)
            if (op in UPDATES) {
                action.column = pick(options.columns ?: ['v'])
                action.set = rng.nextBoolean() ? null : rng.nextInt()
            }
        } else if (op in ['copyPartition','copyToBranch','dropPartition']) {
            action.pt = pick(rows)[3]
        } else if (IcebergLayout.FIELDS.containsKey(op)) {
            action += layout.generate(op, rng, options)
        }
        action
    }

    private void write(Map action) {
        fields(action, ['op','rows','query'])
        require(action.rows instanceof List && action.rows.size() in 1..RowBatch.MAX_ROWS, 'Invalid batch')
        action.rows.each { row ->
            require(row instanceof List && row.size() == width(), "Expected ${width()} columns")
            row.eachWithIndex { value, i ->
                require(value == null ? !(i in [0,3]) : RowBatch.fits(value, i == 1 && wide ? 'BIGINT' : 'INT'),
                        "Invalid value for ${columns[i]}")
            }
        }
        Set partitions = action.rows.collect { it[3] } as Set
        if (action.op in ['insertPartition','overwritePartition'] || (action.op == 'hiveInsert' && hivePartitioned)) {
            require(partitions.size() == 1, 'Expected one partition')
        }
        if (action.op == 'merge') {
            // Multiple target rows may match a single source row. Preserve their multiplicity.
            def key = { row -> [row[0] as int, row[3] as int] }
            def source = action.rows.collectEntries { [(key(it)): it] }
            require(source.size() == action.rows.size(), 'Duplicate merge source key')
            def existing = rows.collect(key) as Set
            rows = rows.collect { new ArrayList(source[key(it)] ?: it) }
            source.each { k, row -> if (!existing.contains(k)) { rows << new ArrayList(row) } }
            return
        }
        if (action.op == 'overwritePartition' || (action.op == 'overwrite' && hivePartitioned)) {
            rows.removeAll { it[3] in partitions }
        } else if (action.op == 'overwrite') {
            indexed = false
            rows.clear()
        }
        rows.addAll(action.rows.collect { new ArrayList(it) })
    }

    void apply(Map action) {
        String op = action.op
        require(op in operations() && accepts(op, [:]), "Illegal $connector operation: $op")
        require(!action.containsKey('query') || action.query in QUERIES, 'Invalid query')
        if (IcebergLayout.FIELDS.containsKey(op)) {
            layout.apply(action)
            return
        }
        if (op in WRITES) {
            write(action)
        } else if (op in ['copyPartition','copyToBranch','dropPartition']) {
            fields(action, ['op','query','pt'])
            require(RowBatch.fits(action.pt, 'INT') && rows.any { it[3] == action.pt }, 'Missing partition')
            if (op == 'copyToBranch') {
                branchRows.addAll(rows.findAll { it[3] == action.pt }.collect { new ArrayList(it) })
                return
            }
            if (op == 'dropPartition') {
                rows.removeAll { it[3] == action.pt }
            } else {
                rows.addAll(rows.findAll { it[3] == action.pt }.collect { new ArrayList(it) })
            }
        } else if (op in MUTATIONS) {
            List options = op in UPDATES ? ['column','set'] : []
            if (layout?.version == 3 && layout.mode == 'merge-on-read') {
                options += 'requireVector'
                require(action.getOrDefault('requireVector', false) instanceof Boolean, 'Invalid requireVector')
            }
            options += 'expectNoMatch'
            require(action.getOrDefault('expectNoMatch', false) instanceof Boolean, 'Invalid expectNoMatch')
            require(!(action.expectNoMatch && action.requireVector), 'No-op cannot require a deletion vector')
            RowPredicate.validate(action, options, wide)
            def matches = { RowPredicate.matches(action, it) }
            if (action.expectNoMatch) {
                require(!rows.any(matches), 'Expected an unmatched predicate')
            } else {
                require(rows.any(matches), 'Missing target')
            }
            if (!(op in UPDATES)) {
                rows.removeAll(matches)
            } else {
                def column = action.getOrDefault('column','v')
                require(column in ['v','n'] && action.containsKey('set') && (action.set == null ||
                        RowBatch.fits(action.set, wide && column == 'v' ? 'BIGINT' : 'INT')), 'Invalid update')
                rows.findAll(matches).each { it[columns.indexOf(column)] = action.set }
            }
            if (action.expectNoMatch) { return }
        } else if (op == 'compact') {
            fields(action, ['op','query','requireRewrite'])
            require(action.getOrDefault('requireRewrite', false) instanceof Boolean, 'Invalid requireRewrite')
            return
        } else {
            fields(action, ['op','query'])
            switch (op) {
                case 'createBranch': branchRows = rows.collect { new ArrayList(it) }; return
                case 'dropBranch': branchRows = null; return
                case 'createIndex': indexed = true; return
                case 'dropIndex': indexed = false; return
                case 'createTag':
                case 'checkpoint':
                    savedIndex = indexed
                    saved = rows.collect { new ArrayList(it) }
                    changed = false
                    return
                case 'dropTag': saved = null; return
                case 'restore':
                case 'rollback':
                    rows = saved.collect { new ArrayList(it) }
                    if (op == 'restore') {
                        indexed = savedIndex
                        saved = null
                    }
                    changed = false
                    return
                case 'truncate':
                case 'deleteAll': rows.clear(); break
                case 'add':
                    columns.add('x')
                    rows.each { it.add(null) }
                    return
                case 'rename': columns[4] = 'y'; return
                case 'drop':
                    columns.removeLast()
                    rows.each { it.removeLast() }
                    return
                case 'widen': wide = true; return
                default: return
            }
        }
        changed = true
    }
}
