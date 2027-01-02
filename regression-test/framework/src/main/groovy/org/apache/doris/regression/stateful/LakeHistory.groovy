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
    static final List WRITES = ['insert', 'overwrite', 'overwritePartition', 'insertPartition', 'merge', 'hiveInsert', 'sparkInsert',
                                'hiveOverwrite', 'dynamicOverwrite', 'insertDefault', 'sparkMerge', 'mergeDelete', 'insertNullPartition']
    static final List UPDATES = ['update','sparkUpdate']
    static final List MUTATIONS = UPDATES + ['delete','sparkDelete']
    static final Map FORMATS = [hive: ['parquet', 'orc', 'text'], iceberg: ['parquet', 'orc'], lance: ['lance']]
    final String connector
    final List columns = ['id', 'v', 'n', 'pt']
    final IcebergLayout layout
    final boolean hiveDdl
    final boolean hivePartitioned
    final boolean search
    final Set searchIndexes = [] as Set
    // Appends leave an unindexed suffix. Deletes retain the relative order of the surviving rows.
    int textPrefix
    private int savedTextPrefix
    private Set branchSearch
    private int branchTextPrefix
    private Set savedSearch
    boolean wide
    List saved
    List branchRows
    final Set<Integer> hivePartitions = [] as Set
    String indexKind
    private String savedIndex
    private Integer columnDefault
    private boolean evolved
    private boolean atFork
    private boolean branchAdvanced
    private boolean orphan
    private boolean tag
    private boolean changed

    boolean isIndexed() { indexKind != null }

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
            fields(table, ['format','search'])
            require(table.getOrDefault('search',false) instanceof Boolean, 'Expected boolean search')
            search = table.search == true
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
        if (connector == 'hive') { ops += 'rejectTransactionalCreate' }
        if (hivePartitioned) { ops += ['insertNullPartition','readPartitions'] }
        if (hiveDdl) {
            ops += ['hiveOverwrite','addPartition','renamePartition','truncatePartition','repairPartitions']
        }
        if (layout) {
            ops += ['overwriteBranch','fastForward','setCurrentSnapshot','expireSnapshot','dynamicOverwrite',
                    'overwriteEmpty','mergeDelete','insertDefault','alterPartition']
            if (layout.spark) { ops += 'sparkMerge' }
            if (layout.equalityDeletes) { ops += 'equalityDelete' }
        }
        if (connector == 'lance') {
            ops += ['createBranch','copyToBranch','dropBranch','createTag','readTag','dropTag','replaceTag',
                    'optimizeIndex','indexLookup']
        }
        if (search) { ops += ['createVectorIndex','vectorSearch','createTextIndex','textSearch'] }
        ops
    }

    Map searchView(String ref) {
        switch (ref) {
            case 'main': return [rows:rows, indexes:searchIndexes, textPrefix:textPrefix]
            case 'branch': return [rows:branchRows, indexes:branchSearch, textPrefix:branchTextPrefix]
            case 'tag':
            case 'checkpoint':
                require((ref == 'tag') == tag, 'Wrong kind of saved reference')
                return [rows:saved, indexes:savedSearch, textPrefix:savedTextPrefix]
            default: throw new IllegalArgumentException("Unknown Lance reference: $ref")
        }
    }

    private List searchRefs(String op) {
        def refs = ['main']
        if (saved != null) { refs.add(tag ? 'tag' : 'checkpoint') }
        if (branchRows != null) { refs.add('branch') }
        refs.findAll {
            def view = searchView(it)
            view.rows && view.rows.size() <= RowBatch.MAX_ROWS &&
                    (op != 'textSearch' || 'body' in view.indexes)
        }
    }

    boolean accepts(String op, Map options) {
        // Branch reads share the current projection. Keep it fixed until the branch is dropped.
        if ((branchRows != null || search) && op in ['add','rename','drop','widen']) { return false }
        switch (op) {
            case 'createVectorIndex':
            case 'createTextIndex': return rows && rows.size() <= RowBatch.MAX_ROWS
            case 'vectorSearch':
            case 'textSearch': return !searchRefs(op).isEmpty()
            case 'insertPartition': return partitioned()
            case 'overwritePartition':
                // Old data files can span new partitions after spec evolution, so a filtered overwrite is unsafe.
                return partitioned() && !evolved
            case 'addPartition':
            case 'repairPartitions': return hivePartitioned
            case 'renamePartition':
            case 'truncatePartition':
            case 'dropPartition': return hivePartitioned && hivePartitions.any { it != null }
            case 'dynamicOverwrite': return layout.partition == 'identity' && !evolved
            case 'overwriteEmpty': return rows && branchRows == null
            case 'insertDefault': return width() == 5
            case 'equalityDelete': return rows && layout.version > 1 && layout.partition == 'none'
            case 'sparkMerge': return rows && layout.version >= 2
            case 'createBranch': return rows && branchRows == null && layout?.version != 1
            case 'overwriteBranch': return branchRows != null && rows && rows.size() <= RowBatch.MAX_ROWS
            case 'fastForward': return branchAdvanced && atFork
            case 'setCurrentSnapshot': return branchAdvanced
            case 'expireSnapshot': return orphan && branchRows == null && saved == null
            case 'replaceTag': return tag && rows
            case 'optimizeIndex':
            case 'indexLookup': return indexed && rows
            case 'copyToBranch': return branchRows != null && rows && rows.size() <= RowBatch.MAX_ROWS
            case 'dropBranch': return branchRows != null
            case 'dropIndex': return indexed
            case 'copyPartition': return rows.any { it[3] != null } && rows.size() <= RowBatch.MAX_ROWS
            case 'mergeDelete': return rows && layout.version > 1 && layout.mode == 'merge-on-read'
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
            case 'checkpoint': return rows && saved == null && layout?.version != 1
            case 'dropTag':
            case 'readTag': return tag
            case 'restore': return saved != null && !tag && changed
            case 'rollback': return tag && changed && branchRows == null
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
            boolean merge = op in ['merge','sparkMerge']
            if (op == 'mergeDelete') { return action + [rows:[new ArrayList(pick(rows))]] }
            def input = merge ? rows.groupBy { [it[0],it[3]] }.values().collect { it.first() } : rows
            String kind = op in ['hiveInsert','hiveOverwrite'] && hivePartitioned ? 'insertPartition' : op
            action.rows = new RowBatch(rng, options).generate(kind, input, wide,
                    width() == 5 && op != 'insertDefault' ? ['INT'] : [], merge)
            if (op == 'insertNullPartition') { action.rows.each { it[3] = null } }
        } else if (op in MUTATIONS) {
            action += RowPredicate.generate(pick(rows), rng, options.predicates)
            if (op in UPDATES) {
                action.column = pick(options.columns ?: ['v'])
                action.set = rng.nextBoolean() ? null : rng.nextInt()
            }
        } else if (op in ['addPartition','renamePartition','truncatePartition','dropPartition']) {
            int fresh = 0
            while (hivePartitions.contains(fresh)) { fresh++ }
            action.pt = op == 'addPartition' ? fresh : pick(hivePartitions.findAll { it != null }.toList())
            if (op == 'renamePartition') { action.to = fresh }
        } else if (op == 'createIndex') {
            action.kind = pick(['BTREE','BITMAP'])
        } else if (op == 'refresh') {
            action.scope = pick(['table','database','catalog'])
        } else if (op == 'add' && layout?.version == 3 && rng.nextBoolean()) {
            action.defaultValue = rng.nextInt()
        } else if (op in ['vectorSearch','textSearch']) {
            action.ref = pick(searchRefs(op))
            def view = searchView(action.ref)
            if (op == 'vectorSearch') {
                action.key = rng.nextInt(256)
                action.k = 1 + rng.nextInt(Math.min(view.rows.size(), 10))
                action.useIndex = 'embedding' in view.indexes && rng.nextBoolean()
            } else {
                action.term = pick(['even','odd'])
            }
        } else if (op in ['indexLookup','equalityDelete']) {
            action.id = pick(rows)[0]
        } else if (op in ['copyPartition','copyToBranch','overwriteBranch']) {
            action.pt = pick(rows.findAll { it[3] != null })[3]
        } else if (IcebergLayout.FIELDS.containsKey(op)) {
            action += layout.generate(op, rng, options)
        }
        action
    }

    private void write(Map action) {
        fields(action, ['op','rows','query'])
        require(action.rows instanceof List && action.rows.size() in 1..RowBatch.MAX_ROWS, 'Invalid batch')
        action.rows.each { row ->
            require(row instanceof List && row.size() == (action.op == 'insertDefault' ? 4 : width()), "Expected ${width()} columns")
            row.eachWithIndex { value, i ->
                boolean valid = value == null ? !(i in [0,3]) : RowBatch.fits(value, i == 1 && wide ? 'BIGINT' : 'INT')
                require(i == 3 && action.op == 'insertNullPartition' ? value == null : valid,
                        "Invalid value for ${columns[i]}")
            }
        }
        Set partitions = action.rows.collect { it[3] } as Set
        if (action.op in ['insertPartition','overwritePartition'] ||
                (action.op in ['hiveInsert','hiveOverwrite'] && hivePartitioned)) {
            require(partitions.size() == 1, 'Expected one partition')
        }
        // Empty partitions survive truncation, so row membership alone cannot describe the metastore.
        if (hivePartitioned) { hivePartitions.addAll(partitions.collect { it?.intValue() }) }
        if (action.op in ['merge','sparkMerge','mergeDelete']) {
            // Multiple target rows may match a single source row. Preserve their multiplicity.
            def key = { row -> [row[0] as int, row[3] as int] }
            def source = action.rows.collectEntries { [(key(it)): it] }
            require(source.size() == action.rows.size(), 'Duplicate merge source key')
            if (action.op == 'mergeDelete') {
                require(rows.removeAll { source.containsKey(key(it)) }, 'Missing merge target')
                return
            }
            def existing = rows.collect(key) as Set
            rows = rows.collect { new ArrayList(source[key(it)] ?: it) }
            source.each { k, row -> if (!existing.contains(k)) { rows << new ArrayList(row) } }
            return
        }
        if (action.op in ['overwritePartition','dynamicOverwrite'] ||
                (action.op in ['overwrite','hiveOverwrite'] && hivePartitioned)) {
            rows.removeAll { it[3] in partitions }
        } else if (action.op in ['overwrite','hiveOverwrite']) {
            indexKind = null
            searchIndexes.clear()
            rows.clear()
        }
        rows.addAll(action.rows.collect { action.op == 'insertDefault' ? it + [columnDefault] : new ArrayList(it) })
    }

    void apply(Map action) {
        String op = action.op
        require(op in operations() && accepts(op, [:]), "Illegal $connector operation: $op")
        require(!action.containsKey('query') || action.query in QUERIES, 'Invalid query')
        // Fragment rewrites can change index coverage. Rebuild before asserting exact text results.
        if (search && op in ['compact','merge','update','deleteAll','optimizeIndex']) {
            searchIndexes.remove('body')
        }
        if (IcebergLayout.FIELDS.containsKey(op)) {
            if (op in ['setPartition','alterPartition']) { evolved = true }
            layout.apply(action)
            return
        }
        if (op in WRITES) {
            write(action)
        } else if (op in ['addPartition','renamePartition','dropPartition','truncatePartition']) {
            fields(action, ['op','query','pt'] + (op == 'renamePartition' ? ['to'] : []))
            require(RowBatch.fits(action.pt, 'INT'), 'Expected integer partition')
            int pt = action.pt
            if (op == 'addPartition') {
                require(hivePartitions.add(pt), 'Existing partition')
            } else {
                require(hivePartitions.contains(pt), 'Missing partition')
                if (op == 'renamePartition') {
                    require(RowBatch.fits(action.to, 'INT') && hivePartitions.add(action.to as int),
                            'Invalid partition destination')
                    hivePartitions.remove(pt)
                    rows.findAll { it[3] == pt }.each { it[3] = action.to }
                } else {
                    if (op == 'dropPartition') { hivePartitions.remove(pt) }
                    rows.removeAll { it[3] == pt }
                }
            }
        } else if (op in ['copyPartition','copyToBranch','overwriteBranch']) {
            fields(action, ['op','query','pt'])
            require(RowBatch.fits(action.pt, 'INT') && rows.any { it[3] == action.pt }, 'Missing partition')
            List copied = rows.findAll { it[3] == action.pt }.collect { new ArrayList(it) }
            if (op != 'copyPartition') {
                if (op == 'overwriteBranch') { branchRows.clear() }
                branchRows.addAll(copied)
                branchAdvanced = true
                return
            }
            rows.addAll(copied)
        } else if (op in MUTATIONS) {
            List options = op in UPDATES ? ['column','set'] : []
            if (layout?.version == 3 && layout.mode == 'merge-on-read') {
                options += 'requireVector'
                require(action.getOrDefault('requireVector', false) instanceof Boolean, 'Invalid requireVector')
            }
            if (layout?.version == 2 && layout.mode == 'merge-on-read') {
                options += 'requirePositionDelete'
                require(action.getOrDefault('requirePositionDelete', false) instanceof Boolean,
                        'Invalid requirePositionDelete')
            }
            options += 'expectNoMatch'
            require(action.getOrDefault('expectNoMatch', false) instanceof Boolean, 'Invalid expectNoMatch')
            require(!(action.expectNoMatch && (action.requireVector || action.requirePositionDelete)), 'No-op cannot require a deletion vector')
            RowPredicate.validate(action, options, wide)
            def matches = { RowPredicate.matches(action, it) }
            if (action.expectNoMatch) {
                require(!rows.any(matches), 'Expected an unmatched predicate')
            } else {
                require(rows.any(matches), 'Missing target')
            }
            if (!(op in UPDATES)) {
                if ('body' in searchIndexes) {
                    textPrefix -= rows.take(textPrefix).count(matches)
                    if (textPrefix == 0) { searchIndexes.remove('body') }
                }
                rows.removeAll(matches)
            } else {
                def column = action.getOrDefault('column','v')
                require(column in ['v','n'] && action.containsKey('set') && (action.set == null ||
                        RowBatch.fits(action.set, wide && column == 'v' ? 'BIGINT' : 'INT')), 'Invalid update')
                rows.findAll(matches).each { it[columns.indexOf(column)] = action.set }
            }
            if (action.expectNoMatch) { return }
        } else if (op == 'equalityDelete') {
            fields(action, ['op','query','id'])
            require(RowBatch.fits(action.id,'INT') && rows.removeAll { it[0] == action.id }, 'Missing equality key')
        } else if (op == 'compact') {
            fields(action, ['op','query','requireRewrite'])
            require(action.getOrDefault('requireRewrite', false) instanceof Boolean, 'Invalid requireRewrite')
            atFork = false
            return
        } else if (op == 'vectorSearch') {
            fields(action, ['op','query','key','k','useIndex','ref'])
            def ref = action.getOrDefault('ref','main')
            require(ref in searchRefs(op), 'Missing vector search reference')
            def view = searchView(ref)
            require(integer(action.key) && action.key in 0..255 && integer(action.k) &&
                    action.k in 1..Math.min(1000,view.rows.size()), 'Invalid vector query')
            require(action.getOrDefault('useIndex',false) instanceof Boolean &&
                    (!action.useIndex || 'embedding' in view.indexes), 'Missing vector index')
            return
        } else if (op == 'textSearch') {
            fields(action, ['op','query','term','ref'])
            require(action.getOrDefault('ref','main') in searchRefs(op), 'Missing text search reference')
            require(action.term in ['even','odd'], 'Expected even or odd')
            return
        } else if (op == 'createIndex') {
            fields(action, ['op','query','kind'])
            indexKind = action.getOrDefault('kind','BTREE')
            require(indexKind in ['BTREE','BITMAP'], 'Invalid scalar index kind')
            return
        } else if (op == 'indexLookup') {
            fields(action, ['op','query','id'])
            require(RowBatch.fits(action.id,'INT'), 'Expected integer lookup key')
            return
        } else {
            if (op == 'refresh') {
                fields(action, ['op','query','scope'])
                require(action.getOrDefault('scope','table') in ['table','database','catalog'], 'Invalid refresh scope')
                return
            }
            fields(action, ['op','query'] + (op == 'add' && layout?.version == 3 ? ['defaultValue'] : []))
            switch (op) {
                case 'createVectorIndex': searchIndexes.add('embedding'); return
                case 'createTextIndex':
                    searchIndexes.add('body')
                    textPrefix = rows.size()
                    return
                case 'createBranch':
                    branchSearch = searchIndexes.toSet()
                    branchTextPrefix = textPrefix
                    atFork = true
                    branchRows = rows.collect { new ArrayList(it) }
                    return
                case 'dropBranch':
                    branchAdvanced = false
                    branchRows = null
                    return
                case 'setCurrentSnapshot':
                case 'fastForward':
                    rows = branchRows.collect { new ArrayList(it) }
                    branchAdvanced = false
                    atFork = true
                    changed = true
                    return
                case 'expireSnapshot': orphan = false; return
                case 'rewriteManifests': atFork = false; return
                case 'dropIndex': indexKind = null; return
                case 'replaceTag':
                case 'createTag':
                case 'checkpoint':
                    tag = op != 'checkpoint'
                    savedTextPrefix = textPrefix
                    savedSearch = searchIndexes.toSet()
                    savedIndex = indexKind
                    saved = rows.collect { new ArrayList(it) }
                    changed = false
                    return
                case 'dropTag': saved = null; tag = false; return
                case 'restore':
                case 'rollback':
                    rows = saved.collect { new ArrayList(it) }
                    if (op == 'restore') {
                        searchIndexes.clear()
                        searchIndexes.addAll(savedSearch)
                        textPrefix = savedTextPrefix
                        indexKind = savedIndex
                        saved = null
                    } else {
                        orphan = true
                    }
                    changed = false
                    return
                case 'overwriteEmpty':
                case 'truncate':
                case 'deleteAll': rows.clear(); break
                case 'add':
                    require(!action.containsKey('defaultValue') || RowBatch.fits(action.defaultValue,'INT'), 'Invalid default')
                    columns.add('x')
                    columnDefault = action.defaultValue
                    rows.each { it.add(columnDefault) }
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
        atFork = false
        changed = true
    }
}
