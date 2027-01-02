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

/** A generated batch occupies one range of IDs. Never materialize its rows in the runner. */
class TypedHistory implements HistoryModel {
    static final int MAX_COUNT = 10000000
    static final List WRITES = ['insert', 'overwrite']
    final String connector
    final Map table
    final int partitions
    final IcebergLayout layout
    final List batches = []
    final List writers
    boolean extra
    boolean renamed

    TypedHistory(String connector, Map table) {
        require(connector in ['paimon','hive','lance','iceberg'], 'Unknown connector')
        this.connector = connector
        this.table = table
        def formats = connector == 'paimon' ? ['parquet','orc','avro','row'] : LakeHistory.FORMATS[connector] - 'text'
        require(table.format in formats, 'Invalid format')
        require(table.types instanceof List && table.types && TypedValues.TYPES.keySet().containsAll(table.types)
                && table.types.toSet().size() == table.types.size(), 'Expected distinct supported types')
        require(connector != 'iceberg' || !table.types.intersect(['tinyint','smallint']),
                'Iceberg uses INT for narrow integer columns')
        def parts = table.getOrDefault('partitions', 1)
        require(integer(parts) && parts in 1..32, 'Expected 1..32 partitions')
        partitions = parts
        def base = table.findAll { key, value -> !(key in ['types','partitions']) }
        if (connector == 'iceberg') {
            fields(base, ['format','version','distribution','sort'])
            layout = new IcebergLayout(base)
        } else if (connector == 'paimon') {
            fields(base, ['format','model'])
            require(base.model in ['append','deduplicate'], 'Expected append or deduplicate')
        } else {
            fields(base, ['format'])
        }
        writers = connector == 'paimon' ? ['rust','jni','spark'] : [connector == 'lance' ? 'pylance' : 'doris']
    }

    List<String> operations() {
        def ops = WRITES + ['read','refresh']
        if (connector != 'hive') {
            ops += ['add','drop','update','delete','compact','rename']
        }
        if (connector == 'paimon') { ops += 'truncate' }
        if (layout) { ops += ['upgrade','setFormat','setDistribution'] }
        ops
    }

    boolean accepts(String op, Map options) {
        if (op == 'overwrite' && connector == 'hive') {
            return !options.counts || options.counts.any { it >= partitions }
        }
        if (op in WRITES) { return true }
        if (!batches) { return false }
        // A v1 history may enable DML with an upgrade within the same random phase.
        if (layout?.version == 1 && op in ['update','delete']) { return false }
        if (IcebergLayout.FIELDS.containsKey(op)) { return layout.choices(op) as boolean }
        if (op == 'rename') { return extra && !renamed }
        if (op == 'add') { return !extra }
        if (op == 'drop') { return extra }
        if (op == 'compact') { return batches.size() >= 2 }
        op != 'update' || batches.any { it.n != null }
    }

    void validateOptions(String op, Map options) {
        fields(options, op == null || op in WRITES ? ['counts','writers'] : [])
        if (options.containsKey('counts')) {
            require(options.counts instanceof List && options.counts && options.counts.every {
                integer(it) && it in 1..MAX_COUNT
            }, 'Invalid batch sizes')
        }
        if (options.containsKey('writers')) {
            require(options.writers instanceof List && options.writers && writers.containsAll(options.writers),
                    'Invalid writers')
        }
    }

    Map generate(String op, Random rng, Map options) {
        def pick = { choices -> choices[rng.nextInt(choices.size())] }
        if (op in WRITES) {
            def used = batches*.batch as Set
            int batch = 0
            while (used.contains(batch)) { batch++ }
            def sizes = options.counts ?: [4095,4096,4097,65537]
            if (op == 'overwrite' && connector == 'hive') { sizes = sizes.findAll { it >= partitions } }
            return [op:op, count:pick(sizes), batch:batch,
                    offset:rng.nextInt(8), writer:pick(options.writers ?: writers)]
        }
        if (IcebergLayout.FIELDS.containsKey(op)) { return [op:op] + layout.generate(op, rng, options) }
        if (op == 'update') { return [op:op, batch:pick(batches.findAll { it.n != null }).batch] }
        if (op == 'delete') { return [op:op, batch:pick(batches).batch] }
        [op:op]
    }

    void apply(Map action) {
        String op = action.op
        require(op in operations() && accepts(op, [:]), "Illegal typed operation: $op")
        if (op in WRITES) {
            fields(action, ['op','batch','count','offset','writer'])
            require(integer(action.count) && action.count in 1..MAX_COUNT, 'Invalid count')
            require(integer(action.batch) && action.batch in 0..1000000, 'Invalid batch ID')
            require(integer(action.offset) && action.offset in 0..7, 'Invalid offset')
            require(action.writer in writers, 'Invalid writer')
            // Hive overwrites only touched partitions. A full replacement must visit every one.
            if (op == 'overwrite') {
                require(connector != 'hive' || action.count >= partitions, 'Incomplete Hive overwrite')
                batches.clear()
            }
            require(!batches.any { it.batch == action.batch }, 'Repeated live batch ID')
            batches << [batch:action.batch, count:action.count, offset:action.offset, n:action.offset,
                        extra:extra ? action.batch : null]
        } else if (op in ['update','delete']) {
            fields(action, ['op','batch'])
            require(integer(action.batch), 'Expected batch ID')
            def batch = batches.find { it.batch == action.batch }
            require(batch != null, 'Unknown batch ID')
            if (op == 'delete') {
                batches.remove(batch)
            } else {
                require(batch.n != null, 'Already updated')
                batch.n = null
            }
        } else if (IcebergLayout.FIELDS.containsKey(op)) {
            layout.apply(action)
        } else {
            fields(action, ['op'])
            if (op == 'truncate') { batches.clear() }
            if (op == 'rename') { renamed = true }
            if (op == 'add') { extra = true }
            if (op == 'drop') {
                renamed = false
                extra = false
                batches.each { it.extra = null }
            }
        }
    }
}
