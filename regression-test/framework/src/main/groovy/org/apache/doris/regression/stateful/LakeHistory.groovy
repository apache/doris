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
    static final List WRITES = ['insert', 'overwrite', 'overwritePartition']
    static final Map FORMATS = [hive: ['parquet', 'orc'], iceberg: ['parquet', 'orc'], lance: ['lance']]
    final String connector
    final List columns = ['id', 'v', 'n', 'pt']
    boolean wide = false

    LakeHistory(String connector, Map table) {
        fields(table, ['format'])
        require(FORMATS.containsKey(connector) && table.format in FORMATS[connector], "Invalid format for $connector")
        this.connector = connector
    }

    String valueColumn() { 'v' }
    boolean isWide() { this.@wide }
    int width() { columns.size() }
    String projection(boolean spark) { columns.join(',') }

    List<String> operations() {
        def ops = ['insert', 'overwrite', 'refresh']
        if (connector != 'lance') { ops += 'overwritePartition' }
        if (connector != 'hive') { ops += ['delete', 'update', 'add', 'rename', 'drop', 'widen'] }
        ops
    }

    boolean accepts(String op, Map options) {
        switch (op) {
            case 'delete':
            case 'update': return !rows.isEmpty()
            case 'add': return width() == 4
            case 'rename': return columns.last() == 'x'
            case 'drop': return width() == 5
            case 'widen': return !wide
            default: return true
        }
    }

    void validateOptions(String op, Map options) {
        fields(options, ['queries'] + (op == null || op in WRITES ? RowBatch.OPTIONS : []))
        RowBatch.validate(options)
        def queries = options.getOrDefault('queries', QUERIES)
        require(queries instanceof List && queries && QUERIES.containsAll(queries), 'Invalid queries')
    }

    Map generate(String op, Random rng, Map options) {
        List queries = options.getOrDefault('queries', QUERIES)
        Map action = [op: op, query: queries[rng.nextInt(queries.size())]]
        if (op in WRITES) {
            action.rows = new RowBatch(rng, options).generate(op, rows, wide, width() == 5 ? ['INT'] : [])
        } else if (op in ['delete', 'update']) {
            def key = rows[rng.nextInt(rows.size())]
            action.id = key[0]
            action.pt = key[3]
            if (op == 'update') { action.set = rng.nextBoolean() ? null : rng.nextInt() }
        }
        action
    }

    void apply(Map action) {
        String op = action.op
        require(op in operations() && accepts(op, [:]), "Illegal $connector operation: $op")
        require(!action.containsKey('query') || action.query in QUERIES, 'Invalid query')
        if (op in WRITES) {
            fields(action, ['op', 'rows', 'query'])
            require(action.rows instanceof List && action.rows.size() in 1..RowBatch.MAX_ROWS, 'Invalid batch')
            action.rows.each { row ->
                require(row instanceof List && row.size() == width(), "Expected ${width()} columns")
                row.eachWithIndex { value, i ->
                    require(value == null ? !(i in [0,3]) : RowBatch.fits(value, i == 1 && wide ? 'BIGINT' : 'INT'),
                            "Invalid value for ${columns[i]}")
                }
            }
            if (op != 'insert') {
                Set partitions = action.rows.collect { it[3] } as Set
                require(op != 'overwritePartition' || partitions.size() == 1, 'Expected one partition')
                // Hive dynamic INSERT OVERWRITE replaces only the partitions present in the batch.
                if (connector == 'hive' || op == 'overwritePartition') {
                    rows.removeAll { it[3] in partitions }
                } else {
                    rows.clear()
                }
            }
            rows.addAll(action.rows.collect { new ArrayList(it) })
        } else if (op in ['delete', 'update']) {
            fields(action, ['op', 'query', 'id', 'pt'] + (op == 'update' ? ['set'] : []))
            require(RowBatch.fits(action.id, 'INT') && RowBatch.fits(action.pt, 'INT'), 'Invalid key')
            def matches = { it[0] == action.id && it[3] == action.pt }
            require(rows.any(matches), 'Key does not exist')
            if (op == 'delete') {
                rows.removeAll(matches)
            } else {
                require(action.containsKey('set') && (action.set == null ||
                        RowBatch.fits(action.set, wide ? 'BIGINT' : 'INT')), 'Invalid update')
                rows.findAll(matches).each { it[1] = action.set }
            }
        } else {
            fields(action, ['op', 'query'])
            switch (op) {
                case 'add':
                    columns << 'x'
                    rows.each { it.add(null) }
                    break
                case 'rename': columns[4] = 'y'; break
                case 'drop':
                    columns.removeLast()
                    rows.each { it.removeLast() }
                    break
                case 'widen': wide = true; break
            }
        }
    }
}
