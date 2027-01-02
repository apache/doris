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

/** Logical write properties. Snapshot rollback changes the data, not these table properties. */
class IcebergLayout {
    static final List PARTITIONS = ['none', 'identity', 'bucket', 'truncate']
    static final List DISTRIBUTIONS = ['none', 'hash', 'range']
    static final List MODES = ['merge-on-read', 'copy-on-write']
    static final List KEYS = ['id', 'v', 'n', 'pt']
    int version
    String partition
    String format
    String distribution
    String mode
    List sort
    final boolean spark
    final boolean equalityDeletes

    IcebergLayout(Map spec) {
        fields(spec, ['format','version','partition','sort','distribution','mode','spark','equalityDeletes'])
        require(integer(spec.getOrDefault('version', 2)) && spec.getOrDefault('version', 2) in 1..3, 'Expected Iceberg v1..3')
        version = spec.getOrDefault('version', 2)
        format = spec.format
        partition = spec.getOrDefault('partition', 'identity')
        distribution = spec.getOrDefault('distribution', 'hash')
        mode = spec.getOrDefault('mode', 'merge-on-read')
        require(partition in PARTITIONS && distribution in DISTRIBUTIONS && mode in MODES, 'Invalid Iceberg layout')
        require(spec.getOrDefault('spark', false) instanceof Boolean, 'Expected boolean spark')
        spark = spec.spark == true
        require(spec.getOrDefault('equalityDeletes', false) instanceof Boolean, 'Expected boolean equalityDeletes')
        equalityDeletes = spec.equalityDeletes == true
        sort = validateSort(spec.getOrDefault('sort', []))
    }

    static List validateSort(def keys) {
        require(keys instanceof List && keys.size() <= KEYS.size(), 'Invalid sort fields')
        def used = [] as Set
        keys.each { key ->
            require(key instanceof Map, 'Expected sort field')
            fields(key, ['column','direction','nulls'])
            require(key.column in KEYS && used.add(key.column) && key.direction in ['asc','desc'] &&
                    key.nulls in ['first','last'], 'Invalid or repeated sort key')
        }
        keys
    }

    static String render(List sort, boolean quoted = false) {
        sort.collect { key ->
            String column = quoted ? "`$key.column`" : key.column
            "$column $key.direction NULLS $key.nulls".toString()
        }.join(', ').toUpperCase(Locale.ROOT)
    }

    static void checkOrder(List keys, List rows) {
        for (int i = 1; i < rows.size(); i++) {
            for (int k = 0; k < keys.size(); k++) {
                def a = rows[i - 1][k]
                def b = rows[i][k]
                if (a == b) { continue }
                // NULL placement is independent of ASC/DESC.
                boolean reverse = a == null || b == null ? keys[k].nulls == 'last' : keys[k].direction == 'desc'
                assert (a <=> b) == (reverse ? 1 : -1) : "Unsorted keys at $i: ${rows[i - 1]}, ${rows[i]}"
                break
            }
        }
    }

    static String partitionField(String name) {
        [identity:'pt', bucket:'bucket(4,id)', truncate:'truncate(8,id)'][name]
    }

    static String modes(String mode) {
        ['delete','update','merge'].collect { "'write.${it}.mode'='$mode'" }.join(',')
    }

    String ddl() {
        def orderBy = sort ? " ORDER BY (${render(sort)})" : ''
        def spec = partition == 'none' ? '' : " PARTITION BY LIST(${partitionField(partition)}) ()"
        "$orderBy$spec PROPERTIES ('format-version'='$version','write.format.default'='$format'," +
                "'write.distribution-mode'='$distribution',${modes(mode)})"
    }

    List choices(String op) {
        switch (op) {
            case 'upgrade': return [1,2,3].findAll { it > version }
            case 'setFormat': return ['parquet','orc'] - format
            case 'setDistribution': return DISTRIBUTIONS - distribution
            case 'setMode': return version == 1 ? [] : MODES - mode
            case 'setPartition':
            case 'alterPartition': return version == 1 ? [] :
                    (partition == 'none' ? PARTITIONS - 'none' : ['none'])
            default: throw new IllegalArgumentException("Unknown layout operation $op")
        }
    }

    static final Map FIELDS = [upgrade:'version', setFormat:'format', setDistribution:'distribution',
                               setMode:'mode', setPartition:'partition', alterPartition:'partition', setSort:'sort']

    void apply(Map action) {
        String key = FIELDS[action.op]
        fields(action, ['op','query',key])
        if (key == 'sort') {
            sort = validateSort(action.sort)
            // Spark WRITE ORDERED BY and WRITE UNORDERED also replace the distribution property.
            distribution = sort ? 'range' : 'none'
        } else {
            require(choices(action.op).contains(action[key]), "Invalid change of $key")
            this[key] = action[key]
        }
    }

    Map generate(String op, Random rng, Map options) {
        if (op == 'setSort') {
            if (options.sorts) { return [sort: options.sorts[rng.nextInt(options.sorts.size())]] }
            def names = new ArrayList(KEYS)
            Collections.shuffle(names, rng)
            return [sort: names.take(rng.nextInt(5)).collect {
                [column: it, direction: rng.nextBoolean() ? 'asc' : 'desc', nulls: rng.nextBoolean() ? 'first' : 'last']
            }]
        }
        def pool = choices(op)
        [(FIELDS[op]): pool[rng.nextInt(pool.size())]]
    }
}
