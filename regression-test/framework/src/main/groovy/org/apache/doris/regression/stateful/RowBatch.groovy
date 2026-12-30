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

import static org.apache.doris.regression.stateful.HistoryRunner.fields
import static org.apache.doris.regression.stateful.HistoryRunner.integer
import static org.apache.doris.regression.stateful.HistoryRunner.require

/** Generate one statement from the pre-write keys. Never modify the model while sampling. */
class RowBatch {
    static final int MAX_ROWS = 10000
    static final List RATIOS = ['existingKeyRatio', 'existingPartitionRatio', 'nullRatio', 'boundaryValueRatio']
    static final List OPTIONS = RATIOS + ['batchSize', 'partitionCount']

    static void validate(Map options) {
        if (options.containsKey('batchSize')) {
            def size = options.batchSize
            require(size instanceof Map, 'Expected batchSize with min and max')
            fields(size, ['min', 'max'])
            require(integer(size.min) && integer(size.max) && size.min > 0 && size.min <= size.max &&
                    size.max <= MAX_ROWS, "Expected 1 <= batchSize.min <= batchSize.max <= $MAX_ROWS")
        }
        def count = options.getOrDefault('partitionCount', 2)
        require(integer(count) && count in 1..10000, 'Expected 1..10000 partitions')
        RATIOS.each { name ->
            def ratio = options.getOrDefault(name, 0)
            require(ratio instanceof Number && ratio >= 0 && ratio <= 1, "Expected $name in [0,1]")
        }
    }

    static final Map LIMITS = [TINYINT: [Byte.MIN_VALUE, Byte.MAX_VALUE],
            SMALLINT: [Short.MIN_VALUE, Short.MAX_VALUE], INT: [Integer.MIN_VALUE, Integer.MAX_VALUE],
            BIGINT: [Long.MIN_VALUE, Long.MAX_VALUE]]

    static boolean fits(def value, String type) {
        integer(value) && value >= LIMITS[type][0] && value <= LIMITS[type][1]
    }

    private final Random rng
    private final Map options

    RowBatch(Random rng, Map options) {
        this.rng = rng
        this.options = options
    }

    private def pick(List values) { values[rng.nextInt(values.size())] }

    private boolean chance(String name, double fallback) {
        rng.nextDouble() < (options.getOrDefault(name, fallback) as double)
    }

    private Number value(List ordinary, boolean wide, int previous = 0) {
        if (chance('nullRatio', 0.2)) {
            return null
        }
        if (chance('boundaryValueRatio', 0)) {
            if (wide) {
                return pick([Long.MIN_VALUE, Long.MAX_VALUE])
            }
            // Keep generated sums representable by the aggregation table's INT column.
            if (previous != 0) {
                return previous > 0 ? Integer.MIN_VALUE : Integer.MAX_VALUE
            }
            return pick([Integer.MIN_VALUE, Integer.MAX_VALUE])
        }
        def delta = pick(ordinary)
        long sum = (previous as long) + delta
        return !wide && (sum < Integer.MIN_VALUE || sum > Integer.MAX_VALUE) ? 0 : delta
    }

    List generate(String op, List rows, boolean wide, List extraTypes, boolean unique = false,
                  boolean aggregate = false) {
        def size = options.getOrDefault('batchSize', [min: 1, max: 1])
        int count = size.min + rng.nextInt((size.max - size.min + 1) as int)
        int partitions = options.getOrDefault('partitionCount', 2)
        def live = rows.findAll { it[3] >= 0 && it[3] < partitions }
        def used = live.groupBy { it[3] }.collectEntries { pt, group -> [(pt): group.collect { it[0] } as Set] }
        def existing = used.keySet().toList()
        def fresh = (0..<partitions).findAll { !used.containsKey(it) }
        if (op in ['overwritePartition', 'insertPartition']) {
            def pool = chance('existingPartitionRatio', 0.5) ? existing : fresh
            int target = pick(pool ?: (existing ?: fresh))
            live = live.findAll { it[3] == target }
            existing = [target]
            fresh = []
        }
        // Partition membership is relative to the start of this statement.
        def nextId = [:].withDefault { 0 }
        def result = []
        count.times {
            int id
            int pt
            int previous = 0
            if (live && chance('existingKeyRatio', options.containsKey('existingPartitionRatio') ? 0 : 0.5)) {
                int index = rng.nextInt(live.size())
                def old = live[index]
                id = old[0]
                pt = old[3]
                // Static appends retain the existing sum just like dynamic appends.
                if (aggregate && op in ['insert', 'insertPartition']) {
                    previous = old[1] ?: 0
                }
                // Sample PK updates without replacement. Two versions in one statement have no defined order.
                if (unique) {
                    live[index] = live.last()
                    live.removeLast()
                }
            } else {
                def pool = chance('existingPartitionRatio', 0.5) ? existing : fresh
                pt = pick(pool ?: (existing ?: fresh))
                def ids = used.computeIfAbsent(pt) { new HashSet() }
                id = nextId[pt]
                while (ids.contains(id)) {
                    id++
                }
                nextId[pt] = id + 1
            }
            def v = value(wide ? [-7L, 0L, 11L, 4294967297L] : [-7, 0, 11, 17], wide, previous)
            List row = [id, v, value([2, 8], false), pt]
            extraTypes.each { type ->
                def cell = value([3, -1, 0], type == 'BIGINT')
                if (cell != null && !fits(cell, type)) {
                    cell = LIMITS[type][cell < 0 ? 0 : 1] as int
                }
                row << cell
            }
            result << row
        }
        result
    }
}
