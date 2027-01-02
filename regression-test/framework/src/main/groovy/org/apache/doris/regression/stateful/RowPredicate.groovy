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

/** Keep the SQL predicate and independent row selector together. Never take SQL from a plan. */
class RowPredicate {
    static final Map KEYS = [key: ['id','pt'], partition: ['pt'], id: ['id'], value: ['value'],
                             range: ['low','high'], all: []]

    static Map generate(List row, Random rng, Map weights) {
        String kind = choose(rng, KEYS.keySet().toList(), weights ?: [key: 1])
        def values = [id: row[0], pt: row[3], value: row[1],
                      low: Math.max(Integer.MIN_VALUE as long, row[0] - 2L), high: row[0]]
        [predicate: kind] + values.subMap(KEYS[kind])
    }

    static void validate(Map action, List allowed, boolean wide) {
        def kind = action.getOrDefault('predicate', 'key')
        require(KEYS.containsKey(kind), 'Unknown predicate')
        fields(action, ['op','query','predicate'] + KEYS[kind] + allowed)
        KEYS[kind].each { key ->
            require(action.containsKey(key) && (key == 'value' && action.value == null ||
                    RowBatch.fits(action[key], key == 'value' && wide ? 'BIGINT' : 'INT')), "Invalid $key")
        }
        require(kind != 'range' || action.low <= action.high, 'Reversed id range')
    }

    static boolean matches(Map action, List row) {
        switch (action.predicate) {
            case 'partition': return row[3] == action.pt
            case 'id': return row[0] == action.id
            case 'value': return row[1] == action.value
            case 'range': return row[0] >= action.low && row[0] <= action.high
            case 'all': return true
            default: return row[0] == action.id && row[3] == action.pt
        }
    }

    static String sql(Map action, String valueColumn) {
        switch (action.predicate) {
            case 'partition': return "pt=${action.pt}"
            case 'id': return "id=${action.id}"
            case 'value': return action.value == null ? "$valueColumn IS NULL" : "$valueColumn=${action.value}"
            case 'range': return "id BETWEEN ${action.low} AND ${action.high}"
            case 'all': return '1=1'
            default: return "id=${action.id} AND pt=${action.pt}"
        }
    }
}
