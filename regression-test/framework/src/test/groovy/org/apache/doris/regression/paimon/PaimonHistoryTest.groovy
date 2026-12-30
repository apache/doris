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

import com.fasterxml.jackson.databind.ObjectMapper
import groovy.json.JsonOutput
import org.apache.doris.regression.stateful.HistoryRunner
import org.junit.jupiter.api.Test

import static org.junit.jupiter.api.Assertions.assertThrows

class PaimonHistoryTest {
    private static Map insert(List row) {
        [op: 'insert', writer: 'rust', rows: [row]]
    }

    private final HistoryRunner runner = new HistoryRunner({ new PaimonModel(it) }, {}, {})
    private final Map plan = [table: [model: 'append', format: 'orc'], seed: 12, actions: [insert([1,10,7,1])]]

    @Test
    void exactReplaySurvivesSerializationAndWeightOrder() {
        def options = [steps: 40, options: [writers: ['jni', 'spark'], queries: ['project']],
                       weights: [insert: 3, overwrite: 1, delete: 2, add: 1, drop: 1, compact: 1]]
        def spec = plan + [table: plan.table + [dv: true], random: options]
        def expanded = runner.expand(spec)
        assert expanded.actions.size() == 41
        assert expanded.actions.drop(1).every { it.query == 'project' && (!it.writer || it.writer in options.options.writers) }
        assert expanded.actions*.op.containsAll(['delete', 'add', 'drop', 'compact', 'overwrite'])
        def replay = new ObjectMapper().readValue(JsonOutput.toJson(expanded), Map)
        assert expanded == runner.expand(replay)
        assert expanded == runner.expand(spec + [random: options + [weights: options.weights.entrySet()
                .toList().reverse().collectEntries { [(it.key): it.value] }]])
        assert expanded.actions != runner.expand(spec + [seed: 13]).actions
    }

    @Test
    void rejectInvalidTransitionsAndInputsBeforeDdl() {
        def first = plan.actions.first()
        [[typo: 1], [seed: 1.5], [table: [format: 'unknown', model: 'append']], [actions: []],
         [table: [format: 'orc', dv: true, model: 'aggregation']],
         [table: plan.table + [model: 'aggregation'], actions: [first, insert([1,Integer.MAX_VALUE,7,1])]],
         [actions: [[op: 'compact']]], [actions: [first, [op: 'drop']]],
         [actions: [first, [op: 'add'], first]], [actions: [first + [writer: 'other']]],
         [actions: [first + [query: 'select 1']]], [actions: [first + [sql: 'select 1']]],
         [actions: [insert([1,4294967297L,1,1])]], [actions: [insert(['1',2,3,4])]],
         [table: plan.table + [model: 'deduplicate'], actions: [first + [rows: first.rows * 2]]],
         [actions: [first, [op: 'delete', id: 1, pt: 1]]],
         [table: plan.table + [dv: true], actions: [first, [op: 'delete', id: 1, pt: 0]]],
         [random: [steps: 1, weights: [delete: 1]]], [random: [steps: 500, weights: [insert: 1]]],
         [random: [steps: 2, weights: [insert: -1]]]].each { invalid ->
            assertThrows(IllegalArgumentException) { runner.expand(plan + invalid) }
        }
    }

    @Test
    void mergeByPartitionAndKeyAcrossWriters() {
        ['deduplicate': [null,4], 'partial-update': [-2,4], 'first-row': [10,7],
         'aggregation': [8,7]].each { engine, expected ->
            def model = new PaimonModel(plan.table + [model: engine])
            model.apply([op: 'insert', writer: 'spark', rows: [[1,10,7,1],[1,9,1,0]]])
            model.apply(insert([1,-2,null,1]))
            model.apply(insert([1,null,4,1]))
            if (engine != 'first-row') {
                model.apply([op: 'compact'])
            }
            assert model.sorted() == [[1,9,1,0], [1,expected[0],expected[1],1]].sort { a, b -> a[1] <=> b[1] }
            model.apply([op: 'overwrite', writer: 'jni', rows: [[1,4,7,1]]])
            assert model.rows == [[1,4,7,1]]
        }
    }

    @Test
    void appendPreservesMultiplicityAndProjectsOldSchemas() {
        def model = new PaimonModel(plan.table + [dv: true])
        model.apply([op: 'insert', writer: 'spark', rows: [[1,null,2,1],[1,null,2,1],[1,-4,8,0]]])
        model.apply([op: 'add'])
        model.apply([op: 'rename'])
        model.apply([op: 'widen'])
        model.apply(insert([1,4294967297L,4,1,7]))
        assert model.query('aggregate', 't')[1] == [[0,1,1,-4],[1,3,1,4294967297L]]
        assert model.query('project', 't')[1] == [[2,null],[2,null],[4,4294967297L]]
        assert model.query('filter', 't')[1] == [[1,0],[1,1],[1,1]]
        assert model.projection() == 'id,amount,n,pt,extra'
        model.apply([op: 'delete', id: 1, pt: 1])
        assert model.rows == [[1,-4,8,0,null]]
        model.apply([op: 'drop'])
        assert model.rows == [[1,-4,8,0]]
    }

    @Test
    void reduceKeepsTheFailureAndItsDependencies() {
        def failed = runner.expand(plan + [actions: plan.actions +
                [[op: 'widen'], [op: 'compact'], insert([1,4294967297L,1,0])]])
        assert runner.reduce(failed, 0) { assert false } == failed
        int attempts = 0
        assert runner.reduce(failed, 1) { attempts++; false } == failed
        assert attempts == 1
        def reduced = runner.reduce(failed, 8) { true }
        assert reduced.actions*.op == ['insert', 'widen', 'insert']
        assert reduced.actions.last() == failed.actions.last()
        assert failed.actions.size() == 4
    }
}
