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

    @Test
    void weightedPhasesReuseKeysThenWriteOnlyNewPartitions() {
        def history = plan + [table: [model: 'deduplicate', format: 'parquet'],
                actions: [insert([1,2,3,1]), insert([2,4,5,1]), [op: 'widen'], [op: 'add']],
                random: [
                    [steps: 1, options: [writers: [spark: 1], queries: [aggregate: 1]],
                     weights: [compact: 0, insert: [weight: 1, writers: [rust: 1, spark: 0],
                                batchSize: [min: 2, max: 2], existingKeyRatio: 1, nullRatio: 1]]],
                    [steps: 1, weights: [overwrite: [weight: 1, writers: [jni: 1], queries: [project: 1],
                                batchSize: [min: 16, max: 16], existingKeyRatio: 0, existingPartitionRatio: 0,
                                nullRatio: 0, boundaryValueRatio: 1]]]
                ]]
        def expanded = runner.expand(history)
        def (update, overwrite) = expanded.actions.takeRight(2)
        assert update.writer == 'rust' && update.query == 'aggregate'
        assert update.rows.toSorted { it[0] } == [[1,null,null,1,null],[2,null,null,1,null]]
        assert overwrite.writer == 'jni' && overwrite.query == 'project'
        assert overwrite.rows.size() == 16 && overwrite.rows*.first().toSet().size() == 16
        assert overwrite.rows.every { row ->
            row[3] == 0 && row[1] in [Long.MIN_VALUE, Long.MAX_VALUE] &&
                    [row[2], row[4]].every { it in [Integer.MIN_VALUE, Integer.MAX_VALUE] }
        }
        assert runner.expand(new ObjectMapper().readValue(JsonOutput.toJson(expanded), Map)) == expanded
    }

    @Test
    void samplesWithinBoundsWithoutDuplicatingPrimaryKeys() {
        def options = [batchSize: [min: 10000, max: 10000], partitionCount: 10, existingKeyRatio: 1,
                       existingPartitionRatio: 1, nullRatio: 0, boundaryValueRatio: 0]
        def expanded = runner.expand(plan + [table: plan.table + [model: 'deduplicate'],
                random: [steps: 1, options: options, weights: [insert: 1]]])
        def rows = expanded.actions.last().rows
        assert rows.size() == 10000 && rows*.first().toSet().size() == 10000
        assert rows.every { it[3] == 1 && it[1] != null && it[2] != null }
        assert rows.count { it[0] == 1 } == 1
    }

    @Test
    void weightsAndRatiosAffectDrawsAndAreIndependentOfMapOrdering() {
        def options = [writers: [rust: 9, spark: 1], queries: [filter: 1, project: 9],
                       batchSize: [min: 8, max: 12], nullRatio: 0.2, boundaryValueRatio: 0.5,
                       existingKeyRatio: 0.7, partitionCount: 5]
        def phases = [steps: 100, weights: [insert: 1], options: options]
        def actions = runner.expand(plan + [random: phases]).actions.drop(1)
        assert actions.count { it.writer == 'rust' } in 75..99
        assert actions.count { it.query == 'project' } in 75..99
        assert actions.every { it.rows.size() in 8..12 }
        def rows = actions.collectMany { it.rows }
        assert rows.count { it[1] == null } in 130..280
        assert rows.count { it[1] in [Integer.MAX_VALUE, Integer.MIN_VALUE] } in 300..500
        assert rows.collect { [it[0], it[3]] }.toSet().size() in 200..400
        assert rows.collect { it[3] }.toSet() == (0..4).toSet()
        options.writers = [spark: 1, rust: 9]
        options.queries = [project: 9, filter: 1]
        assert runner.expand(plan + [random: phases]).actions.drop(1) == actions
    }

    @Test
    void rejectsInvalidOptionsEvenForUnselectedActions() {
        def invalid = [[batchSize: [min: 0, max: 10]], [batchSize: [min: 4, max: 3]],
                       [batchSize: [min: 1, max: 10001]], [batchSize: [max: 3]], [partitionCount: -1],
                       [existingKeyRatio: 1.1], [existingPartitionRatio: -1], [nullRatio: '0.2'],
                       [boundaryValueRatio: null], [writers: [jni: 0]], [queries: [typo: 1]],
                       [writers: [rust: -1]], [writers: [rust: 0.2]], [unexpected: 0]]
        invalid.each { bad ->
            def phase = [steps: 1, weights: [insert: 1, overwrite: bad + [weight: 0]]]
            assertThrows(IllegalArgumentException) { runner.expand(plan + [random: phase]) }
        }
        [[], [steps: 1, weights: [compact: [weight: 1, writers: ['rust']]]],
         [steps: 1, weights: [insert: [writers: ['jni']]]],
         [[steps: 1, weights: [insert: 1]], [steps: 499, weights: [insert: 1]]]].each { bad ->
            assertThrows(IllegalArgumentException) { runner.expand(plan + [random: bad]) }
        }
    }
}
