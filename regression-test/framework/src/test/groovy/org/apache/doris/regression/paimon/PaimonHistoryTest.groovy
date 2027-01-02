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
         [actions: [first, [op: 'delete', id: 1, pt: 1, requireVector: true]]],
         [table: plan.table + [dv: true], actions: [first, [op: 'delete', id: 1, pt: 0]]],
         [random: [steps: 1, weights: [readTag: 1]]], [random: [steps: 500, weights: [insert: 1]]],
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

    @Test
    void schemaChangesKeepSlotsButNotDroppedValues() {
        def model = new PaimonModel(plan.table)
        model.apply(insert([1,1,2,0]))
        def change = { kind, column, opts = [:] ->
            model.apply([op: 'schemaEvolution', executor: 'spark', change: kind, column: column] + opts)
        }
        change('addColumn', 'c1', [type: 'TINYINT', executor: 'doris', defaultValue: 7])
        model.apply(insert([2,2,2,0,null]))
        change('reorderColumn', 'c1', [after: 'id'])
        assert model.schema.order == ['id','c1','v','n','pt']
        change('renameColumn', 'c1', [to: 'c2'])
        change('modifyColumnType', 'c2', [type: 'BIGINT'])
        model.apply(insert([3,3,2,0,4294967297L]))
        assert model.rows.collect { it[4] } == [null,7,4294967297L]
        model.apply([op: 'update', id: 1, pt: 0, set: -2])
        assert model.rows.first() == [1,-2,2,0,7]
        change('dropColumn', 'c2')
        change('addColumn', 'c2', [type: 'SMALLINT'])
        assert model.rows.every { it[4] == null }
        change('addColumn', 'payload', [type: 'STRUCT'])
        change('addNestedField', 'payload.f1')
        change('addColumn', 'c3', [type: 'INT'])
        change('addNestedField', 'payload.f2')
        model.apply(insert([4,4,2,1,10,11,12,13,14]))
        change('renameNestedField', 'payload.f1', [to: 'payload.f3'])
        change('dropNestedField', 'payload.f2')
        assert model.schema.writeColumns(false) == ['id','v','n','pt','c2','payload','c3']
        assert model.rows.last() == [4,4,2,1,10,11,12,13]
        change('dropColumn', 'payload')
        assert model.rows.last() == [4,4,2,1,10,13]
    }

    @Test
    void rejectsReusedFieldIdsEvenWhenEveryValueIsNull() {
        def model = new PaimonModel(plan.table)
        model.apply(insert([1,1,2,0]))
        def fields = model.schema.order.withIndex().collect { name, i -> [name: name, id: i, type: 'INT'] }
        def observed = [:]
        model.apply([op: 'add'])
        fields.add([name: 'extra', id: 4, type: 'INT'])
        model.schema.checkFields(fields, observed)
        model.apply([op: 'drop'])
        model.apply([op: 'add'])
        assertThrows(AssertionError) { model.schema.checkFields(fields, observed) }
        fields.last().id = 5
        model.schema.checkFields(fields, observed)
    }

    @Test
    void rejectedChangeKeepsBothTheTagAndWriteSchema() {
        def model = new PaimonModel(plan.table)
        model.apply(insert([1,2,3,0]))
        model.apply([op: 'createTag'])
        def options = [operations: [addColumn: 1], types: [INT: 1], executors: [doris: 1],
                       nullableRatio: 0, defaultValueRatio: 1]
        def step = model.generate('schemaEvolution', new Random(123), options)
        assert step.nullable == false && step.defaultValue != null
        model.apply(step)
        assert model.schema.defaults.isEmpty() && model.schema.order == ['id','v','n','pt']
        model.apply(insert([4,5,6,1]))
        model.apply([op: 'rollback'])
        assert model.rows == [[1,2,3,0]]
    }

    @Test
    void generatedSchemaChangesRespectBoundsAndReplay() {
        Map config = [weight: 2, minColumns: 4, maxColumns: 7, defaultValueRatio: 0.5,
                      reuseDroppedColumnNameRatio: 1, executors: [doris: 1, spark: 2],
                      types: [INT: 1, TINYINT: 1, STRUCT: 2]]
        def spec = plan + [random: [steps: 200, weights: [schemaEvolution: config, insert: 1,
                overwritePartition: 1, delete: [weight: 1, predicates: [key: 1, partition: 1]],
                update: [weight: 1, predicates: [id: 1, value: 1]], compact: [weight: 1,
                    scopes: [singlePartition: 2, multiplePartitions: 1], strategies: [minor: 1]]]]]
        Set changes = [] as Set
        (1..5).each { seed ->
            def expanded = runner.expand(spec + [seed: seed])
            assert expanded == runner.expand(new ObjectMapper().readValue(JsonOutput.toJson(expanded), Map))
            def model = new PaimonModel(plan.table)
            expanded.actions.each { action ->
                model.apply(action)
                assert model.schema.order.size() in 4..7
                assert model.schema.slots.toSet().size() == model.schema.slots.size()
                assert model.rows.every { it.size() == model.schema.slots.size() }
                if (action.change) { changes.add(action.change) }
                if (action.op == 'compact') { assert action.strategy == 'minor' && action.partitions }
            }
        }
        assert changes == PaimonSchema.CHANGES.toSet()
    }

    @Test
    void partitionMutationsAndRollbackRestoreThePrimaryKeyIndex() {
        def model = new PaimonModel(plan.table + [model: 'deduplicate'])
        model.apply([op: 'insert', writer: 'spark', rows: [[1,10,2,0],[1,20,3,1],[2,null,4,0]]])
        model.apply(insert([1,20,3,1]))
        model.apply([op: 'createTag'])
        model.apply([op: 'delete', predicate: 'value', value: null])
        model.apply([op: 'update', predicate: 'id', id: 1, set: -1])
        model.apply([op: 'overwritePartition', writer: 'rust', rows: [[2,7,2,0]]])
        model.apply(insert([1,8,4,1]))
        assert model.sorted() == [[1,8,4,1],[2,7,2,0]]
        model.apply([op: 'truncate'])
        assert model.rows.empty && model.partitions().empty
        model.apply([op: 'rollback'])
        assert model.partitions() == [0,1]
        model.apply(insert([1,12,7,0]))
        assert model.sorted() == [[1,12,7,0],[1,20,3,1],[2,null,4,0]]
        assert model.tagged.first() == [1,10,2,0]
        model.apply([op: 'dropTag'])
        assert !model.accepts('rollback')
    }

    @Test
    void physicalCompactionRequiresReplacementAndIsolatesPartitions() {
        Map before = [0: [['a',0,0],['b',0,1]], 1: [['c',0,1]]]
        Map selector = [op: 'compact', selector: 'mostFiles', count: 1, requirePhysicalRewrite: true]
        Map step = PaimonCompaction.resolve(selector, before, [] as Set, [1,0])
        assert step.partitions == [0] && !step.selector && !step.count
        assert PaimonCompaction.resolve(selector + [selector: 'withDeletionVectors'], before, [1] as Set,
                [1,0]).partitions == [1]
        Map after = before + [0: [['d',1,1]]]
        PaimonCompaction.verify(step, before, after, 3, 4)
        [before, before + [0: [['a',1,0],['b',1,1]]], after + [1: [['e',1,1]]]].each { bad ->
            assertThrows(AssertionError) { PaimonCompaction.verify(step, before, bad, 3, 4) }
        }
        assertThrows(AssertionError) { PaimonCompaction.verify(step, before, after, 3, 3) }
        assertThrows(IllegalArgumentException) {
            PaimonCompaction.resolve(selector + [selector: 'withDeletionVectors'], before, [] as Set, [1,0])
        }
    }

    @Test
    void rejectsIllegalOrUnsafeOperationsBeforeOpeningTheTable() {
        def ddl = [op: 'schemaEvolution', executor: 'spark']
        def invalid = [ddl + [change: 'dropColumn', column: 'id'],
                       ddl + [change: 'addColumn', column: 'c1', type: 'INT', defaultValue: 1],
                       ddl + [change: 'renameColumn', column: 'v', to: 'x; drop table t'],
                       ddl + [change: 'addNestedField', column: 'payload.f1'],
                       ddl + [change: 'modifyColumnType', column: 'v', type: 'SMALLINT'],
                       [op: 'overwritePartition', writer: 'jni', rows: [[1,2,3,0],[1,2,3,1]]],
                       [op: 'update', predicate: 'partition', pt: 1, set: '1+2'],
                       [op: 'compact', partitions: []], [op: 'compact', partitions: [1,1]],
                       [op: 'compact', strategy: 'invalid'], [op: 'compact', selector: 'withDeletionVectors', count: 1],
                       [op: 'rollback'], [op: 'readTag']]
        invalid.each { action ->
            assertThrows(IllegalArgumentException) { runner.expand(plan + [actions: plan.actions + [action]]) }
        }
        [[schemaEvolution: [operations: [dropColumn: 1]]], [schemaEvolution: [types: [BOOLEAN: 1]]],
         [schemaEvolution: [executors: [doris: 1], types: [STRUCT: 1], operations: [addColumn: 1]]],
         [compact: [scopes: [multiplePartitions: 1]]], [compact: [minInputFiles: -1]],
         [delete: [predicates: [invalid: 1]]]].each { options ->
            def weights = options.collectEntries { k, v -> [(k): v + [weight: 1]] }
            assertThrows(IllegalArgumentException) { runner.expand(plan + [random: [steps: 1, weights: weights]]) }
        }
    }

    @Test
    void staticAppendsRespectExistingAggregationSums() {
        def spec = plan + [table: [model:'aggregation', format:'parquet'],
                actions: [insert([1,Integer.MAX_VALUE,2,0])],
                random: [steps: 16, weights: [insertPartition:1], options: [
                        partitionCount:1, existingKeyRatio:1, nullRatio:0, boundaryValueRatio:1]]]
        def history = runner.expand(spec)
        assert history.actions[1].rows[0][1] == Integer.MIN_VALUE
        assert history.actions.drop(1).every { it.rows[0][0] == 1 && it.rows[0][3] == 0 }
    }

    @Test
    void partitionWritesMergeAndMutationColumnsFollowTheSchema() {
        def table = [model:'deduplicate',format:'parquet',bucket:4]
        def state = new PaimonModel(table)
        state.apply([op:'insertPartition',writer:'rust',rows:[[1,10,3,0],[2,null,8,0]]])
        state.apply([op:'rename'])
        state.apply([op:'merge',rows:[[1,null,7,0],[3,12,4,1]]])
        state.apply([op:'update',predicate:'value',value:null,column:'n',set:42])
        assert state.sorted() == [[1,null,42,0],[2,null,42,0],[3,12,4,1]]
        assert state.query('semiJoin','t')[0].contains('b.amount IS NULL')
        state.apply([op:'delete',predicate:'range',low:2,high:3])
        assert state.rows == [[1,null,42,0]]
        assertThrows(IllegalArgumentException) { new PaimonModel(table + [bucket:0]) }
        assertThrows(IllegalArgumentException) { state.apply([op:'merge',rows:[[1,1,1,1],[1,2,2,1]]]) }
        assertThrows(IllegalArgumentException) {
            state.apply([op:'insertPartition',writer:'spark',rows:[[1,1,1,0],[2,1,1,1]]])
        }
    }

    @Test
    void branchUsesTheTaggedStateAndSequenceAcrossCommits() {
        def state = new PaimonModel([model:'deduplicate', format:'orc', bucket:-1, sequence:true])
        state.apply(insert([1,10,4,0]))
        state.apply([op:'createTag'])
        state.apply(insert([1,12,6,0]))
        state.apply([op:'createBranch'])
        state.apply([op:'insertBranch', rows:[[1,20,5,0]]])
        state.apply(insert([1,7,3,0]))
        assert state.rows == [[1,12,6,0]]
        assert state.branch.rows == [[1,20,5,0]]
        assert state.tagged == [[1,10,4,0]]
        assertThrows(IllegalArgumentException) { state.apply([op:'dropTag']) }
        assertThrows(IllegalArgumentException) { state.apply([op:'rename']) }
        assertThrows(IllegalArgumentException) { state.apply(insert([1,9,null,0])) }
        state.apply([op:'dropBranch'])
        state.apply([op:'rollback'])
        assert state.rows == [[1,10,4,0]]
    }

    @Test
    void appendWindowPreservesDuplicateInsertsAndBlocksOverwrites() {
        def state = new PaimonModel([model:'append', format:'parquet', tracking:true])
        def row = insert([1,9,5,0])
        state.apply(row)
        state.apply([op:'startIncremental'])
        assertThrows(IllegalArgumentException) { state.apply([op:'readIncremental']) }
        assertThrows(IllegalArgumentException) { state.apply(row + [op:'overwrite']) }
        state.apply(row)
        state.apply(row + [op:'insertPartition'])
        assert state.delta == [[1,9,5,0],[1,9,5,0]]
        state.apply([op:'readIncremental'])
        assert state.delta == null
        assertThrows(IllegalArgumentException) { state.apply([op:'delete',executor:'doris',id:1,pt:0]) }
        assertThrows(IllegalArgumentException) { state.apply([op:'delete',id:1,pt:0,expectNoMatch:true]) }
        state.apply([op:'delete',id:2,pt:0,expectNoMatch:true])
        assert state.rows.size() == 3
    }

    @Test
    void publishingABranchKeepsItsPartitionsIndependentOfMain() {
        def state = new PaimonModel([model:'append',format:'parquet'])
        state.apply(insert([1,10,2,0]))
        state.apply([op:'createTag'])
        state.apply([op:'createBranch'])
        assert !state.accepts('fastForward')
        state.apply([op:'insertBranch', rows:[[2,20,4,1]]])
        state.apply([op:'fastForward'])
        assert state.partitions() == [0,1]
        state.apply([op:'dropPartition',pt:0])
        assert state.rows == [[2,20,4,1]]
        assert state.branch.rows.size() == 2
        assert state.branch.partitions() == [0,1]
        assert !state.accepts('fastForward')
        assertThrows(IllegalArgumentException) { state.apply([op:'dropPartition',pt:0]) }
    }
}
