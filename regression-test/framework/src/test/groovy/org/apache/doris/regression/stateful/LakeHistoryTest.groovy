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

import com.fasterxml.jackson.databind.ObjectMapper
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import static org.junit.jupiter.api.Assertions.assertThrows

class LakeHistoryTest {
    private static final Map START = [op: 'insert', rows: [[1,2,null,0], [1,2,null,0], [2,null,3,1]]]

    private static LakeHistory model(String connector) {
        new LakeHistory(connector, [format: connector == 'lance' ? 'lance' : 'parquet'])
    }

    @Test
    void overwriteScopeDependsOnTheConnector() {
        ['hive', 'iceberg', 'lance'].each { connector ->
            def state = model(connector)
            state.apply(START)
            assert state.query('aggregate', 't')[1] == [[0,2,2,4],[1,1,0,null]]
            if (connector != 'lance') {
                state.apply([op: 'overwritePartition', rows: [[2,3,null,1]]])
                assert state.rows == [[1,2,null,0],[1,2,null,0],[2,3,null,1]]
            }
            state.apply([op: 'overwrite', rows: [[4,5,6,1]]])
            assert state.rows == (connector == 'hive' ? [[1,2,null,0],[1,2,null,0],[4,5,6,1]] : [[4,5,6,1]])
        }
    }

    @Test
    void droppedValuesStayDroppedAndDuplicateKeysChangeTogether() {
        ['iceberg', 'lance'].each { connector ->
            def state = model(connector)
            state.apply(START)
            state.apply([op: 'add'])
            state.apply([op: 'insert', rows: [[1,7,3,0,99]]])
            state.apply([op: 'rename'])
            assert state.columns.last() == 'y'
            state.apply([op: 'drop'])
            state.apply([op: 'add'])
            state.apply([op: 'widen'])
            state.apply([op: 'update', id: 1, pt: 0, set: Long.MIN_VALUE])
            assert state.rows.every { it[4] == null }
            assert state.rows.count { it[1] == Long.MIN_VALUE } == 3
            state.apply([op: 'delete', id: 1, pt: 0])
            assert state.rows == [[2,null,3,1,null]]
            assert START.rows == [[1,2,null,0],[1,2,null,0],[2,null,3,1]]
        }
    }

    @Test
    void invalidTransitionsAndOptionsFailBeforeSql() {
        assertThrows(IllegalArgumentException) { new LakeHistory('iceberg', [format: 'lance']) }
        assertThrows(IllegalArgumentException) { model('hive').apply([op: 'widen']) }
        assertThrows(IllegalArgumentException) { model('lance').apply([op: 'overwritePartition', rows: [[0,0,0,0]]]) }
        assertThrows(IllegalArgumentException) { model('hive').apply(START + [op: 'overwritePartition']) }
        assertThrows(IllegalArgumentException) { model('iceberg').apply([op: 'drop']) }
        assertThrows(IllegalArgumentException) { model('iceberg').apply([op: 'insert', rows: [[1,Long.MAX_VALUE,0,1]]]) }
        assertThrows(IllegalArgumentException) { model('lance').validateOptions('delete', [nullRatio: 1]) }
        assertThrows(IllegalArgumentException) { model('hive').validateOptions(null, [queries: []]) }
    }

    @Test
    void everyGeneratedActionSurvivesJsonReplay() {
        def mapper = new ObjectMapper()
        LakeHistory.FORMATS.each { connector, formats ->
            def runner = new HistoryRunner({ new LakeHistory(connector, it) }, { assert false }, {})
            def weights = model(connector).operations().collectEntries { [(it): it == 'insert' ? 4 : 1] }
            formats.each { format ->
                def spec = [seed: 91, table: [format: format], actions: [START], random: [
                        [steps: 100, weights: weights, options: [batchSize: [min: 2, max: 5], boundaryValueRatio: 1]],
                        [steps: 100, weights: weights, options: [nullRatio: 1, queries: ['point']]]]]
                def plan = runner.expand(spec)
                assert plan == runner.expand(spec)
                assert plan == runner.expand(mapper.readValue(mapper.writeValueAsString(plan), Map))
                assert plan.actions*.op.containsAll(weights.keySet())
                assert plan.actions.takeRight(100).every { it.query == 'point' }
            }
        }
    }

    @Test
    void journalsSurviveOpenExecuteVerifyAndCloseFailures(@TempDir File dir) {
        File input = new File(dir, 'input.json')
        File root = new File(dir, 'reports')
        def mapper = new ObjectMapper()
        def plan = [table: [format: 'orc'], seed: 7, actions: [START, [op: 'refresh'], START]]
        mapper.writeValue(input, plan)
        ['open', 'execute', 'verify', 'close'].each { stage ->
            File report
            def failure = assertThrows(AssertionError) {
                HistoryJournal.capture('hive', [historyFailureDir: root.path], input, {}) { journal ->
                    report = journal.directory
                    def failAt = { name ->
                        if (stage == name) { throw new AssertionError("injected $stage") }
                    }
                    def runner = new HistoryRunner({ new LakeHistory('hive', it) }, {
                        failAt('open')
                        [execute: { state, action, step ->
                            if (action.op == 'refresh') { failAt('execute') }
                        }, verify: { state, action, step ->
                            journal.statements('doris') { [] }('SELECT id FROM t')
                            if (action.op == 'refresh') { failAt('verify') }
                        }, close: { failAt('close') }] as HistoryTarget
                    }, {}, journal)
                    runner.run(runner.load(input), 3)
                }
            }
            assert failure.message == "injected $stage"
            assert new File(report, 'failure.txt').text.contains(failure.message)
            assert new File(report, 'source.json').text == input.text
            assert mapper.readValue(new File(report, 'plan.json'), Map) == plan
            def replay = mapper.readValue(new File(report, 'replay.json'), Map)
            assert replay.actions == (stage in ['open','close'] ? plan.actions : plan.actions.take(2))
            def trace = new File(report, 'trace.jsonl').readLines().collect { mapper.readValue(it, Map) }
            assert trace.find { it.failure }.stage == stage
            if (stage != 'open') { assert trace.any { it.sql == 'SELECT id FROM t' } }
            if (stage in ['execute', 'verify']) {
                def reduced = mapper.readValue(new File(report, 'reduced.json'), Map)
                assert reduced.actions == [[op: 'refresh']]
                assert mapper.readValue(new File(report, 'retry-1.json'), Map) == reduced
                assert new File(report, 'retry-1.txt').text.contains(failure.message)
            }
        }
        HistoryJournal.capture('hive', [historyFailureDir: root.path], input, {}) { }
        assert root.list().size() == 4
    }

    @Test
    void invalidInputAndSecondaryErrorsKeepTheOriginalFailure(@TempDir File dir) {
        File input = new File(dir, 'bad.json')
        input.text = '{"seed":4}'
        File report
        def failure = assertThrows(IllegalArgumentException) {
            HistoryJournal.capture('hive', [historyFailureDir: dir.path], input, {}) { journal ->
                report = journal.directory
                HistoryJournal.withCleanup({ throw new IOException('cleanup') }) {
                    new HistoryRunner({ model('hive') }, { assert false }, {}).load(input)
                }
            }
        }
        assert failure.suppressed*.message == ['cleanup']
        assert new File(report, 'source.json').text == input.text
        assert new File(report, 'failure.txt').text.contains('Suppressed: java.io.IOException: cleanup')
    }
}
