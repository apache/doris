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
                        [steps: 220, weights: weights, options: [batchSize: [min: 2, max: 5], boundaryValueRatio: 1]],
                        [steps: 220, weights: weights, options: [nullRatio: 1, queries: ['point']]]]]
                def plan = runner.expand(spec)
                assert plan == runner.expand(spec)
                assert plan == runner.expand(mapper.readValue(mapper.writeValueAsString(plan), Map))
                // Rare transitions such as expiry need an earlier rollback and released references.
                def reached = plan.actions*.op.toSet()
                [109, 192].each { seed -> reached.addAll(runner.expand(spec + [seed: seed]).actions*.op) }
                assert reached.containsAll(weights.keySet())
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

    @Test
    void branchCopiesAndMainMutationsAreIndependent() {
        def state = model('iceberg')
        state.apply(START)
        assertThrows(IllegalArgumentException) { state.apply([op:'copyToBranch',pt:0]) }
        state.apply([op:'createBranch'])
        state.apply([op:'copyToBranch',pt:0])
        assert state.rows == START.rows
        state.apply([op:'update',predicate:'all',set:99])
        assert state.sorted(state.branchRows) == [START.rows[0]] * 4 + [START.rows[2]]
        assertThrows(IllegalArgumentException) { state.apply([op:'add']) }
        state.apply([op:'dropBranch'])
        assert state.branchRows == null
        assert state.rows*.getAt(1) == [99,99,99]
        state.apply([op:'add'])
    }

    @Test
    void restoringALanceVersionRestoresItsIndex() {
        def state = model('lance')
        state.apply(START)
        assertThrows(IllegalArgumentException) { state.apply([op:'dropIndex']) }
        state.apply([op:'createIndex'])
        state.apply([op:'checkpoint'])
        state.apply([op:'overwrite',rows:[[9,1,2,3]]])
        assert !state.indexed
        state.apply([op:'restore'])
        assert state.indexed && state.rows == START.rows
        state.apply([op:'dropIndex'])
        assert !state.indexed
    }

    @Test
    void optionalChecksMustDescribeTheInput() {
        ['iceberg','lance'].each { connector ->
            def state = model(connector)
            state.apply(START)
            def miss = [op:'delete',predicate:'id',id:77]
            assertThrows(IllegalArgumentException) { state.apply(miss) }
            state.apply(miss + [expectNoMatch:true])
            assertThrows(IllegalArgumentException) { state.apply(miss + [id:1,expectNoMatch:true]) }
            assertThrows(IllegalArgumentException) { state.apply([op:'compact',requireRewrite:1]) }
            state.apply([op:'compact',requireRewrite:true])
            assert state.rows == START.rows
        }
    }

    @Test
    void versionAndLayoutConstrainTheWholeHistory() {
        def state = new LakeHistory('iceberg', [format: 'orc', version: 1, partition: 'bucket'])
        state.apply(START)
        assert !state.accepts('update', [:])
        assert !state.accepts('overwritePartition', [:])
        assertThrows(IllegalArgumentException) { state.apply([op: 'upgrade', version: 1]) }
        state.apply([op: 'upgrade', version: 2])
        state.apply([op: 'update', predicate: 'partition', pt: 0, column: 'n', set: 8])
        state.apply([op: 'createTag'])
        state.apply([op: 'upgrade', version: 3])
        assert !state.accepts('upgrade', [:])
        assertThrows(IllegalArgumentException) { state.apply([op: 'upgrade', version: 2]) }
        state.apply([op: 'merge', rows: [[1,7,0,0],[5,8,3,1]]])
        assert state.sorted() == [[1,7,0,0],[1,7,0,0],[2,null,3,1],[5,8,3,1]]
        state.apply([op: 'rollback'])
        assert state.rows == [[1,2,8,0],[1,2,8,0],[2,null,3,1]]
        assert state.layout.version == 3
        assertThrows(IllegalArgumentException) { new LakeHistory('iceberg', [format:'orc', version:4]) }
        assertThrows(IllegalArgumentException) { new LakeHistory('hive', [format:'orc', version:1]) }
        assertThrows(IllegalArgumentException) { new LakeHistory('lance', [format:'lance', partition:'identity']) }
    }
    @Test
    void allVersionsFormatsAndWriteLayoutsSurviveReplay() {
        def mapper = new ObjectMapper()
        def runner = new HistoryRunner({ new LakeHistory('iceberg', it) }, {}, {})
        def plans = [[1,2,3], ['parquet','orc'], IcebergLayout.PARTITIONS, IcebergLayout.DISTRIBUTIONS,
                     ['asc','desc'], ['first','last']].combinations()
        assert plans.size() == 288
        plans.eachWithIndex { tuple, seed ->
            def (version, format, partition, distribution, direction, nulls) = tuple
            def key = [column: 'v', direction: direction, nulls: nulls]
            def table = [format: format, version: version, partition: partition, distribution: distribution,
                         sort: [key], spark: true]
            def plan = runner.expand([table: table, seed: seed, actions: [START], random: [
                    [steps: 1, weights: [setSort: [weight: 1, sorts: [[],[key]]]]],
                    [steps: 5, weights: [insert: 1, insertPartition: 2, merge: 2, setMode: 2,
                                         setFormat: 2, setDistribution: 2, setPartition: 2]]]])
            assert runner.expand(mapper.readValue(mapper.writeValueAsString(plan), Map)) == plan
            if (version == 1) { assert !plan.actions*.op.intersect(['merge','setMode','setPartition']) }
            def ddl = new IcebergLayout(table).ddl()
            assert ddl.contains("'format-version'='$version'")
            assert ddl.contains(IcebergLayout.render([key]))
            assert ddl.contains('PARTITION BY') == (partition != 'none')
        }
    }

    @Test
    void sortChecksCatchMisorderedNullsAndTies() {
        def v = [column:'v', direction:'desc', nulls:'first']
        def n = [column:'n', direction:'asc', nulls:'last']
        def layout = new IcebergLayout([format:'orc',spark:true,distribution:'hash'])
        layout.apply([op:'setSort',sort:[v,n]])
        assert layout.distribution == 'range'
        layout.apply([op:'setSort',sort:[]])
        assert layout.distribution == 'none'
        IcebergLayout.checkOrder([v,n], [[null,3],[9,2],[9,null],[1,4]])
        assertThrows(AssertionError) { IcebergLayout.checkOrder([v,n], [[9,2],[null,3]]) }
        assertThrows(AssertionError) { IcebergLayout.checkOrder([v,n], [[9,null],[9,2]]) }
        assertThrows(AssertionError) { IcebergLayout.checkOrder([v,n], [[1,2],[9,0]]) }
        [null, [v,v], [v + [column:'other']], [v + [nulls:'middle']], [n + [direction:'up']]].each { keys ->
            assertThrows(IllegalArgumentException) { new LakeHistory('iceberg', [format:'orc', sort:keys]) }
        }
        def runner = new HistoryRunner({ new LakeHistory('iceberg', it) }, { assert false }, {})
        assertThrows(IllegalArgumentException) {
            runner.expand([seed:1, table:[format:'orc',spark:true], actions:[START], random:[
                    steps:2, weights:[insert:1,setSort:[weight:0, sorts:[[n,n]]]]]])
        }
    }

    @Test
    void predicatesPreserveMultiplicityAndReplaysDoNotEmbedPhysicalVersions() {
        def state = model('lance')
        state.apply(START)
        state.apply([op:'checkpoint'])
        state.apply([op:'update', predicate:'value', value:null, set:3])
        assert state.query('nullSafe','t')[1] == [[2,1]]
        assert state.query('having','t')[1] == [[0,2,1]]
        assert state.query('window','t')[1] == [[1,2,null,0,2],[1,2,null,0,2],[2,3,3,1,1]]
        state.apply([op:'delete', predicate:'range', low:1, high:1])
        assert state.rows == [[2,3,3,1]]
        state.apply([op:'restore'])
        assert state.rows == START.rows
        assert state.query('unionAll','t')[1] == START.rows
        assert state.query('semiJoin','t')[1] == [[2,1]]
        assertThrows(IllegalArgumentException) { state.apply([op:'restore']) }
        assertThrows(IllegalArgumentException) { state.apply([op:'delete', predicate:'range',low:3,high:1]) }
        assertThrows(IllegalArgumentException) { state.apply([op:'merge',rows:START.rows]) }
        assertThrows(IllegalArgumentException) { state.apply([op:'update',predicate:'all',column:'id',set:null]) }
        def hive = new LakeHistory('hive', [format:'orc', hiveDdl:true])
        hive.apply(START)
        hive.apply([op:'copyPartition',pt:0])
        hive.apply([op:'dropPartition',pt:1])
        assert hive.rows.size() == 4
        hive.apply([op:'truncate'])
        assert !hive.rows
    }

    @Test
    void hiveMetadataTracksNullAndEmptyPartitionsSeparately() {
        def state = new LakeHistory('hive', [format:'text', hiveDdl:true])
        state.apply(START)
        state.apply([op:'insertNullPartition', rows:[[3,4,5,null]]])
        state.apply([op:'addPartition', pt:2])
        state.apply([op:'truncatePartition', pt:0])
        state.apply([op:'renamePartition', pt:1, to:4])
        assert state.hivePartitions == [null,0,2,4] as Set
        assert state.rows == [[2,null,3,4],[3,4,5,null]]
        assert state.query('point','t') == ['SELECT v,n FROM t WHERE pt IS NULL AND id=3 ORDER BY v NULLS FIRST,n NULLS FIRST', [[4,5]]]
        state.apply([op:'dropPartition', pt:0])
        assert state.hivePartitions == [null,2,4] as Set
        assertThrows(IllegalArgumentException) { state.apply([op:'dropPartition', pt:0]) }
        assertThrows(IllegalArgumentException) { state.apply([op:'insertNullPartition', rows:[[1,2,3,1]]]) }
    }

    @Test
    void icebergEqualityDeleteDefaultsAndBranchesAreIndependent() {
        def state = new LakeHistory('iceberg', [format:'orc', partition:'none', version:3, equalityDeletes:true])
        state.apply(START)
        state.apply([op:'equalityDelete', id:1])
        assert state.rows == [[2,null,3,1]]
        state.apply([op:'add', defaultValue:42])
        state.apply([op:'insertDefault', rows:[[1,2,3,4]]])
        state.apply([op:'insert', rows:[[1,2,3,4,null]]])
        assert state.rows*.last() == [42,42,null]
        state.apply([op:'createTag'])
        state.apply([op:'createBranch'])
        state.apply([op:'overwriteBranch', pt:4])
        state.apply([op:'deleteAll'])
        assert !state.accepts('fastForward', [:])
        state.apply([op:'setCurrentSnapshot'])
        assert state.rows*.last() == [42,null]
        state.apply([op:'dropBranch'])
        state.apply([op:'rollback'])
        assert state.rows*.last() == [42,42,null]
        assert !state.accepts('expireSnapshot', [:])
        state.apply([op:'dropTag'])
        state.apply([op:'expireSnapshot'])
        assert !state.accepts('expireSnapshot', [:])
        state.apply([op:'alterPartition', partition:'identity'])
        assert !state.accepts('equalityDelete', [:])
        assert !state.accepts('overwritePartition', [:])
        assert state.accepts('insertPartition', [:])
    }

    @Test
    void lanceSearchRequiresCoverageAndRestoresItsCheckpoint() {
        def state = new LakeHistory('lance', [format:'lance', search:true])
        state.apply(START)
        def search = [op:'vectorSearch', key:1, k:2, useIndex:true]
        assertThrows(IllegalArgumentException) { state.apply(search) }
        assertThrows(IllegalArgumentException) { state.apply([op:'textSearch',term:'even']) }
        state.apply([op:'createVectorIndex'])
        state.apply(search)
        assertThrows(IllegalArgumentException) { state.apply(search + [k:4]) }
        state.apply([op:'createIndex',kind:'BITMAP'])
        state.apply([op:'createTextIndex'])
        state.apply([op:'checkpoint'])
        state.apply(START)
        assert state.textPrefix == 3
        state.apply([op:'delete',id:1,pt:0])
        assert state.textPrefix == 1
        state.apply(START + [op:'overwrite'])
        assert !state.indexed && !state.searchIndexes
        state.apply([op:'restore'])
        assert state.textPrefix == 3
        assert state.indexKind == 'BITMAP'
        state.apply([op:'textSearch',term:'even'])
        state.apply(search)
    }

    @Test
    void typedV1DmlBecomesLegalAfterUpgrade() {
        def state = new TypedHistory('iceberg', [format:'parquet', types:['date'], version:1])
        state.apply([op:'insert', writer:'doris', batch:1, count:12, offset:0])
        assertThrows(IllegalArgumentException) { state.apply([op:'delete', batch:1]) }
        state.apply([op:'upgrade', version:3])
        state.apply([op:'add'])
        state.apply([op:'rename'])
        state.apply([op:'insert', writer:'doris', batch:2, count:12, offset:1])
        assert state.batches*.extra == [null,2]
        state.apply([op:'delete', batch:1])
        state.apply([op:'drop'])
        assert state.batches*.extra == [null]
        assert !state.renamed
    }
}
