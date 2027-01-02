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

import static org.junit.jupiter.api.Assertions.assertThrows

class TypedHistoryTest {
    private static final Map TABLE = [format:'parquet', types:['int','payload','deep'], partitions:3]
    private static final Map WRITE = [op:'insert', count:1000000, writer:'doris', offset:2, batch:17]

    @Test
    void compactReplayAcrossFormatsAndBatchSizes() {
        def mapper = new ObjectMapper()
        ['paimon','iceberg','lance','hive'].each { connector ->
            def table = TABLE + [types:TypedValues.TYPES.keySet().toList() - ['tinyint','smallint']]
            if (connector == 'paimon') { table.model = 'deduplicate' }
            if (connector == 'lance') { table.format = 'lance' }
            def runner = new HistoryRunner({ new TypedHistory(connector, it) }, { assert false }, {})
            def model = new TypedHistory(connector, table)
            def options = [counts:[1,4095,4096,4097,65537,10000000]]
            def plan = [table:table,seed:9,actions:[WRITE + [writer:model.writers.first()]],
                        random:[steps:100, weights:model.operations().collectEntries { [(it):1] }, options:options]]
            def expanded = runner.expand(plan)
            def json = mapper.writeValueAsString(expanded)
            assert json.length() < 15000
            assert runner.expand(mapper.readValue(json, Map)) == expanded
            assert runner.expand(plan) == expanded
        }
    }

    @Test
    void boundariesAndBatchMutationsAreIndependentOfPhysicalRowCount() {
        def model = new TypedHistory('iceberg', TABLE)
        def target = new TypedTarget(model, 't', null, { }, null, null)
        model.apply(WRITE)
        def rows = target.checkQuery(model)[1]
        assert rows.size() == 24
        assert rows[0].take(5) == [17,0,0,2,Integer.MAX_VALUE]
        assert rows[0].takeRight(4) == [41667,0,999984,0]
        assert rows[23].takeRight(4) == [41666,23,999983,0]
        assert rows.sum { it[-4] } == 1000000
        model.apply([op:'add'])
        model.apply(WRITE + [batch:2,count:1])
        model.apply([op:'update',batch:17])
        assert target.checkQuery(model)[1].take(2)*.take(5) == [[2,0,0,2,2],[17,0,0,null,null]]
        model.apply([op:'delete',batch:17])
        model.apply([op:'drop'])
        model.apply([op:'add'])
        assert target.checkQuery(model)[1].first()[4] == null
        model.apply(WRITE + [op:'overwrite',count:8])
        assert target.checkQuery(model)[1].size() == 8
    }

    @Test
    void complexNullsEmptyCollectionsAndInvalidInputs() {
        def project = { type, slot -> TypedValues.project(type, 'c', TypedValues.sample(type, slot), []) }
        assert project('array',0) == [null,null,null,null]
        assert project('array',1) == [0,null,null,null]
        assert project('array',2) == [1,null,null,null]
        assert project('map',2) == [1,1,null,0,null]
        assert project('struct',2) == [0,null,null]
        assert project('nested',2) == [0,1,null,null]
        assert project('records',3).take(5) == [3,0,0,'74776F20776F726473',1]
        [['other'],[],['int','int']].each { types ->
            assertThrows(IllegalArgumentException) { new TypedHistory('hive', TABLE + [types:types]) }
        }
        def model = new TypedHistory('hive', TABLE)
        [[count:0],[count:10000001],[batch:-1],[offset:8],[op:'overwrite',count:2],[writer:'spark']].each { invalid ->
            assertThrows(IllegalArgumentException) { model.apply(WRITE + invalid) }
        }
        model.apply(WRITE)
        assertThrows(IllegalArgumentException) { model.apply(WRITE) }
        assertThrows(IllegalArgumentException) { model.validateOptions('insert', [counts:[null]]) }
        assertThrows(IllegalArgumentException) { model.validateOptions('insert', [writers:['rust']]) }
    }

    @Test
    void verificationDetectsMissingIdsAndChangedNestedValues() {
        def model = new TypedHistory('iceberg', TABLE)
        model.apply(WRITE + [count:8])
        def actual = []
        def counts = [[17,8]]
        def sql = { query ->
            if (query.startsWith('SELECT v,count')) { return counts }
            if (query.startsWith('SELECT v,id')) { return actual }
            []
        }
        def target = new TypedTarget(model, 't', null, sql, null, null)
        actual = target.checkQuery(model)[1]
        def verify = { target.verify(model, WRITE, new HistoryStep()) }
        verify()
        counts[0][1] = 7
        assertThrows(AssertionError) { verify() }
        counts[0][1] = 8
        // The outer struct is present even if both children are null.
        actual[0][5] = 1
        assertThrows(AssertionError) { verify() }
    }

    @Test
    void everyTypeHasEightSerializablePatternsWithStableProjection() {
        def mapper = new ObjectMapper()
        TypedValues.TYPES.keySet().each { type ->
            def columns = []
            TypedValues.project(type, 'c', null, columns)
            8.times { slot ->
                def sample = TypedValues.sample(type, slot)
                assert (sample == null) == (slot == 0)
                def decoded = mapper.readValue(mapper.writeValueAsString(sample), Object)
                def expressions = []
                def values = TypedValues.project(type, 'c', decoded, expressions)
                assert expressions == columns && values.size() == columns.size()
                [false,true].each { spark ->
                    assert TypedValues.literal(type, decoded, spark).endsWith(" AS ${TypedValues.ddl(type, spark)})")
                }
                if (slot && type == 'decimal') { assert new BigDecimal(decoded).scale() == 6 }
                if (slot && type == 'date') { assert java.time.LocalDate.parse(decoded) }
                if (slot && type == 'timestamp') { assert java.sql.Timestamp.valueOf(decoded).nanos == 123456000 }
            }
        }
    }
}
