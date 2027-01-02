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

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import static org.junit.jupiter.api.Assertions.assertThrows

class HistoryRunnerTest {
    // A second adapter with no SQL, reader flags, table formats or Paimon operations.
    private static class Counter implements HistoryModel {
        int count

        List<String> operations() { ['push', 'pop'] }

        boolean accepts(String op, Map options = [:]) { op == 'push' || (op == 'pop' && count > 0) }

        void validateOptions(String op, Map options) { HistoryRunner.fields(options, []) }

        Map generate(String op, Random random, Map options) { [op: op] }

        void apply(Map action) {
            HistoryRunner.require(accepts(action.op), 'Counter underflow')
            count += action.op == 'push' ? 1 : -1
        }
    }

    private final List<String> events = []
    private int opened
    private int closed

    private HistoryRunner runner(Closure check) {
        new HistoryRunner({ new Counter() }, { table ->
            opened++
            def stack = []
            [
                execute: { before, action, step ->
                    assert stack.size() == before.count
                    if (action.op == 'push') {
                        stack.add(1)
                    } else {
                        stack.removeLast()
                    }
                },
                verify: { after, action, step ->
                    assert stack.size() == after.count
                    step.cover("depth-${after.count}")
                    check(action, step)
                },
                close: { closed++ }
            ] as HistoryTarget
        }, { events << it.toString() })
    }

    private Map logged(String prefix) {
        String line = events.find { it.startsWith(prefix + ' ') }
        new ObjectMapper().readValue(line.substring(prefix.length() + 1), Map)
    }

    @Test
    void executesEachActionOnceAndOpensFreshFixtures() {
        def runner = runner { action, step -> }
        def plan = runner.expand([table: [:], seed: 1, actions: [[op: 'push']],
                                  random: [steps: 10, weights: [push: 1, pop: 3]]])
        runner.run([plan, plan], 4)
        assert opened == 2 && closed == 2
        assert logged('HISTORY_COVERAGE').findAll { k, v -> k.startsWith('depth-') }.values().sum() == 22
        assert logged('HISTORY_COVERAGE')['start->push'] == 2
    }

    @Test
    void replayFreezesPhysicalChoicesWithoutChangingThePlan() {
        def runner = runner { action, step ->
            if (step.index == 0) {
                step.resolved[step.index] = [op: 'push', value: 3]
            } else {
                throw new AssertionError('wrong value')
            }
        }
        def plan = runner.expand([table: [:], seed: 1, actions: [[op: 'push'], [op: 'pop']]])
        assertThrows(AssertionError) { runner.run([plan], 0) }
        assert logged('HISTORY_REPLAY').actions == [[op: 'push', value: 3], [op: 'pop']]
        assert plan.actions == [[op: 'push'], [op: 'pop']]
    }

    @Test
    void reductionKeepsOriginalFailureAndExcludesRetriesFromCounts() {
        def runner = runner { action, step ->
            if (action.op == 'pop') {
                throw new AssertionError('wrong value')
            }
        }
        def plan = runner.expand([table: [:], seed: 1, actions: [[op: 'push']] * 3 + [[op: 'pop'], [op: 'push']]])
        def failure = assertThrows(AssertionError) { runner.run([plan], 5) }
        assert failure.message == 'wrong value'
        assert logged('HISTORY_REPLAY').actions*.op == ['push', 'push', 'push', 'pop']
        assert logged('HISTORY_REDUCED').actions*.op == ['push', 'pop']
        assert logged('HISTORY_COVERAGE')['push->push'] == 2
        assert opened > 1 && closed == opened
    }

    @Test
    void unrelatedFailuresCannotReplaceReproducer() {
        def runner = runner { action, step ->
            if (action.op == 'pop') {
                step.stage = step.index == 2 ? 'reader' : 'different-reader'
                throw new AssertionError('mismatch')
            }
        }
        def plan = runner.expand([table: [:], seed: 2, actions: [[op: 'push'], [op: 'push'], [op: 'pop']]])
        assertThrows(AssertionError) { runner.run([plan], 2) }
        assert events.every { !it.startsWith('HISTORY_REDUCED') }
        assert closed == 3
    }

    @Test
    void validatesTheWholeFileBeforeOpeningAnyTarget(@TempDir File dir) {
        def runner = runner { action, step -> }
        File input = new File(dir, 'input.json')
        String valid = '{"table":{},"actions":[{"op":"push"}],"seed":1}'
        input.text = "[${valid},${valid.replace('push', 'pop')}]"
        assertThrows(IllegalArgumentException) { runner.run(runner.load(input), 2) }
        input.text = valid + valid
        assertThrows(JsonProcessingException) { runner.load(input) }
        input.text = valid.replace('"seed":1', '"seed":1,"seed":2')
        assertThrows(JsonProcessingException) { runner.load(input) }
        assert opened == 0
    }

    @Test
    void differentDriverErrorsAtTheSameSiteAreNotReproductions() {
        def runner = runner { action, step ->
            if (action.op == 'pop') {
                throw new java.sql.SQLException(step.index == 2 ? 'read failed' : 'table missing')
            }
        }
        def plan = runner.expand([table: [:], seed: 2, actions: [[op: 'push'], [op: 'push'], [op: 'pop']]])
        def failure = assertThrows(java.sql.SQLException) { runner.run([plan], 2) }
        assert failure.message == 'read failed'
        assert events.every { !it.startsWith('HISTORY_REDUCED') }
        assert closed == 3
    }
}
