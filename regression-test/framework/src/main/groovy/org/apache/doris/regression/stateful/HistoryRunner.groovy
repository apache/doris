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

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import groovy.json.JsonOutput

/** Seeded histories for external connectors. Only the model and target factories know the connector. */
class HistoryRunner<M extends HistoryModel> {
    private final Closure<M> newModel
    private final Closure<HistoryTarget<M>> open
    private final HistoryJournal journal
    private final Closure log
    private final Map coverage = [:].withDefault { 0 }

    HistoryRunner(Closure<M> newModel, Closure<HistoryTarget<M>> open, Closure log,
                  HistoryJournal journal = null) {
        this.journal = journal
        this.newModel = newModel
        this.open = open
        this.log = log
    }

    static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message)
        }
    }

    static void fields(Map value, List names) {
        require(names.containsAll(value.keySet()), "Unknown keys: ${value.keySet() - names}")
    }

    static boolean integer(def n) { n instanceof Integer || n instanceof Long }

    static void validateWeights(Map weights, List names) {
        require(names.containsAll(weights.keySet()) && weights.values().every {
            integer(it) && it >= 0 && it <= 10000
        } && weights.values().any { it > 0 }, "Invalid weights for ${names}")
    }

    // Draw in the connector's stable order, independent of the JSON object's key order.
    static String choose(Random rng, List names, Map weights) {
        int ticket = rng.nextInt(names.sum { weights[it] ?: 0 } as int)
        names.find {
            ticket -= weights[it] ?: 0
            ticket < 0
        }
    }

    /** Validate all histories before opening the first fixture. */
    List load(File file) {
        def input = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readValue(file, Object)
        List specs = input instanceof List ? input : [input]
        require(!specs.isEmpty() && specs.every { it instanceof Map }, 'Expected one or more histories')
        specs.collect { expand(it) }
    }

    Map expand(Map spec) {
        fields(spec, ['table', 'seed', 'actions', 'random'])
        require(spec.table instanceof Map && integer(spec.seed), 'Expected table options and an integer seed')
        require(spec.actions instanceof List && spec.actions.size() in 1..500, 'Expected 1..500 actions')
        def model = newModel(spec.table)
        List actions = []
        def append = { action ->
            try {
                require(action instanceof Map && action.op in model.operations(), "Invalid operation: $action")
                model.apply(action)
                actions << action
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Step ${actions.size() + 1}: ${e.message}", e)
            }
        }
        spec.actions.each(append)
        def phases = spec.getOrDefault('random', [])
        require(!spec.containsKey('random') || phases != [], 'Expected at least one random phase')
        Random rng = new Random(spec.seed as long)
        (phases instanceof List ? phases : [phases]).each { phase ->
            require(phase instanceof Map, 'Expected random options')
            fields(phase, ['steps', 'weights', 'options'])
            require(integer(phase.steps) && phase.steps > 0 && phase.steps <= 500 - actions.size(),
                    'Expected positive steps and at most 500 total actions')
            def defaults = phase.getOrDefault('options', [:])
            require(defaults instanceof Map && phase.weights instanceof Map, 'Expected options and operation weights')
            model.validateOptions(null, defaults)
            Map weights = [:]
            Map options = [:]
            phase.weights.each { name, value ->
                def config = value instanceof Map ? value : [weight: value]
                weights[name] = config.weight
                Map overrides = config.findAll { k, v -> k != 'weight' }
                model.validateOptions(name, overrides)
                options[name] = defaults + overrides
            }
            validateWeights(weights, model.operations())
            phase.steps.times {
                def legal = model.operations().findAll { weights[it] && model.accepts(it, options[it]) }
                require(!legal.isEmpty(), "No legal operation at step ${actions.size() + 1}")
                String op = choose(rng, legal, weights)
                append(model.generate(op, rng, options[op]))
            }
        }
        [table: spec.table, seed: spec.seed, actions: actions]
    }

    private void attempt(Map plan, HistoryStep step, boolean reducing) {
        journal?.event([attempt: reducing ? 'reduction' : 'original', seed: plan.seed, table: plan.table])
        def model = newModel(plan.table)
        String previous = 'start'
        try (HistoryTarget target = open(plan.table)) {
            plan.actions.eachWithIndex { action, index ->
                step.index = index
                step.labels.clear()
                journal?.event([step: index + 1, action: action])
                log("HISTORY_STEP seed=${plan.seed} step=${index + 1} reducing=$reducing ${JsonOutput.toJson(action)}")
                step.stage = 'execute'
                target.execute(model, action, step)
                step.stage = 'model'
                model.apply(action)
                step.stage = 'verify'
                target.verify(model, action, step)
                if (!reducing) {
                    step.cover("${previous}->${action.op}")
                    step.labels.each { coverage[it]++ }
                }
                previous = action.op
            }
            step.stage = 'close'
        }
    }

    private static boolean sameFailure(Throwable original, Throwable retry) {
        // A driver can report unrelated SQL errors through the same exception class and call site.
        // Prefer missing a reduction over reporting a different database failure as a reproducer.
        original.class == retry.class && original.stackTrace.take(1) == retry.stackTrace.take(1) &&
                (original instanceof AssertionError || original.message == retry.message)
    }

    void run(List plans, int budget) {
        require(budget in 0..50, 'Expected 0..50 reduction attempts')
        coverage.clear()
        try {
            plans.each { plan ->
                def step = new HistoryStep()
                try {
                    journal?.save('plan', plan)
                    attempt(plan, step, false)
                } catch (Exception | AssertionError failure) {
                    log("HISTORY_FAILURE seed=${plan.seed} step=${step.index + 1} stage=${step.stage}")
                    try {
                        boolean inStep = step.index >= 0 && step.stage != 'close'
                        def failed = plan + [actions: inStep ? plan.actions.take(step.index + 1) : plan.actions.toList()]
                        step.resolved.each { i, action -> failed.actions[i] = action }
                        log("HISTORY_REPLAY ${JsonOutput.toJson(failed)}")
                        journal?.save('replay', failed)
                        journal?.event([failure: failure.class.name, step: step.index + 1, stage: step.stage])
                        if (inStep) {
                            int trial = 0
                            def reduced = reduce(failed, budget) { candidate ->
                                def retry = new HistoryStep()
                                trial++
                                try {
                                    attempt(candidate, retry, true)
                                } catch (Exception | AssertionError error) {
                                    journal?.retryFailure(trial, candidate, retry, error)
                                    return retry.index == candidate.actions.size() - 1 && retry.stage == step.stage &&
                                            sameFailure(failure, error)
                                }
                                return false
                            }
                            if (reduced.actions.size() < failed.actions.size()) {
                                journal?.save('reduced', reduced)
                                log("HISTORY_REDUCED ${JsonOutput.toJson(reduced)}")
                            }
                        }
                    } catch (Exception | AssertionError secondary) {
                        failure.addSuppressed(secondary)
                    }
                    throw failure
                }
            }
        } finally {
            log("HISTORY_COVERAGE ${JsonOutput.toJson(coverage)}")
        }
    }

    /** Keep the failing operation and its query. Never substitute an invalid history for a reproducer. */
    Map reduce(Map failed, int budget, Closure reproduces) {
        Map best = failed
        for (int span = (int) (best.actions.size() / 2); span > 0 && budget > 0; span = span.intdiv(2)) {
            int start = 0
            while (start + span < best.actions.size() && budget > 0) {
                List shorter = best.actions.take(start) + best.actions.drop(start + span)
                Map candidate
                try {
                    candidate = expand(best + [actions: shorter])
                } catch (IllegalArgumentException ignored) {
                    start++
                    continue
                }
                budget--
                if (reproduces(candidate)) {
                    best = candidate
                } else {
                    start++
                }
            }
        }
        best
    }
}
