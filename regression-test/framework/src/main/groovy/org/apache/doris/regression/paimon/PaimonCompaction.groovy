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

import static org.apache.doris.regression.stateful.HistoryRunner.*

/** Resolve file-dependent selectors against the active files immediately before the procedure. */
class PaimonCompaction {
    static final List OPTIONS = ['strategies', 'scopes', 'partitionSelection', 'maxPartitionsPerOperation',
                                 'minInputFiles', 'requirePhysicalRewrite']
    private static final List STRATEGIES = ['full', 'minor']
    private static final List SCOPES = ['table', 'singlePartition', 'multiplePartitions']
    private static final List SELECTORS = ['random', 'recentlyWritten', 'mostFiles', 'withDeletionVectors']

    static void validateOptions(Map opts, boolean dv) {
        [strategies: STRATEGIES, scopes: SCOPES, partitionSelection: dv ? SELECTORS : SELECTORS.dropRight(1)]
                .each { key, names ->
                    if (opts.containsKey(key)) {
                        require(opts[key] instanceof Map, "Expected weights for $key")
                        validateWeights(opts[key], names)
                    }
                }
        def max = opts.getOrDefault('maxPartitionsPerOperation', 3)
        require(integer(max) && max in 1..100, 'Expected 1..100 target partitions')
        checks(opts)
    }

    private static void checks(Map opts) {
        def min = opts.getOrDefault('minInputFiles', 0)
        require(integer(min) && min >= 0 && min <= Integer.MAX_VALUE &&
                opts.getOrDefault('requirePhysicalRewrite', false) instanceof Boolean, 'Invalid compaction checks')
    }

    static List scopes(Map opts, int count) {
        SCOPES.findAll { (opts.scopes ? opts.scopes[it] : it == 'table') && (it != 'multiplePartitions' ||
                (count > 1 && opts.getOrDefault('maxPartitionsPerOperation', 3) > 1)) }
    }

    static Map generate(Random rng, Map opts, List recent) {
        String scope = choose(rng, scopes(opts, recent.size()), opts.scopes ?: [table: 1])
        Map result = [strategy: choose(rng, STRATEGIES, opts.strategies ?: [full: 1])] +
                opts.subMap(['requirePhysicalRewrite', 'minInputFiles'])
        if (scope != 'table') {
            int max = Math.min(recent.size(), opts.getOrDefault('maxPartitionsPerOperation', 3) as int)
            int count = scope == 'singlePartition' ? 1 : 2 + rng.nextInt(max - 1)
            String selector = choose(rng, SELECTORS, opts.partitionSelection ?: [random: 1])
            if (selector in ['mostFiles', 'withDeletionVectors']) {
                result.selector = selector
                result.count = count
            } else {
                def pool = recent.reverse()
                if (selector == 'random') { Collections.shuffle(pool, rng) }
                result.partitions = pool.take(count)
            }
        }
        result
    }

    static void validate(Map step, List recent, boolean dv) {
        fields(step, ['op', 'query', 'strategy', 'partitions', 'selector', 'count', 'minInputFiles',
                      'requirePhysicalRewrite'])
        require(step.getOrDefault('strategy', 'full') in STRATEGIES, 'Invalid compact strategy')
        checks(step)
        if (step.containsKey('selector') || step.containsKey('count')) {
            require(!step.containsKey('partitions') && (step.selector == 'mostFiles' ||
                    (dv && step.selector == 'withDeletionVectors')) && integer(step.count) &&
                    step.count in 1..Math.min(recent.size(), 100), 'Invalid partition selector')
        } else if (step.containsKey('partitions')) {
            def pts = step.partitions
            require(pts instanceof List && pts.size() in 1..100 && pts.every { integer(it) && it in recent } &&
                    pts.toSet().size() == pts.size(), 'Expected unique live partitions')
        }
    }

    static Map resolve(Map step, Map files, Set vectors, List live) {
        if (!step.selector) { return step }
        def candidates = files.keySet().findAll {
            it in live && (step.selector == 'mostFiles' || it in vectors)
        }.sort { a, b -> files[b].size() <=> files[a].size() ?: a <=> b }
        require(candidates.size() >= step.count, "Insufficient partitions for $step")
        step.findAll { k, v -> !(k in ['selector', 'count']) } + [partitions: candidates.take(step.count as int)]
    }

    static void verify(Map step, Map before, Map after, def previous, def latest) {
        Set targets = (step.partitions ?: before.keySet()) as Set
        if (step.partitions) {
            assert before.findAll { k, v -> !(k in targets) } == after.findAll { k, v -> !(k in targets) }
        }
        if (step.requirePhysicalRewrite) {
            assert targets && latest > previous
            targets.each { pt ->
                // A level promotion or a new snapshot alone does not prove a physical rewrite.
                def oldPaths = before[pt]*.first()
                def newPaths = (after[pt] ?: [])*.first()
                assert oldPaths - newPaths && newPaths - oldPaths
            }
        }
    }
}
