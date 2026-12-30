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

import groovy.json.JsonOutput

import java.nio.file.Files

/** One private directory per suite run. Keep the input even when setup or validation fails. */
class HistoryJournal {
    final File directory
    private final File trace

    private HistoryJournal(File directory) {
        this.directory = directory
        trace = new File(directory, 'trace.jsonl')
    }

    static void capture(String connector, Map config, File source, Closure log, Closure work) {
        File root = config.historyFailureDir ? new File(config.historyFailureDir) :
                new File(System.getProperty('LOG_PATH', 'log'), 'history')
        Files.createDirectories(root.toPath())
        def dir = Files.createTempDirectory(root.toPath(), connector + '-').toFile()
        def journal = new HistoryJournal(dir)
        try {
            log("HISTORY_JOURNAL ${dir.absolutePath}")
            Files.copy(source.toPath(), new File(dir, 'source.json').toPath())
            journal.event([connector: connector, started: new Date()])
            work(journal)
        } catch (Throwable failure) {
            try {
                new File(dir, 'failure.txt').withPrintWriter('UTF-8') { failure.printStackTrace(it) }
                log("HISTORY_ARTIFACTS ${dir.absolutePath}")
            } catch (Exception secondary) {
                failure.addSuppressed(secondary)
            }
            throw failure
        }
        if (!dir.deleteDir()) { log("Could not remove successful history $dir") }
    }

    // Preserve the first exception if restoring a setting or dropping the fixture also fails.
    static void withCleanup(Closure cleanup, Closure work) {
        try (AutoCloseable resource = cleanup as AutoCloseable) {
            work()
        }
    }

    void event(Map event) {
        trace.append(JsonOutput.toJson(event) + '\n', 'UTF-8')
    }

    void save(String name, Map plan) {
        new File(directory, name + '.json').setText(JsonOutput.toJson(plan), 'UTF-8')
    }

    void retryFailure(int trial, Map candidate, HistoryStep step, Throwable error) {
        String name = "retry-$trial"
        def actions = candidate.actions.toList()
        step.resolved.each { i, action -> actions[i] = action }
        save(name, candidate + [actions: actions])
        new File(directory, name + '.txt').withPrintWriter('UTF-8') { error.printStackTrace(it) }
        event([retry: trial, failure: error.class.name, step: step.index + 1, stage: step.stage])
    }

    // Only wrap generated table statements. Catalog creation can contain credentials.
    Closure statements(String engine, Closure execute) {
        return { statement ->
            event([engine: engine, sql: statement.toString()])
            execute(statement)
        }
    }
}
