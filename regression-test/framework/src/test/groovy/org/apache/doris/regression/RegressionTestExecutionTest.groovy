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

package org.apache.doris.regression

import org.apache.doris.regression.util.Recorder
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.util.concurrent.ExecutorService
import java.util.concurrent.Future

import static org.junit.jupiter.api.Assertions.assertEquals

class RegressionTestExecutionTest {
    @Test
    void waitsForDockerScriptsWhenSingleScriptsAreDisabled(@TempDir File suiteDir) {
        new File(suiteDir, 'example.groovy').createNewFile()
        def config = new Config(suitePath: suiteDir.path, runNonConcurrent: false)
        def previous = RegressionTest.scriptExecutors
        int submitted = 0
        def waited = []
        try {
            // Record each wait without depending on thread scheduling.
            RegressionTest.scriptExecutors = [submit: { task ->
                int id = ++submitted
                return [get: { -> waited << id }] as Future
            }] as ExecutorService

            RegressionTest.runScripts(config, new Recorder(), { true }, { true })
            assertEquals(2, submitted)
            assertEquals([1, 2], waited)
        } finally {
            RegressionTest.scriptExecutors = previous
        }
    }
}
