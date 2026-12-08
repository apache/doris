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

import org.apache.doris.regression.suite.SuiteInfo
import org.apache.doris.regression.util.Recorder
import org.junit.jupiter.api.Test

import static org.junit.jupiter.api.Assertions.assertFalse
import static org.junit.jupiter.api.Assertions.assertTrue

class RegressionRequiredSuitesTest {
    @Test
    void emptySelectionKeepsExistingBehaviorWithoutRequiredSuites() {
        assertTrue(RegressionTest.printResult(new Config(), new Recorder()))
    }

    @Test
    void requiredSuitesMustAppearInTheSuccessfulResults() {
        Config config = new Config()
        config.otherConfigs.put("requiredSuites", " fixture_one, fixture_two ")
        Recorder recorder = new Recorder()
        assertFalse(RegressionTest.printResult(config, recorder))

        recorder.onSuccess(new SuiteInfo(new File("first.groovy"), "p2,external", "fixture_one"))
        assertFalse(RegressionTest.printResult(config, recorder))

        recorder.onSuccess(new SuiteInfo(new File("second.groovy"), "p2,external", "fixture_two"))
        assertTrue(RegressionTest.printResult(config, recorder))
    }
}
