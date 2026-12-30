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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.SelectHint;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/** SET_VAR payloads remain distinct at creation and replay even when query identity is shared. */
public class SPMRound51SafetyTest {

    private static LogicalPlan relation() {
        return (LogicalPlan) new NereidsParser().parseSingle("SELECT k FROM t");
    }

    private static LogicalPlan withSetVar(LogicalPlan child, String... keysAndValues) {
        Map<String, Optional<String>> parameters = new LinkedHashMap<>();
        for (int i = 0; i + 1 < keysAndValues.length; i += 2) {
            parameters.put(keysAndValues[i], Optional.of(keysAndValues[i + 1]));
        }
        SelectHint hint = new SelectHintSetVar("SET_VAR", parameters);
        return new LogicalSelectHint<>(ImmutableList.of(hint), child);
    }

    @Test
    public void testSetVarDigestIsOrderInsensitive() {
        LogicalPlan first = withSetVar(relation(), "batch_size", "1024", "query_timeout", "100");
        LogicalPlan reordered = withSetVar(relation(), "QUERY_TIMEOUT", "100", "batch_size", "1024");
        LogicalPlan otherValue = withSetVar(relation(), "batch_size", "1024", "query_timeout", "101");
        Assertions.assertEquals(first.toSpmDigest(), reordered.toSpmDigest());
        Assertions.assertEquals(first.toSpmDigest(), relation().toSpmDigest());
        Assertions.assertEquals(first.toSpmDigest(), otherValue.toSpmDigest());
        Assertions.assertTrue(SPMPlanTreeSupport.manualSettingsMatch(first, reordered));
        Assertions.assertFalse(SPMPlanTreeSupport.manualSettingsMatch(first, otherValue));
    }

    @Test
    public void testWithCannotConfuseValueWithAnotherAssignment() {
        LogicalPlan one = withSetVar(relation(), "session_context", "trace_id:x,sql_safe_updates=1");
        LogicalPlan two = withSetVar(relation(), "session_context", "trace_id:x", "sql_safe_updates", "1");
        Assertions.assertEquals(one.toSpmDigest(), two.toSpmDigest());
        LogicalPlan same = withSetVar(relation(), "session_context", "trace_id:x,sql_safe_updates=1");
        Assertions.assertTrue(SPMPlanTreeSupport.manualSettingsMatch(one, same));
        Assertions.assertFalse(SPMPlanTreeSupport.manualSettingsMatch(one, two));

        LogicalPlan missing = new LogicalSelectHint<>(ImmutableList.of(new SelectHintSetVar("SET_VAR",
                Map.of("session_context", Optional.empty()))), relation());
        LogicalPlan empty = withSetVar(relation(), "session_context", "");
        Assertions.assertFalse(SPMPlanTreeSupport.manualSettingsMatch(missing, empty));
    }

    @Test
    public void testSetVarMixedCaseConflictsPreventReplay() {
        LogicalPlan first = withSetVar(relation(), "query_timeout", "100", "QUERY_TIMEOUT", "200");
        LogicalPlan last = withSetVar(relation(), "query_timeout", "200");
        LogicalPlan reversed = withSetVar(relation(), "QUERY_TIMEOUT", "200", "query_timeout", "100");
        Assertions.assertEquals(first.toSpmDigest(), last.toSpmDigest());
        Assertions.assertEquals(first.toSpmDigest(), reversed.toSpmDigest());
        Assertions.assertTrue(SPMPlanTreeSupport.hasNonUniformSetVarHints(first));
        Assertions.assertTrue(SPMPlanTreeSupport.hasNonUniformSetVarHints(reversed));
        Assertions.assertFalse(SPMPlanTreeSupport.hasNonUniformSetVarHints(last));
    }
}
