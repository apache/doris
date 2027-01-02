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

package org.apache.doris.qe;

import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.DdlException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Map;

class SessionVariableGroupCommitTest {

    private OlapTable mockTableWithGroupCommitMode(String mode) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getGroupCommitMode()).thenReturn(mode);
        return table;
    }

    @Test
    void testFallbackToTableGroupCommitModeWhenSessionNotExplicitlySet() {
        SessionVariable sv = new SessionVariable();
        OlapTable asyncTable = mockTableWithGroupCommitMode("async_mode");
        OlapTable syncTable = mockTableWithGroupCommitMode("sync_mode");
        OlapTable offTable = mockTableWithGroupCommitMode("off_mode");

        Assertions.assertFalse(sv.isGroupCommitExplicitlySet());
        Assertions.assertEquals("async_mode", sv.getGroupCommit(asyncTable));
        Assertions.assertTrue(sv.isEnableInsertGroupCommit(asyncTable));

        Assertions.assertEquals("sync_mode", sv.getGroupCommit(syncTable));
        Assertions.assertTrue(sv.isEnableInsertGroupCommit(syncTable));

        Assertions.assertEquals("off_mode", sv.getGroupCommit(offTable));
        Assertions.assertFalse(sv.isEnableInsertGroupCommit(offTable));
    }

    @Test
    void testExplicitSessionVariableOverridesTableProperty() throws DdlException {
        SessionVariable sv = new SessionVariable();
        OlapTable asyncTable = mockTableWithGroupCommitMode("async_mode");

        // Explicit SET group_commit = off_mode overrides table async_mode
        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.GROUP_COMMIT,
                new StringLiteral("off_mode")));
        Assertions.assertTrue(sv.isGroupCommitExplicitlySet());
        Assertions.assertEquals("off_mode", sv.getGroupCommit(asyncTable));
        Assertions.assertFalse(sv.isEnableInsertGroupCommit(asyncTable));

        // Explicit SET group_commit = sync_mode overrides table async_mode
        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.GROUP_COMMIT,
                new StringLiteral("sync_mode")));
        Assertions.assertEquals("sync_mode", sv.getGroupCommit(asyncTable));
        Assertions.assertTrue(sv.isEnableInsertGroupCommit(asyncTable));

        // SET group_commit = DEFAULT restores fallback to table property
        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.GROUP_COMMIT, null));
        Assertions.assertFalse(sv.isGroupCommitExplicitlySet());
        Assertions.assertEquals("async_mode", sv.getGroupCommit(asyncTable));
        Assertions.assertTrue(sv.isEnableInsertGroupCommit(asyncTable));
    }

    @Test
    void testForwardVariablesPreservesExplicitOffMode() {
        OlapTable asyncTable = mockTableWithGroupCommitMode("async_mode");

        // Default untouched session should not forward group_commit=off_mode
        SessionVariable untouched = new SessionVariable();
        Map<String, String> untouchedForward = untouched.getForwardVariables();
        Assertions.assertFalse(untouchedForward.containsKey(SessionVariable.GROUP_COMMIT));

        SessionVariable masterUntouched = new SessionVariable();
        masterUntouched.setForwardedSessionVariables(untouchedForward);
        Assertions.assertFalse(masterUntouched.isGroupCommitExplicitlySet());
        Assertions.assertEquals("async_mode", masterUntouched.getGroupCommit(asyncTable));

        // Explicit off_mode should be forwarded and preserved on master
        SessionVariable explicitOff = new SessionVariable();
        explicitOff.setGroupCommit("off_mode");
        Map<String, String> explicitForward = explicitOff.getForwardVariables();
        Assertions.assertEquals("off_mode", explicitForward.get(SessionVariable.GROUP_COMMIT));

        SessionVariable masterExplicitOff = new SessionVariable();
        masterExplicitOff.setForwardedSessionVariables(explicitForward);
        Assertions.assertTrue(masterExplicitOff.isGroupCommitExplicitlySet());
        Assertions.assertEquals("off_mode", masterExplicitOff.getGroupCommit(asyncTable));
    }

    @Test
    void testSingleSetVarHintRevertsExplicitFlag() throws DdlException {
        SessionVariable sv = new SessionVariable();
        OlapTable asyncTable = mockTableWithGroupCommitMode("async_mode");

        sv.setIsSingleSetVar(true);
        VariableMgr.setVar(sv, new SetVar(SetType.SESSION, SessionVariable.GROUP_COMMIT,
                new StringLiteral("off_mode")));
        Assertions.assertFalse(sv.isEnableInsertGroupCommit(asyncTable));

        VariableMgr.revertSessionValue(sv);
        sv.clearSessionOriginValue();
        sv.setIsSingleSetVar(false);

        Assertions.assertFalse(sv.isGroupCommitExplicitlySet());
        Assertions.assertTrue(sv.isEnableInsertGroupCommit(asyncTable));
    }
}
