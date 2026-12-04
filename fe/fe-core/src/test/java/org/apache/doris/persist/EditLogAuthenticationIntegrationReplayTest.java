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

package org.apache.doris.persist;

import org.apache.doris.authentication.AuthenticationIntegrationMeta;
import org.apache.doris.authentication.AuthenticationIntegrationMgr;
import org.apache.doris.authentication.AuthenticationIntegrationRuntime;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.JournalEntity;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.LinkedHashMap;
import java.util.Map;

public class EditLogAuthenticationIntegrationReplayTest {
    private static final String CREATE_USER = "creator";
    private static final String ALTER_USER = "modifier";

    @Test
    public void testReplayCreateAlterDropInvalidatesTargetEnvRuntime() throws Exception {
        Env env = Mockito.mock(Env.class);
        AuthenticationIntegrationMgr mgr = new AuthenticationIntegrationMgr();
        AuthenticationIntegrationRuntime runtime = Mockito.mock(AuthenticationIntegrationRuntime.class);
        Mockito.when(env.getAuthenticationIntegrationMgr()).thenReturn(mgr);
        Mockito.when(env.getAuthenticationIntegrationRuntime()).thenReturn(runtime);

        AuthenticationIntegrationMeta created = AuthenticationIntegrationMeta.fromCreateSql(
                "corp_ldap", map("type", "ldap", "ldap.server", "ldap://old"), null, CREATE_USER);
        AuthenticationIntegrationMeta altered = created.withAlterProperties(
                map("ldap.server", "ldap://new"), ALTER_USER);

        JournalEntity createEntity = new JournalEntity();
        createEntity.setOpCode(OperationType.OP_CREATE_AUTHENTICATION_INTEGRATION);
        createEntity.setData(created);
        EditLog.loadJournal(env, 1L, createEntity);

        JournalEntity alterEntity = new JournalEntity();
        alterEntity.setOpCode(OperationType.OP_ALTER_AUTHENTICATION_INTEGRATION);
        alterEntity.setData(altered);
        EditLog.loadJournal(env, 2L, alterEntity);
        Assertions.assertEquals("ldap://new",
                mgr.getAuthenticationIntegration("corp_ldap").getProperties().get("ldap.server"));

        JournalEntity dropEntity = new JournalEntity();
        dropEntity.setOpCode(OperationType.OP_DROP_AUTHENTICATION_INTEGRATION);
        dropEntity.setData(new DropAuthenticationIntegrationOperationLog("corp_ldap"));
        EditLog.loadJournal(env, 3L, dropEntity);
        Assertions.assertNull(mgr.getAuthenticationIntegration("corp_ldap"));

        InOrder inOrder = Mockito.inOrder(runtime);
        inOrder.verify(runtime).replayUpsertAuthenticationIntegration(created);
        inOrder.verify(runtime).replayUpsertAuthenticationIntegration(altered);
        inOrder.verify(runtime).removeAuthenticationIntegration("corp_ldap");
        Mockito.verifyNoMoreInteractions(runtime);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLoadAuthenticationIntegrationsRebuildsRuntime() throws Exception {
        AuthenticationIntegrationMgr sourceMgr = new AuthenticationIntegrationMgr();
        AuthenticationIntegrationMeta meta = AuthenticationIntegrationMeta.fromCreateSql(
                "corp_ldap", map("type", "ldap", "ldap.server", "ldap://127.0.0.1:389"), null, CREATE_USER);
        sourceMgr.replayCreateAuthenticationIntegration(meta);

        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(bos)) {
            sourceMgr.write(dos);
        }

        Env env = Mockito.mock(Env.class, Mockito.CALLS_REAL_METHODS);
        AuthenticationIntegrationRuntime runtime = Mockito.mock(AuthenticationIntegrationRuntime.class);
        Deencapsulation.setField(env, "authenticationIntegrationRuntime", runtime);

        try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            long checksum = env.loadAuthenticationIntegrations(dis, 42L);
            Assertions.assertEquals(42L, checksum);
        }

        ArgumentCaptor<Map<String, AuthenticationIntegrationMeta>> snapshotCaptor =
                ArgumentCaptor.forClass(Map.class);
        Mockito.verify(runtime).rebuildAuthenticationIntegrations(snapshotCaptor.capture());
        Assertions.assertEquals(1, snapshotCaptor.getValue().size());
        Assertions.assertEquals("ldap", snapshotCaptor.getValue().get("corp_ldap").getType());
        Mockito.verifyNoMoreInteractions(runtime);
    }

    private static Map<String, String> map(String... kvs) {
        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < kvs.length; i += 2) {
            result.put(kvs[i], kvs[i + 1]);
        }
        return result;
    }
}
