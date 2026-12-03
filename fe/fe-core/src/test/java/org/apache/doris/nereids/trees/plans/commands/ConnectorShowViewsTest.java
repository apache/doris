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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.PatternMatcherWrapper;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenMetadata;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;

class ConnectorShowViewsTest {
    @Test
    void usesTheCallerSessionAndFiltersBeforeLoadingAnyObjects() throws Exception {
        Fixture f = new Fixture();
        Mockito.when(f.metadata.listViewNames(f.session, "remote_db")).thenReturn(List.of("V_REMOTE", "denied"));
        Mockito.when(f.database.canonicalLocalTableNameFromRemote("V_REMOTE")).thenReturn("v_local");
        Mockito.when(f.database.canonicalLocalTableNameFromRemote("denied")).thenReturn("v_denied");
        Mockito.when(f.access.checkTblPriv(f.context, "catalog", "db", "v_local", PrivPredicate.SHOW))
                .thenReturn(true);
        try (MockedStatic<PluginDrivenMetadata> lookup = f.mockLookup()) {
            Assertions.assertEquals(List.of(List.of("v_local", "VIEW", "NONE", "NONE")),
                    ConnectorShowViews.execute(f.context, f.executor, f.database,
                            PatternMatcherWrapper.createMysqlPattern("v_%", true), true, true, Optional.empty()));
            lookup.verify(() -> PluginDrivenMetadata.get(f.session, f.connector));
        }
        Mockito.verify(f.metadata).listViewNames(f.session, "remote_db");
        Mockito.verify(f.database, Mockito.never()).getTableNullable(Mockito.anyString());
    }

    @Test
    void listingFailureSurfacesAndCancellationPreventsSuccessfulRows() throws Exception {
        Fixture f = new Fixture();
        IllegalStateException unavailable = new IllegalStateException("views unavailable");
        Mockito.when(f.metadata.listViewNames(f.session, "remote_db")).thenThrow(unavailable)
                .thenReturn(List.of());
        try (MockedStatic<PluginDrivenMetadata> lookup = f.mockLookup()) {
            Assertions.assertSame(unavailable, Assertions.assertThrows(IllegalStateException.class, f::execute));
            Mockito.when(f.executor.getPendingCancelReason()).thenReturn(null, Status.CANCELLED);
            Assertions.assertThrows(UserException.class, f::execute);
        }
    }

    private static class Fixture {
        final ConnectContext context = Mockito.mock(ConnectContext.class);
        final StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        final PluginDrivenExternalDatabase database = Mockito.mock(PluginDrivenExternalDatabase.class);
        final ConnectorSession session = Mockito.mock(ConnectorSession.class);
        final Connector connector = Mockito.mock(Connector.class);
        final ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        final AccessControllerManager access = Mockito.mock(AccessControllerManager.class);

        Fixture() {
            Env env = Mockito.mock(Env.class);
            Mockito.when(context.getEnv()).thenReturn(env);
            Mockito.when(env.getAccessManager()).thenReturn(access);
            PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
            Mockito.when(catalog.getName()).thenReturn("catalog");
            Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
            Mockito.when(catalog.getConnector()).thenReturn(connector);
            Mockito.when(database.getCatalog()).thenReturn(catalog);
            Mockito.when(database.getFullName()).thenReturn("db");
            Mockito.when(database.getRemoteName()).thenReturn("remote_db");
        }

        MockedStatic<PluginDrivenMetadata> mockLookup() {
            MockedStatic<PluginDrivenMetadata> lookup = Mockito.mockStatic(PluginDrivenMetadata.class);
            lookup.when(() -> PluginDrivenMetadata.get(session, connector)).thenReturn(metadata);
            return lookup;
        }

        List<List<String>> execute() throws UserException {
            return ConnectorShowViews.execute(context, executor, database, null, false, true, Optional.empty());
        }
    }
}
