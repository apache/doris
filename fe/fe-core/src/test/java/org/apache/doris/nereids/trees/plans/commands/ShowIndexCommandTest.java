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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.util.Util;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;

public class ShowIndexCommandTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        connectContext.setDatabase("test");
    }

    @Test
    void rowsAndHeaderUseTheRequestSession() throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        try (AutoCloseConnectContext requester = new AutoCloseConnectContext()) {
            requester.connectContext.setCurrentUserIdentity(UserIdentity.ROOT);
            requester.connectContext.getSessionVariable().setEnableMysqlCompatibleIndexMetadata(true);
            Column key = new Column("request_key", Type.INT);
            key.setIsKey(true);
            long id = Env.getCurrentEnv().getNextId();
            OlapTable table = Mockito.mock(OlapTable.class);
            Mockito.when(table.getId()).thenReturn(id);
            Mockito.when(table.getName()).thenReturn(Util.generateTempTableInnerName("index_header"));
            Mockito.when(table.getKeysType()).thenReturn(KeysType.UNIQUE_KEYS);
            Mockito.when(table.getBaseSchema()).thenReturn(Collections.singletonList(key));
            Assertions.assertTrue(db.registerTable(table));
            try (AutoCloseConnectContext worker = new AutoCloseConnectContext()) {
                worker.connectContext.setCurrentUserIdentity(UserIdentity.ROOT);
                worker.connectContext.getSessionVariable().setEnableMysqlCompatibleIndexMetadata(false);
                Assertions.assertNull(db.getTableNullable("index_header"));
                ShowIndexCommand command = new ShowIndexCommand(new TableNameInfo("internal", "test", "index_header"));
                ShowResultSet result = command.doRun(requester.connectContext, null);
                Assertions.assertEquals("request_key", result.getResultRows().get(0).get(4));
                Assertions.assertEquals(result.getMetaData().getColumns().size(), result.getResultRows().get(0).size());
                Assertions.assertSame(worker.connectContext, ConnectContext.get());
            } finally {
                db.unregisterTable(id);
            }
        }
    }

    @Test
    void testAnalyze() throws Exception {
        TableNameInfo tableName = new TableNameInfo("test", "abc");
        ShowIndexCommand si = new ShowIndexCommand(tableName);
        si.analyze(connectContext);
        tableName = new TableNameInfo("hive_catalog", "test", "abc");
        si = new ShowIndexCommand(tableName);
        si.analyze(connectContext);
        tableName = new TableNameInfo("internal", "test", "abc");
        si = new ShowIndexCommand(tableName);
        si.analyze(connectContext);

        tableName = new TableNameInfo("", "");
        si = new ShowIndexCommand(tableName);
        ShowIndexCommand finalSi1 = si;
        Assertions.assertThrows(AnalysisException.class, () -> finalSi1.analyze(connectContext));

        connectContext.setDatabase(null);
        tableName = new TableNameInfo("", "test");
        si = new ShowIndexCommand(tableName);
        ShowIndexCommand finalSi2 = si;
        Assertions.assertThrows(AnalysisException.class, () -> finalSi2.analyze(connectContext));
    }
}
