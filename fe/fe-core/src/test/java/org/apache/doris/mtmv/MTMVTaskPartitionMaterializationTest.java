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

package org.apache.doris.mtmv;

import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Optional;

class MTMVTaskPartitionMaterializationTest {
    @Test
    void completeRefreshPinsWithoutLoadingPartitionView() throws Exception {
        verifyMaterialization(false, true, false);
    }

    @Test
    void pctRefreshMaterializesItsPinnedPartitionView() throws Exception {
        verifyMaterialization(true, false, false);
    }

    @Test
    void nonPctDimensionPinsWithoutLoadingPartitionView() throws Exception {
        verifyMaterialization(false, false, false);
    }

    @Test
    void schemaReanalysisWarmsNewPartitionCandidatesBeforeLocks() throws Exception {
        verifyMaterialization(false, false, true);
    }

    private void verifyMaterialization(boolean pct, boolean selfManaged, boolean schemaChange) throws Exception {
        MTMV mv = Mockito.mock(MTMV.class);
        MTMVPartitionInfo partitionInfo = Mockito.mock(MTMVPartitionInfo.class);
        Mockito.when(mv.getMvPartitionInfo()).thenReturn(partitionInfo);
        Mockito.when(mv.getStatus()).thenReturn(schemaChange
                ? new MTMVStatus(MTMVState.SCHEMA_CHANGE, "definition changed") : new MTMVStatus());
        Mockito.when(partitionInfo.getPartitionType()).thenReturn(selfManaged
                ? MTMVPartitionType.SELF_MANAGE : MTMVPartitionType.FOLLOW_BASE_TABLE);
        MTMVRelatedTableIf table = Mockito.mock(MTMVRelatedTableIf.class,
                Mockito.withSettings().extraInterfaces(MvccTable.class));
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getName()).thenReturn("events");
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(partitionInfo.getPctTables()).thenReturn(pct ? Collections.singleton(table) : Collections.emptySet());
        BaseTableInfo tableInfo = Mockito.mock(BaseTableInfo.class);
        MTMVRelation relation = Mockito.mock(MTMVRelation.class);
        Mockito.when(relation.getBaseTablesOneLevelAndFromView()).thenReturn(Collections.singleton(tableInfo));
        MvccTable mvcc = (MvccTable) table;
        MvccSnapshot pin = new MvccSnapshot() { };
        Mockito.when(mvcc.loadSnapshot(Optional.empty(), Optional.empty())).thenReturn(pin);
        Mockito.when(mvcc.materializePartitionViewForMtmv(pin)).thenReturn(pin);
        MTMVTask task = new MTMVTask(mv, relation, null);
        try (MockedStatic<MTMVUtil> util = Mockito.mockStatic(MTMVUtil.class)) {
            util.when(() -> MTMVUtil.getTable(tableInfo)).thenReturn(table);
            Deencapsulation.invoke(task, "beforeMTMVRefresh");
        }
        Mockito.verify(mvcc).loadSnapshot(Optional.empty(), Optional.empty());
        Mockito.verify(mvcc, (pct || schemaChange) ? Mockito.times(1) : Mockito.never()).materializePartitionViewForMtmv(pin);
    }
}
