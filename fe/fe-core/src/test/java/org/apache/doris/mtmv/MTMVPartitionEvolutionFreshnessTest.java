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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.datasource.CatalogIf;

import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class MTMVPartitionEvolutionFreshnessTest {
    @Test
    public void testFreshnessModeTransitionRefreshesEvenWhenVersionTokensAreEqual() throws AnalysisException {
        MTMV mtmv = Mockito.mock(MTMV.class);
        MTMVRefreshContext context = Mockito.mock(MTMVRefreshContext.class);
        MTMVRefreshContext.PreparedPartitionSnapshots partitionSnapshots =
                Mockito.mock(MTMVRefreshContext.PreparedPartitionSnapshots.class);
        OlapTable baseOlapTable = Mockito.mock(OlapTable.class);
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(context.getMtmv()).thenReturn(mtmv);
        Mockito.when(baseOlapTable.needAutoRefresh()).thenReturn(true);
        Mockito.when(baseOlapTable.getDatabase()).thenReturn(database);
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(baseOlapTable.getName()).thenReturn("events");
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(catalog.getName()).thenReturn("internal");
        String evolvedName = "spec_0/event_date=100#mv";
        String legacyName = "spec_0/event_date=100";
        MTMVSnapshotIdSnapshot token = new MTMVSnapshotIdSnapshot(77L);
        BaseTableInfo related = new BaseTableInfo(baseOlapTable);
        MTMVRefreshPartitionSnapshot partition = new MTMVRefreshPartitionSnapshot();
        partition.getPctSnapshot(related).put(evolvedName, token);
        MTMVRefreshSnapshot persisted = new MTMVRefreshSnapshot();
        persisted.updateSnapshots(java.util.Collections.singletonMap("name1", partition),
                Sets.newHashSet("name1"));
        Mockito.when(mtmv.getRefreshSnapshot()).thenReturn(persisted);
        Mockito.when(partitionSnapshots.get(baseOlapTable, evolvedName)).thenReturn(token);
        Assertions.assertTrue(MTMVPartitionUtil.isSyncWithPartitions(
                context, partitionSnapshots, "name1", Sets.newHashSet(evolvedName), baseOlapTable));
        // Cleanup may switch to a surviving file's token, equal to the last table-snapshot token.
        // The actual persisted source-name set must still force refresh when the mode changes.
        Assertions.assertFalse(MTMVPartitionUtil.isSyncWithPartitions(
                context, partitionSnapshots, "name1", Sets.newHashSet(legacyName), baseOlapTable));
    }

}
