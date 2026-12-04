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
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Optional;

class MTMVPartitionEligibilityTest {
    @Test
    void unsupportedSnapshotCannotBeFreshWithEmptyPartitionNames() throws Exception {
        MTMVRelatedTableIf table = Mockito.mock(MTMVRelatedTableIf.class,
                Mockito.withSettings().extraInterfaces(MvccTable.class));
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getName()).thenReturn("events");
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(table.needAutoRefresh()).thenReturn(true);
        MvccSnapshot pin = new MvccSnapshot() { };
        MTMVRefreshContext context = Mockito.spy(new MTMVRefreshContext(null));
        Mockito.doReturn(Optional.of(pin)).when(context).resolveSnapshot(table);
        MTMV mv = Mockito.mock(MTMV.class);
        MTMVRefreshSnapshot saved = Mockito.mock(MTMVRefreshSnapshot.class);
        Mockito.when(context.getMtmv()).thenReturn(mv);
        Mockito.when(mv.getRefreshSnapshot()).thenReturn(saved);
        Mockito.when(saved.getPctSnapshots(Mockito.anyString(), Mockito.any()))
                .thenReturn(Collections.emptySet());
        MTMVRefreshContext.PreparedPartitionSnapshots versions =
                Mockito.mock(MTMVRefreshContext.PreparedPartitionSnapshots.class);
        // An unsupported projection has no names too, but cannot prove that an old MV is fresh.
        Assertions.assertFalse(MTMVPartitionUtil.isSyncWithPartitions(
                context, versions, "p_first", Collections.emptySet(), table));
        Assertions.assertFalse(MTMVPartitionUtil.isSyncWithPartitions(
                context, versions, "p_second", Collections.emptySet(), table));
        Mockito.verify(table).isValidRelatedTable(Optional.of(pin));
        Mockito.when(table.isValidRelatedTable(Optional.of(pin))).thenReturn(true);
        MTMVRefreshContext compatibleContext = Mockito.spy(new MTMVRefreshContext(mv));
        Mockito.doReturn(Optional.of(pin)).when(compatibleContext).resolveSnapshot(table);
        Assertions.assertTrue(MTMVPartitionUtil.isSyncWithPartitions(
                compatibleContext, versions, "p_first", Collections.emptySet(), table));
    }
}
