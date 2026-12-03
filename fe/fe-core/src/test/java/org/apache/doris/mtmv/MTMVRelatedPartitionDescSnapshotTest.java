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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Map;
import java.util.Optional;

class MTMVRelatedPartitionDescSnapshotTest {
    @Test
    void oneColumnGeneratorUsesCapturedPartitionColumns() throws Exception {
        verifyCapturedColumns(new MTMVRelatedPartitionDescOnePartitionColGenerator(), Collections.emptyMap());
    }

    @Test
    void syncLimitGeneratorUsesCapturedPartitionColumns() throws Exception {
        verifyCapturedColumns(new MTMVRelatedPartitionDescSyncLimitGenerator(),
                Collections.singletonMap(PropertyAnalyzer.PROPERTIES_PARTITION_SYNC_LIMIT, "1"));
    }

    private void verifyCapturedColumns(MTMVRelatedPartitionDescGeneratorService generator,
            Map<String, String> properties) throws Exception {
        MTMVRelatedTableIf table = Mockito.mock(MTMVRelatedTableIf.class,
                Mockito.withSettings().extraInterfaces(MvccTable.class));
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getName()).thenReturn("events");
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(catalog.getName()).thenReturn("catalog");
        MvccSnapshot snapshot = new MvccSnapshot() { };
        Optional<MvccSnapshot> pin = Optional.of(snapshot);
        Column column = new Column("event_date", Type.DATEV2);
        // A later source spec has dropped the partition key; only the captured pin retains it.
        Mockito.when(table.getPartitionColumns(Mockito.any())).thenAnswer(invocation -> {
            Assertions.assertEquals(pin, invocation.getArgument(0));
            return Collections.singletonList(column);
        });
        MTMVPartitionInfo info = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE, "event_date");
        info.setPctInfos(Collections.singletonList(new BaseColInfo("event_date", new BaseTableInfo(table))));
        RelatedPartitionDescResult result = new RelatedPartitionDescResult();
        result.setItems(Collections.singletonMap(table,
                Collections.singletonMap("p1", Mockito.mock(PartitionItem.class))));
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        StatementContext statement = new StatementContext();
        context.setStatementContext(statement);
        MTMVTask task = new MTMVTask();
        Deencapsulation.setField(task, "snapshots", Collections.singletonMap(new MvccTableInfo(table), snapshot));
        // This branch installs the task pin before alignment takes internal table locks.
        Deencapsulation.invoke(task, "installTaskSnapshots", statement);
        context.setThreadLocalInfo();
        try {
            generator.apply(info, properties, result, Collections.singletonList(column));
            Mockito.verify(table).getPartitionColumns(pin);
        } finally {
            statement.close();
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }
}
