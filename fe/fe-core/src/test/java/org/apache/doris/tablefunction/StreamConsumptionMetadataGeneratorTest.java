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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.CompoundPredicate;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.SchemaTable;
import org.apache.doris.catalog.stream.TableStreamManager;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TFetchSchemaTableDataRequest;
import org.apache.doris.thrift.TFetchSchemaTableDataResult;
import org.apache.doris.thrift.TRow;
import org.apache.doris.thrift.TSchemaTableName;
import org.apache.doris.thrift.TSchemaTableRequestParams;
import org.apache.doris.thrift.TStatusCode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;

public class StreamConsumptionMetadataGeneratorTest {

    @Test
    public void testMonitoringColumnsAreNotNarrowerThanLegacyStreamIdForZeroColumnProjection() {
        SchemaTable table = (SchemaTable) SchemaTable.TABLE_MAP.get("table_stream_consumption");
        Assertions.assertNotNull(table);
        Column streamIdCol = table.getColumn("STREAM_ID");
        Column pendingAgeCol = table.getColumn("PENDING_AGE_SECONDS");
        Column canResumeCol = table.getColumn("CAN_RESUME");
        Column reasonCol = table.getColumn("UNRESUMABLE_REASON");
        Assertions.assertEquals(PrimitiveType.BIGINT, streamIdCol.getDataType());
        Assertions.assertEquals(PrimitiveType.DOUBLE, pendingAgeCol.getDataType());
        Assertions.assertEquals(PrimitiveType.BIGINT, canResumeCol.getDataType());
        Assertions.assertEquals(PrimitiveType.VARCHAR, reasonCol.getDataType());
        int legacyMinSlotSize = streamIdCol.getType().getSlotSize();
        Assertions.assertTrue(pendingAgeCol.getType().getSlotSize() >= legacyMinSlotSize);
        Assertions.assertTrue(canResumeCol.getType().getSlotSize() >= legacyMinSlotSize);
        Assertions.assertTrue(reasonCol.getType().getSlotSize() >= legacyMinSlotSize);

        // Verify Nereids zero-column minimum-slot selection picks legacy STREAM_ID (never a monitoring column).
        List<Column> schema = table.getBaseSchema();
        List<Slot> slots = new java.util.ArrayList<>(schema.size());
        for (int i = 0; i < schema.size(); i++) {
            slots.add(SlotReference.fromColumn(new ExprId(i), table, schema.get(i), List.of("information_schema")));
        }
        Slot selected = ExpressionUtils.selectMinimumColumn(slots);
        Assertions.assertEquals("STREAM_ID", selected.getName());
    }

    @Test
    public void testNoConjunctsUseUnfilteredScanPath() throws Exception {
        Env env = Mockito.mock(Env.class);
        TableStreamManager manager = Mockito.mock(TableStreamManager.class);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            TFetchSchemaTableDataRequest request = new TFetchSchemaTableDataRequest()
                    .setSchemaTableName(TSchemaTableName.TABLE_STREAM_CONSUMPTION)
                    .setSchemaTableParams(new TSchemaTableRequestParams());
            TFetchSchemaTableDataResult result = MetadataGenerator.getSchemaTableData(request);

            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());
            Mockito.verify(manager).fillStreamConsumptionValuesMetadataResult(Mockito.anyList());
            Mockito.verify(manager, Mockito.never()).fillStreamConsumptionValuesMetadataResult(
                    Mockito.anyList(), Mockito.any(TableStreamManager.StreamConsumptionSelector.class));
        }
    }

    @Test
    public void testColumnsNameRoutesMonitoringColumnsAndProjectsSubsets() throws Exception {
        Env env = Mockito.mock(Env.class);
        TableStreamManager manager = Mockito.mock(TableStreamManager.class);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);

        Mockito.doAnswer(inv -> {
            List<TRow> batch = inv.getArgument(0);
            TRow row = new TRow();
            row.addToColumnValue(new TCell().setStringVal("db1"));
            row.addToColumnValue(new TCell().setStringVal("s1"));
            row.addToColumnValue(new TCell().setLongVal(101L));
            row.addToColumnValue(new TCell().setStringVal("p1"));
            row.addToColumnValue(new TCell().setStringVal("100"));
            row.addToColumnValue(new TCell().setStringVal("0"));
            row.addToColumnValue(new TCell().setLongVal(999L));
            if (Boolean.TRUE.equals(inv.getArgument(2))) {
                row.addToColumnValue(new TCell().setDoubleVal(12.5));
                row.addToColumnValue(new TCell().setLongVal(0L));
                row.addToColumnValue(new TCell().setStringVal("TTL_EXPIRED"));
            }
            batch.add(row);
            return null;
        }).when(manager).fillStreamConsumptionValuesMetadataResult(Mockito.anyList(), Mockito.any(), Mockito.anyBoolean());

        Mockito.doAnswer(inv -> {
            List<TRow> batch = inv.getArgument(0);
            TRow row = new TRow();
            row.addToColumnValue(new TCell().setStringVal("db1"));
            row.addToColumnValue(new TCell().setStringVal("s1"));
            row.addToColumnValue(new TCell().setLongVal(101L));
            row.addToColumnValue(new TCell().setStringVal("p1"));
            row.addToColumnValue(new TCell().setStringVal("100"));
            row.addToColumnValue(new TCell().setStringVal("0"));
            row.addToColumnValue(new TCell().setLongVal(999L));
            batch.add(row);
            return null;
        }).when(manager).fillStreamConsumptionValuesMetadataResult(Mockito.anyList());

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            // Requesting only legacy columns skips monitoring computation and projects cleanly.
            TSchemaTableRequestParams legacyParams = new TSchemaTableRequestParams();
            legacyParams.setColumnsName(List.of("STREAM_NAME", "LAG"));
            TFetchSchemaTableDataResult legacyRes = MetadataGenerator.getSchemaTableData(
                    new TFetchSchemaTableDataRequest()
                            .setSchemaTableName(TSchemaTableName.TABLE_STREAM_CONSUMPTION)
                            .setSchemaTableParams(legacyParams));
            Assertions.assertEquals(TStatusCode.OK, legacyRes.getStatus().getStatusCode());
            Assertions.assertEquals(1, legacyRes.getDataBatchSize());
            Assertions.assertEquals(2, legacyRes.getDataBatch().get(0).getColumnValue().size());
            Assertions.assertEquals("s1", legacyRes.getDataBatch().get(0).getColumnValue().get(0).getStringVal());
            Mockito.verify(manager).fillStreamConsumptionValuesMetadataResult(Mockito.anyList());

            // Requesting monitoring column subset enables monitoring computation and projects requested columns.
            TSchemaTableRequestParams monParams = new TSchemaTableRequestParams();
            monParams.setColumnsName(List.of("STREAM_NAME", "CAN_RESUME", "UNRESUMABLE_REASON"));
            monParams.setFrontendConjuncts(GsonUtils.GSON.toJson(List.of(
                    new BinaryPredicate(BinaryPredicate.Operator.EQ,
                            new SlotRef(null, "CAN_RESUME"), new IntLiteral(0)))));
            TFetchSchemaTableDataResult monRes = MetadataGenerator.getSchemaTableData(
                    new TFetchSchemaTableDataRequest()
                            .setSchemaTableName(TSchemaTableName.TABLE_STREAM_CONSUMPTION)
                            .setSchemaTableParams(monParams));
            Assertions.assertEquals(TStatusCode.OK, monRes.getStatus().getStatusCode());
            Assertions.assertEquals(1, monRes.getDataBatchSize());
            TRow projected = monRes.getDataBatch().get(0);
            Assertions.assertEquals(3, projected.getColumnValue().size());
            Assertions.assertEquals("s1", projected.getColumnValue().get(0).getStringVal());
            Assertions.assertEquals(0L, projected.getColumnValue().get(1).getLongVal());
            Assertions.assertEquals("TTL_EXPIRED", projected.getColumnValue().get(2).getStringVal());
            Mockito.verify(manager).fillStreamConsumptionValuesMetadataResult(
                    Mockito.anyList(), Mockito.any(), Mockito.eq(true));
        }
    }

    @Test
    public void testStreamConjunctIsNotReevaluatedForUnit() throws Exception {
        TableStreamManager.StreamConsumptionSelector selector = captureSelector(List.of(
                new BinaryPredicate(BinaryPredicate.Operator.EQ,
                        new SlotRef(null, "DB_NAME"), new StringLiteral("db1"))));

        Assertions.assertFalse(selector.hasUnitFilter());
        Assertions.assertFalse(selector.test("other_db", "s1", 1, null));
        Assertions.assertTrue(selector.test("other_db", "s1", 1, "p1"));
    }

    @Test
    public void testCrossLevelOrIsEvaluatedWithUnit() throws Exception {
        Expr dbPredicate = new BinaryPredicate(BinaryPredicate.Operator.EQ,
                new SlotRef(null, "DB_NAME"), new StringLiteral("db1"));
        Expr unitPredicate = new BinaryPredicate(BinaryPredicate.Operator.EQ,
                new SlotRef(null, "UNIT"), new StringLiteral("p1"));
        TableStreamManager.StreamConsumptionSelector selector = captureSelector(List.of(
                new CompoundPredicate(CompoundPredicate.Operator.OR, dbPredicate, unitPredicate)));

        Assertions.assertTrue(selector.hasUnitFilter());
        Assertions.assertTrue(selector.test("other_db", "s1", 1, null));
        Assertions.assertTrue(selector.test("db1", "s1", 1, "p2"));
        Assertions.assertTrue(selector.test("other_db", "s1", 1, "p1"));
        Assertions.assertFalse(selector.test("other_db", "s1", 1, "p2"));
    }

    private TableStreamManager.StreamConsumptionSelector captureSelector(List<Expr> conjuncts) throws Exception {
        Env env = Mockito.mock(Env.class);
        TableStreamManager manager = Mockito.mock(TableStreamManager.class);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            TSchemaTableRequestParams params = new TSchemaTableRequestParams();
            params.setFrontendConjuncts(GsonUtils.GSON.toJson(conjuncts));
            TFetchSchemaTableDataResult result = MetadataGenerator.getSchemaTableData(
                    new TFetchSchemaTableDataRequest()
                            .setSchemaTableName(TSchemaTableName.TABLE_STREAM_CONSUMPTION)
                            .setSchemaTableParams(params));

            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());
            ArgumentCaptor<TableStreamManager.StreamConsumptionSelector> selectorCaptor =
                    ArgumentCaptor.forClass(TableStreamManager.StreamConsumptionSelector.class);
            Mockito.verify(manager).fillStreamConsumptionValuesMetadataResult(
                    Mockito.anyList(), selectorCaptor.capture());
            return selectorCaptor.getValue();
        }
    }
}
