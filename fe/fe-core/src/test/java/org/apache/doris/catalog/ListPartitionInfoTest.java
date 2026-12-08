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

package org.apache.doris.catalog;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.PartitionKeyDesc;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.SinglePartitionDesc;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.DebugPointUtil;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;

public class ListPartitionInfoTest {
    private List<Column> partitionColumns;
    private ListPartitionInfo partitionInfo;

    private List<SinglePartitionDesc> singlePartitionDescs;

    @BeforeEach
    public void setUp() {
        partitionColumns = new LinkedList<>();
        singlePartitionDescs = new LinkedList<>();
    }

    @Test
    public void testTinyInt() throws AnalysisException, DdlException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.TINYINT), true, null, "", "");
        partitionColumns.add(k1);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("-128")));
        singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null));

        partitionInfo = new ListPartitionInfo(partitionColumns);
        PartitionItem partitionItem = null;
        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            singlePartitionDesc.analyze(1, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);
        }
        Assertions.assertEquals("-128", ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(0).getStringValue());

    }

    @Test
    public void testSmallInt() throws AnalysisException, DdlException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.SMALLINT), true, null, "", "");
        partitionColumns.add(k1);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("-32768")));
        singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null));

        partitionInfo = new ListPartitionInfo(partitionColumns);
        PartitionItem partitionItem = null;
        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            singlePartitionDesc.analyze(1, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);
        }
        Assertions.assertEquals("-32768", ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testInt() throws DdlException, AnalysisException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.INT), true, null, "", "");
        partitionColumns.add(k1);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("-2147483648")));
        singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null));

        partitionInfo = new ListPartitionInfo(partitionColumns);
        PartitionItem partitionItem = null;
        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            singlePartitionDesc.analyze(1, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);
        }
        Assertions.assertEquals("-2147483648", ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testBigInt() throws AnalysisException, DdlException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.BIGINT), true, null, "", "");
        partitionColumns.add(k1);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("-9223372036854775808")));
        singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null));

        partitionInfo = new ListPartitionInfo(partitionColumns);
        PartitionItem partitionItem = null;
        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            singlePartitionDesc.analyze(1, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);
        }
        Assertions.assertEquals("-9223372036854775808", ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testLargeInt() throws AnalysisException, DdlException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.LARGEINT), true, null, "", "");
        partitionColumns.add(k1);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("-170141183460469231731687303715884105728")));
        singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null));

        partitionInfo = new ListPartitionInfo(partitionColumns);
        PartitionItem partitionItem = null;
        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            singlePartitionDesc.analyze(1, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);
        }
        Assertions.assertEquals("-170141183460469231731687303715884105728", ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(0).getStringValue());
    }

    @Test
    public void testString() throws AnalysisException, DdlException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.CHAR), true, null, "", "");
        partitionColumns.add(k1);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("Beijing")));
        inValues.add(Lists.newArrayList(new PartitionValue("Shanghai")));
        singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null));

        partitionInfo = new ListPartitionInfo(partitionColumns);
        PartitionItem partitionItem = null;
        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            singlePartitionDesc.analyze(1, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);
        }
        Assertions.assertEquals("Beijing", ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(0).getStringValue());
        Assertions.assertEquals("Shanghai", ((ListPartitionItem) partitionItem).getItems().get(1).getKeys().get(0).getStringValue());
    }

    @Test
    public void testBoolean() throws AnalysisException, DdlException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.BOOLEAN), true, null, "", "");
        partitionColumns.add(k1);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("true")));
        singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null));

        partitionInfo = new ListPartitionInfo(partitionColumns);
        PartitionItem partitionItem = null;
        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            singlePartitionDesc.analyze(1, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);
        }
        Assertions.assertEquals(true, ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(0).getRealValue());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDuplicateKey(boolean isTemp) throws AnalysisException, DdlException {
        DdlException conflict = Assertions.assertThrows(DdlException.class, () -> {
            Column k1 = new Column("k1", new ScalarType(PrimitiveType.VARCHAR), true, null, "", "");
            partitionColumns.add(k1);

            List<List<PartitionValue>> inValues = new ArrayList<>();
            inValues.add(Lists.newArrayList(new PartitionValue("beijing")));
            singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                    PartitionKeyDesc.createIn(inValues), null));
            singlePartitionDescs.add(new SinglePartitionDesc(false, "p2",
                    PartitionKeyDesc.createIn(inValues), null));


            partitionInfo = new ListPartitionInfo(partitionColumns);
            for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
                singlePartitionDesc.analyze(1, null);
                partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, isTemp);
            }
        });
        ListPartitionInfo.PartitionKeyConflictException cause = Assertions.assertInstanceOf(
                ListPartitionInfo.PartitionKeyConflictException.class, conflict.getCause());
        PartitionKey expected = PartitionKey.createListPartitionKey(
                Lists.newArrayList(new PartitionValue("beijing")), partitionColumns);
        Assertions.assertEquals(expected, cause.getPartitionKey());
        Assertions.assertTrue(conflict.getMessage().contains("is conflict with current partitionKeys"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"not_an_integer", "1"})
    public void testInvalidValuesAreNotExistingKeyConflicts(String value) {
        partitionColumns.add(new Column("k1", new ScalarType(PrimitiveType.INT), true, null, "", ""));
        partitionInfo = new ListPartitionInfo(partitionColumns);
        // The first case cannot be parsed. The second repeats a key within the new partition.
        List<List<PartitionValue>> values = List.of(List.of(new PartitionValue(value)),
                List.of(new PartitionValue(value)));
        SinglePartitionDesc desc = new SinglePartitionDesc(false, "p1", PartitionKeyDesc.createIn(values), null);
        DdlException failure = Assertions.assertThrows(DdlException.class,
                () -> partitionInfo.createAndCheckPartitionItem(desc, false));
        Assertions.assertEquals(AnalysisException.class, failure.getCause().getClass());
        Assertions.assertTrue(partitionInfo.getIdToItem(false).isEmpty());
    }

    @Test
    public void testMultiPartitionKeys() throws AnalysisException, DdlException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.VARCHAR), true, null, "", "");
        Column k2 = new Column("k2", new ScalarType(PrimitiveType.INT), true, null, "", "");
        partitionColumns.add(k1);
        partitionColumns.add(k2);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("beijing"), new PartitionValue("100")));
        singlePartitionDescs.add(new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null));


        partitionInfo = new ListPartitionInfo(partitionColumns);
        PartitionItem partitionItem = null;
        for (SinglePartitionDesc singlePartitionDesc : singlePartitionDescs) {
            singlePartitionDesc.analyze(2, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);
        }

        Assertions.assertEquals("beijing", ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(0).getRealValue());
        Assertions.assertEquals(100, ((ListPartitionItem) partitionItem).getItems().get(0).getKeys().get(1).getLongValue());
    }

    @Test
    public void testMultiAutotoSql() throws AnalysisException, DdlException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.VARCHAR), true, null, "", "");
        Column k2 = new Column("k2", new ScalarType(PrimitiveType.INT), true, null, "", "");
        partitionColumns.add(k1);
        partitionColumns.add(k2);

        ArrayList<Expr> partitionExprs = new ArrayList<>();
        SlotRef s1 = new SlotRef(new TableNameInfo("tbl"), "k1");
        SlotRef s2 = new SlotRef(new TableNameInfo("tbl"), "k2");
        partitionExprs.add(s1);
        partitionExprs.add(s2);

        partitionInfo = new ListPartitionInfo(true, partitionExprs, partitionColumns);
        OlapTable table = new OlapTable();

        String sql = partitionInfo.toSql(table, null);

        String expected = "AUTO PARTITION BY LIST (`k1`, `k2`)";
        Assertions.assertTrue(sql.contains(expected), "got: " + sql + ", should have: " + expected);
    }

    @Test
    public void testListPartitionNullMax() throws AnalysisException, DdlException {
        // MAXVALUE is rejected at DDL time now; this test exercises the catalog-level
        // handling of legacy metadata (tables created by older versions that allowed
        // MAXVALUE in LIST partitions), so bypass the DDL check with a debug point.
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        Config.enable_debug_points = true;
        try {
            DebugPointUtil.addDebugPoint("FE.skipCheckMaxValueInListPartition");
            PartitionItem partitionItem = null;
            Column k1 = new Column("k1", new ScalarType(PrimitiveType.INT), true, null, "", "");
            Column k2 = new Column("k2", new ScalarType(PrimitiveType.INT), true, null, "", "");
            partitionColumns.add(k1);
            partitionColumns.add(k2);
            partitionInfo = new ListPartitionInfo(partitionColumns);

            List<List<PartitionValue>> inValues = new ArrayList<>();
            inValues.add(Lists.newArrayList(new PartitionValue("", true), PartitionValue.MAX_VALUE));
            SinglePartitionDesc singlePartitionDesc = new SinglePartitionDesc(false, "p1",
                    PartitionKeyDesc.createIn(inValues), null);
            singlePartitionDesc.analyze(2, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);

            Assertions.assertEquals("((NULL, MAXVALUE))", ((ListPartitionItem) partitionItem).toSql());

            inValues = new ArrayList<>();
            inValues.add(Lists.newArrayList(new PartitionValue("", true), new PartitionValue("", true)));
            singlePartitionDesc = new SinglePartitionDesc(false, "p2",
            PartitionKeyDesc.createIn(inValues), null);
            singlePartitionDesc.analyze(2, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);

            Assertions.assertEquals("((NULL, NULL))", ((ListPartitionItem) partitionItem).toSql());

            inValues = new ArrayList<>();
            inValues.add(Lists.newArrayList(PartitionValue.MAX_VALUE, new PartitionValue("", true)));
            singlePartitionDesc = new SinglePartitionDesc(false, "p3",
            PartitionKeyDesc.createIn(inValues), null);
            singlePartitionDesc.analyze(2, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);

            Assertions.assertEquals("((MAXVALUE, NULL))", ((ListPartitionItem) partitionItem).toSql());

            inValues = new ArrayList<>();
            inValues.add(Lists.newArrayList(PartitionValue.MAX_VALUE, PartitionValue.MAX_VALUE));
            singlePartitionDesc = new SinglePartitionDesc(false, "p4",
            PartitionKeyDesc.createIn(inValues), null);
            singlePartitionDesc.analyze(2, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);

            Assertions.assertEquals("((MAXVALUE, MAXVALUE))", ((ListPartitionItem) partitionItem).toSql());

            inValues = new ArrayList<>();
            inValues.add(Lists.newArrayList(new PartitionValue("", true), new PartitionValue("", true)));
            inValues.add(Lists.newArrayList(PartitionValue.MAX_VALUE, new PartitionValue("", true)));
            inValues.add(Lists.newArrayList(new PartitionValue("", true), PartitionValue.MAX_VALUE));
            singlePartitionDesc = new SinglePartitionDesc(false, "p5",
            PartitionKeyDesc.createIn(inValues), null);
            singlePartitionDesc.analyze(2, null);
            partitionItem = partitionInfo.handleNewSinglePartitionDesc(singlePartitionDesc, 20000L, false);

            Assertions.assertEquals("((NULL, NULL),(MAXVALUE, NULL),(NULL, MAXVALUE))", ((ListPartitionItem) partitionItem).toSql());
        } finally {
            DebugPointUtil.removeDebugPoint("FE.skipCheckMaxValueInListPartition");
            Config.enable_debug_points = originalEnableDebugPoints;
        }
    }

    @Test
    public void testRejectMaxValueInListPartition() throws AnalysisException {
        Column k1 = new Column("k1", new ScalarType(PrimitiveType.INT), true, null, "", "");
        partitionColumns.add(k1);

        List<List<PartitionValue>> inValues = new ArrayList<>();
        inValues.add(Lists.newArrayList(new PartitionValue("1"), PartitionValue.MAX_VALUE));
        SinglePartitionDesc singlePartitionDesc = new SinglePartitionDesc(false, "p1",
                PartitionKeyDesc.createIn(inValues), null);

        AnalysisException ex = Assertions.assertThrows(AnalysisException.class,
                () -> singlePartitionDesc.analyze(1, null));
        Assertions.assertTrue(ex.getMessage().contains("MAXVALUE is not allowed in LIST partition values"));

        // NULL is still a valid LIST partition value.
        List<List<PartitionValue>> nullValues = new ArrayList<>();
        nullValues.add(Lists.newArrayList(new PartitionValue("", true)));
        SinglePartitionDesc nullPartitionDesc = new SinglePartitionDesc(false, "p2",
                PartitionKeyDesc.createIn(nullValues), null);
        nullPartitionDesc.analyze(1, null);
    }
}
