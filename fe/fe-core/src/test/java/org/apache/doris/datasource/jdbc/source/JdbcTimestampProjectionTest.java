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


package org.apache.doris.datasource.jdbc.source;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.BinaryPredicate.Operator;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.JdbcTable;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.datasource.jdbc.JdbcExternalTable;
import org.apache.doris.thrift.TOdbcTableType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

class JdbcTimestampProjectionTest {
    @Test
    void testTrinoScalarInstantsAreProjectedInUtc() throws Exception {
        assertZonedProjection(TOdbcTableType.TRINO, ScalarType.createTimeStampTzType(6),
                "at_timezone(\"event_time\", 'UTC') AS \"event_time\"");
    }

    @Test
    void testTrinoNestedInstantsAreProjectedInUtc() throws Exception {
        assertZonedProjection(TOdbcTableType.TRINO, new ArrayType(new ArrayType(ScalarType.createTimeStampTzType(6))),
                "transform(\"event_time\", t0 -> transform(t0, t1 -> at_timezone(t1, 'UTC'))) AS \"event_time\"");
    }

    @Test
    void testTrinoLocalTimestampsDoNotNeedProjection() throws Exception {
        assertZonedProjection(TOdbcTableType.TRINO, ScalarType.createDatetimeV2Type(6), "\"event_time\"");
    }

    @Test
    void testPrestoScalarInstantsAreProjectedInUtc() throws Exception {
        assertZonedProjection(TOdbcTableType.PRESTO, ScalarType.createTimeStampTzType(6),
                "at_timezone(\"event_time\", 'UTC') AS \"event_time\"");
    }

    @Test
    void testPrestoNestedInstantsAreProjectedInUtc() throws Exception {
        assertZonedProjection(TOdbcTableType.PRESTO,
                new ArrayType(new ArrayType(ScalarType.createTimeStampTzType(6))),
                "transform(\"event_time\", t0 -> transform(t0, t1 -> at_timezone(t1, 'UTC'))) AS \"event_time\"");
    }

    @Test
    void testPrestoLocalTimestampsDoNotNeedProjection() throws Exception {
        assertZonedProjection(TOdbcTableType.PRESTO, ScalarType.createDatetimeV2Type(6), "\"event_time\"");
    }

    private void assertZonedProjection(TOdbcTableType dialect, org.apache.doris.catalog.Type type, String expected)
            throws Exception {
        JdbcScanNode node = Mockito.mock(JdbcScanNode.class, Mockito.CALLS_REAL_METHODS);
        TupleDescriptor descriptor = Mockito.mock(TupleDescriptor.class);
        SlotDescriptor slot = Mockito.mock(SlotDescriptor.class);
        JdbcTable table = Mockito.mock(JdbcTable.class);
        Mockito.when(descriptor.getSlots()).thenReturn(new ArrayList<>(Collections.singletonList(slot)));
        Mockito.when(slot.getColumn()).thenReturn(new Column("event_time", type));
        Mockito.when(table.getProperRemoteColumnName(dialect, "event_time"))
                .thenReturn("\"event_time\"");
        node.setDesc(descriptor);
        List<String> columns = new ArrayList<>();
        setField(node, "columns", columns);
        setField(node, "tbl", table);
        setField(node, "jdbcType", dialect);
        Method create = JdbcScanNode.class.getDeclaredMethod("createJdbcColumns");
        create.setAccessible(true);
        create.invoke(node);
        Assertions.assertEquals(Collections.singletonList(expected), columns);
        String query = "SELECT event_time FROM event_stream;";
        setField(node, "query", query);
        Method tvfQuery = JdbcScanNode.class.getDeclaredMethod("getTvfQuery");
        tvfQuery.setAccessible(true);
        // The newline prevents a trailing source comment from swallowing the derived-table closing parenthesis.
        Assertions.assertEquals(type.isDatetimeV2() ? query : "SELECT " + expected
                + " FROM (SELECT event_time FROM event_stream\n) doris_jdbc_source", tvfQuery.invoke(node));
    }

    @Test
    void testClickHouseScalarInstantsAreProjectedAsEpochMicros() throws Exception {
        JdbcScanNode node = Mockito.mock(JdbcScanNode.class, Mockito.CALLS_REAL_METHODS);
        TupleDescriptor descriptor = Mockito.mock(TupleDescriptor.class);
        SlotDescriptor slot = Mockito.mock(SlotDescriptor.class);
        JdbcTable table = Mockito.mock(JdbcTable.class);
        Mockito.when(descriptor.getSlots()).thenReturn(new ArrayList<>(Collections.singletonList(slot)));
        Mockito.when(slot.getColumn()).thenReturn(new Column("event_time", ScalarType.createTimeStampTzType(6)));
        Mockito.when(table.getProperRemoteColumnName(TOdbcTableType.CLICKHOUSE, "event_time"))
                .thenReturn("`event_time`");
        node.setDesc(descriptor);
        List<String> columns = new ArrayList<>();
        setField(node, "columns", columns);
        setField(node, "tbl", table);
        setField(node, "jdbcType", TOdbcTableType.CLICKHOUSE);
        Method create = JdbcScanNode.class.getDeclaredMethod("createJdbcColumns");
        create.setAccessible(true);
        create.invoke(node);
        Assertions.assertEquals(Collections.singletonList(
                "toUnixTimestamp64Micro(toDateTime64(`event_time`, 6)) AS `event_time`"), columns);
        setField(node, "query", "SELECT event_time FROM event_stream;");
        Method tvfQuery = JdbcScanNode.class.getDeclaredMethod("getTvfQuery");
        tvfQuery.setAccessible(true);
        Assertions.assertEquals("SELECT " + columns.get(0)
                + " FROM (SELECT event_time FROM event_stream\n) doris_jdbc_source", tvfQuery.invoke(node));
        Field limitField = org.apache.doris.planner.PlanNode.class.getDeclaredField("limit");
        limitField.setAccessible(true);
        limitField.setLong(node, -1);
        setField(node, "tableName", "`event_stream`");
        setField(node, "filters", Collections.emptyList());
        setField(node, "clickHouseTimestampRangeFilters", Collections.emptyList());
        Method jdbcQuery = JdbcScanNode.class.getDeclaredMethod("getJdbcQueryStr");
        jdbcQuery.setAccessible(true);
        // Without a new native bound, keep the original explicit projection and query scope.
        Assertions.assertEquals("SELECT " + columns.get(0) + " FROM `event_stream`", jdbcQuery.invoke(node));
    }

    @Test
    void testClickHouseNestedInstantsAreProjectedAsEpochMicros() throws Exception {
        JdbcScanNode node = Mockito.mock(JdbcScanNode.class, Mockito.CALLS_REAL_METHODS);
        TupleDescriptor descriptor = Mockito.mock(TupleDescriptor.class);
        SlotDescriptor slot = Mockito.mock(SlotDescriptor.class);
        JdbcTable table = Mockito.mock(JdbcTable.class);
        Mockito.when(descriptor.getSlots()).thenReturn(new ArrayList<>(Collections.singletonList(slot)));
        Mockito.when(slot.getColumn()).thenReturn(new Column("events",
                new ArrayType(new ArrayType(ScalarType.createTimeStampTzType(6)))));
        Mockito.when(table.getProperRemoteColumnName(TOdbcTableType.CLICKHOUSE, "events"))
                .thenReturn("`events`");
        node.setDesc(descriptor);
        List<String> columns = new ArrayList<>();
        setField(node, "columns", columns);
        setField(node, "tbl", table);
        setField(node, "jdbcType", TOdbcTableType.CLICKHOUSE);
        Method create = JdbcScanNode.class.getDeclaredMethod("createJdbcColumns");
        create.setAccessible(true);
        create.invoke(node);
        Assertions.assertEquals(Collections.singletonList(
                "arrayMap(t0 -> arrayMap(t1 -> toUnixTimestamp64Micro(toDateTime64(t1, 6)), t0), `events`) AS `events`"),
                columns);
        setField(node, "query", "SELECT events FROM event_stream;");
        Method tvfQuery = JdbcScanNode.class.getDeclaredMethod("getTvfQuery");
        tvfQuery.setAccessible(true);
        Assertions.assertEquals("SELECT " + columns.get(0)
                + " FROM (SELECT events FROM event_stream\n) doris_jdbc_source", tvfQuery.invoke(node));
    }

    @Test
    void testClickHouseGeneratedColumnsUseExplicitSourceProjection() throws Exception {
        String query = clickHouseQuery(true, Arrays.asList("materialized_ts", "alias_ts"),
                timestampBounds("materialized_ts"), 1);
        Assertions.assertTrue(query.contains(
                "FROM (SELECT \"materialized_ts\", \"alias_ts\" FROM \"event_stream\""), query);
        Assertions.assertFalse(query.contains("SELECT *"), query);
        Assertions.assertTrue(query.contains("WHERE getSetting('final') OR (("), query);
        Assertions.assertTrue(query.contains("(\"materialized_ts\" >= fromUnixTimestamp64Micro"), query);
        Assertions.assertFalse(query.contains(" LIMIT "), query);
    }

    @Test
    void testClickHouseColumnComparisonsRetainMicrosecondAliasScope() throws Exception {
        Expr equality = new BinaryPredicate(Operator.EQ, timestampSlot("a"), timestampSlot("b"));
        String plain = clickHouseQuery(true, Arrays.asList("a", "b"), Collections.singletonList(equality), 1);
        Assertions.assertFalse(plain.contains("doris_jdbc_source"), plain);
        Assertions.assertTrue(plain.contains("\"a\" = \"b\""), plain);
        Assertions.assertTrue(plain.endsWith(" LIMIT 1"), plain);

        List<Expr> predicates = new ArrayList<>(timestampBounds("a"));
        predicates.add(equality);
        String bounded = clickHouseQuery(true, Arrays.asList("a", "b"), predicates, 1);
        int sourceEnd = bounded.indexOf(") doris_jdbc_source");
        Assertions.assertTrue(sourceEnd > 0, bounded);
        Assertions.assertTrue(bounded.indexOf("fromUnixTimestamp64Micro") < sourceEnd, bounded);
        Assertions.assertTrue(bounded.indexOf("\"a\" = \"b\"") > sourceEnd, bounded);
        Assertions.assertTrue(bounded.contains("WHERE getSetting('final') OR (("), bounded);
        Assertions.assertFalse(bounded.contains(" LIMIT "), bounded);
    }

    @Test
    void testClickHouseManualTimestampMappingKeepsBoundsAndLimitLocal() throws Exception {
        String query = clickHouseQuery(false, Collections.singletonList("event_time"),
                timestampBounds("event_time"), 1);
        Assertions.assertTrue(query.contains("toUnixTimestamp64Micro(toDateTime64(\"event_time\", 6))"), query);
        Assertions.assertFalse(query.contains("WHERE"), query);
        Assertions.assertFalse(query.contains(" LIMIT "), query);
    }

    private static SlotRef timestampSlot(String name) {
        SlotDescriptor descriptor = Mockito.mock(SlotDescriptor.class);
        ScalarType type = ScalarType.createTimeStampTzType(6);
        Mockito.when(descriptor.getId()).thenReturn(new SlotId(name.hashCode()));
        Mockito.when(descriptor.getColumn()).thenReturn(new Column(name, type));
        Mockito.when(descriptor.getType()).thenReturn(type);
        Mockito.when(descriptor.getLabel()).thenReturn(name);
        return new SlotRef(descriptor);
    }

    private static List<Expr> timestampBounds(String column) {
        return Arrays.asList(
                new BinaryPredicate(Operator.GE, timestampSlot(column), new DateLiteral(
                        LocalDateTime.parse("2026-12-04T03:21:00"), ScalarType.createTimeStampTzType(6))),
                new BinaryPredicate(Operator.LT, timestampSlot(column), new DateLiteral(
                        LocalDateTime.parse("2026-12-04T03:22:00"), ScalarType.createTimeStampTzType(6))));
    }

    private static String clickHouseQuery(boolean catalogMapping, List<String> names, List<Expr> predicates,
            long limit) throws Exception {
        JdbcScanNode node = Mockito.mock(JdbcScanNode.class, Mockito.CALLS_REAL_METHODS);
        for (Field field : JdbcScanNode.class.getDeclaredFields()) {
            if (List.class.isAssignableFrom(field.getType())) {
                field.setAccessible(true);
                field.set(node, new ArrayList<>());
            }
        }
        TupleDescriptor descriptor = Mockito.mock(TupleDescriptor.class);
        JdbcTable table = Mockito.mock(JdbcTable.class);
        Mockito.when(table.getJdbcTableType()).thenReturn(TOdbcTableType.CLICKHOUSE);
        Mockito.when(table.getProperRemoteColumnName(Mockito.eq(TOdbcTableType.CLICKHOUSE), Mockito.anyString()))
                .thenAnswer(invocation -> "\"" + invocation.getArgument(1) + "\"");
        ArrayList<SlotDescriptor> slots = new ArrayList<>();
        for (String name : names) {
            SlotDescriptor slot = Mockito.mock(SlotDescriptor.class);
            Mockito.when(slot.getColumn()).thenReturn(new Column(name, ScalarType.createTimeStampTzType(6)));
            slots.add(slot);
        }
        Mockito.when(descriptor.getSlots()).thenReturn(slots);
        if (catalogMapping) {
            Mockito.when(descriptor.getTable()).thenReturn(Mockito.mock(JdbcExternalTable.class));
        } else {
            Mockito.when(descriptor.getTable()).thenReturn(table);
        }
        node.setDesc(descriptor);
        setField(node, "tbl", table);
        setField(node, "jdbcType", TOdbcTableType.CLICKHOUSE);
        setField(node, "tableName", "\"event_stream\"");
        Field conjuncts = org.apache.doris.planner.PlanNode.class.getDeclaredField("conjuncts");
        conjuncts.setAccessible(true);
        conjuncts.set(node, new ArrayList<>(predicates));
        Field limitField = org.apache.doris.planner.PlanNode.class.getDeclaredField("limit");
        limitField.setAccessible(true);
        limitField.setLong(node, limit);
        for (String method : Arrays.asList("createJdbcColumns", "createJdbcFilters")) {
            Method create = JdbcScanNode.class.getDeclaredMethod(method);
            create.setAccessible(true);
            create.invoke(node);
        }
        Method query = JdbcScanNode.class.getDeclaredMethod("getJdbcQueryStr");
        query.setAccessible(true);
        return (String) query.invoke(node);
    }

    private static void setField(JdbcScanNode node, String name, Object value) throws Exception {
        Field field = JdbcScanNode.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(node, value);
    }
}
