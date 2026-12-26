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
import org.apache.doris.analysis.DescriptorTable;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.JdbcResource;
import org.apache.doris.catalog.JdbcTable;
import org.apache.doris.catalog.RefreshManager;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogProperty;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.jdbc.JdbcExternalCatalog;
import org.apache.doris.datasource.jdbc.JdbcExternalDatabase;
import org.apache.doris.datasource.jdbc.JdbcExternalTable;
import org.apache.doris.datasource.jdbc.JdbcSchemaCacheValue;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.thrift.TDescriptorTable;
import org.apache.doris.thrift.TJdbcScanNode;
import org.apache.doris.thrift.TOdbcTableType;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TTupleDescriptor;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;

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
    void testClickHouseGeneratedColumnsAndBoundsUseTheSameSource() throws Exception {
        String query = clickHouseQuery("doris_test.event_stream", Arrays.asList("materialized_ts", "alias_ts"),
                timestampBounds("materialized_ts"), 1);
        Assertions.assertTrue(query.contains(
                "FROM \"doris_test\".\"event_stream\" WHERE (\"doris_test\".\"event_stream\".\"materialized_ts\""
                        + " >= fromUnixTimestamp64Micro"), query);
        Assertions.assertTrue(query.contains("AS \"alias_ts\""), query);
        Assertions.assertFalse(query.contains("SELECT *"), query);
        Assertions.assertFalse(query.contains("FROM (SELECT"), query);
        Assertions.assertFalse(query.contains(" LIMIT "), query);
    }

    @Test
    void testClickHouseColumnComparisonsRetainMicrosecondAliasScope() throws Exception {
        Expr equality = new BinaryPredicate(Operator.EQ, timestampSlot("a"), timestampSlot("b"));
        String tables = "doris_test.other, doris_test.event_stream";
        String plain = clickHouseQuery(tables, Arrays.asList("a", "b"), Collections.singletonList(equality), 1);
        Assertions.assertTrue(plain.contains("\"a\" = \"b\""), plain);
        Assertions.assertTrue(plain.endsWith(" LIMIT 1"), plain);

        List<Expr> predicates = new ArrayList<>(timestampBounds("a"));
        predicates.add(equality);
        String bounded = clickHouseQuery(tables, Arrays.asList("a", "b"), predicates, 1);
        Assertions.assertTrue(bounded.contains("\"doris_test\".\"event_stream\".\"a\" >= fromUnixTimestamp64Micro"),
                bounded);
        Assertions.assertTrue(bounded.contains("\"a\" = \"b\""), bounded);
        Assertions.assertFalse(bounded.contains("FROM (SELECT"), bounded);
        Assertions.assertFalse(bounded.contains(" LIMIT "), bounded);
    }

    @Test
    void testClickHouseUnlistedAndManualMappingsKeepBoundsAndLimitLocal() throws Exception {
        // Empty is the default for existing Catalogs; null exercises a manual ENGINE=JDBC descriptor.
        for (String tables : Arrays.asList("", "other_db.event_stream,doris_test.event_stream_old", null)) {
            String query = clickHouseQuery(tables, Collections.singletonList("event_time"),
                    timestampBounds("event_time"), 1);
            Assertions.assertTrue(query.contains("toUnixTimestamp64Micro(toDateTime64(\"event_time\", 6))"), query);
            Assertions.assertFalse(query.contains("WHERE"), query);
            Assertions.assertFalse(query.contains(" LIMIT "), query);
        }
    }

    @Test
    void testClickHouseDoesNotUseNewCatalogOptInOnAnOldConnection() throws Exception {
        String query = clickHouseQuery("doris_test.event_stream", "jdbc:clickhouse://old:8123",
                Collections.singletonList("event_time"), timestampBounds("event_time"), 1);
        Assertions.assertFalse(query.contains("WHERE"), query);
        Assertions.assertFalse(query.contains(" LIMIT "), query);
    }

    @Test
    void testClickHouseTimestampRangeStaysLocalWhenBoundColumnIsString() throws Exception {
        // The analyzed slot is still TIMESTAMPTZ, but a refreshed JDBC table maps it to STRING.
        String query = clickHouseQuery("doris_test.event_stream", "jdbc:clickhouse://current:8123",
                Collections.singletonList("event_time"), timestampBounds("event_time"), 1,
                ScalarType.createStringType());
        Assertions.assertEquals("SELECT toUnixTimestamp64Micro(toDateTime64(\"event_time\", 6)) AS \"event_time\""
                + " FROM \"doris_test\".\"event_stream\"", query);
    }

    @Test
    void testClickHouseScansKeepThePlannedConnectionAcrossRefreshAndCatalogChange() throws Exception {
        String firstUrl = "jdbc:clickhouse://first:8123";
        String secondUrl = "jdbc:clickhouse://second:8123";
        String optIn = "clickhouse_timestamp_range_pushdown_tables";
        CatalogProperty properties = new CatalogProperty(null, new HashMap<>(ImmutableMap.of(
                optIn, "doris_test.event_stream", JdbcResource.JDBC_URL, firstUrl)));
        JdbcExternalCatalog catalog = Mockito.mock(JdbcExternalCatalog.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(properties).when(catalog).getCatalogProperty();
        JdbcExternalDatabase db = Mockito.mock(JdbcExternalDatabase.class);
        Mockito.when(db.getFullName()).thenReturn("doris_test");
        Mockito.when(db.getRemoteName()).thenReturn("doris_test");
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.doReturn(db).when(catalog).getDbOrAnalysisException("doris_test");
        // Simulate the two connection targets without loading a driver or connecting to a database.
        Runnable beforeConfigure = Mockito.mock(Runnable.class);
        Mockito.doAnswer(call -> {
            beforeConfigure.run();
            JdbcTable table = call.getArgument(0);
            table.setJdbcTypeName("clickhouse");
            table.setExternalTableName(call.getArgument(1));
            table.setJdbcUrl(properties.getOrDefault(JdbcResource.JDBC_URL, ""));
            table.setJdbcUser("");
            table.setJdbcPasswd("");
            table.setDriverClass("");
            table.setDriverUrl("");
            table.setCheckSum("");
            return null;
        }).when(catalog).configureJdbcTable(Mockito.any(JdbcTable.class), Mockito.anyString());
        Column instant = new Column("event_time", ScalarType.createTimeStampTzType(6));
        List<Column> schema = Collections.singletonList(instant);
        JdbcExternalTable external = Mockito.spy(new JdbcExternalTable(101, "event_stream", "event_stream",
                catalog, db));
        Mockito.doReturn(Optional.of(new JdbcSchemaCacheValue(schema, ImmutableMap.of("event_time", "time_a"), 0)))
                .when(external).getSchemaCacheValue();

        Env env = Mockito.mock(Env.class);
        ExternalMetaCacheMgr cache = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cache);
        Mockito.when(cache.withCatalogLifecycleLock(Mockito.anyLong(), Mockito.any()))
                .thenAnswer(call -> call.<Supplier<?>>getArgument(1).get());
        try (MockedStatic<Env> staticEnv = Mockito.mockStatic(Env.class)) {
            staticEnv.when(Env::getCurrentEnv).thenReturn(env);
            DescriptorTable descriptors = new DescriptorTable();
            TJdbcScanNode first = createTimestampScan(descriptors, external, instant, 0);
            Assertions.assertTrue(first.getQueryString().contains(
                    "\"event_stream\".\"time_a\" >= fromUnixTimestamp64Micro"), first.getQueryString());

            new RefreshManager().refreshTableInternal(db, external, 0);
            Assertions.assertFalse(external.isObjectCreated());
            // Publish the replacement settings and mapping as ALTER would after validation.
            properties.modifyCatalogProps(ImmutableMap.of(JdbcResource.JDBC_URL, secondUrl, optIn, ""));
            Mockito.doReturn(Optional.of(new JdbcSchemaCacheValue(schema, ImmutableMap.of("event_time", "time_b"), 0)))
                    .when(external).getSchemaCacheValue();
            // The unbound serialization path would now send the replacement connection.
            Assertions.assertEquals(secondUrl, external.toThrift().getJdbcTable().getJdbcUrl());

            TJdbcScanNode second = createTimestampScan(descriptors, external, instant, 1);
            Assertions.assertTrue(second.getQueryString().contains("toDateTime64(\"time_a\", 6)"), second.getQueryString());
            Assertions.assertFalse(second.getQueryString().contains(" WHERE "), second.getQueryString());
            TDescriptorTable thrift = descriptors.toThrift();
            Assertions.assertEquals(1, thrift.getTableDescriptorsSize());
            Assertions.assertEquals(firstUrl, thrift.getTableDescriptors().get(0).getJdbcTable().getJdbcUrl());
            Assertions.assertEquals(2, thrift.getTupleDescriptorsSize());
            Assertions.assertNotEquals(first.getTupleId(), second.getTupleId());
            Assertions.assertTrue(thrift.getTupleDescriptors().stream().allMatch(tuple -> tuple.getTableId() == 101));

            DescriptorTable nextQuery = new DescriptorTable();
            TJdbcScanNode next = createTimestampScan(nextQuery, external, instant, 0);
            Assertions.assertTrue(next.getQueryString().contains("toDateTime64(\"time_b\", 6)"), next.getQueryString());
            Assertions.assertFalse(next.getQueryString().contains(" WHERE "), next.getQueryString());
            Assertions.assertEquals(secondUrl,
                    nextQuery.toThrift().getTableDescriptors().get(0).getJdbcTable().getJdbcUrl());

            // ALTER switches the connection after the schema is read but before the scan binds it.
            new RefreshManager().refreshTableInternal(db, external, 0);
            Mockito.when(env.getAccessManager()).thenReturn(Mockito.mock(AccessControllerManager.class));
            Mockito.doAnswer(call -> {
                properties.modifyCatalogProps(ImmutableMap.of(JdbcResource.JDBC_URL, firstUrl,
                        optIn, "doris_test.event_stream"));
                catalog.onClose();
                return null;
            }).when(beforeConfigure).run();
            TJdbcScanNode mixed = createTimestampScan(new DescriptorTable(), external, instant, 0);
            Assertions.assertTrue(mixed.getQueryString().contains("toDateTime64(\"time_b\", 6)"), mixed.getQueryString());
            Assertions.assertFalse(mixed.getQueryString().contains(" WHERE "), mixed.getQueryString());

            Mockito.doNothing().when(beforeConfigure).run();
            new RefreshManager().refreshTableInternal(db, external, 0);
            Mockito.doReturn(Optional.of(new JdbcSchemaCacheValue(schema, ImmutableMap.of("event_time", "time_a"), 1)))
                    .when(external).getSchemaCacheValue();
            TJdbcScanNode fresh = createTimestampScan(new DescriptorTable(), external, instant, 0);
            Assertions.assertTrue(fresh.getQueryString().contains(" WHERE "), fresh.getQueryString());
        }
    }

    @Test
    void testJdbcScansKeepDistinctQualifiedNamesWithTheSameTableId() throws Exception {
        Column instant = new Column("event_time", ScalarType.createTimeStampTzType(6));
        JdbcExternalCatalog catalog = Mockito.mock(JdbcExternalCatalog.class);
        String firstUrl = "jdbc:postgresql://first:5432/postgres";
        String secondUrl = "jdbc:postgresql://second:5432/postgres";
        JdbcExternalTable first = postgresTable(catalog, "sales.west", "events", firstUrl, instant);
        JdbcExternalTable second = postgresTable(catalog, "sales", "west.events", secondUrl, instant);
        Assertions.assertEquals(first.getId(), second.getId());

        DescriptorTable descriptors = new DescriptorTable();
        TJdbcScanNode left = createTimestampScan(descriptors, first, instant, 0);
        TJdbcScanNode right = createTimestampScan(descriptors, second, instant, 1);
        TJdbcScanNode repeat = createTimestampScan(descriptors, second, instant, 2);
        Assertions.assertTrue(left.getQueryString().contains("FROM \"sales.west\".\"events\""), left.getQueryString());
        Assertions.assertTrue(right.getQueryString().contains("FROM \"sales\".\"west.events\""),
                right.getQueryString());
        Assertions.assertEquals(right.getQueryString(), repeat.getQueryString());

        TDescriptorTable thrift = descriptors.toThrift();
        // Use the same ID width as the BE when checking the tuple-to-table links.
        Map<Long, String> connectionByTableId = thrift.getTableDescriptors().stream()
                .collect(Collectors.toMap(table -> (long) (int) table.getId(),
                        table -> table.getJdbcTable().getJdbcUrl()));
        Map<Integer, Long> tableIdByTupleId = thrift.getTupleDescriptors().stream()
                .collect(Collectors.toMap(TTupleDescriptor::getId, TTupleDescriptor::getTableId));
        Assertions.assertEquals(2, connectionByTableId.size());
        Assertions.assertEquals(firstUrl, connectionByTableId.get(tableIdByTupleId.get(left.getTupleId())));
        Assertions.assertEquals(secondUrl, connectionByTableId.get(tableIdByTupleId.get(right.getTupleId())));
        Assertions.assertEquals(tableIdByTupleId.get(right.getTupleId()), tableIdByTupleId.get(repeat.getTupleId()));
    }

    private static JdbcExternalTable postgresTable(JdbcExternalCatalog catalog, String database, String name,
            String url, Column column) {
        long id = Util.genIdByName("pg_demo", database, name);
        JdbcExternalDatabase db = Mockito.mock(JdbcExternalDatabase.class);
        Mockito.when(db.getFullName()).thenReturn(database);
        JdbcTable jdbc = new JdbcTable(id, database + "." + name, Collections.singletonList(column),
                TableType.JDBC_EXTERNAL_TABLE);
        jdbc.setExternalTableName(database + "." + name);
        jdbc.setJdbcTypeName("postgresql");
        jdbc.setRemoteDatabaseName(database);
        jdbc.setRemoteTableName(name);
        jdbc.setJdbcUrl(url);
        JdbcExternalTable result = Mockito.spy(new JdbcExternalTable(id, name, name, catalog, db));
        Mockito.doReturn(jdbc).when(result).getJdbcTable();
        return result;
    }

    private static TJdbcScanNode createTimestampScan(DescriptorTable descriptors, JdbcExternalTable table,
            Column column, int nodeId) throws Exception {
        TupleDescriptor tuple = descriptors.createTupleDescriptor();
        tuple.setTable(table);
        descriptors.addSlotDescriptor(tuple).setColumn(column);
        JdbcScanNode scan = new JdbcScanNode(new PlanNodeId(nodeId), tuple, descriptors, ScanContext.EMPTY);
        scan.addConjuncts(timestampBounds(column.getName()));
        // Exercise the real SQL preparation without starting a backend scheduler.
        for (String method : Arrays.asList("createJdbcColumns", "createJdbcFilters")) {
            Method create = JdbcScanNode.class.getDeclaredMethod(method);
            create.setAccessible(true);
            create.invoke(scan);
        }
        TPlanNode thrift = new TPlanNode();
        scan.toThrift(thrift);
        return thrift.getJdbcScanNode();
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

    private static String clickHouseQuery(String configuredTables, List<String> names, List<Expr> predicates,
            long limit) throws Exception {
        return clickHouseQuery(configuredTables, "jdbc:clickhouse://current:8123", names, predicates, limit);
    }

    private static String clickHouseQuery(String configuredTables, String scanJdbcUrl, List<String> names,
            List<Expr> predicates, long limit) throws Exception {
        return clickHouseQuery(configuredTables, scanJdbcUrl, names, predicates, limit,
                ScalarType.createTimeStampTzType(6));
    }

    private static String clickHouseQuery(String configuredTables, String scanJdbcUrl, List<String> names,
            List<Expr> predicates, long limit, ScalarType boundColumnType) throws Exception {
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
            Mockito.when(table.getColumn(name)).thenReturn(new Column(name, boundColumnType));
            slots.add(slot);
        }
        Mockito.when(descriptor.getSlots()).thenReturn(slots);
        if (configuredTables != null) {
            JdbcExternalTable externalTable = Mockito.mock(JdbcExternalTable.class);
            JdbcExternalCatalog catalog = Mockito.mock(JdbcExternalCatalog.class, Mockito.CALLS_REAL_METHODS);
            CatalogProperty properties = new CatalogProperty(null, ImmutableMap.of(
                    "clickhouse_timestamp_range_pushdown_tables", configuredTables,
                    "jdbc_url", "jdbc:clickhouse://current:8123"));
            Mockito.when(table.getJdbcUrl()).thenReturn(scanJdbcUrl);
            Mockito.when(table.getJdbcUser()).thenReturn("");
            Mockito.when(table.getJdbcPasswd()).thenReturn("");
            Mockito.when(table.getDriverClass()).thenReturn("");
            Mockito.when(table.getDriverUrl()).thenReturn("");
            Mockito.when(table.getCheckSum()).thenReturn("");
            Mockito.doReturn(properties).when(catalog).getCatalogProperty();
            Mockito.when(externalTable.getCatalog()).thenReturn(catalog);
            Mockito.when(descriptor.getTable()).thenReturn(externalTable);
            Mockito.when(table.getRemoteDatabaseName()).thenReturn("doris_test");
            Mockito.when(table.getRemoteTableName()).thenReturn("event_stream");
        } else {
            Mockito.when(descriptor.getTable()).thenReturn(table);
        }
        node.setDesc(descriptor);
        setField(node, "tbl", table);
        setField(node, "jdbcType", TOdbcTableType.CLICKHOUSE);
        setField(node, "tableName", "\"doris_test\".\"event_stream\"");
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
