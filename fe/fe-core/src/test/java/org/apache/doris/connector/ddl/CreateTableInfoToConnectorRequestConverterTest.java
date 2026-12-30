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

package org.apache.doris.connector.ddl;

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ddl.ConnectorBucketSpec;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionField;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionSpec;
import org.apache.doris.connector.spi.ddl.ConnectorSortField;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DefaultValue;
import org.apache.doris.nereids.trees.plans.commands.info.DistributionDescriptor;
import org.apache.doris.nereids.trees.plans.commands.info.GeneratedColumnDesc;
import org.apache.doris.nereids.trees.plans.commands.info.PartitionDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.PartitionTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.SortFieldInfo;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Covers each branch of {@link CreateTableInfoToConnectorRequestConverter}:
 * the four partition styles (IDENTITY, TRANSFORM, LIST, RANGE) and both
 * bucket flavors (hash, random), plus the no-partition / no-distribution
 * fall-throughs.
 *
 * <p>{@link CreateTableInfo} is mocked because its full constructor pulls in
 * heavy nereids analyzer state; the converter only reads a handful of
 * getters from it, all of which are easy to stub.
 */
public class CreateTableInfoToConnectorRequestConverterTest {

    @Test
    public void explicitNullDefaultIsCarriedOnlyByTheExternalCreateRequest() {
        ColumnDefinition plain = new ColumnDefinition("plain", IntegerType.INSTANCE, true);
        ColumnDefinition explicit = new ColumnDefinition("explicit", IntegerType.INSTANCE, false, null, true,
                Optional.of(DefaultValue.NULL_DEFAULT_VALUE), "", true);
        CreateTableInfo info = stubInfo("t", Arrays.asList(plain, explicit), null, null, "",
                Collections.emptyMap(), false);
        ConnectorCreateTableRequest request = CreateTableInfoToConnectorRequestConverter.convert(info, "db");
        Assertions.assertNull(request.getColumns().get(0).getDefaultValueSql());
        Assertions.assertEquals("NULL", request.getColumns().get(1).getDefaultValueSql());
        Assertions.assertNull(plain.translateToCatalogStyleForSchemaChange().getConnectorDefaultValueSql());
        Assertions.assertNull(explicit.translateToCatalogStyleForSchemaChange().getConnectorDefaultValueSql());
        Assertions.assertNull(explicit.translateToCatalogStyle().getConnectorDefaultValueSql());
    }

    @Test
    public void onlyOptedInConnectorsReceiveDecodedStringDefaults() {
        try (AutoCloseConnectContext scope = new AutoCloseConnectContext(new ConnectContext())) {
            scope.call();
            CreateTableCommand create = (CreateTableCommand) new NereidsParser().parseSingle(
                    "CREATE TABLE t (s STRING DEFAULT 'O''Brien')");
            var info = create.getCreateTableInfo();
            var column = info.getColumnDefinitions().get(0);
            column.validate(false, Collections.emptySet(), Collections.emptySet(), false, null);
            Assertions.assertEquals("O''Brien", CreateTableInfoToConnectorRequestConverter.convert(info, "db")
                    .getColumns().get(0).getDefaultValue());
            column.prepareConnectorDefault();
            column.prepareConnectorDefault();
            column.validate(false, Collections.emptySet(), Collections.emptySet(), false, null);
            var request = CreateTableInfoToConnectorRequestConverter.convert(info, "db");
            Assertions.assertEquals("O'Brien", request.getColumns().get(0).getDefaultValue());
            Assertions.assertEquals("O'Brien", column.translateToCatalogStyleForSchemaChange().getDefaultValue());
        }
    }

    @Test
    public void generatedColumnExpressionsRemainSeparateFromDefaults() {
        ColumnDefinition id = new ColumnDefinition("id", IntegerType.INSTANCE, true);
        ColumnDefinition out = new ColumnDefinition("derived", IntegerType.INSTANCE, true);
        out.setGeneratedColumnDesc(new GeneratedColumnDesc("id", new UnboundSlot("id")));
        CreateTableInfo info = stubInfo("t", Arrays.asList(id, out), null, null, "",
                Collections.emptyMap(), false);
        ConnectorCreateTableRequest request = CreateTableInfoToConnectorRequestConverter.convert(info, "db");
        Assertions.assertEquals(ImmutableMap.of("derived", "id"), request.getGeneratedColumns());
        Assertions.assertNull(request.getColumns().get(1).getDefaultValueSql());
    }

    @Test
    public void generatedPredicateSurvivesCreateAndWriteParsing() {
        try (AutoCloseConnectContext scope = new AutoCloseConnectContext(new ConnectContext())) {
            scope.call();
            NereidsParser parser = new NereidsParser();
            String predicate = "(`x` > 0 AND `x` < 10) OR `x` IS NULL";
            CreateTableCommand create = (CreateTableCommand) parser.parseSingle(
                    "CREATE TABLE t (x INT, flag BOOLEAN GENERATED ALWAYS AS (" + predicate + "))");
            ConnectorCreateTableRequest request = CreateTableInfoToConnectorRequestConverter.convert(
                    create.getCreateTableInfo(), "db");
            String stored = request.getGeneratedColumns().get("flag");
            Assertions.assertEquals(parser.parseExpression(predicate), parser.parseExpression(stored), stored);
        }
    }

    @Test
    public void onlyOptedInConnectorsRejectOnUpdateForInsertDefaults() {
        try (AutoCloseConnectContext scope = new AutoCloseConnectContext(new ConnectContext())) {
            scope.call();
            CreateTableCommand create = (CreateTableCommand) new NereidsParser().parseSingle(
                    "CREATE TABLE t (updated DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6))");
            var info = create.getCreateTableInfo();
            Assertions.assertDoesNotThrow(() -> CreateTableInfoToConnectorRequestConverter.convert(info, "db"));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    info.getColumnDefinitions().get(0)::prepareConnectorDefault);
            Assertions.assertTrue(error.getMessage().contains("ON UPDATE"));
        }
    }

    @Test
    public void columnsAndScalarFieldsArePassedThrough() {
        ColumnDefinition idCol = new ColumnDefinition(
                "id", IntegerType.INSTANCE, false, "primary key");
        ColumnDefinition nameCol = new ColumnDefinition(
                "name", StringType.INSTANCE, true, "display name");
        CreateTableInfo info = stubInfo(
                "orders",
                Arrays.asList(idCol, nameCol),
                null,
                null,
                "an orders table",
                ImmutableMap.of("k", "v"),
                true);

        ConnectorCreateTableRequest req = CreateTableInfoToConnectorRequestConverter
                .convert(info, "sales");

        Assertions.assertEquals("sales", req.getDbName());
        Assertions.assertEquals("orders", req.getTableName());
        Assertions.assertEquals("an orders table", req.getComment());
        Assertions.assertEquals(ImmutableMap.of("k", "v"), req.getProperties());
        Assertions.assertTrue(req.isIfNotExists());

        Assertions.assertEquals(2, req.getColumns().size());
        ConnectorColumn col0 = req.getColumns().get(0);
        Assertions.assertEquals("id", col0.getName());
        Assertions.assertFalse(col0.isNullable());
        Assertions.assertEquals("primary key", col0.getComment());
        ConnectorColumn col1 = req.getColumns().get(1);
        Assertions.assertEquals("name", col1.getName());
        Assertions.assertTrue(col1.isNullable());

        // No partition / distribution in this fixture.
        Assertions.assertNull(req.getPartitionSpec());
        Assertions.assertNull(req.getBucketSpec());
    }

    @Test
    public void nestedFieldSpellingIsPreservedForConnectorSchemas() {
        StructType payloadType = new StructType(ImmutableList.of(
                new StructField("CaseSensitive", IntegerType.INSTANCE, true, "")));
        ColumnDefinition payload = new ColumnDefinition("payload", payloadType, true);
        CreateTableInfo info = stubInfo("t", Collections.singletonList(payload),
                null, null, "", Collections.emptyMap(), false);

        ConnectorCreateTableRequest request = CreateTableInfoToConnectorRequestConverter.convert(info, "db");

        Assertions.assertEquals(Collections.singletonList("CaseSensitive"),
                request.getColumns().get(0).getType().getFieldNames());
    }

    @Test
    public void autoIncInitValueIsPropagatedAsIsAutoInc() {
        // ColumnDefinition is mocked (its auto-inc ctor pulls in ColumnNullableType machinery);
        // the converter only reads these getters. A column is auto-inc when getAutoIncInitValue() != -1.
        ColumnDefinition autoIncCol = Mockito.mock(ColumnDefinition.class);
        Mockito.when(autoIncCol.getName()).thenReturn("id");
        Mockito.when(autoIncCol.getType()).thenReturn(IntegerType.INSTANCE);
        Mockito.when(autoIncCol.getComment()).thenReturn("");
        Mockito.when(autoIncCol.isNullable()).thenReturn(false);
        Mockito.when(autoIncCol.isKey()).thenReturn(false);
        Mockito.when(autoIncCol.getAutoIncInitValue()).thenReturn(1L); // != -1 => auto-increment

        CreateTableInfo info = stubInfo("t", Collections.singletonList(autoIncCol),
                null, null, "", Collections.emptyMap(), false);
        ConnectorCreateTableRequest req = CreateTableInfoToConnectorRequestConverter.convert(info, "db");

        // WHY (Rule 9): the connector can only reject what the converter carries. This proves the
        // auto-inc flag survives the ColumnDefinition -> ConnectorColumn boundary (without it, the
        // connector's auto-inc rejection would be dead code). MUTATION: reverting the converter to
        // the 6-arg ctor (dropping `d.getAutoIncInitValue() != -1`) makes this red.
        Assertions.assertTrue(req.getColumns().get(0).isAutoInc(),
                "autoIncInitValue != -1 must propagate to ConnectorColumn.isAutoInc");
    }

    @Test
    public void sortOrderIsCarriedThrough() {
        ColumnDefinition idCol = new ColumnDefinition("id", IntegerType.INSTANCE, false, "");
        CreateTableInfo info = stubInfo("t", Collections.singletonList(idCol),
                null, null, "", Collections.emptyMap(), false);
        Mockito.when(info.getSortOrderFields()).thenReturn(Arrays.asList(
                new SortFieldInfo("id", true, false),
                new SortFieldInfo("name", false, true)));

        ConnectorCreateTableRequest req = CreateTableInfoToConnectorRequestConverter.convert(info, "db");

        // WHY (Rule 9): iceberg createTable can only build a write sort order from what the converter carries.
        // Legacy iceberg supported CREATE TABLE ... ORDER BY; without this carrier the clause is silently
        // dropped post-flip. MUTATION: removing the converter's .sortOrder(...) call makes this red.
        Assertions.assertEquals(2, req.getSortOrder().size());
        ConnectorSortField f0 = req.getSortOrder().get(0);
        Assertions.assertEquals("id", f0.getColumnName());
        Assertions.assertTrue(f0.isAscending());
        Assertions.assertFalse(f0.isNullFirst());
        ConnectorSortField f1 = req.getSortOrder().get(1);
        Assertions.assertEquals("name", f1.getColumnName());
        Assertions.assertFalse(f1.isAscending());
        Assertions.assertTrue(f1.isNullFirst());
    }

    @Test
    public void sortOrderEmptyWhenAbsent() {
        ColumnDefinition idCol = new ColumnDefinition("id", IntegerType.INSTANCE, false, "");
        CreateTableInfo info = stubInfo("t", Collections.singletonList(idCol),
                null, null, "", Collections.emptyMap(), false);
        // getSortOrderFields() unstubbed -> null -> the converter yields an empty (never null) list.
        ConnectorCreateTableRequest req = CreateTableInfoToConnectorRequestConverter.convert(info, "db");
        Assertions.assertTrue(req.getSortOrder().isEmpty());
    }

    @Test
    public void plainColumnIsNotAutoInc() {
        ColumnDefinition plainCol = Mockito.mock(ColumnDefinition.class);
        Mockito.when(plainCol.getName()).thenReturn("c");
        Mockito.when(plainCol.getType()).thenReturn(IntegerType.INSTANCE);
        Mockito.when(plainCol.getComment()).thenReturn("");
        Mockito.when(plainCol.isNullable()).thenReturn(true);
        Mockito.when(plainCol.isKey()).thenReturn(false);
        Mockito.when(plainCol.getAutoIncInitValue()).thenReturn(-1L); // default => not auto-increment

        CreateTableInfo info = stubInfo("t", Collections.singletonList(plainCol),
                null, null, "", Collections.emptyMap(), false);
        ConnectorCreateTableRequest req = CreateTableInfoToConnectorRequestConverter.convert(info, "db");

        // WHY: guards the `!= -1` predicate boundary -- a normal column must map to false, not true
        // (catches an inverted or constant-true mistake).
        Assertions.assertFalse(req.getColumns().get(0).isAutoInc(),
                "autoIncInitValue == -1 (a normal column) must map to isAutoInc=false");
    }

    @Test
    public void aggTypePropagatedAsIsAggregated() {
        // ColumnDefinition is mocked; the converter computes isAggregated from getAggType()
        // (mirroring Column.isAggregated()): non-null and non-NONE.
        ColumnDefinition aggCol = Mockito.mock(ColumnDefinition.class);
        Mockito.when(aggCol.getName()).thenReturn("c");
        Mockito.when(aggCol.getType()).thenReturn(IntegerType.INSTANCE);
        Mockito.when(aggCol.getComment()).thenReturn("");
        Mockito.when(aggCol.isNullable()).thenReturn(false);
        Mockito.when(aggCol.isKey()).thenReturn(false);
        Mockito.when(aggCol.getAutoIncInitValue()).thenReturn(-1L);
        Mockito.when(aggCol.getAggType()).thenReturn(AggregateType.SUM);

        CreateTableInfo info = stubInfo("t", Collections.singletonList(aggCol),
                null, null, "", Collections.emptyMap(), false);
        ConnectorCreateTableRequest req = CreateTableInfoToConnectorRequestConverter.convert(info, "db");

        // WHY (Rule 9): the connector can only reject what the converter carries. This proves the
        // aggregate flag survives the ColumnDefinition -> ConnectorColumn boundary (without it the
        // connector's aggregate rejection would be dead code). MUTATION: dropping the 8th ctor arg
        // (or forcing the boolean false) in the converter makes this red.
        Assertions.assertTrue(req.getColumns().get(0).isAggregated(),
                "non-NONE aggType must propagate to ConnectorColumn.isAggregated");
    }

    @Test
    public void plainColumnIsNotAggregated() {
        ColumnDefinition plainCol = Mockito.mock(ColumnDefinition.class);
        Mockito.when(plainCol.getName()).thenReturn("c");
        Mockito.when(plainCol.getType()).thenReturn(IntegerType.INSTANCE);
        Mockito.when(plainCol.getComment()).thenReturn("");
        Mockito.when(plainCol.isNullable()).thenReturn(true);
        Mockito.when(plainCol.isKey()).thenReturn(false);
        Mockito.when(plainCol.getAutoIncInitValue()).thenReturn(-1L);
        Mockito.when(plainCol.getAggType()).thenReturn(null); // no aggregate type

        CreateTableInfo info = stubInfo("t", Collections.singletonList(plainCol),
                null, null, "", Collections.emptyMap(), false);
        ConnectorCreateTableRequest req = CreateTableInfoToConnectorRequestConverter.convert(info, "db");

        // WHY: guards the boundary -- a normal column (null/NONE aggType) must map to false.
        Assertions.assertFalse(req.getColumns().get(0).isAggregated(),
                "null aggType (a normal column) must map to isAggregated=false");
    }

    @Test
    public void identityPartitionStyle() {
        // PARTITIONED BY (dt) on a Hive-style external table.
        PartitionTableInfo partition = new PartitionTableInfo(
                false,
                PartitionType.UNPARTITIONED.name(),
                null,
                ImmutableList.of(new UnboundSlot("dt")));
        ConnectorPartitionSpec spec = convertWithPartition(partition).getPartitionSpec();

        Assertions.assertNotNull(spec);
        Assertions.assertEquals(ConnectorPartitionSpec.Style.IDENTITY, spec.getStyle());
        Assertions.assertEquals(1, spec.getFields().size());
        ConnectorPartitionField field = spec.getFields().get(0);
        Assertions.assertEquals("dt", field.getColumnName());
        Assertions.assertEquals("identity", field.getTransform());
        Assertions.assertTrue(field.getTransformArgs().isEmpty());
        Assertions.assertFalse(spec.hasExplicitPartitionValues());
    }

    @Test
    public void transformPartitionStyleWithIcebergStyleFunctions() {
        // PARTITIONED BY (bucket(16, id), year(d)) — Iceberg style.
        Expression bucket = new UnboundFunction("bucket",
                Arrays.asList(new UnboundSlot("id"), new IntegerLiteral(16)));
        Expression year = new UnboundFunction("YEAR",
                Collections.singletonList(new UnboundSlot("d")));
        PartitionTableInfo partition = new PartitionTableInfo(
                false,
                PartitionType.UNPARTITIONED.name(),
                null,
                ImmutableList.of(bucket, year));

        ConnectorPartitionSpec spec = convertWithPartition(partition).getPartitionSpec();
        Assertions.assertNotNull(spec);
        Assertions.assertEquals(ConnectorPartitionSpec.Style.TRANSFORM, spec.getStyle());

        Assertions.assertEquals(2, spec.getFields().size());
        ConnectorPartitionField bucketField = spec.getFields().get(0);
        Assertions.assertEquals("id", bucketField.getColumnName());
        Assertions.assertEquals("bucket", bucketField.getTransform());
        Assertions.assertEquals(Collections.singletonList(16), bucketField.getTransformArgs());

        ConnectorPartitionField yearField = spec.getFields().get(1);
        Assertions.assertEquals("d", yearField.getColumnName());
        // transform name is lower-cased even though the source was uppercase.
        Assertions.assertEquals("year", yearField.getTransform());
        Assertions.assertTrue(yearField.getTransformArgs().isEmpty());
    }

    @Test
    public void listPartitionStyle() {
        // PARTITION BY LIST (region) — Doris native list partitioning.
        PartitionTableInfo partition = new PartitionTableInfo(
                false,
                PartitionType.LIST.name(),
                null,
                ImmutableList.of(new UnboundSlot("region")));

        ConnectorPartitionSpec spec = convertWithPartition(partition).getPartitionSpec();
        Assertions.assertNotNull(spec);
        Assertions.assertEquals(ConnectorPartitionSpec.Style.LIST, spec.getStyle());
        Assertions.assertEquals(1, spec.getFields().size());
        Assertions.assertEquals("region", spec.getFields().get(0).getColumnName());
        // WHY: PARTITION BY LIST(region) with no explicit PARTITION (...) clauses must NOT raise the
        // presence flag, or hive would reject a partitioned CREATE TABLE it has always accepted.
        Assertions.assertFalse(spec.hasExplicitPartitionValues());
    }

    @Test
    public void explicitPartitionValueDefinitionsRaiseThePresenceFlag() {
        // PARTITION BY LIST (region) (PARTITION p1 VALUES IN (...)) — the value expressions themselves
        // never cross the SPI boundary; only the fact that the user wrote some does.
        PartitionTableInfo partition = new PartitionTableInfo(
                false,
                PartitionType.LIST.name(),
                Collections.singletonList(Mockito.mock(PartitionDefinition.class)),
                ImmutableList.of(new UnboundSlot("region")));

        ConnectorPartitionSpec spec = convertWithPartition(partition).getPartitionSpec();
        Assertions.assertNotNull(spec);
        // WHY: this flag is the ONLY thing a connector can use to reject explicit partition values
        // (hive external tables discover partitions from the data layout, legacy parity).
        // MUTATION: hard-coding the converter's boolean to false turns this red.
        Assertions.assertTrue(spec.hasExplicitPartitionValues());
    }

    @Test
    public void rangePartitionStyle() {
        // PARTITION BY RANGE (dt) — Doris native range partitioning.
        PartitionTableInfo partition = new PartitionTableInfo(
                false,
                PartitionType.RANGE.name(),
                null,
                ImmutableList.of(new UnboundSlot("dt")));

        ConnectorPartitionSpec spec = convertWithPartition(partition).getPartitionSpec();
        Assertions.assertNotNull(spec);
        Assertions.assertEquals(ConnectorPartitionSpec.Style.RANGE, spec.getStyle());
        Assertions.assertEquals(1, spec.getFields().size());
        Assertions.assertEquals("dt", spec.getFields().get(0).getColumnName());
        Assertions.assertFalse(spec.hasExplicitPartitionValues());
    }

    @Test
    public void hashDistributionMapsToDorisDefaultAlgorithm() {
        DistributionDescriptor dd = new DistributionDescriptor(
                true, false, 4, Arrays.asList("id"));
        ConnectorBucketSpec bucket = convertWithDistribution(dd).getBucketSpec();

        Assertions.assertNotNull(bucket);
        Assertions.assertEquals(Arrays.asList("id"), bucket.getColumns());
        Assertions.assertEquals(4, bucket.getNumBuckets());
        Assertions.assertEquals("doris_default", bucket.getAlgorithm());
    }

    @Test
    public void randomDistributionMapsToDorisRandomAlgorithm() {
        DistributionDescriptor dd = new DistributionDescriptor(
                false, false, 8, Collections.emptyList());
        ConnectorBucketSpec bucket = convertWithDistribution(dd).getBucketSpec();

        Assertions.assertNotNull(bucket);
        Assertions.assertEquals(Collections.emptyList(), bucket.getColumns());
        Assertions.assertEquals(8, bucket.getNumBuckets());
        Assertions.assertEquals("doris_random", bucket.getAlgorithm());
    }

    // ──────────────────── helpers ────────────────────

    private static ConnectorCreateTableRequest convertWithPartition(
            PartitionTableInfo partition) {
        return CreateTableInfoToConnectorRequestConverter.convert(
                stubInfo("t",
                        Collections.singletonList(new ColumnDefinition(
                                "id", IntegerType.INSTANCE, true)),
                        partition,
                        null,
                        "",
                        Collections.emptyMap(),
                        false),
                "db");
    }

    private static ConnectorCreateTableRequest convertWithDistribution(
            DistributionDescriptor distribution) {
        return CreateTableInfoToConnectorRequestConverter.convert(
                stubInfo("t",
                        Collections.singletonList(new ColumnDefinition(
                                "id", IntegerType.INSTANCE, true)),
                        null,
                        distribution,
                        "",
                        Collections.emptyMap(),
                        false),
                "db");
    }

    /**
     * Builds a mock {@link CreateTableInfo} answering only the getters that
     * the converter actually reads. Saves the test from threading 18 args
     * through the real ctor (which also calls {@code PropertyAnalyzer}).
     */
    private static CreateTableInfo stubInfo(String tableName,
            List<ColumnDefinition> columns,
            PartitionTableInfo partition,
            DistributionDescriptor distribution,
            String comment,
            java.util.Map<String, String> properties,
            boolean ifNotExists) {
        CreateTableInfo info = Mockito.mock(CreateTableInfo.class);
        Mockito.when(info.getTableName()).thenReturn(tableName);
        Mockito.when(info.getColumnDefinitions()).thenReturn(columns);
        Mockito.when(info.getPartitionTableInfo()).thenReturn(partition);
        Mockito.when(info.getDistribution()).thenReturn(distribution);
        Mockito.when(info.getComment()).thenReturn(comment);
        Mockito.when(info.getProperties()).thenReturn(properties);
        Mockito.when(info.isIfNotExists()).thenReturn(ifNotExists);
        return info;
    }
}
