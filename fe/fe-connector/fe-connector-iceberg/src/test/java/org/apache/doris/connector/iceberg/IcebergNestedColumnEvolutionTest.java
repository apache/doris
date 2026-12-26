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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.iceberg.IcebergCatalogOps.CatalogBackedIcebergCatalogOps;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.LockManager;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.UpdateRequirements;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.LockManagers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * End-to-end tests for {@link IcebergNestedColumnEvolution} (the #65329 dotted-path column-schema-change engine),
 * driven through the {@link CatalogBackedIcebergCatalogOps} nested seam methods
 * ({@code addNestedColumn}/{@code dropNestedColumn}/{@code renameNestedColumn}/{@code modifyNestedColumn}/
 * {@code modifyColumnComment}) against a REAL iceberg {@link InMemoryCatalog} (no Mockito) with STRUCT/ARRAY/MAP
 * columns. Proves the actual persisted schema after each build+commit, and that the validation guards fail loud.
 *
 * <p>Ported from the (deleted) fe-core {@code IcebergMetadataOpsValidationTest}, keeping its NESTED-schema
 * assertions but matched to the connector's own error-message text. Two upstream behaviors are enforced ONE LAYER
 * UP in {@code IcebergConnectorMetadata}, not the engine, so they are not exercised here: the nested {@code ADD
 * COLUMN} "must be nullable" / "DEFAULT and ON UPDATE" rejections (the engine always adds an OPTIONAL field via
 * {@code UpdateSchema.addColumn}). The "new nested struct field must be nullable" invariant is still covered here
 * via the engine-reachable complex-MODIFY append path ({@link IcebergComplexTypeDiff}).</p>
 */
public class IcebergNestedColumnEvolutionTest {

    private InMemoryCatalog catalog;
    private CatalogBackedIcebergCatalogOps ops;

    @BeforeEach
    public void setUp() {
        catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        ops = new CatalogBackedIcebergCatalogOps(catalog);
        ops.createDatabase("db1", Collections.emptyMap());
    }

    @AfterEach
    public void tearDown() throws Exception {
        catalog.close();
    }

    // ------------------------------------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------------------------------------

    private void createTable(String table, Schema schema) {
        ops.createTable("db1", table, schema, PartitionSpec.unpartitioned(), null,
                IcebergSchemaBuilder.buildTableProperties(Collections.emptyMap()));
    }

    private void createTable(String table, Schema schema, PartitionSpec spec, Map<String, String> properties) {
        ops.createTable("db1", table, schema, spec, null,
                IcebergSchemaBuilder.buildTableProperties(properties));
    }

    private Schema reload(String table) {
        return ops.loadTable("db1", table).schema();
    }

    private static ConnectorColumnPath path(String... parts) {
        return ConnectorColumnPath.of(Arrays.asList(parts));
    }

    private static IcebergColumnChange change(String name, Type type, String comment, boolean nullable) {
        return new IcebergColumnChange(name, type, comment, null, nullable);
    }

    private static DorisConnectorException assertFailsLoud(org.junit.jupiter.api.function.Executable op,
            String expectedSubstring) {
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, op);
        Assertions.assertTrue(ex.getMessage().contains(expectedSubstring),
                "expected message containing '" + expectedSubstring + "' but was '" + ex.getMessage() + "'");
        return ex;
    }

    // id INT (opt), s STRUCT{a INT "a doc", x INT} (opt), arr ARRAY<INT> (opt), m MAP<STRING,INT> (opt)
    private Schema flatNestedSchema() {
        return new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "s", Types.StructType.of(
                        Types.NestedField.optional(3, "a", Types.IntegerType.get(), "a doc"),
                        Types.NestedField.optional(4, "x", Types.IntegerType.get()))),
                Types.NestedField.optional(5, "arr", Types.ListType.ofOptional(6, Types.IntegerType.get())),
                Types.NestedField.optional(7, "m", Types.MapType.ofOptional(
                        8, 9, Types.StringType.get(), Types.IntegerType.get())));
    }

    // info STRUCT{ metric INT "metric doc" (req), child STRUCT{value INT (req)} (req),
    //              big BIGINT (req), clear_me STRING "clear doc" (opt) } (req)
    private Schema requiredNestedSchema() {
        return new Schema(Types.NestedField.required(1, "info", Types.StructType.of(
                Types.NestedField.required(2, "metric", Types.IntegerType.get(), "metric doc"),
                Types.NestedField.required(3, "child", Types.StructType.of(
                        Types.NestedField.required(4, "value", Types.IntegerType.get()))),
                Types.NestedField.required(5, "big", Types.LongType.get()),
                Types.NestedField.optional(6, "clear_me", Types.StringType.get(), "clear doc"))));
    }

    // root STRUCT{ child STRUCT{ id INT (req, IDENTIFIER), value STRING (opt) } (req) } (req)
    private Schema nestedIdentifierSchema() {
        return new Schema(Collections.singletonList(
                Types.NestedField.required(1, "root", Types.StructType.of(
                        Types.NestedField.required(2, "child", Types.StructType.of(
                                Types.NestedField.required(3, "id", Types.IntegerType.get()),
                                Types.NestedField.optional(4, "value", Types.StringType.get())))))),
                Collections.singleton(3));
    }

    // ======================================================================================================
    // Group 1 — resolveColumnPath: struct field / array element / map value; reject map key / primitive / missing.
    // ======================================================================================================

    @Test
    public void testResolveNestedStructField() {
        // A dotted path descends a struct field (case-insensitive) and lands on the leaf NestedField.
        createTable("r_struct", flatNestedSchema());
        ops.modifyColumnComment("db1", "r_struct", path("s", "a"), "struct field comment");
        Types.NestedField a = reload("r_struct").findField("s").type().asStructType().field("a");
        Assertions.assertEquals("struct field comment", a.doc());
    }

    @Test
    public void testResolveArrayElement() {
        // A dotted path descends the ARRAY 'element' pseudo-field.
        createTable("r_arr", flatNestedSchema());
        ops.modifyNestedColumn("db1", "r_arr", path("arr", "element"),
                change("element", Types.LongType.get(), null, true), false, false, null);
        Assertions.assertEquals(Type.TypeID.LONG,
                reload("r_arr").findField("arr").type().asListType().elementType().typeId());
    }

    @Test
    public void testResolveMapValue() {
        // A dotted path descends the MAP 'value' pseudo-field.
        createTable("r_map", flatNestedSchema());
        ops.modifyNestedColumn("db1", "r_map", path("m", "value"),
                change("value", Types.LongType.get(), null, true), false, false, null);
        Assertions.assertEquals(Type.TypeID.LONG,
                reload("r_map").findField("m").type().asMapType().valueType().typeId());
    }

    @Test
    public void testResolveRejectsMapKey() {
        // Descending into a MAP 'key' pseudo-field is forbidden (iceberg cannot evolve a map key nested column).
        createTable("r_mapkey", flatNestedSchema());
        assertFailsLoud(() -> ops.modifyColumnComment("db1", "r_mapkey", path("m", "key"), "x"),
                "MAP key nested column");
    }

    @Test
    public void testResolveRejectsPrimitiveDescent() {
        // Descending under a primitive (top-level INT 'id') fails loud.
        createTable("r_prim", flatNestedSchema());
        assertFailsLoud(() -> ops.modifyColumnComment("db1", "r_prim", path("id", "x"), "x"),
                "Cannot resolve nested field under primitive column path");
    }

    @Test
    public void testResolveMissingPath() {
        // A path that does not exist fails loud.
        createTable("r_missing", flatNestedSchema());
        assertFailsLoud(() -> ops.modifyColumnComment("db1", "r_missing", path("s", "missing"), "x"),
                "Column path does not exist in Iceberg schema");
    }

    // ======================================================================================================
    // Group 2 — nested ADD: add a struct field; position FIRST / AFTER; case-insensitive sibling collision.
    // (The nested ADD "must be nullable" guard lives in IcebergConnectorMetadata; the engine's addColumn always
    //  adds an OPTIONAL field. The invariant is covered below via the complex-MODIFY append path.)
    // ======================================================================================================

    @Test
    public void testAddNestedStructField() {
        createTable("a_add", flatNestedSchema());
        ops.addNestedColumn("db1", "a_add", path("s", "b"),
                change("b", Types.StringType.get(), "the b", true), null);
        Types.StructType s = reload("a_add").findField("s").type().asStructType();
        Types.NestedField b = s.field("b");
        Assertions.assertNotNull(b);
        Assertions.assertEquals(Type.TypeID.STRING, b.type().typeId());
        Assertions.assertEquals("the b", b.doc());
        Assertions.assertTrue(b.isOptional());
        // Appended at the end of the parent struct by default.
        Assertions.assertEquals("b", s.fields().get(s.fields().size() - 1).name());
    }

    @Test
    public void testAddNestedFieldFirst() {
        createTable("a_first", flatNestedSchema());
        ops.addNestedColumn("db1", "a_first", path("s", "b"),
                change("b", Types.IntegerType.get(), null, true), ConnectorColumnPosition.FIRST);
        List<String> order = reload("a_first").findField("s").type().asStructType().fields()
                .stream().map(Types.NestedField::name).collect(Collectors.toList());
        Assertions.assertEquals("b", order.get(0));
    }

    @Test
    public void testAddNestedFieldAfter() {
        createTable("a_after", flatNestedSchema());
        ops.addNestedColumn("db1", "a_after", path("s", "b"),
                change("b", Types.IntegerType.get(), null, true), ConnectorColumnPosition.after("a"));
        List<String> order = reload("a_after").findField("s").type().asStructType().fields()
                .stream().map(Types.NestedField::name).collect(Collectors.toList());
        Assertions.assertEquals(Arrays.asList("a", "b"), order.subList(0, 2));
    }

    @Test
    public void testAddNestedCaseInsensitiveSiblingCollisionFailsLoud() {
        createTable("a_collide", flatNestedSchema());
        assertFailsLoud(() -> ops.addNestedColumn("db1", "a_collide", path("s", "A"),
                        change("A", Types.IntegerType.get(), null, true), null),
                "conflicts with existing Iceberg field");
        // Schema unchanged: no 'A' field was added.
        Assertions.assertEquals(2, reload("a_collide").findField("s").type().asStructType().fields().size());
    }

    @Test
    public void testModifyNestedStructAppendRequiredFieldFailsLoud() {
        // #65329 invariant: a newly appended nested struct field must be nullable. Reached here through the
        // engine-visible complex-MODIFY of the parent struct (IcebergComplexTypeDiff); the ADD-COLUMN-path
        // variant of this guard is enforced one layer up in IcebergConnectorMetadata.
        createTable("m_newreq", requiredNestedSchema());
        Type newChild = Types.StructType.of(
                Types.NestedField.required(40, "value", Types.IntegerType.get()),
                Types.NestedField.required(41, "extra", Types.IntegerType.get()));
        assertFailsLoud(() -> ops.modifyNestedColumn("db1", "m_newreq", path("info", "child"),
                        change("child", newChild, null, true), false, false, null),
                "must be nullable");
    }

    // ======================================================================================================
    // Group 3 — nested DROP / RENAME (+ identifier-field path fixup).
    // ======================================================================================================

    @Test
    public void testDropNestedStructField() {
        createTable("d_drop", flatNestedSchema());
        ops.dropNestedColumn("db1", "d_drop", path("s", "a"));
        Types.StructType s = reload("d_drop").findField("s").type().asStructType();
        Assertions.assertNull(s.field("a"));
        Assertions.assertNotNull(s.field("x"));
    }

    @Test
    public void testDropNestedFieldUsedByHistoricalPartitionSpecFailsLoud() {
        createTable("d_old_spec", flatNestedSchema());
        Table table = ops.loadTable("db1", "d_old_spec");
        table.updateSpec().addField("s.a").commit();
        String partitionName = table.spec().fields().get(0).name();
        DataFile dataFile = DataFiles.builder(table.spec())
                .withPath("file:/warehouse/d_old_spec/data.parquet")
                .withFileSizeInBytes(1)
                .withRecordCount(1)
                .withPartitionPath(partitionName + "=1")
                .build();
        table.newAppend().appendFile(dataFile).commit();
        table.updateSpec().removeField(partitionName).commit();

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.dropNestedColumn("db1", "d_old_spec", path("s", "a")));
        Assertions.assertTrue(ex.getMessage().contains("used by an old partition spec"), ex.getMessage());
        Assertions.assertNotNull(reload("d_old_spec").findField("s.a"));
    }

    @Test
    public void testDropNestedFieldUsedByCurrentFormatV1VoidSpecFailsLoud() {
        Schema schema = flatNestedSchema();
        PartitionSpec initialSpec = PartitionSpec.builderFor(schema).identity("s.a").build();
        createTable("d_v1_void", schema, initialSpec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "1"));
        Table table = ops.loadTable("db1", "d_v1_void");
        int oldSpecId = table.spec().specId();
        table.updateSpec().removeField(table.spec().fields().get(0).name()).commit();

        // Simulate metadata cleanup so only the v1 current void field retains the source ID. Ignoring the
        // current spec would let schema deletion corrupt metadata-table schema construction.
        table.refresh();
        TableOperations tableOps = ((HasTableOperations) table).operations();
        TableMetadata base = tableOps.current();
        TableMetadata.Builder builder = TableMetadata.buildFrom(base);
        new MetadataUpdate.RemovePartitionSpecs(Set.of(oldSpecId)).applyTo(builder);
        tableOps.commit(base, builder.build());
        table.refresh();

        Assertions.assertTrue(table.spec().fields().get(0).transform().isVoid());
        Assertions.assertEquals(1, table.specs().size());
        assertFailsLoud(() -> ops.dropNestedColumn("db1", "d_v1_void", path("s", "a")),
                "partition spec");
        Assertions.assertNotNull(reload("d_v1_void").findField("s.a"));
        Assertions.assertDoesNotThrow(() -> MetadataTableUtils.createMetadataTableInstance(
                ops.loadTable("db1", "d_v1_void"), MetadataTableType.POSITION_DELETES).schema());
    }

    @Test
    public void testRestDropSurvivesSpecIdRebaseWithoutRemovingConcurrentSpec() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "drop_me", Types.IntegerType.get()));
        createTable("d_concurrent_spec", schema,
                PartitionSpec.builderFor(schema).identity("id").build(), Collections.emptyMap());
        Table original = ops.loadTable("db1", "d_concurrent_spec");
        String metricsKey = TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "drop_me";
        original.updateProperties().set(metricsKey, "full").commit();
        RestTableOperations concurrentOps = new RestTableOperations(
                ((HasTableOperations) original).operations(), null);
        Table racedTable = new BaseTable(concurrentOps, original.name());

        IcebergNestedColumnEvolution.dropTopLevelColumn(racedTable, "drop_me");

        Assertions.assertEquals(1, concurrentOps.commitAttempts);
        Assertions.assertTrue(concurrentOps.requirements.stream()
                .anyMatch(UpdateRequirement.AssertLastAssignedPartitionId.class::isInstance));
        Assertions.assertFalse(concurrentOps.clientChanges.stream()
                .anyMatch(MetadataUpdate.RemovePartitionSpecs.class::isInstance));
        original.refresh();
        Assertions.assertNull(original.schema().findField("drop_me"));
        Assertions.assertFalse(original.properties().containsKey(metricsKey),
                "the REST path must preserve SchemaUpdate's column-property cleanup");
        Assertions.assertEquals(3, original.specs().size(),
                "both the rebased concurrent spec and the durable fence must be retained");
        Assertions.assertTrue(original.specs().values().stream().anyMatch(PartitionSpec::isUnpartitioned));
        Assertions.assertTrue(original.specs().values().stream().flatMap(spec -> spec.fields().stream())
                .anyMatch(field -> field.name().startsWith("_doris_schema_drop_fence_")
                        && field.sourceId() == schema.findField("id").fieldId()
                        && field.transform().isVoid()));
    }

    @Test
    public void testRestDropRejectsConcurrentSpecUsingDropTarget() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "drop_me", Types.IntegerType.get()));
        createTable("d_target_spec_race", schema);
        Table original = ops.loadTable("db1", "d_target_spec_race");
        RestTableOperations concurrentOps = new RestTableOperations(
                ((HasTableOperations) original).operations(), "drop_me");
        Table racedTable = new BaseTable(concurrentOps, original.name());

        Assertions.assertThrows(CommitFailedException.class,
                () -> IcebergNestedColumnEvolution.dropTopLevelColumn(racedTable, "drop_me"));

        Assertions.assertEquals(1, concurrentOps.commitAttempts);
        original.refresh();
        Assertions.assertNotNull(original.schema().findField("drop_me"));
        Assertions.assertTrue(original.specs().values().stream().flatMap(spec -> spec.fields().stream())
                .anyMatch(field -> field.sourceId() == schema.findField("drop_me").fieldId()));
    }

    @Test
    public void testRestFormatV1DropFailsBeforeCommit() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "drop_me", Types.IntegerType.get()));
        createTable("d_rest_v1", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "1"));
        Table original = ops.loadTable("db1", "d_rest_v1");
        RestTableOperations concurrentOps = new RestTableOperations(
                ((HasTableOperations) original).operations(), null);

        assertFailsLoud(() -> IcebergNestedColumnEvolution.dropTopLevelColumn(
                new BaseTable(concurrentOps, original.name()), "drop_me"), "format-v1");

        Assertions.assertEquals(0, concurrentOps.commitAttempts);
        Assertions.assertNotNull(original.schema().findField("drop_me"));
    }

    @Test
    public void testDropAllowsSchemaContainingOldSyntheticFenceName() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "_doris_schema_drop_fence_1000", Types.StringType.get()),
                Types.NestedField.optional(2, "drop_me", Types.IntegerType.get()));
        createTable("d_fence_name", schema);
        Table original = ops.loadTable("db1", "d_fence_name");
        RestTableOperations restOps = new RestTableOperations(
                ((HasTableOperations) original).operations(), null);

        IcebergNestedColumnEvolution.dropTopLevelColumn(
                new BaseTable(restOps, original.name()), "drop_me");

        original.refresh();
        Assertions.assertNotNull(original.schema().findField("_doris_schema_drop_fence_1000"));
        Assertions.assertNull(original.schema().findField("drop_me"));
        Assertions.assertTrue(original.specs().values().stream().flatMap(spec -> spec.fields().stream())
                .anyMatch(field -> field.name().equals("_doris_schema_drop_fence_1001")));
    }

    @Test
    public void testFormatV1DropPreservesFirstPartitionFieldId() {
        createTable("d_v1_first_partition", flatNestedSchema(), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "1"));

        ops.dropNestedColumn("db1", "d_v1_first_partition", path("s", "a"));
        Table table = ops.loadTable("db1", "d_v1_first_partition");
        Assertions.assertDoesNotThrow(() -> table.updateSpec().addField("s.x").commit());
        Assertions.assertEquals(1000, table.spec().fields().get(0).fieldId());
    }

    @Test
    public void testDropRemovesColumnScopedWriterProperties() {
        createTable("d_column_props", flatNestedSchema());
        Table table = ops.loadTable("db1", "d_column_props");
        String metricsKey = TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "s.a";
        String bloomKey = TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX + "s.a";
        String statsKey = TableProperties.PARQUET_COLUMN_STATS_ENABLED_PREFIX + "s.a";
        table.updateProperties()
                .set(metricsKey, "full")
                .set(bloomKey, "true")
                .set(statsKey, "true")
                .commit();

        ops.dropNestedColumn("db1", "d_column_props", path("s", "a"));

        Map<String, String> properties = ops.loadTable("db1", "d_column_props").properties();
        Assertions.assertFalse(properties.containsKey(metricsKey));
        Assertions.assertFalse(properties.containsKey(bloomKey));
        Assertions.assertFalse(properties.containsKey(statsKey));
    }

    @Test
    public void testDropRejectsTableReplacementDuringInitialRefresh() {
        createTable("d_original_identity", flatNestedSchema());
        createTable("d_replacement_identity", flatNestedSchema());
        Table original = ops.loadTable("db1", "d_original_identity");
        Table replacement = ops.loadTable("db1", "d_replacement_identity");
        RefreshingTableOperations refreshing = new RefreshingTableOperations(
                ((HasTableOperations) original).operations().current(),
                ((HasTableOperations) replacement).operations().current(),
                ((HasTableOperations) original).operations());

        assertFailsLoud(() -> IcebergNestedColumnEvolution.dropColumn(
                new BaseTable(refreshing, original.name()), path("s", "a")), "changed concurrently");
        Assertions.assertEquals(0, refreshing.commitAttempts);
    }

    @Test
    public void testDropRejectsSamePathFieldReplacementDuringRefresh() {
        createTable("d_field_identity", flatNestedSchema());
        Table table = ops.loadTable("db1", "d_field_identity");
        TableOperations delegate = ((HasTableOperations) table).operations();
        TableMetadata loaded = delegate.current();
        int originalFieldId = loaded.schema().findField("s.a").fieldId();
        table.updateSchema().deleteColumn("s.a").commit();
        table.updateSchema().addColumn("s", "a", Types.IntegerType.get()).commit();
        TableMetadata replacement = delegate.refresh();
        Assertions.assertNotEquals(originalFieldId, replacement.schema().findField("s.a").fieldId());
        RefreshingTableOperations refreshing = new RefreshingTableOperations(loaded, replacement, delegate);

        assertFailsLoud(() -> IcebergNestedColumnEvolution.dropColumn(
                new BaseTable(refreshing, table.name()), path("s", "a")), "changed concurrently");
        Assertions.assertEquals(0, refreshing.commitAttempts);
    }

    @Test
    public void testDropParentRejectsSubtreeReplacementDuringRefresh() {
        createTable("d_subtree_identity", flatNestedSchema());
        Table table = ops.loadTable("db1", "d_subtree_identity");
        TableOperations delegate = ((HasTableOperations) table).operations();
        TableMetadata loaded = delegate.current();
        table.updateSchema().deleteColumn("s.a").commit();
        table.updateSchema().addColumn("s", "a", Types.IntegerType.get()).commit();
        RefreshingTableOperations refreshing = new RefreshingTableOperations(
                loaded, delegate.refresh(), delegate);

        assertFailsLoud(() -> IcebergNestedColumnEvolution.dropTopLevelColumn(
                new BaseTable(refreshing, table.name()), "s"), "changed concurrently");
        Assertions.assertEquals(0, refreshing.commitAttempts);
    }

    /** Simulates REST applying the client updates after a concurrent partition-spec commit. */
    private static final class RestTableOperations implements TableOperations {
        private final TableOperations delegate;
        private final String sourceColumn;
        private boolean injectConcurrentSpec = true;
        private int commitAttempts;
        private List<UpdateRequirement> requirements = Collections.emptyList();
        private List<MetadataUpdate> clientChanges = Collections.emptyList();

        private RestTableOperations(TableOperations delegate, String sourceColumn) {
            this.delegate = delegate;
            this.sourceColumn = sourceColumn;
        }

        @Override
        public TableMetadata current() {
            return delegate.current();
        }

        @Override
        public TableMetadata refresh() {
            return delegate.refresh();
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            commitAttempts++;
            if (!injectConcurrentSpec) {
                delegate.commit(base, metadata);
                return;
            }
            injectConcurrentSpec = false;
            clientChanges = metadata.changes();
            requirements = UpdateRequirements.forUpdateTable(base, clientChanges);

            int newSpecId = base.specs().stream().mapToInt(PartitionSpec::specId).max().orElse(-1) + 1;
            PartitionSpec concurrentSpec = sourceColumn == null
                    ? PartitionSpec.builderFor(base.schema()).withSpecId(newSpecId).build()
                    : PartitionSpec.builderFor(base.schema()).withSpecId(newSpecId).identity(sourceColumn).build();
            TableMetadata.Builder concurrent = TableMetadata.buildFrom(base).addPartitionSpec(concurrentSpec);
            delegate.commit(base, concurrent.build());
            TableMetadata rebased = delegate.refresh();
            for (UpdateRequirement requirement : requirements) {
                requirement.validate(rebased);
            }
            TableMetadata.Builder rebasedUpdate = TableMetadata.buildFrom(rebased);
            for (MetadataUpdate update : clientChanges) {
                update.applyTo(rebasedUpdate);
            }
            delegate.commit(rebased, rebasedUpdate.build());
        }

        @Override
        public FileIO io() {
            return delegate.io();
        }

        @Override
        public EncryptionManager encryption() {
            return delegate.encryption();
        }

        @Override
        public String metadataFileLocation(String fileName) {
            return delegate.metadataFileLocation(fileName);
        }

        @Override
        public LocationProvider locationProvider() {
            return delegate.locationProvider();
        }
    }

    @Test
    public void dropPinsTheValidatedBaseAcrossSharedHandleUpdates() {
        createTable("drop_race", flatNestedSchema());
        Table table = ops.loadTable("db1", "drop_race");
        TableOperations delegate = ((HasTableOperations) table).operations();
        TableMetadata loaded = delegate.current();
        TableOperations racing = new RefreshingTableOperations(loaded, loaded, delegate) {
            @Override
            public TableMetadata current() {
                return delegate.current();
            }

            @Override
            public TableMetadata refresh() {
                TableMetadata checked = delegate.refresh();
                // Publish a different field with the same path before the DROP starts staging its change.
                Table writer = new BaseTable(delegate, "writer");
                writer.updateSchema().deleteColumn("s.a").commit();
                writer.updateSchema().addColumn("s", "a", Types.IntegerType.get()).commit();
                return checked;
            }

            @Override
            public void commit(TableMetadata base, TableMetadata metadata) {
                delegate.commit(base, metadata);
            }
        };
        Assertions.assertThrows(CommitFailedException.class, () -> IcebergNestedColumnEvolution.dropColumn(
                new BaseTable(racing, table.name()), path("s", "a")));
        Table current = ops.loadTable("db1", "drop_race");
        Assertions.assertNotEquals(loaded.schema().findField("s.a").fieldId(),
                current.schema().findField("s.a").fieldId());
    }

    @Test
    public void hadoopRecreationReusesTheMetadataLocation(@TempDir Path warehouse) throws Exception {
        try (HadoopCatalog hadoop = new HadoopCatalog(new Configuration(false), warehouse.toUri().toString())) {
            hadoop.createNamespace(Namespace.of("db"));
            TableIdentifier id = TableIdentifier.of("db", "recreated");
            Table stale = hadoop.createTable(id, flatNestedSchema());
            TableMetadata loaded = ((HasTableOperations) stale).operations().current();
            Assertions.assertTrue(hadoop.dropTable(id, true));
            Table fresh = hadoop.createTable(id, flatNestedSchema());
            TableMetadata replacement = ((HasTableOperations) fresh).operations().current();
            Assertions.assertNotEquals(loaded.uuid(), replacement.uuid());
            Assertions.assertEquals(loaded.metadataFileLocation(), replacement.metadataFileLocation());

            assertFailsLoud(() -> IcebergNestedColumnEvolution.dropTopLevelColumn(stale, "arr"),
                    "changed concurrently");
            Assertions.assertNotNull(hadoop.loadTable(id).schema().findField("arr"));
            IcebergNestedColumnEvolution.dropTopLevelColumn(fresh, "arr");
            Table current = hadoop.loadTable(id);
            Assertions.assertNull(current.schema().findField("arr"));
            Assertions.assertEquals(replacement.uuid(), ((HasTableOperations) current).operations().current().uuid());
        }
    }

    @Test
    public void sameUuidRestoreInvalidatesStaleDrop(@TempDir Path warehouse) throws Exception {
        try (DorisHadoopCatalog hadoop = new DorisHadoopCatalog()) {
            hadoop.setConf(new Configuration(false));
            hadoop.initialize("restore", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString()));
            hadoop.createNamespace(Namespace.of("db"));
            TableIdentifier id = TableIdentifier.of("db", "restored");
            Table stale = hadoop.createTable(id, flatNestedSchema());
            TableOperations ops = ((HasTableOperations) stale).operations();
            TableMetadata original = ops.current();
            TableMetadata backup = TableMetadata.buildFrom(original).setProperties(Map.of("restored", "true")).build();
            String location = warehouse.resolve("backup.metadata.json").toUri().toString();
            TableMetadataParser.write(backup, ops.io().newOutputFile(location));
            Assertions.assertTrue(hadoop.dropTable(id, true));
            Table restored = hadoop.registerTable(id, location);
            TableMetadata replacement = ((HasTableOperations) restored).operations().current();
            Assertions.assertEquals(original.uuid(), replacement.uuid());
            Assertions.assertEquals(original.metadataFileLocation(), replacement.metadataFileLocation());

            Assertions.assertThrows(CommitFailedException.class,
                    () -> IcebergNestedColumnEvolution.dropTopLevelColumn(stale, "arr"));
            Table current = hadoop.loadTable(id);
            Assertions.assertEquals("true", current.properties().get("restored"));
            Assertions.assertNotNull(current.schema().findField("arr"));
            IcebergNestedColumnEvolution.dropTopLevelColumn(current, "arr");
            Assertions.assertNull(hadoop.loadTable(id).schema().findField("arr"));
        }
    }

    @Test
    public void uuidlessHadoopReplacementCannotBeDropped(@TempDir Path warehouse) throws Exception {
        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(false), warehouse.toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            TableIdentifier id = TableIdentifier.of("db", "restored");
            createUuidlessTable(catalog, id, "original");
            Table stale = catalog.loadTable(id);
            TableOperations delegate = ((HasTableOperations) stale).operations();
            Table wrapped = new BaseTable(new IcebergAuthenticatedTableOperations(delegate, stale.io()), stale.name());
            assertFailsLoud(() -> IcebergNestedColumnEvolution.dropTopLevelColumn(wrapped, "original"),
                    "changed concurrently");
            Assertions.assertTrue(catalog.dropTable(id, true));
            createUuidlessTable(catalog, id, "replacement");

            assertFailsLoud(() -> IcebergNestedColumnEvolution.dropTopLevelColumn(stale, "original"),
                    "changed concurrently");
            Assertions.assertNotNull(catalog.loadTable(id).schema().findField("replacement"));
        }
    }

    private void createUuidlessTable(HadoopCatalog catalog, TableIdentifier id, String column) throws Exception {
        Table table = catalog.createTable(id, new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, column, Types.StringType.get())), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "1"));
        TableOperations ops = ((HasTableOperations) table).operations();
        // The current SDK always creates a UUID. Restore a legal v1 file without that optional field.
        String json = TableMetadataParser.toJson(ops.current()).replaceFirst(
                "\"table-uuid\"\\s*:\\s*\"[^\"]+\",", "");
        try (OutputStream out = ops.io().newOutputFile(ops.current().metadataFileLocation())
                .createOrOverwrite()) {
            out.write(json.getBytes(StandardCharsets.UTF_8));
        }
        Assertions.assertNull(((HasTableOperations) catalog.loadTable(id)).operations().current().uuid());
    }

    @Test
    public void hadoopDropCannotHideAnAppendUsingAnotherCodec(@TempDir Path warehouse) throws Exception {
        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(false), warehouse.toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            TableIdentifier id = TableIdentifier.of("db", "codec");
            Table table = catalog.createTable(id, flatNestedSchema());
            Table writer = catalog.loadTable(id);
            TableOperations delegate = ((HasTableOperations) table).operations();
            TableMetadata loaded = delegate.current();
            TableOperations racing = new RefreshingTableOperations(loaded, loaded, delegate) {
                @Override
                public TableMetadata refresh() {
                    TableMetadata checked = delegate.refresh();
                    if (writer.currentSnapshot() == null) {
                        // The append publishes v2.gz.metadata.json while DROP still has uncompressed v1.
                        Transaction tx = writer.newTransaction();
                        tx.updateProperties().set(TableProperties.METADATA_COMPRESSION, "gzip").commit();
                        tx.newAppend().appendFile(DataFiles.builder(writer.spec())
                                .withPath(writer.location() + "/data/append.parquet")
                                .withFileSizeInBytes(10).withRecordCount(1).build()).commit();
                        tx.commitTransaction();
                    }
                    return checked;
                }

                @Override
                public void commit(TableMetadata base, TableMetadata metadata) {
                    delegate.commit(base, metadata);
                }
            };
            Assertions.assertThrows(CommitFailedException.class, () -> IcebergNestedColumnEvolution
                    .dropTopLevelColumn(new BaseTable(racing, table.name()), "arr"));
            Table current = catalog.loadTable(id);
            Assertions.assertNotNull(current.schema().findField("arr"));
            Assertions.assertEquals(writer.currentSnapshot().snapshotId(), current.currentSnapshot().snapshotId());
            Assertions.assertFalse(delegate.io().newInputFile(delegate.metadataFileLocation("v2.metadata.json"))
                    .exists());
        }
    }

    @Test
    public void registeredV1MetadataCanUseHadoopFileNames() throws Exception {
        TableIdentifier seed = TableIdentifier.of("db1", "seed");
        Table table = catalog.createTable(seed, flatNestedSchema(), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "1"));
        String location = table.location() + "/metadata/v1.metadata.json";
        String json = TableMetadataParser.toJson(((HasTableOperations) table).operations().current())
                .replaceFirst("\"table-uuid\"\\s*:\\s*\"[^\"]+\",", "");
        try (OutputStream out = table.io().newOutputFile(location).create()) {
            out.write(json.getBytes(StandardCharsets.UTF_8));
        }
        TableIdentifier id = TableIdentifier.of("db1", "registered");
        Table registered = catalog.registerTable(id, location);
        TableMetadata current = ((HasTableOperations) registered).operations().current();
        Assertions.assertNull(current.uuid());
        Assertions.assertEquals(location, current.metadataFileLocation());
        IcebergNestedColumnEvolution.dropTopLevelColumn(registered, "arr");
        Assertions.assertNull(catalog.loadTable(id).schema().findField("arr"));
    }

    @Test
    public void closingAnotherCatalogPreservesDefaultLocks(@TempDir Path warehouse) throws Exception {
        LockManager manager = LockManagers.defaultLockManager();
        String key = warehouse.toUri() + "version-hint.text";
        Assertions.assertTrue(manager.acquire(key, "writer"));
        try (DorisHadoopCatalog other = new DorisHadoopCatalog()) {
            other.setConf(new Configuration(false));
            other.initialize("other", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString(),
                    CatalogProperties.LOCK_IMPL, CheckingLockManager.class.getName()));
        } finally {
            Assertions.assertTrue(manager.release(key, "writer"));
        }
    }

    // Both authorities address the same temporary directory without requiring a live NameNode.
    public static final class LocalHdfs extends RawLocalFileSystem {
        private static final Set<LocalHdfs> KEY_CLIENTS = ConcurrentHashMap.newKeySet();

        @Override
        public String getCanonicalServiceName() {
            KEY_CLIENTS.add(this);
            return super.getCanonicalServiceName();
        }

        @Override
        public void close() throws IOException {
            KEY_CLIENTS.remove(this);
            super.close();
        }

        @Override
        public URI getUri() {
            return URI.create("hdfs://localhost");
        }

        @Override
        public String getScheme() {
            return "hdfs";
        }

        @Override
        public int getDefaultPort() {
            return 8020;
        }
    }

    public static final class PublicationLock implements LockManager {
        private static final Map<String, String> OWNERS = new ConcurrentHashMap<>();
        private static final Map<String, Runnable> ON_CONTENTION = new ConcurrentHashMap<>();
        private static final Map<String, Runnable> BEFORE_RENAME = new ConcurrentHashMap<>();

        @Override
        public void initialize(Map<String, String> properties) {
        }

        @Override
        public boolean acquire(String key, String owner) {
            if (OWNERS.putIfAbsent(key, owner) != null) {
                Runnable waitForOwner = ON_CONTENTION.remove(key);
                if (waitForOwner == null) {
                    return false;
                }
                waitForOwner.run();
                return OWNERS.putIfAbsent(key, owner) == null;
            }
            Runnable hook = BEFORE_RENAME.remove(key);
            if (hook != null) {
                hook.run();
            }
            return true;
        }

        @Override
        public boolean release(String key, String owner) {
            return OWNERS.remove(key, owner);
        }

        @Override
        public void close() {
        }
    }

    private void initializeWriter(DorisHadoopCatalog writer, String warehouse) {
        Configuration conf = new Configuration(false);
        conf.set("fs.hdfs.impl", LocalHdfs.class.getName());
        conf.setBoolean("fs.hdfs.impl.disable.cache", true);
        writer.setConf(conf);
        writer.initialize("test", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse,
                CatalogProperties.LOCK_IMPL, PublicationLock.class.getName()));
    }

    @Test
    public void oppositeCodecsShareOneHdfsPublicationLock(@TempDir Path warehouse) throws Exception {
        try (DorisHadoopCatalog first = new DorisHadoopCatalog(); DorisHadoopCatalog second = new DorisHadoopCatalog()) {
            initializeWriter(first, "hdfs://localhost" + warehouse);
            initializeWriter(second, "hdfs://localhost:8020" + warehouse);
            first.createNamespace(Namespace.of("db"));
            TableIdentifier id = TableIdentifier.of("db", "overlap");
            Table writer = first.createTable(id, flatNestedSchema());
            TableOperations contender = ((HasTableOperations) second.loadTable(id)).operations();
            TableMetadata base = contender.current();
            TableMetadata plain = TableMetadata.buildFrom(base).setProperties(Map.of("plain", "true")).build();
            Transaction tx = writer.newTransaction();
            tx.updateProperties().set(TableProperties.METADATA_COMPRESSION, "gzip").commit();
            tx.newAppend().appendFile(DataFiles.builder(writer.spec()).withPath(writer.location() + "/data/a.parquet")
                    .withFileSizeInBytes(10).withRecordCount(1).build()).commit();
            CountDownLatch publishing = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            String target = writer.location() + "/metadata/v2.gz.metadata.json";
            PublicationLock.BEFORE_RENAME.put(target, () -> {
                publishing.countDown();
                try {
                    Assertions.assertTrue(resume.await(20, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<?> append = executor.submit(tx::commitTransaction);
                try {
                    Assertions.assertTrue(publishing.await(10, TimeUnit.SECONDS));
                    Assertions.assertThrows(CommitFailedException.class, () -> second.dropTable(id, true));
                    Assertions.assertThrows(CommitFailedException.class, () -> contender.commit(base, plain));
                    // Let a waiting writer acquire the lock after gzip v2 is visible. A refresh
                    // before acquisition still sees v1 and would publish a second, plain v2.
                    String key = PublicationLock.OWNERS.keySet().stream()
                            .filter(k -> k.endsWith(warehouse + "/db/overlap/metadata/version-hint.text"))
                            .findFirst().orElseThrow();
                    PublicationLock.ON_CONTENTION.put(key, () -> {
                        resume.countDown();
                        try {
                            append.get(20, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    });
                    try {
                        Assertions.assertThrows(CommitFailedException.class, () -> contender.commit(base, plain));
                        Assertions.assertFalse(PublicationLock.ON_CONTENTION.containsKey(key));
                    } finally {
                        PublicationLock.ON_CONTENTION.remove(key);
                    }
                } finally {
                    resume.countDown();
                }
                append.get(20, TimeUnit.SECONDS);
            } finally {
                PublicationLock.BEFORE_RENAME.remove(target);
                executor.shutdownNow();
                Assertions.assertTrue(executor.awaitTermination(20, TimeUnit.SECONDS));
            }
            Table result = second.loadTable(id);
            Assertions.assertEquals(1L, result.currentSnapshot().addedDataFiles(result.io()).iterator().next()
                    .recordCount());
            Assertions.assertEquals(2, LocalHdfs.KEY_CLIENTS.size());
            Assertions.assertTrue(contender.io().newInputFile(target).exists());
            Assertions.assertFalse(contender.io().newInputFile(contender.metadataFileLocation("v2.metadata.json"))
                    .exists());
        }
        Assertions.assertTrue(LocalHdfs.KEY_CLIENTS.isEmpty());
    }

    @Test
    public void hadoopCommitRechecksBothCodecDirectionsInsideTheLock(@TempDir Path warehouse) throws Exception {
        try (DorisHadoopCatalog catalog = new DorisHadoopCatalog()) {
            catalog.setConf(new Configuration(false));
            catalog.initialize("test", Map.of(
                    CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString(),
                    CatalogProperties.LOCK_IMPL, CheckingLockManager.class.getName()));
            catalog.createNamespace(Namespace.of("db"));
            for (String codec : Arrays.asList("none", "gzip")) {
                TableIdentifier id = TableIdentifier.of("db", "codec_" + codec);
                Table table = catalog.createTable(id, flatNestedSchema());
                TableOperations stale = ((HasTableOperations) table).operations();
                TableMetadata base = stale.current();
                String other = "none".equals(codec) ? "gzip" : "none";
                TableMetadata competing = TableMetadata.buildFrom(base).setProperties(
                        Collections.singletonMap(TableProperties.METADATA_COMPRESSION, other)).build();
                // Publish after the last caller-side refresh. Only the catalog commit can catch this race.
                Table winner = catalog.loadTable(id);
                winner.updateProperties().set(TableProperties.METADATA_COMPRESSION, codec)
                        .set("winner", codec).commit();
                Assertions.assertThrows(CommitFailedException.class, () -> stale.commit(base, competing));
                Table current = catalog.loadTable(id);
                Assertions.assertEquals(codec, current.properties().get("winner"));
                Assertions.assertFalse(stale.io().newInputFile(stale.metadataFileLocation(
                        "v2" + TableMetadataParser.getFileExtension(other))).exists());
                IcebergNestedColumnEvolution.dropTopLevelColumn(current, "arr");
                Assertions.assertNull(catalog.loadTable(id).schema().findField("arr"));
            }
        }
    }

    // The SDK takes a filename lock immediately before renaming its temporary file.
    // Both codec-specific renames must still be covered by the same outer lock.
    public static final class CheckingLockManager implements LockManager {
        private String held;

        @Override
        public void initialize(Map<String, String> properties) {
        }

        @Override
        public boolean acquire(String key, String owner) {
            if (key.endsWith("/version-hint.text")) {
                Assertions.assertNull(held);
                held = key;
            } else {
                Assertions.assertEquals(key.substring(0, key.lastIndexOf('/') + 1) + "version-hint.text", held);
            }
            return true;
        }

        @Override
        public boolean release(String key, String owner) {
            if (key.equals(held)) {
                held = null;
            }
            return true;
        }

        @Override
        public void close() {
            Assertions.assertNull(held);
        }
    }

    private static class RefreshingTableOperations implements TableOperations {
        private final TableMetadata loaded;
        private final TableMetadata refreshed;
        private final TableOperations delegate;
        private boolean didRefresh;
        private int commitAttempts;

        private RefreshingTableOperations(
                TableMetadata loaded, TableMetadata refreshed, TableOperations delegate) {
            this.loaded = loaded;
            this.refreshed = refreshed;
            this.delegate = delegate;
        }

        @Override
        public TableMetadata current() {
            return didRefresh ? refreshed : loaded;
        }

        @Override
        public TableMetadata refresh() {
            didRefresh = true;
            return refreshed;
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            commitAttempts++;
        }

        @Override
        public FileIO io() {
            return delegate.io();
        }

        @Override
        public EncryptionManager encryption() {
            return delegate.encryption();
        }

        @Override
        public String metadataFileLocation(String fileName) {
            return delegate.metadataFileLocation(fileName);
        }

        @Override
        public LocationProvider locationProvider() {
            return delegate.locationProvider();
        }
    }

    @Test
    public void testDropParentOfHistoricalPartitionFieldFailsLoud() {
        createTable("d_old_spec_parent", flatNestedSchema());
        Table table = ops.loadTable("db1", "d_old_spec_parent");
        table.updateSpec().addField("s.a").commit();
        String partitionName = table.spec().fields().get(0).name();
        DataFile dataFile = DataFiles.builder(table.spec())
                .withPath("file:/warehouse/d_old_spec_parent/data.parquet")
                .withFileSizeInBytes(1)
                .withRecordCount(1)
                .withPartitionPath(partitionName + "=1")
                .build();
        table.newAppend().appendFile(dataFile).commit();
        table.updateSpec().removeField(partitionName).commit();

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.dropColumn("db1", "d_old_spec_parent", "s"));
        Assertions.assertTrue(ex.getMessage().contains("used by an old partition spec"), ex.getMessage());
        Assertions.assertNotNull(reload("d_old_spec_parent").findField("s"));
    }

    @Test
    public void testRenameNestedStructField() {
        createTable("d_rename", flatNestedSchema());
        ops.renameNestedColumn("db1", "d_rename", path("s", "a"), "renamed_a");
        Types.StructType s = reload("d_rename").findField("s").type().asStructType();
        Assertions.assertNull(s.field("a"));
        Assertions.assertNotNull(s.field("renamed_a"));
        Assertions.assertNotNull(s.field("x"));
    }

    @Test
    public void testRenameNestedCaseInsensitiveSiblingCollisionFailsLoud() {
        createTable("d_rcollide", flatNestedSchema());
        // Rename s.a -> X collides case-insensitively with the existing sibling s.x.
        assertFailsLoud(() -> ops.renameNestedColumn("db1", "d_rcollide", path("s", "a"), "X"),
                "conflicts with existing Iceberg field");
        Assertions.assertNotNull(reload("d_rcollide").findField("s").type().asStructType().field("a"));
    }

    @Test
    public void testRenamePreservesNestedIdentifierFieldPaths() {
        // The identifier field is the deeply-nested root.child.id (field id 3). Renaming a nested ANCESTOR must
        // preserve the identifier-field path (iceberg does not do this on its own) and keep the field id.
        createTable("d_ident", nestedIdentifierSchema());
        Assertions.assertEquals(Collections.singleton("root.child.id"),
                reload("d_ident").identifierFieldNames());

        ops.renameNestedColumn("db1", "d_ident", path("root", "child", "id"), "renamed_id");
        Assertions.assertEquals(Collections.singleton("root.child.renamed_id"),
                reload("d_ident").identifierFieldNames());

        ops.renameNestedColumn("db1", "d_ident", path("root", "child"), "renamed_child");
        Schema after = reload("d_ident");
        Assertions.assertEquals(Collections.singleton("root.renamed_child.renamed_id"),
                after.identifierFieldNames());
        Assertions.assertEquals(3, after.findField("root.renamed_child.renamed_id").fieldId());
    }

    // ======================================================================================================
    // Group 4 — nested MODIFY: primitive promotion allowed / disallowed; requiredness relaxation (explicit-only);
    // comment omit-preserve vs explicit clear; complex struct widen.
    // ======================================================================================================

    @Test
    public void testModifyNestedPrimitivePromotionAllowed() {
        createTable("m_promote", requiredNestedSchema());
        ops.modifyNestedColumn("db1", "m_promote", path("info", "metric"),
                change("metric", Types.LongType.get(), null, true), false, false, null);
        Types.NestedField metric = reload("m_promote").findField("info").type().asStructType().field("metric");
        Assertions.assertEquals(Type.TypeID.LONG, metric.type().typeId());
    }

    @Test
    public void testModifyNestedStructDecimalPrecisionPromotionAllowed() {
        // Iceberg permits DECIMAL precision widening when the scale stays fixed. This is the same complex MODIFY
        // issued by the Trino product test for STRUCT<field:DECIMAL(5,3)> -> STRUCT<field:DECIMAL(10,3)>.
        Schema schema = new Schema(Types.NestedField.optional(1, "info", Types.StructType.of(
                Types.NestedField.optional(2, "amount", Types.DecimalType.of(5, 3)))));
        createTable("m_decimal_promote", schema);

        ops.modifyColumn("db1", "m_decimal_promote",
                structModify("info", Collections.singletonList("amount"),
                        Collections.singletonList(ConnectorType.of("DECIMALV3", 10, 3)),
                        Collections.singletonList(""), Collections.singletonList(false)),
                false, false, null);

        Types.DecimalType amount = (Types.DecimalType) reload("m_decimal_promote").findField("info")
                .type().asStructType().field("amount").type();
        Assertions.assertEquals(10, amount.precision());
        Assertions.assertEquals(3, amount.scale());
    }

    @Test
    public void testModifyNestedTimestamptzKeepsInstantTypeAndRejectsWallClock() {
        // Restating the mapped TIMESTAMPTZ type is a no-op; DATETIMEV2 would drop the instant semantics.
        Schema schema = new Schema(Types.NestedField.optional(1, "info", Types.StructType.of(
                Types.NestedField.optional(2, "tz_value", Types.TimestampType.withZone(), "tz doc"))));
        createTable("m_tz", schema);
        ops.modifyNestedColumn("db1", "m_tz", path("info", "tz_value"),
                change("tz_value", IcebergSchemaBuilder.buildColumnType(ConnectorType.of("TIMESTAMPTZ", 6, 0)),
                        null, true), false, false, null);
        Types.NestedField tzValue = reload("m_tz").findField("info").type().asStructType().field("tz_value");
        Assertions.assertEquals(Types.TimestampType.withZone(), tzValue.type());
        Assertions.assertEquals("tz doc", tzValue.doc());

        assertFailsLoud(() -> ops.modifyNestedColumn("db1", "m_tz", path("info", "tz_value"),
                        change("tz_value", IcebergSchemaBuilder.buildColumnType(
                                ConnectorType.of("DATETIMEV2", 6, 0)), null, true), false, false, null),
                "Cannot change column type: info.tz_value");
        Assertions.assertEquals(Types.TimestampType.withZone(),
                reload("m_tz").findField("info").type().asStructType().field("tz_value").type());
    }

    @Test
    public void testModifyNestedPrimitivePromotionDisallowedFailsLoud() {
        // BIGINT -> INT is not an iceberg-representable promotion.
        createTable("m_narrow", requiredNestedSchema());
        assertFailsLoud(() -> ops.modifyNestedColumn("db1", "m_narrow", path("info", "big"),
                        change("big", Types.IntegerType.get(), null, true), false, false, null),
                "Cannot change column type: info.big: long -> int");
        Assertions.assertEquals(Type.TypeID.LONG,
                reload("m_narrow").findField("info").type().asStructType().field("big").type().typeId());
    }

    @Test
    public void testModifyNestedRequirednessRelaxationExplicit() {
        // required -> optional only when nullability is EXPLICITLY specified (nullableSpecified=true).
        createTable("m_relax", requiredNestedSchema());
        Assertions.assertTrue(
                reload("m_relax").findField("info").type().asStructType().field("metric").isRequired());
        ops.modifyNestedColumn("db1", "m_relax", path("info", "metric"),
                change("metric", Types.IntegerType.get(), null, true), true, false, null);
        Assertions.assertTrue(
                reload("m_relax").findField("info").type().asStructType().field("metric").isOptional());
    }

    @Test
    public void testModifyNestedRequirednessOmitPreserves() {
        // nullableSpecified=false must NOT widen a required nested field, even while promoting its type.
        createTable("m_keepreq", requiredNestedSchema());
        ops.modifyNestedColumn("db1", "m_keepreq", path("info", "metric"),
                change("metric", Types.LongType.get(), null, true), false, false, null);
        Types.NestedField metric = reload("m_keepreq").findField("info").type().asStructType().field("metric");
        Assertions.assertTrue(metric.isRequired());
        Assertions.assertEquals(Type.TypeID.LONG, metric.type().typeId());
    }

    @Test
    public void testModifyNestedCommentOmitPreserves() {
        // commentSpecified=false must keep the field's current doc while the type is promoted.
        createTable("m_keepdoc", requiredNestedSchema());
        ops.modifyNestedColumn("db1", "m_keepdoc", path("info", "metric"),
                change("metric", Types.LongType.get(), null, true), false, false, null);
        Types.NestedField metric = reload("m_keepdoc").findField("info").type().asStructType().field("metric");
        Assertions.assertEquals("metric doc", metric.doc());
    }

    @Test
    public void testModifyNestedCommentClearExplicitEmpty() {
        // commentSpecified=true with "" clears the doc.
        createTable("m_cleardoc", requiredNestedSchema());
        ops.modifyNestedColumn("db1", "m_cleardoc", path("info", "clear_me"),
                change("clear_me", Types.StringType.get(), "", true), false, true, null);
        Types.NestedField clearMe = reload("m_cleardoc").findField("info").type().asStructType().field("clear_me");
        Assertions.assertTrue(clearMe.doc() == null || clearMe.doc().isEmpty(),
                "expected cleared doc but was '" + clearMe.doc() + "'");
    }

    @Test
    public void testModifyNestedComplexStructWidensChild() {
        // A nested field that is itself a STRUCT is diffed field-by-field (int->long promotion of its member).
        createTable("m_complex", requiredNestedSchema());
        Type newChild = Types.StructType.of(
                Types.NestedField.required(40, "value", Types.LongType.get()));
        ops.modifyNestedColumn("db1", "m_complex", path("info", "child"),
                change("child", newChild, null, true), false, false, null);
        Types.StructType child = reload("m_complex").findField("info").type().asStructType()
                .field("child").type().asStructType();
        Assertions.assertEquals(Type.TypeID.LONG, child.field("value").type().typeId());
        // Not widened to nullable (nullableSpecified=false), still required.
        Assertions.assertTrue(child.field("value").isRequired());
    }

    // info STRUCT{ payload STRUCT{ name STRING "name doc", count INT "count doc" } (opt) } (opt)
    private Schema commentStructSchema() {
        return new Schema(Types.NestedField.optional(1, "info", Types.StructType.of(
                Types.NestedField.optional(2, "payload", Types.StructType.of(
                        Types.NestedField.optional(3, "name", Types.StringType.get(), "name doc"),
                        Types.NestedField.optional(4, "count", Types.IntegerType.get(), "count doc"))))));
    }

    // A complex MODIFY carries the neutral source type (as production does via ConnectorColumnConverter) so the
    // diff can read each STRUCT field's commentSpecified: names[i]/types[i]/comments[i]/specified[i] are parallel.
    private static IcebergColumnChange structModify(String leafName, List<String> names,
            List<ConnectorType> types, List<String> comments, List<Boolean> specified) {
        List<Boolean> nullables = names.stream().map(n -> true).collect(Collectors.toList());
        ConnectorType conn = ConnectorType.structOf(names, types, nullables, comments, specified);
        // Build the iceberg new type from the SAME neutral type, exactly like IcebergConnectorMetadata.
        return new IcebergColumnChange(leafName, IcebergSchemaBuilder.buildColumnType(conn), null, null, true, conn);
    }

    @Test
    public void testModifyNestedStructSubfieldCommentOmitPreservesExplicitClears() {
        // Regression for the #65329 SPI-port gap (build 1004182): a complex MODIFY on a nested STRUCT that
        // OMITS a sub-field's COMMENT while changing its type must KEEP that sub-field's current doc, while an
        // explicit COMMENT '' on a sibling clears it. Mirrors
        // test_iceberg_nested_schema_evolution_spark_doris_interop line 102 (payload.count) + line 100 (name).
        createTable("m_doc", commentStructSchema());
        // name:STRING COMMENT '' (specified, clear) ; count:BIGINT (omitted, preserve) — count's type also changes.
        ops.modifyNestedColumn("db1", "m_doc", path("info", "payload"),
                structModify("payload",
                        Arrays.asList("name", "count"),
                        Arrays.asList(ConnectorType.of("STRING"), ConnectorType.of("BIGINT")),
                        Arrays.asList("", ""),
                        Arrays.asList(true, false)),
                false, false, null);
        Types.StructType payload = reload("m_doc").findField("info").type().asStructType()
                .field("payload").type().asStructType();
        // count: type promoted to LONG, doc PRESERVED because its COMMENT was omitted.
        Assertions.assertEquals(Type.TypeID.LONG, payload.field("count").type().typeId());
        Assertions.assertEquals("count doc", payload.field("count").doc());
        // name: doc CLEARED because COMMENT '' was explicitly specified.
        Assertions.assertTrue(payload.field("name").doc() == null || payload.field("name").doc().isEmpty(),
                "expected cleared name doc but was '" + payload.field("name").doc() + "'");
    }

    @Test
    public void testModifyNestedStructSiblingCommentOmitPreservedNoTypeChange() {
        // Sibling-clobber gap: in a complex MODIFY every sub-field must be re-listed; a sibling whose type is
        // UNCHANGED but whose COMMENT is omitted must keep its doc (must not be wiped to '').
        createTable("m_sib", commentStructSchema());
        // Both sub-fields omit COMMENT; only count's type changes (INT->BIGINT), name's type is unchanged.
        ops.modifyNestedColumn("db1", "m_sib", path("info", "payload"),
                structModify("payload",
                        Arrays.asList("name", "count"),
                        Arrays.asList(ConnectorType.of("STRING"), ConnectorType.of("BIGINT")),
                        Arrays.asList("", ""),
                        Arrays.asList(false, false)),
                false, false, null);
        Types.StructType payload = reload("m_sib").findField("info").type().asStructType()
                .field("payload").type().asStructType();
        Assertions.assertEquals("name doc", payload.field("name").doc());
        Assertions.assertEquals(Type.TypeID.LONG, payload.field("count").type().typeId());
        Assertions.assertEquals("count doc", payload.field("count").doc());
    }

    // ======================================================================================================
    // Group 5 — nested MODIFY COMMENT: set / clear; reject comment on a collection element / map value.
    // ======================================================================================================

    @Test
    public void testModifyCommentClearsNested() {
        createTable("c_clear", flatNestedSchema());
        ops.modifyColumnComment("db1", "c_clear", path("s", "a"), "");
        Types.NestedField a = reload("c_clear").findField("s").type().asStructType().field("a");
        Assertions.assertTrue(a.doc() == null || a.doc().isEmpty(),
                "expected cleared doc but was '" + a.doc() + "'");
    }

    @Test
    public void testModifyCommentRejectsArrayElement() {
        createTable("c_arr", flatNestedSchema());
        assertFailsLoud(() -> ops.modifyColumnComment("db1", "c_arr", path("arr", "element"), "x"),
                "Iceberg does not support comments on collection element or value fields: arr.element");
    }

    @Test
    public void testModifyCommentRejectsMapValue() {
        createTable("c_map", flatNestedSchema());
        assertFailsLoud(() -> ops.modifyColumnComment("db1", "c_map", path("m", "value"), "x"),
                "Iceberg does not support comments on collection element or value fields: m.value");
    }
}
